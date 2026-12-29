package org.apache.flink.rustbridge;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.flink.streaming.api.graph.ExecutionPlan;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamGraphHasherV2;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import static org.apache.flink.rustbridge.JarGraphExtractorMain.JSON;

/** Projects both types of Flink 2.0 execution plan onto the same operator-level graph. */
final class GraphExtractor {
    record Graph(String name, int parallelism, List<Vertex> vertices, List<Edge> edges) {}
    record Vertex(String id, String name, int parallelism, int max_parallelism,
                  Map<String, String> metadata) {}
    record Edge(String source_id, String target_id, String partitioner,
                @JsonInclude(JsonInclude.Include.NON_NULL) String output_tag) {
        Edge {
            // The Table planner renders the same exchange as e.g. "HASH[customer_id]".
            if (partitioner.startsWith("HASH[")) {
                partitioner = "HASH";
            }
        }
    }

    private final String jarPath;
    private final int parallelism;
    private final List<Vertex> vertices = new ArrayList<>();
    private final List<Edge> edges = new ArrayList<>();
    private final Map<Integer, String> operatorIds = new HashMap<>();
    private final List<StreamEdge> streamEdges = new ArrayList<>();

    private GraphExtractor(String jarPath, int parallelism) {
        this.jarPath = jarPath;
        this.parallelism = parallelism;
    }

    // JobGraph implements ExecutionPlan but not Pipeline in Flink 2.0. Keep this entry point
    // usable for a materialized JobGraph as well as for the client's StreamGraph.
    static Graph extract(ExecutionPlan plan, String jarPath, int defaultParallelism, ClassLoader loader)
            throws Exception {
        ExecutionConfig config = plan instanceof StreamGraph stream
                ? stream.getExecutionConfig()
                : plan.getSerializedExecutionConfig().deserializeValue(loader);
        int p = config.getParallelism() > 0 ? config.getParallelism() : defaultParallelism;
        GraphExtractor extractor = new GraphExtractor(jarPath, p);
        if (plan instanceof StreamGraph stream) {
            extractor.readStreamGraph(stream);
        } else if (plan instanceof JobGraph job) {
            extractor.readJobGraph(job, loader);
        } else {
            throw new IllegalArgumentException("Unsupported execution plan: " + plan.getClass().getName());
        }
        return extractor.finish(plan.getName());
    }

    private void readStreamGraph(StreamGraph graph) throws Exception {
        Map<Integer, byte[]> hashes = new StreamGraphHasherV2().traverseStreamGraphAndGenerateHashes(graph);
        for (StreamNode node : graph.getStreamNodesSortedTopologicallyFromSources()) {
            String id = new OperatorID(hashes.get(node.getId())).toString();
            operatorIds.put(node.getId(), id);
            boolean keyed = node.getStatePartitioners() != null
                    && Arrays.stream(node.getStatePartitioners()).anyMatch(Objects::nonNull);
            var metadata = addVertex(id, node.getOperatorName(), node.getParallelism(), node.getMaxParallelism(),
                    node.getOperatorFactory(), keyed, node.getOperatorDescription());
            OperatorMetadata.types(metadata, node.getTypeSerializersIn(), node.getTypeSerializerOut(),
                    node.getStateKeySerializer());
            streamEdges.addAll(node.getInEdges());
        }
    }

    private void readJobGraph(JobGraph graph, ClassLoader loader) throws Exception {
        for (JobVertex vertex : graph.getVerticesSortedTopologicallyFromSources()) {
            StreamConfig head = new StreamConfig(vertex.getConfiguration());
            if (head.getVertexID() < 0) {
                // A plain JobVertex may have no streaming configuration.
                addVertex(vertex.getID().toString(), vertex.getName(), vertex.getParallelism(),
                        vertex.getMaxParallelism(), head.getStreamOperatorFactory(loader), false,
                        vertex.getOperatorDescription());
                for (JobEdge input : vertex.getInputs()) {
                    String strategy = input.getShipStrategyName();
                    if (strategy == null) {
                        strategy = input.isBroadcast() ? "BROADCAST" : input.isForward() ? "FORWARD"
                                : input.getDistributionPattern().name();
                    }
                    edges.add(new Edge(input.getSource().getProducer().getID().toString(),
                            vertex.getID().toString(), strategy, null));
                }
                continue;
            }

            // A single physical JobVertex can contain several independently executable UDFs.
            List<StreamConfig> chain = new ArrayList<>(
                    head.getTransitiveChainedTaskConfigsWithSelf(loader).values());
            chain.sort(Comparator.comparingInt(StreamConfig::getChainIndex)
                    .thenComparingInt(StreamConfig::getVertexID));
            streamEdges.addAll(head.getInPhysicalEdges(loader));
            for (StreamConfig operator : chain) {
                String id = operator.getOperatorID().toString();
                operatorIds.put(operator.getVertexID(), id);
                TypeSerializer<?> key = operator.getStateKeySerializer(loader);
                var metadata = addVertex(id, operator.getOperatorName(), vertex.getParallelism(), vertex.getMaxParallelism(),
                        operator.getStreamOperatorFactory(loader), key != null,
                        vertex.getOperatorDescription());
                TypeSerializer<?>[] inputs = Arrays.stream(operator.getInputs(loader))
                        .map(input -> input instanceof StreamConfig.NetworkInputConfig network
                                ? network.getTypeSerializer() : null)
                        .toArray(TypeSerializer<?>[]::new);
                OperatorMetadata.types(metadata, inputs, operator.getTypeSerializerOut(loader), key);
                streamEdges.addAll(operator.getChainedOutputs(loader));
            }
        }
    }

    private Map<String, String> addVertex(String id, String name, int p, int max,
                                         StreamOperatorFactory<?> factory, boolean keyed,
                                         String description) throws Exception {
        if (p <= 0) {
            p = parallelism;
        }
        if (max <= 0) {
            max = KeyGroupRangeAssignment.computeDefaultMaxParallelism(p);
        }
        Map<String, String> metadata = OperatorMetadata.inspect(factory, jarPath, keyed);
        if (description != null && !description.isBlank() && !description.equals(name)) {
            metadata.put("m16.description", description);
        }
        vertices.add(new Vertex(id, name, p, max, metadata));
        return metadata;
    }

    private Graph finish(String name) throws Exception {
        Map<String, Vertex> byId = new HashMap<>();
        for (Vertex vertex : vertices) {
            if (byId.put(vertex.id(), vertex) != null) {
                throw new IllegalStateException("Duplicate operator ID: " + vertex.id());
            }
        }
        for (StreamEdge edge : streamEdges) {
            edges.add(new Edge(operatorIds.get(edge.getSourceId()), operatorIds.get(edge.getTargetId()),
                    edge.getPartitioner().isBroadcast() ? "BROADCAST" : edge.getPartitioner().toString(),
                    edge.getOutputTag() == null ? null : edge.getOutputTag().getId()));
        }
        Map<String, Set<String>> tags = new HashMap<>();
        for (Edge edge : edges) {
            if (!byId.containsKey(edge.source_id()) || !byId.containsKey(edge.target_id())) {
                throw new IllegalStateException("Missing operator for edge " + edge);
            }
            if (edge.partitioner().equals("HASH")) {
                byId.get(edge.target_id()).metadata().put("m16.keyed", "true");
            }
            if (edge.output_tag() != null) {
                tags.computeIfAbsent(edge.source_id(), ignored -> new TreeSet<>()).add(edge.output_tag());
            }
        }
        for (var entry : tags.entrySet()) {
            byId.get(entry.getKey()).metadata().put("m16.output_tags", JSON.writeValueAsString(entry.getValue()));
        }
        return new Graph(name, parallelism, vertices, edges);
    }
}
