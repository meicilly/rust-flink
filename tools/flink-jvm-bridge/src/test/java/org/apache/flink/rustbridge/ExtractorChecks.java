package org.apache.flink.rustbridge;

import example.AdvancedExample;
import example.CustomUdfExample.Add;
import example.CustomUdfExample.Above;
import example.TypedExample;
import org.apache.flink.api.java.typeutils.runtime.PojoSerializer;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.rustbridge.JarGraphExtractorMain.JSON;

/** Run with assertions enabled and the real user JARs on the deserialization classpath. */
public final class ExtractorChecks {
    public static void main(String[] args) throws Exception {
        JSON.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        JsonNode nativeGraph = read("native", "source", "sink");
        assert nativeGraph.at("/manifest/Main-Class").asText().equals("example.NativeExample");
        assert nativeGraph.get("parallelism").asInt() == 3;
        assert nativeGraph.get("job_name").asText().equals("原生 A B|你好|--option");
        assert nativeGraph.at("/vertices/0/parallelism").asInt() == 1;
        assert nativeGraph.at("/vertices/1/parallelism").asInt() == 3;
        assert nativeGraph.at("/edges/0/partitioner").asText().equals("REBALANCE");
        assert JSON.readTree(nativeGraph.at("/vertices/0/metadata/m16.elements").asText())
                .equals(JSON.valueToTree(new String[] {"one", "二", "quote\"\n"}));
        assert nativeGraph.at("/vertices/1/metadata/m16.sink_identifier").asText().equals("native");
        for (JsonNode vertex : nativeGraph.get("vertices")) {
            assert vertex.at("/metadata/m16.execution_mode").asText().equals("rust_native");
        }
        assert nativeGraph.equals(read("repeat", "source", "sink"));
        assert read("stdout", "source", "sink").get("job_name").asText().equals("原生 ");
        assert read("explicit", "source", "sink").get("job_name").asText().equals("原生 --out||--");
        JsonNode program = read("program", "source", "sink");
        assert program.at("/manifest/program-class").asText().equals("example.NativeExample");
        assert program.get("main_class").asText().equals("example.NativeExample");
        assert program.get("job_name").asText().equals("原生 single");

        JsonNode custom = read("custom", "source", "map", "filter", "sink");
        assert custom.at("/vertices/1/max_parallelism").asInt() == 64;
        assert custom.at("/vertices/1/metadata/m16.keyed").asText().equals("false");
        assert custom.at("/edges/1/partitioner").asText().equals("FORWARD");
        Add map = (Add) deserialize(custom.get("vertices").get(1));
        Above filter = (Above) deserialize(custom.get("vertices").get(2));
        assert map.map(2) == 10;
        assert !filter.filter(19) && filter.filter(20);

        JsonNode keyed = read("keyed", "source", "flat_map", "process", "sink");
        assert keyed.get("parallelism").asInt() == 3;
        assert keyed.at("/edges/1/partitioner").asText().equals("HASH");
        assert keyed.at("/vertices/2/metadata/m16.keyed").asText().equals("true");
        for (JsonNode vertex : keyed.get("vertices")) {
            deserialize(vertex);
        }
        JsonNode files = read("files", "source", "sink", "operator");
        assert files.at("/vertices/0/metadata/m16.paths").asText().equals("[\"/input/a\",\"/input/b\"]");
        assert files.at("/vertices/1/metadata/m16.path").asText().equals("/output");
        JsonNode window = read("window", "source", "window", "sink");
        assert window.at("/vertices/0/metadata/m16.from").asText().equals("4");
        assert window.at("/vertices/0/metadata/m16.to").asText().equals("15");
        assert window.at("/vertices/1/metadata/m16.window_trigger").asText().contains("CountTrigger(3)");
        JsonNode collection = read("collect", "source", "map", "process", "sink");
        assert collection.at("/vertices/0/metadata/m16.elements").asText().equals("[1,2]");
        deserialize(collection.get("vertices").get(1));
        deserialize(collection.get("vertices").get(2));
        assert collection.at("/vertices/2/metadata/m16.keyed").asText().equals("false");
        JsonNode sql = read("sql", "source", "sql", "sink");
        assert sql.at("/vertices/1/metadata/m16.description").asText().contains("n + 1");
        assert sql.at("/vertices/1/metadata/m16.execution_mode").asText().equals("rust_native");
        deserialize(read("sql-udf", "source", "udf", "sink").get("vertices").get(1));
        checkAdvanced();
        checkMaterializedJob();
    }

    private static void checkAdvanced() throws Exception {
        JsonNode graph = JSON.readTree(Path.of("advanced.json").toFile());
        Map<String, JsonNode> workers = new HashMap<>();
        for (JsonNode vertex : graph.get("vertices")) {
            if (vertex.at("/metadata/m16.execution_mode").asText().equals("jvm_worker")) {
                deserialize(vertex);
                workers.put(vertex.get("name").asText(), vertex);
            }
        }
        assert workers.keySet().equals(Set.of("timed", "plain", "rules", "keyed rules", "pojo", "packed"));
        for (String name : List.of("timed", "plain")) {
            JsonNode vertex = workers.get(name);
            JsonNode meta = vertex.get("metadata");
            boolean keyed = name.equals("timed");
            assert meta.get("m16.keyed").asBoolean() == keyed;
            assert meta.get("m16.operator_kind").asText().equals("process");
            Set<String> tags = new HashSet<>();
            int main = 0;
            for (JsonNode edge : graph.get("edges")) {
                if (edge.get("source_id").equals(vertex.get("id"))) {
                    if (edge.hasNonNull("output_tag")) tags.add(edge.get("output_tag").asText());
                    else main++;
                }
            }
            assert main == (keyed ? 1 : 0);
            assert tags.equals(keyed ? Set.of("fired", "提示") : Set.of("提示"));
            assert JSON.readTree(meta.get("m16.output_tags").asText())
                    .equals(JSON.valueToTree(tags.stream().sorted().toList()));
        }
        for (String name : List.of("rules", "keyed rules")) {
            JsonNode vertex = workers.get(name);
            JsonNode meta = vertex.get("metadata");
            boolean keyed = name.equals("keyed rules");
            assert meta.get("m16.keyed").asBoolean() == keyed;
            assert meta.get("m16.operator_kind").asText()
                    .equals(keyed ? "keyed_broadcast_process" : "broadcast_process");
            assert JSON.readTree(meta.get("m16.broadcast_descriptors").asText())
                    .equals(JSON.valueToTree(keyed ? List.of("prices") : List.of("prices", "labels")));
            assert meta.get("m16.broadcast_input_type_class").asText().equals("java.lang.Integer");
            Set<String> inputs = new HashSet<>();
            for (JsonNode edge : graph.get("edges")) {
                if (edge.get("target_id").equals(vertex.get("id"))) inputs.add(edge.get("partitioner").asText());
            }
            assert inputs.equals(Set.of("BROADCAST", keyed ? "HASH" : "FORWARD"));
        }
        for (String name : List.of("pojo", "packed")) {
            JsonNode meta = workers.get(name).get("metadata");
            for (String port : List.of("input", "output")) {
                String prefix = "m16." + port + "_";
                assert meta.get(prefix + "type_class").asText().equals(TypedExample.Reading.class.getName());
                assert meta.get(prefix + "encoding").asText().equals("flink");
                byte[] bytes = Base64.getDecoder().decode(meta.get(prefix + "serializer_b64").asText());
                try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
                    assert input.readObject().getClass() ==
                            (name.equals("pojo") ? PojoSerializer.class : TypedExample.Packed.class);
                }
            }
        }
        JsonNode sql = read("scalar", "source", "udf", "sink");
        assert sql.at("/vertices/0/metadata/m16.execution_mode").asText().equals("rust_native");
        assert sql.at("/vertices/2/metadata/m16.execution_mode").asText().equals("rust_native");
        JsonNode calc = sql.get("vertices").get(1);
        assert deserialize(calc) instanceof AdvancedExample.Format;
        assert calc.at("/metadata/m16.udf_method").asText().equals("eval");
        assert JSON.readTree(calc.at("/metadata/m16.udf_signatures").asText()).size() == 6;
    }

    private static JsonNode read(String name, String... kinds) throws Exception {
        JsonNode graph = JSON.readTree(Path.of(name + ".json").toFile());
        JsonNode vertices = graph.get("vertices");
        assert vertices.size() == kinds.length : graph;
        assert graph.get("edges").size() == kinds.length - 1 : graph;
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < kinds.length; i++) {
            JsonNode vertex = vertices.get(i);
            String id = vertex.get("id").asText();
            assert id.matches("[0-9a-f]{32}") && ids.add(id);
            assert !vertex.get("name").asText().isBlank();
            assert vertex.get("parallelism").asInt() > 0;
            assert vertex.get("max_parallelism").asInt() >= vertex.get("parallelism").asInt();
            JsonNode metadata = vertex.get("metadata");
            metadata.forEach(value -> { assert value.isTextual(); });
            assert metadata.get("m16.operator_kind").asText().equals(kinds[i]) : vertex;
            assert !metadata.get("m16.operator_class").asText().isEmpty();
            if (metadata.get("m16.execution_mode").asText().equals("jvm_worker")) {
                assert metadata.get("m16.jar_path").equals(graph.get("jar_path"));
                assert Path.of(metadata.get("m16.jar_path").asText()).toRealPath().toString()
                        .equals(graph.get("jar_path").asText());
                assert Set.of("true", "false").contains(metadata.get("m16.keyed").asText());
            } else {
                assert metadata.get("m16.execution_mode").asText().equals("rust_native");
                assert !metadata.has("m16.serialized_udf_b64");
            }
            if (i > 0) {
                JsonNode edge = graph.get("edges").get(i - 1);
                assert edge.get("source_id").equals(vertices.get(i - 1).get("id"));
                assert edge.get("target_id").asText().equals(id);
                assert !edge.get("partitioner").asText().isBlank();
            }
        }
        return graph;
    }

    private static Object deserialize(JsonNode vertex) throws Exception {
        JsonNode metadata = vertex.get("metadata");
        assert metadata.get("m16.execution_mode").asText().equals("jvm_worker");
        byte[] bytes = Base64.getDecoder().decode(metadata.get("m16.serialized_udf_b64").asText());
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            Object restored = in.readObject();
            assert restored.getClass().getName().equals(metadata.get("m16.operator_class").asText());
            return restored;
        }
    }

    private static void checkMaterializedJob() throws Exception {
        ClassLoader loader = ExtractorChecks.class.getClassLoader();
        String jar = Path.of("custom_udf_example.jar").toRealPath().toString();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.fromData(1, 2).map(new Add(8)).filter(new Above(19)).print();
        StreamGraph stream = env.getStreamGraph();
        GraphExtractor.Graph expected = GraphExtractor.extract(stream, jar, 1, loader);
        JobGraph job = stream.getJobGraph(loader);
        assert job.getNumberOfVertices() < expected.vertices().size();
        GraphExtractor.Graph actual = GraphExtractor.extract(job, jar, 1, loader);
        assert actual.vertices().size() == 4 : actual;
        assert actual.edges().equals(expected.edges()) : actual;
        for (int i = 0; i < actual.vertices().size(); i++) {
            GraphExtractor.Vertex vertex = actual.vertices().get(i);
            GraphExtractor.Vertex original = expected.vertices().get(i);
            assert vertex.id().equals(original.id());
            assert vertex.metadata().get("m16.operator_class").equals(original.metadata().get("m16.operator_class"));
        }
        assert actual.vertices().get(0).metadata().get("m16.elements").equals("[1,2]");
        assert ((Add) deserialize(JSON.valueToTree(actual.vertices().get(1)))).map(2) == 10;
    }
}
