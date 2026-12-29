package org.apache.flink.rustbridge;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.accumulators.SerializedListAccumulator;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.api.dag.Pipeline;
import org.apache.flink.client.deployment.application.WebSubmissionJobClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.PipelineExecutor;
import org.apache.flink.core.execution.PipelineExecutorFactory;
import org.apache.flink.core.execution.PipelineExecutorServiceLoader;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationRequestGateway;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.streaming.api.graph.ExecutionPlan;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.operators.collect.CollectSinkFunction;
import org.apache.flink.streaming.api.operators.collect.CollectSinkOperatorFactory;
import org.apache.flink.util.OptionalFailure;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

/** The only executor visible to the context environment. Never delegates to a cluster executor. */
final class PipelineCapture implements PipelineExecutorServiceLoader, PipelineExecutorFactory {
    static final String TARGET = "rust-flink-extract";
    private final String jarPath;
    private GraphExtractor.Graph graph;

    PipelineCapture(String jarPath) {
        this.jarPath = jarPath;
    }

    @Override
    public Stream<String> getExecutorNames() {
        return Stream.of(TARGET);
    }

    @Override
    public PipelineExecutorFactory getExecutorFactory(Configuration config) {
        if (!isCompatibleWith(config)) {
            throw new IllegalArgumentException("Cannot extract execution.target=" + config.get(DeploymentOptions.TARGET));
        }
        return this;
    }

    @Override
    public String getName() {
        return TARGET;
    }

    @Override
    public boolean isCompatibleWith(Configuration config) {
        return TARGET.equals(config.get(DeploymentOptions.TARGET));
    }

    @Override
    public PipelineExecutor getExecutor(Configuration config) {
        return this::execute;
    }

    private synchronized CompletableFuture<JobClient> execute(
            Pipeline pipeline, Configuration config, ClassLoader loader) throws Exception {
        if (graph != null) {
            throw new IllegalStateException("Expected a single job, but main() submitted multiple pipelines");
        }
        if (!(pipeline instanceof ExecutionPlan plan)) {
            throw new IllegalArgumentException("Unsupported Flink pipeline: " + pipeline.getClass().getName());
        }
        // Snapshot the functions at execute(), before main() can mutate them or close resources.
        graph = GraphExtractor.extract(plan, jarPath, config.get(CoreOptions.DEFAULT_PARALLELISM), loader);
        return CompletableFuture.completedFuture(new CapturedJobClient(plan));
    }

    synchronized GraphExtractor.Graph result() {
        if (graph == null) {
            throw new IllegalStateException(
                    "main() returned without submitting a pipeline. Did it call execute() or executeAsync()?");
        }
        return graph;
    }

    // Let execute(), executeAsync() and TableResult.await() finish locally so that exceptions
    // in the remainder of main() still reach the caller.
    private static final class CapturedJobClient extends WebSubmissionJobClient
            implements CoordinationRequestGateway {
        private final JobExecutionResult result;

        CapturedJobClient(ExecutionPlan plan) throws Exception {
            super(plan.getJobID());
            // SQL SELECT and executeAndCollect() require a gateway and a final accumulator
            // even for zero rows. Supply an empty result without starting a collect server.
            Map<String, OptionalFailure<Object>> accumulators = new HashMap<>();
            if (plan instanceof StreamGraph stream) {
                for (StreamNode node : stream.getStreamNodes()) {
                    if (node.getOperatorFactory() instanceof CollectSinkOperatorFactory<?> sink) {
                        String name = (String) NativeParameters.field(sink.getUserFunction(), "accumulatorName");
                        SerializedListAccumulator<byte[]> rows = new SerializedListAccumulator<>();
                        rows.add(CollectSinkFunction.serializeAccumulatorResult(0, TARGET, 0, List.of()),
                                BytePrimitiveArraySerializer.INSTANCE);
                        accumulators.put(name, OptionalFailure.of(rows.getLocalValue()));
                    }
                }
            }
            result = new JobExecutionResult(getJobID(), 0L, accumulators);
        }

        @Override
        public CompletableFuture<CoordinationResponse> sendCoordinationRequest(
                String operatorUid, CoordinationRequest request) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException(
                    "No live coordinator during graph extraction"));
        }

        @Override
        public CompletableFuture<JobStatus> getJobStatus() {
            return CompletableFuture.completedFuture(JobStatus.FINISHED);
        }

        @Override
        public CompletableFuture<JobExecutionResult> getJobExecutionResult() {
            return CompletableFuture.completedFuture(result);
        }

        @Override
        public CompletableFuture<Map<String, Object>> getAccumulators() {
            return CompletableFuture.completedFuture(result.getAllAccumulatorResults());
        }
    }
}
