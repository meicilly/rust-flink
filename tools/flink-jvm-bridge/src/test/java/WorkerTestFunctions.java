import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.util.Collector;

import java.io.ByteArrayOutputStream;
import java.io.Flushable;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Test-only user JAR. Its classes must not appear on the worker's application class path. */
@SuppressWarnings("deprecation")
public class WorkerTestFunctions {
    public static void main(String[] args) throws Exception {
        byte suffix = 42;
        MapFunction<byte[], byte[]> lambda = v -> new byte[]{v[0], suffix};
        for (Object function : List.of(new CapturedMap("前缀"), lambda)) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
                out.writeObject(function);
            }
            System.out.println(Base64.getEncoder().encodeToString(bytes.toByteArray()));
        }
    }

    public static class CapturedMap implements MapFunction<String, String>, Flushable {
        private final String prefix;
        private int count;
        private int flushes;

        CapturedMap(String prefix) { this.prefix = prefix; }
        @Override public String map(String value) {
            return prefix + value + (++count) + "/" + flushes;
        }
        @Override public void flush() { flushes++; }
    }

    public static class Split extends RichFlatMapFunction<byte[], byte[]> {
        @Override public void open(OpenContext ctx) {
            var info = getRuntimeContext().getTaskInfo();
            if (info.getIndexOfThisSubtask() != 1 || info.getNumberOfParallelSubtasks() != 3
                    || !info.getTaskName().equals("任务\"一\n")
                    || getRuntimeContext().getUserCodeClassLoader() != getClass().getClassLoader()
                    || Thread.currentThread().getContextClassLoader() != getClass().getClassLoader()) {
                throw new IllegalStateException("Missing task metadata or user class loader");
            }
        }
        @Override public void flatMap(byte[] value, Collector<byte[]> out) {
            out.collect(value);
            value[0] = 7;
            out.collect(value);
        }
        @Override public void close() throws Exception { mark("closed"); }
    }

    public static class Keep extends RichFilterFunction<Object> {
        @Override public boolean filter(Object input) { return "keep".equals(input); }
    }

    public static class Sum extends KeyedProcessFunction<byte[], String, String> {
        private transient ValueState<Long> total;
        @Override public void open(OpenContext ctx) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("总计", Long.class));
        }
        @Override public void processElement(String value, Context ctx, Collector<String> out)
                throws Exception {
            if (value.equals("clear")) {
                total.clear();
                return;
            }
            Long previous = total.value();
            long next = (previous == null ? 0 : previous) + Long.parseLong(value);
            total.update(next);
            out.collect(ctx.getCurrentKey()[0] + "/" + ctx.timestamp() + "/" + next);
        }
    }

    public static class TypedState extends ProcessFunction<String, String> {
        record Box(String value) implements Serializable {}
        @Override public void processElement(String v, Context ctx, Collector<String> out)
                throws Exception {
            if (ctx.timerService().currentProcessingTime() <= 0) {
                throw new IllegalStateException("No clock");
            }
            check("str", String.class, v);
            check("int", Integer.class, -7);
            check("raw", byte[].class, new byte[]{0, -1});
            check("obj", Box.class, new Box(v));
            var v2 = getRuntimeContext().getState(
                    new org.apache.flink.api.common.state.v2.ValueStateDescriptor<>("v2", String.class));
            v2.asyncUpdate(v).thenCompose(ignored -> v2.asyncValue()).thenAccept(out::collect);
            v2.asyncClear();
            out.collect(v + ctx.timestamp());
        }

        private <T> void check(String name, Class<T> type, T value) throws Exception {
            ValueState<T> state = getRuntimeContext().getState(new ValueStateDescriptor<>(name, type));
            state.update(value);
            if (!java.util.Objects.deepEquals(state.value(), value)) {
                throw new IllegalStateException("State type mismatch for " + name);
            }
        }
    }

    public static class Managed extends RichMapFunction<String, Long> implements CheckpointedFunction {
        private transient ListState<Long> counts;
        private long count;
        @Override public void initializeState(FunctionInitializationContext context) throws Exception {
            counts = context.getOperatorStateStore().getListState(
                    new ListStateDescriptor<>("counts", Long.class));
            if (context.isRestored()) {
                count = counts.get().iterator().next() + context.getRestoredCheckpointId().orElseThrow();
            }
        }
        @Override public void open(OpenContext context) {
            if (counts == null) {
                throw new IllegalStateException("initializeState must precede open");
            }
        }
        @Override public void snapshotState(FunctionSnapshotContext context) throws Exception {
            counts.update(List.of(count + context.getCheckpointTimestamp() + context.getCheckpointId()));
        }
        @Override public Long map(String value) { return ++count; }
    }

    public static class Failing {
        public String process(String value) throws Exception {
            if ("fail".equals(value)) {
                throw new Exception("bad \"input\"\n重试");
            }
            if ("fatal".equals(value)) {
                throw new AssertionError("stop");
            }
            return value;
        }
    }

    public static class Finite implements SourceFunction<String> {
        @Override public void run(SourceContext<String> ctx) {
            ctx.collect("one");
            ctx.collectWithTimestamp("two", 23);
        }
        @Override public void cancel() {}
    }

    public static class Sink implements SinkFunction<String> {
        @Override public void invoke(String value, Context ctx) throws Exception {
            mark(value + ctx.timestamp());
        }
        @Override public void finish() throws Exception { mark("finished"); }
    }

    public static class Supply implements Supplier<String> {
        @Override public String get() { return "supplied"; }
    }

    public static class Apply implements Function<byte[], Integer> {
        @Override public Integer apply(byte[] v) { return v.length; }
    }

    public static class Consume implements Consumer<String> {
        @Override public void accept(String v) {
            if (!v.equals("consume")) {
                throw new IllegalArgumentException(v);
            }
        }
    }

    private static void mark(String value) throws Exception {
        Files.writeString(Path.of(System.getProperty("test.marker")), value,
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
    }
}
