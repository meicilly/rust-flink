package example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.util.Collector;

import java.util.List;

@SuppressWarnings("deprecation")
public final class ExtraExamples {
    public static final class NeverRun implements SourceFunction<Integer> {
        public void run(SourceContext<Integer> context) { throw new AssertionError("source ran"); }
        public void cancel() {}
    }

    public static final class Expand implements FlatMapFunction<Integer, Integer> {
        public void flatMap(Integer n, Collector<Integer> out) { out.collect(n); }
    }

    public static final class Keyed extends KeyedProcessFunction<Integer, Integer, Integer> {
        public void processElement(Integer n, Context ctx, Collector<Integer> out) { out.collect(n); }
    }

    public static final class Output implements SinkFunction<Integer> {}

    public static final class Rich extends RichMapFunction<Integer, Integer> {
        public Integer map(Integer n) { throw new AssertionError("map ran"); }
    }

    public static final class Process extends ProcessFunction<Integer, Integer> {
        public void processElement(Integer n, Context ctx, Collector<Integer> out) { out.collect(n); }
    }

    public static final class PlusOne extends ScalarFunction {
        public Integer eval(Integer n) { return n == null ? null : n + 1; }
    }

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "empty" -> { return; }
            case "fail" -> throw new IllegalStateException("user exception before submission");
            case "late" -> {
                NativeExample.main(args);
                throw new IllegalStateException("user exception after submission");
            }
            case "keyed" -> {
                StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
                env.setParallelism(3);
                env.addSource(new NeverRun()).flatMap(new Expand()).keyBy(n -> n)
                        .process(new Keyed()).addSink(new Output());
                env.executeAsync("keyed job");
            }
            case "files" -> {
                StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
                FileSource<String> source = FileSource.forRecordStreamFormat(
                        new TextLineInputFormat(), new Path("/input/a"), new Path("/input/b")).build();
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "files")
                        .sinkTo(FileSink.forRowFormat(new Path("/output"), new SimpleStringEncoder<String>()).build());
                env.execute("files");
            }
            case "window" -> {
                StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
                env.fromSequence(4, 15).keyBy(n -> n % 2).countWindow(3).sum(0).print();
                env.execute("window");
            }
            case "collect" -> {
                StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
                try (var rows = env.fromCollection(List.of(1, 2)).map(new Rich())
                        .process(new Process()).executeAndCollect()) {
                    if (rows.hasNext()) {
                        throw new AssertionError("unexpected output during graph extraction");
                    }
                }
            }
            case "sql", "sql-udf" -> {
                TableEnvironment table = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
                table.executeSql("CREATE TABLE messages (n INT) WITH ('connector' = 'datagen', 'number-of-rows' = '3')");
                table.executeSql("CREATE TABLE printer (n INT) WITH ('connector' = 'print')");
                boolean udf = args[0].equals("sql-udf");
                if (udf) {
                    table.createTemporarySystemFunction("plusOne", new PlusOne());
                }
                String expression = udf ? "plusOne(n)" : "n + 1";
                table.executeSql("INSERT INTO printer SELECT " + expression + " FROM messages").await();
            }
            default -> throw new IllegalArgumentException(args[0]);
        }
    }
}
