package example;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.List;
import java.util.Map;

/** Submitted through the real DataStream and Table planners, then loaded in isolated workers. */
public final class AdvancedExample {
    private static final OutputTag<String> NOTE = new OutputTag<String>("提示") {};
    private static final OutputTag<Long> FIRED = new OutputTag<Long>("fired") {};
    private static final MapStateDescriptor<String, Integer> PRICES =
            new MapStateDescriptor<>("prices", String.class, Integer.class);
    private static final MapStateDescriptor<String, String> LABELS =
            new MapStateDescriptor<>("labels", String.class, String.class);

    public static final class Timed extends KeyedProcessFunction<String, String, String>
            implements CheckpointedFunction {
        private transient ValueState<Integer> value;
        private transient ListState<Integer> counts;
        private int count;

        @Override public void initializeState(FunctionInitializationContext ctx) throws Exception {
            counts = ctx.getOperatorStateStore().getListState(new ListStateDescriptor<>("counts", Integer.class));
            if (ctx.isRestored()) {
                count = counts.get().iterator().next();
            }
        }
        @Override public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
            counts.update(List.of(count));
        }
        @Override public void open(OpenContext ctx) {
            value = getRuntimeContext().getState(new ValueStateDescriptor<>("v", Integer.class));
        }
        @Override public void processElement(String input, Context ctx, Collector<String> out) throws Exception {
            count++;
            value.update(Integer.valueOf(input));
            var timers = ctx.timerService();
            long event = ctx.timestamp() + 10;
            long processing = timers.currentProcessingTime() + 5;
            timers.registerEventTimeTimer(event);
            timers.registerEventTimeTimer(event);
            timers.registerProcessingTimeTimer(processing);
            timers.registerEventTimeTimer(event - 1);
            timers.deleteEventTimeTimer(event - 1);
            timers.registerProcessingTimeTimer(processing - 1);
            timers.deleteProcessingTimeTimer(processing - 1);
            out.collect(ctx.getCurrentKey() + "/" + timers.currentWatermark() + "/" + timers.currentProcessingTime());
            ctx.output(NOTE, input);
        }
        @Override public void onTimer(long time, OnTimerContext ctx, Collector<String> out) throws Exception {
            if (ctx.timestamp() != time) throw new AssertionError("wrong timer timestamp");
            int old = value.value();
            value.update(old + 1);
            ctx.output(FIRED, time);
            out.collect(ctx.getCurrentKey() + "/" + ctx.timeDomain() + "/" + old + "/" + count
                    + "/" + ctx.timerService().currentWatermark() + "/" + ctx.timerService().currentProcessingTime());
        }
    }

    public static final class Unkeyed extends ProcessFunction<String, String> {
        @Override public void processElement(String v, Context ctx, Collector<String> out) {
            ctx.timerService().registerEventTimeTimer(3);
            ctx.timerService().registerProcessingTimeTimer(3);
            ctx.timerService().registerEventTimeTimer(5);
            ctx.output(NOTE, v);
        }
        @Override public void onTimer(long t, OnTimerContext ctx, Collector<String> out) {
            if (ctx.timeDomain() == TimeDomain.EVENT_TIME && t == 3) {
                ctx.timerService().deleteEventTimeTimer(5);
                ctx.timerService().registerEventTimeTimer(4);
            }
            ctx.output(NOTE, ctx.timeDomain().name());
        }
    }

    public static final class Rules extends BroadcastProcessFunction<String, Integer, String> {
        @Override public void processBroadcastElement(Integer price, Context ctx, Collector<String> out)
                throws Exception {
            BroadcastState<String, Integer> prices = ctx.getBroadcastState(PRICES);
            if (price < 0) {
                prices.remove("a");
                ctx.getBroadcastState(LABELS).clear();
            } else {
                prices.putAll(Map.of("a", price, "b", price + 1));
                ctx.getBroadcastState(LABELS).put("unit", "kg");
            }
            out.collect("updated/" + ctx.timestamp());
        }
        @Override public void processElement(String k, ReadOnlyContext ctx, Collector<String> out)
                throws Exception {
            var prices = ctx.getBroadcastState(PRICES);
            if (prices instanceof BroadcastState) throw new AssertionError("write handle leaked");
            try {
                prices.clear();
                throw new AssertionError("read-only state was cleared");
            } catch (UnsupportedOperationException expected) {}
            for (var entry : prices.immutableEntries()) {
                try {
                    entry.setValue(-1);
                    throw new AssertionError("mutable entry leaked");
                } catch (UnsupportedOperationException expected) {}
            }
            out.collect((prices.contains(k) ? prices.get(k) : "-") + "/" + ctx.getBroadcastState(LABELS).get("unit"));
        }
    }

    public static final class KeyedRules extends KeyedBroadcastProcessFunction<String, String, Integer, String> {
        private static final ValueStateDescriptor<Integer> TOTAL = new ValueStateDescriptor<>("total", Integer.class);
        @Override public void processBroadcastElement(Integer price, Context ctx, Collector<String> out)
                throws Exception {
            ctx.getBroadcastState(PRICES).put("a", price);
            ctx.applyToKeyedState(TOTAL, (key, total) -> total.update(total.value() + price));
        }
        @Override public void processElement(String v, ReadOnlyContext ctx, Collector<String> out) throws Exception {
            getRuntimeContext().getState(TOTAL).update(Integer.valueOf(v));
            ctx.timerService().registerEventTimeTimer(ctx.timestamp() + 1);
            out.collect(ctx.getCurrentKey() + "/" + ctx.getBroadcastState(PRICES).get("a"));
        }
        @Override public void onTimer(long t, OnTimerContext ctx, Collector<String> out) throws Exception {
            out.collect(ctx.getCurrentKey() + "/" + ctx.getBroadcastState(PRICES).get("a") + "/"
                    + getRuntimeContext().getState(TOTAL).value());
        }
    }

    public static final class Format extends ScalarFunction {
        private transient boolean opened;
        @Override public void open(FunctionContext context) {
            opened = context.getUserCodeClassLoader() == getClass().getClassLoader();
        }
        public String eval(Integer n) { return "int/" + n; }
        public String eval(Long n) { return "long/" + n; }
        public String eval(String s) { return "str/" + s; }
        public String eval(Double n) { return "double/" + n; }
        public String eval(Boolean b) { return "bool/" + b; }
        public String eval(String text, Integer n, Long l, Double d, Boolean enabled) {
            if (!opened) throw new IllegalStateException("ScalarFunction.open was not called");
            return text + "/" + (n + l) + "/" + d + "/" + enabled;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("sql")) {
            TableEnvironment table = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
            table.executeSql("CREATE TABLE messages (n INT) WITH ('connector'='datagen','number-of-rows'='3')");
            table.executeSql("CREATE TABLE printer (v STRING) WITH ('connector'='print')");
            table.createTemporarySystemFunction("my_udf", Format.class);
            table.executeSql("INSERT INTO printer SELECT my_udf('one', n, CAST(n AS BIGINT), "
                    + "CAST(1.5 AS DOUBLE), TRUE) FROM messages").await();
            return;
        }
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var data = env.fromData("a", "b");
        var timed = data.keyBy(v -> v).process(new Timed()).name("timed");
        timed.print();
        timed.getSideOutput(NOTE).print();
        timed.getSideOutput(FIRED).print();
        var plain = data.process(new Unkeyed()).name("plain");
        plain.getSideOutput(NOTE).print();
        var updates = env.fromData(1, 2);
        data.connect(updates.broadcast(PRICES, LABELS)).process(new Rules()).name("rules").print();
        data.keyBy(v -> v).connect(updates.broadcast(PRICES)).process(new KeyedRules()).name("keyed rules").print();
        TypedExample.addTo(env);
        env.execute("advanced streams");
    }
}
