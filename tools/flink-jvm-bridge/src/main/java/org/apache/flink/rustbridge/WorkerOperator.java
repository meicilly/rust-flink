package org.apache.flink.rustbridge;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.rustbridge.WorkerProtocol.BatchResult;
import org.apache.flink.rustbridge.WorkerProtocol.Record;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.MissingNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.type.TypeFactory;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodType;
import java.lang.invoke.SerializedLambda;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Bind a UDF once, then run it synchronously on the socket thread. */
@SuppressWarnings("deprecation") // Flink 2.0 retains SourceFunction and SinkFunction under legacy.
final class WorkerOperator {
    @FunctionalInterface
    interface Handler {
        void process(Object value, Output out) throws Exception;
    }

    @FunctionalInterface
    interface TimerHandler {
        void fire(TimeDomain domain, Output out) throws Exception;
    }

    private final WorkerRuntimeContext runtime;
    private final ExecutionConfig config;
    private final Handler handler;
    private TimerHandler timerHandler;
    private final RecordCodec inputCodec;
    private final RecordCodec outputCodec;
    private final RecordCodec keyCodec;
    private final Map<String, RecordCodec> sideCodecs = new HashMap<>();
    final WorkerTimers timers;
    final BroadcastBindings broadcast;
    private final boolean pollEmpty;
    private final boolean boundedSource;
    boolean sourceFinished;

    @SuppressWarnings("unchecked")
    WorkerOperator(Object udf, JsonNode init, WorkerRuntimeContext runtime, ExecutionConfig config,
                   WorkerTimers timers) throws Exception {
        this.runtime = runtime;
        this.config = config;
        this.timers = timers;
        String kind = init.path("operator_kind").asText("udf");
        ClassLoader loader = runtime.getUserCodeClassLoader();
        Class<?> inputType;
        Class<?> keyType = Object.class;
        boolean keyedBroadcast = udf instanceof KeyedBroadcastProcessFunction<?, ?, ?, ?>;
        boolean hasBroadcast = keyedBroadcast || udf instanceof BroadcastProcessFunction<?, ?, ?>;
        if (keyedBroadcast) {
            keyType = parameterType(udf, KeyedBroadcastProcessFunction.class, 0);
        } else if (udf instanceof KeyedProcessFunction<?, ?, ?>) {
            keyType = parameterType(udf, KeyedProcessFunction.class, 0);
        }
        keyCodec = RecordCodec.port(init, "key", keyType, loader);
        broadcast = hasBroadcast ? new BroadcastBindings(udf, init, runtime, keyCodec, config) : null;
        boundedSource = udf instanceof SourceFunction<?>;
        pollEmpty = boundedSource || udf instanceof Supplier<?> || kind.equalsIgnoreCase("source");
        if (udf instanceof MapFunction<?, ?>) {
            inputType = parameterType(udf, MapFunction.class, 0);
            MapFunction<Object, Object> fn = (MapFunction<Object, Object>) udf;
            handler = (value, out) -> out.collect(fn.map(value));
        } else if (udf instanceof FlatMapFunction<?, ?>) {
            inputType = parameterType(udf, FlatMapFunction.class, 0);
            handler = ((FlatMapFunction<Object, Object>) udf)::flatMap;
        } else if (udf instanceof FilterFunction<?>) {
            inputType = parameterType(udf, FilterFunction.class, 0);
            FilterFunction<Object> fn = (FilterFunction<Object>) udf;
            handler = (value, out) -> {
                if (fn.filter(value)) {
                    // A filter forwards the original encoded record unchanged.
                    out.result.add(out.input.key(), out.input.value(), out.timestamp(), null);
                }
            };
        } else if (broadcast != null) {
            inputType = keyedBroadcast ? parameterType(udf, KeyedBroadcastProcessFunction.class, 1)
                    : parameterType(udf, BroadcastProcessFunction.class, 0);
            handler = broadcast.regular;
            timerHandler = broadcast.onTimer;
        } else if (udf instanceof KeyedProcessFunction<?, ?, ?>) {
            inputType = parameterType(udf, KeyedProcessFunction.class, 1);
            KeyedProcessFunction<Object, Object, Object> fn =
                    (KeyedProcessFunction<Object, Object, Object>) udf;
            handler = (value, out) -> fn.processElement(value, fn.new Context() {
                @Override public Object getCurrentKey() { return out.currentKey(); }
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public TimerService timerService() { return out; }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
            }, out);
            timerHandler = (domain, out) -> fn.onTimer(out.timestamp(), fn.new OnTimerContext() {
                @Override public TimeDomain timeDomain() { return domain; }
                @Override public Object getCurrentKey() { return out.currentKey(); }
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public TimerService timerService() { return out; }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
            }, out);
        } else if (udf instanceof ProcessFunction<?, ?>) {
            inputType = parameterType(udf, ProcessFunction.class, 0);
            ProcessFunction<Object, Object> fn = (ProcessFunction<Object, Object>) udf;
            handler = (value, out) -> fn.processElement(value, fn.new Context() {
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public TimerService timerService() { return out; }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
            }, out);
            timerHandler = (domain, out) -> fn.onTimer(out.timestamp(), fn.new OnTimerContext() {
                @Override public TimeDomain timeDomain() { return domain; }
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public TimerService timerService() { return out; }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
            }, out);
        } else if (udf instanceof ScalarFunction scalar) {
            inputType = byte[].class;
            ScalarInvoker invoker = new ScalarInvoker(scalar);
            handler = (value, out) -> {
                Object result = invoker.eval((byte[]) value);
                out.collect(result == null ? "null" : result);
            };
        } else if (udf instanceof SourceFunction<?>) {
            inputType = Void.class;
            handler = (value, out) -> ((SourceFunction<Object>) udf).run(out);
        } else if (udf instanceof SinkFunction<?>) {
            inputType = parameterType(udf, SinkFunction.class, 0);
            handler = ((SinkFunction<Object>) udf)::invoke;
        } else if (udf instanceof Supplier<?> fn) {
            inputType = Void.class;
            handler = (value, out) -> out.collect(fn.get());
        } else if (udf instanceof Consumer<?>) {
            inputType = parameterType(udf, Consumer.class, 0);
            handler = (value, out) -> ((Consumer<Object>) udf).accept(value);
        } else if (udf instanceof Function<?, ?>) {
            inputType = parameterType(udf, Function.class, 0);
            handler = (value, out) -> out.collect(((Function<Object, Object>) udf).apply(value));
        } else {
            Method method = findProcess(udf.getClass());
            int arity = method.getParameterCount();
            inputType = arity > 0 ? method.getParameterTypes()[0] : Void.class;
            handler = (value, out) -> {
                Object result = switch (arity) {
                    case 0 -> method.invoke(udf);
                    case 1 -> method.invoke(udf, value);
                    default -> method.invoke(udf, value, out);
                };
                if (method.getReturnType() != void.class && !kind.equalsIgnoreCase("sink")) {
                    out.collect(result);
                }
            };
        }
        // The SQL operator's physical serializers describe *rows*, not eval arguments.
        inputCodec = RecordCodec.port(udf instanceof ScalarFunction ? MissingNode.getInstance() : init,
                "input", inputType, loader);
        outputCodec = RecordCodec.port(init, "output", Object.class, loader);
    }

    boolean hasTimers() {
        return timerHandler != null;
    }

    // Resolve inherited generic signatures too, e.g. RichMapFunction<byte[], String>.
    // A serialized lambda instead carries its instantiated signature in writeReplace().
    static Class<?> parameterType(Object udf, Class<?> api, int index) throws Exception {
        Class<?> type = udf.getClass();
        if (type.isSynthetic()) {
            try {
                Method replacement = type.getDeclaredMethod("writeReplace");
                if (replacement.trySetAccessible() && replacement.invoke(udf) instanceof SerializedLambda lambda) {
                    return MethodType.fromMethodDescriptorString(
                            lambda.getInstantiatedMethodType(), type.getClassLoader())
                            .parameterType(index);
                }
            } catch (NoSuchMethodException ignored) {
                // Other generated function classes may still have generic signatures.
            }
        }
        return TypeFactory.defaultInstance().constructType(type).findSuperType(api)
                .containedTypeOrUnknown(index).getRawClass();
    }

    private static Method findProcess(Class<?> type) {
        for (Class<?> input : List.of(String.class, byte[].class, Object.class)) {
            for (Class<?>[] params : List.of(new Class<?>[]{input}, new Class<?>[]{input, Collector.class})) {
                try {
                    return type.getMethod("process", params);
                } catch (NoSuchMethodException ignored) {
                    // Try the next supported signature.
                }
            }
        }
        try {
            return type.getMethod("process");
        } catch (NoSuchMethodException e) {
            throw new IllegalArgumentException("Unsupported operator " + type.getName(), e);
        }
    }

    BatchResult process(List<Record> records, boolean rules) throws Exception {
        if (rules && broadcast == null) {
            throw new IllegalArgumentException("Operator has no broadcast input");
        }
        Handler process = rules ? broadcast.rules : handler;
        RecordCodec codec = rules ? broadcast.codec : inputCodec;
        BatchResult result = new BatchResult();
        if (records.isEmpty() && pollEmpty) {
            records = List.of(new Record(null, WorkerProtocol.EMPTY, 0));
        }
        try {
            for (Record record : records) {
                if (sourceFinished) {
                    break;
                }
                runtime.setCurrentKey(rules ? null : record.key());
                process.process(codec.decode(record.value()), new Output(record, result));
                // A finite legacy source produces its entire stream in one call to run().
                sourceFinished = boundedSource;
            }
        } finally {
            runtime.setCurrentKey(null);
        }
        return result;
    }

    BatchResult advance(long watermark, long now) throws Exception {
        BatchResult result = new BatchResult();
        try {
            timers.advance(watermark, now, (key, timestamp, domain) -> {
                runtime.setCurrentKey(key);
                timerHandler.fire(domain, new Output(new Record(key, WorkerProtocol.EMPTY, timestamp), result));
            });
        } finally {
            runtime.setCurrentKey(null);
        }
        return result;
    }

    final class Output implements Collector<Object>, SourceFunction.SourceContext<Object>,
            SinkFunction.Context, TimerService {
        private final Record input;
        private final BatchResult result;

        Output(Record input, BatchResult result) {
            this.input = input;
            this.result = result;
        }

        @Override public void collect(Object value) {
            collectWithTimestamp(value, input.timestamp());
        }

        @Override public void collectWithTimestamp(Object value, long timestamp) {
            emit(value, timestamp, outputCodec, null);
        }

        <X> void side(OutputTag<X> tag, X value) {
            RecordCodec codec = sideCodecs.computeIfAbsent(tag.getId(), ignored ->
                    RecordCodec.side(tag.getTypeInfo(), config, runtime.getUserCodeClassLoader()));
            emit(value, timestamp(), codec, tag.getId());
        }

        private void emit(Object value, long timestamp, RecordCodec codec, String tag) {
            if (value != null) {
                try {
                    result.add(input.key(), codec.encode(value), timestamp, tag);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }

        Object currentKey() {
            try {
                return input.key() == null ? null : keyCodec.decode(input.key().clone());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override public void close() {}
        @Override public Object getCheckpointLock() { return this; }
        @Override public void emitWatermark(Watermark watermark) {}
        @Override public void markAsTemporarilyIdle() {}
        @Override public Long timestamp() { return input.timestamp(); }
        @Override public long currentProcessingTime() { return timers.processingTime(); }
        @Override public long currentWatermark() { return timers.watermark(); }
        @Override public void registerProcessingTimeTimer(long time) {
            timers.register(TimeDomain.PROCESSING_TIME, input.key(), time);
        }
        @Override public void registerEventTimeTimer(long time) {
            timers.register(TimeDomain.EVENT_TIME, input.key(), time);
        }
        @Override public void deleteProcessingTimeTimer(long time) {
            timers.delete(TimeDomain.PROCESSING_TIME, input.key(), time);
        }
        @Override public void deleteEventTimeTimer(long time) {
            timers.delete(TimeDomain.EVENT_TIME, input.key(), time);
        }
    }
}
