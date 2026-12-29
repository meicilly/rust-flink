package org.apache.flink.rustbridge;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.KeyedStateFunction;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.OutputTag;

import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.flink.rustbridge.WorkerOperator.parameterType;

/** Adapt the two Flink inputs to a single operator state backend, including after restore. */
final class BroadcastBindings {
    final WorkerOperator.Handler regular;
    final WorkerOperator.Handler rules;
    final WorkerOperator.TimerHandler onTimer;
    final RecordCodec codec;
    private final ExecutionConfig config;
    OperatorStateBackend backend;

    @SuppressWarnings("unchecked")
    BroadcastBindings(Object udf, JsonNode init, WorkerRuntimeContext runtime, RecordCodec keyCodec,
                      ExecutionConfig config)
            throws Exception {
        this.config = config;
        Class<?> ruleType;
        if (udf instanceof KeyedBroadcastProcessFunction<?, ?, ?, ?>) {
            ruleType = parameterType(udf, KeyedBroadcastProcessFunction.class, 2);
            var fn = (KeyedBroadcastProcessFunction<Object, Object, Object, Object>) udf;
            regular = (value, out) -> fn.processElement(value, fn.new ReadOnlyContext() {
                @Override public Object getCurrentKey() { return out.currentKey(); }
                @Override public TimerService timerService() { return out; }
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public long currentProcessingTime() { return out.currentProcessingTime(); }
                @Override public long currentWatermark() { return out.currentWatermark(); }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
                @Override public <K, V> ReadOnlyBroadcastState<K, V> getBroadcastState(MapStateDescriptor<K, V> d) {
                    return readOnly(d);
                }
            }, out);
            onTimer = (domain, out) -> fn.onTimer(out.timestamp(), fn.new OnTimerContext() {
                @Override public TimeDomain timeDomain() { return domain; }
                @Override public Object getCurrentKey() { return out.currentKey(); }
                @Override public TimerService timerService() { return out; }
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public long currentProcessingTime() { return out.currentProcessingTime(); }
                @Override public long currentWatermark() { return out.currentWatermark(); }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
                @Override public <K, V> ReadOnlyBroadcastState<K, V> getBroadcastState(MapStateDescriptor<K, V> d) {
                    return readOnly(d);
                }
            }, out);
            rules = (value, out) -> fn.processBroadcastElement(value, fn.new Context() {
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public long currentProcessingTime() { return out.currentProcessingTime(); }
                @Override public long currentWatermark() { return out.currentWatermark(); }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
                @Override public <K, V> BroadcastState<K, V> getBroadcastState(MapStateDescriptor<K, V> d) {
                    return writable(d);
                }
                @Override public <V, S extends State> void applyToKeyedState(StateDescriptor<S, V> d,
                        KeyedStateFunction<Object, S> function) throws Exception {
                    runtime.applyToKeyedState(d, function, keyCodec);
                }
            }, out);
        } else {
            ruleType = parameterType(udf, BroadcastProcessFunction.class, 1);
            var fn = (BroadcastProcessFunction<Object, Object, Object>) udf;
            regular = (value, out) -> fn.processElement(value, fn.new ReadOnlyContext() {
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public long currentProcessingTime() { return out.currentProcessingTime(); }
                @Override public long currentWatermark() { return out.currentWatermark(); }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
                @Override public <K, V> ReadOnlyBroadcastState<K, V> getBroadcastState(MapStateDescriptor<K, V> d) {
                    return readOnly(d);
                }
            }, out);
            rules = (value, out) -> fn.processBroadcastElement(value, fn.new Context() {
                @Override public Long timestamp() { return out.timestamp(); }
                @Override public long currentProcessingTime() { return out.currentProcessingTime(); }
                @Override public long currentWatermark() { return out.currentWatermark(); }
                @Override public <X> void output(OutputTag<X> tag, X item) { out.side(tag, item); }
                @Override public <K, V> BroadcastState<K, V> getBroadcastState(MapStateDescriptor<K, V> d) {
                    return writable(d);
                }
            }, out);
            onTimer = null;
        }
        codec = RecordCodec.port(init, "broadcast_input", ruleType, runtime.getUserCodeClassLoader());
    }

    private <K, V> BroadcastState<K, V> writable(MapStateDescriptor<K, V> descriptor) {
        try {
            descriptor.initializeSerializerUnlessSet(config);
            return backend.getBroadcastState(descriptor);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot open broadcast state " + descriptor.getName(), e);
        }
    }

    private <K, V> ReadOnlyBroadcastState<K, V> readOnly(MapStateDescriptor<K, V> descriptor) {
        BroadcastState<K, V> state = writable(descriptor);
        TypeSerializer<K> keys = descriptor.getKeySerializer();
        TypeSerializer<V> values = descriptor.getValueSerializer();
        // ReadOnlyBroadcastState inherits State.clear(). Also protect against casts,
        // Map.Entry.setValue and in-place mutations of user POJOs.
        return new ReadOnlyBroadcastState<>() {
            @Override public V get(K key) throws Exception {
                V value = state.get(key);
                return value == null ? null : values.copy(value);
            }
            @Override public boolean contains(K key) throws Exception { return state.contains(key); }
            @Override public Iterable<Map.Entry<K, V>> immutableEntries() throws Exception {
                List<Map.Entry<K, V>> copy = new ArrayList<>();
                for (var entry : state.immutableEntries()) {
                    copy.add(new SimpleImmutableEntry<>(keys.copy(entry.getKey()), values.copy(entry.getValue())));
                }
                return List.copyOf(copy);
            }
            @Override public void clear() {
                throw new UnsupportedOperationException("Read-only broadcast state");
            }
        };
    }
}
