package org.apache.flink.rustbridge;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobInfoImpl;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.functions.util.RuntimeUDFContext;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.state.v2.StateFuture;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.api.java.typeutils.runtime.PojoSerializer;
import org.apache.flink.core.state.StateFutureUtils;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.state.KeyedStateFunction;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.flink.rustbridge.WorkerProtocol.*;

/** Flink task metadata and serializers with keyed values owned by the TaskManager. */
final class WorkerRuntimeContext extends RuntimeUDFContext implements KeyedStateStore {
    private final WorkerProtocol protocol;
    private final ExecutionConfig config;
    private byte[] currentKey = EMPTY;
    private boolean hasState;
    private final KeyIndex keyIndex;

    WorkerRuntimeContext(TaskInfo task, ClassLoader loader, ExecutionConfig config,
                         WorkerProtocol protocol, KeyIndex keyIndex) {
        super(new JobInfoImpl(new JobID(), task.getTaskName()), task, loader, config,
                Map.of(), new HashMap<>(), UnregisteredMetricsGroup.createOperatorMetricGroup());
        this.protocol = protocol;
        this.config = config;
        this.keyIndex = keyIndex;
    }

    // Only keyed broadcast operators need to enumerate keys for applyToKeyedState.
    // The M16 state protocol supports point lookups only. Never duplicate state values here.
    static final class KeyIndex implements Serializable {
        private static final long serialVersionUID = 1L;
        private record Key(byte[] bytes) implements Comparable<Key>, Serializable {
            @Override public int compareTo(Key other) {
                return Arrays.compareUnsigned(bytes, other.bytes);
            }
        }
        private final Map<String, TreeSet<Key>> keys = new HashMap<>();

        void track(String name, byte[] key, boolean present) {
            var set = keys.computeIfAbsent(name, ignored -> new TreeSet<>());
            if (present) {
                set.add(new Key(key));
            } else {
                set.remove(new Key(key));
            }
        }
    }

    @SuppressWarnings("unchecked")
    <V, S extends State> void applyToKeyedState(StateDescriptor<S, V> descriptor,
            KeyedStateFunction<Object, S> function, RecordCodec codec) throws Exception {
        if (!(descriptor instanceof ValueStateDescriptor<?> value)) {
            throw new UnsupportedOperationException("Only ValueState is supported by the keyed state protocol");
        }
        S state = (S) getState(value);
        byte[] previous = currentKey;
        try {
            // The callback can clear its own entry.
            for (var key : List.copyOf(keyIndex.keys.getOrDefault(descriptor.getName(), new TreeSet<>()))) {
                setCurrentKey(key.bytes());
                function.process(codec.decode(currentKey.clone()), state);
            }
        } finally {
            setCurrentKey(previous);
        }
    }

    void setCurrentKey(byte[] key) {
        currentKey = key == null ? EMPTY : key;
    }

    boolean hasState() {
        return hasState;
    }

    @Override
    public <T> ValueState<T> getState(ValueStateDescriptor<T> descriptor) {
        descriptor.initializeSerializerUnlessSet(config);
        hasState = true;
        return new RemoteValueState<>(descriptor.getName(), descriptor.getSerializer());
    }

    @Override
    public <T> org.apache.flink.api.common.state.v2.ValueState<T> getValueState(
            org.apache.flink.api.common.state.v2.ValueStateDescriptor<T> descriptor) {
        return getState(descriptor);
    }

    @Override
    public <T> org.apache.flink.api.common.state.v2.ValueState<T> getState(
            org.apache.flink.api.common.state.v2.ValueStateDescriptor<T> descriptor) {
        descriptor.initializeSerializerUnlessSet(config);
        hasState = true;
        return new RemoteValueStateV2<>(descriptor.getStateId(), descriptor.getSerializer());
    }

    private class RemoteValueState<T> implements ValueState<T>, Serializable {
        private static final long serialVersionUID = 1L;
        private final String stateName;
        private final byte[] name;
        private final TypeSerializer<T> type;

        RemoteValueState(String name, TypeSerializer<T> type) {
            this.stateName = name;
            this.name = name.getBytes(UTF_8);
            this.type = type;
        }

        private void track(boolean present) {
            if (keyIndex != null) {
                keyIndex.track(stateName, currentKey, present);
            }
        }

        // A local UDF snapshot must never capture the transport. open() reacquires handles.
        protected final Object writeReplace() {
            return null;
        }

        @Override
        @SuppressWarnings("unchecked")
        public T value() throws IOException {
            byte[] bytes = protocol.stateRequest(STATE_GET, name, currentKey, null);
            track(bytes != null);
            if (bytes == null) {
                return null;
            }
            Object value;
            if (type instanceof StringSerializer) {
                value = new String(bytes, UTF_8);
            } else if (type instanceof BytePrimitiveArraySerializer) {
                value = bytes;
            } else if (type instanceof LongSerializer || type instanceof IntSerializer) {
                ByteBuffer data = ByteBuffer.wrap(bytes);
                if (type instanceof LongSerializer) {
                    value = data.getLong();
                } else {
                    value = data.getInt();
                }
                requireEnd(data);
            } else if (bytes.length >= 4 && ByteBuffer.wrap(bytes).getInt() == 0xaced0005) {
                // Existing M16 saves used ObjectOutputStream for all other types.
                value = JvmOperatorWorkerMain.deserialize(bytes, getUserCodeClassLoader());
            } else {
                value = RecordCodec.readFlink(type, bytes);
            }
            return (T) value;
        }

        @Override
        public void update(T value) throws IOException {
            if (value == null) {
                protocol.stateRequest(STATE_CLEAR, name, currentKey, null);
                track(false);
                return;
            }
            byte[] bytes;
            if (type instanceof StringSerializer) {
                bytes = ((String) value).getBytes(UTF_8);
            } else if (type instanceof BytePrimitiveArraySerializer) {
                bytes = (byte[]) value;
            } else if (type instanceof LongSerializer) {
                bytes = ByteBuffer.allocate(Long.BYTES).putLong((Long) value).array();
            } else if (type instanceof IntSerializer) {
                bytes = ByteBuffer.allocate(Integer.BYTES).putInt((Integer) value).array();
            } else if (type instanceof PojoSerializer<?> || !(value instanceof Serializable)
                    || type.getClass().getClassLoader() == getUserCodeClassLoader()
                    || !type.getClass().getName().startsWith("org.apache.flink.")) {
                bytes = RecordCodec.writeFlink(type, value);
            } else {
                bytes = JvmOperatorWorkerMain.serialize(value);
            }
            protocol.stateRequest(STATE_PUT, name, currentKey, bytes);
            track(true);
        }

        @Override
        public void clear() {
            try {
                protocol.stateRequest(STATE_CLEAR, name, currentKey, null);
                track(false);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    // v2 omits checked exceptions. Complete futures only after the synchronous UDS reply.
    private final class RemoteValueStateV2<T> extends RemoteValueState<T>
            implements org.apache.flink.api.common.state.v2.ValueState<T> {
        private static final long serialVersionUID = 1L;

        RemoteValueStateV2(String name, TypeSerializer<T> type) {
            super(name, type);
        }

        @Override public T value() {
            try {
                return super.value();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override public void update(T value) {
            try {
                super.update(value);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override public StateFuture<T> asyncValue() {
            return StateFutureUtils.completedFuture(value());
        }

        @Override public StateFuture<Void> asyncUpdate(T value) {
            update(value);
            return StateFutureUtils.completedVoidFuture();
        }

        @Override public StateFuture<Void> asyncClear() {
            clear();
            return StateFutureUtils.completedVoidFuture();
        }
    }
}
