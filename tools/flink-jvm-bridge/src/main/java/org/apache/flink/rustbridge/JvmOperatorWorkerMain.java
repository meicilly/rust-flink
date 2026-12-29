package org.apache.flink.rustbridge;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.TaskInfoImpl;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.api.common.functions.RichFunction;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.state.DefaultOperatorStateBackendBuilder;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.StateInitializationContextImpl;
import org.apache.flink.runtime.state.StateSnapshotContextSynchronousImpl;
import org.apache.flink.runtime.state.memory.MemCheckpointStreamFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Flushable;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.net.StandardProtocolFamily;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.apache.flink.rustbridge.WorkerProtocol.*;

/** One trusted user operator per process, connected to a Rust TaskManager over a Unix socket. */
@SuppressWarnings("deprecation")
public final class JvmOperatorWorkerMain implements AutoCloseable {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private final WorkerProtocol protocol;
    private final ClassLoader originalLoader = Thread.currentThread().getContextClassLoader();
    private URLClassLoader loader;
    private JsonNode init;
    private RunningOperator active;

    private JvmOperatorWorkerMain(SocketChannel socket) {
        protocol = new WorkerProtocol(socket);
    }

    public static void main(String[] args) {
        try {
            if (args.length != 2 || !"--socket".equals(args[0]) || args[1].isEmpty()) {
                throw new IllegalArgumentException("Usage: JvmOperatorWorkerMain --socket <path>");
            }
            try (SocketChannel socket = SocketChannel.open(StandardProtocolFamily.UNIX)) {
                socket.connect(UnixDomainSocketAddress.of(args[1]));
                try (JvmOperatorWorkerMain worker = new JvmOperatorWorkerMain(socket)) {
                    worker.run();
                }
            }
        } catch (Throwable failure) {
            failure.printStackTrace(System.err);
            System.exit(1);
        }
        // A user library may leave non-daemon threads running after close().
        System.exit(0);
    }

    private void run() throws IOException {
        try {
            while (true) {
                Frame frame = protocol.receive();
                try {
                    if (!dispatch(frame)) {
                        return;
                    }
                } catch (Exception failure) {
                    Throwable cause = failure;
                    while ((cause instanceof InvocationTargetException || cause instanceof ExecutionException)
                            && cause.getCause() != null) {
                        cause = cause.getCause();
                    }
                    if (cause instanceof Error fatal) {
                        throw fatal;
                    }
                    sendError(cause, true);
                }
            }
        } catch (Error fatal) {
            try {
                sendError(fatal, false);
            } catch (Throwable ignored) {
                // Even if allocation or the socket fails, the non-zero exit reports the failure.
            }
            throw fatal;
        }
    }

    private void sendError(Throwable cause, boolean recoverable) throws IOException {
        protocol.send(ERROR, JSON.writeValueAsBytes(Map.of(
                "code", cause.getClass().getSimpleName(),
                "message", cause.toString(),
                "recoverable", recoverable)));
    }

    private boolean dispatch(Frame frame) throws Exception {
        ByteBuffer data = ByteBuffer.wrap(frame.payload());
        if (frame.type() == SHUTDOWN) {
            requireEnd(data);
            if (active != null && active.udf instanceof SinkFunction<?> sink) {
                sink.finish();
            }
            close();
            protocol.send(SHUTDOWN_ACK, EMPTY);
            return false;
        }
        if (frame.type() == INIT_OPERATOR) {
            if (active != null) {
                throw new IllegalStateException("Operator is already initialized");
            }
            initialize(JSON.readTree(frame.payload()));
            protocol.send(INIT_ACK, JSON.writeValueAsBytes(Map.of(
                    "ok", true,
                    "operator_class", active.udf.getClass().getName(),
                    "has_state", active.hasState())));
            return true;
        }
        if (active == null) {
            throw new IllegalStateException("Expected InitOperator first");
        }
        switch (frame.type()) {
            case PROCESS_BATCH, PROCESS_BROADCAST_BATCH ->
                    active.operator.process(readBatch(data), frame.type() == PROCESS_BROADCAST_BATCH).sendTo(protocol);
            case ADVANCE_TIME -> {
                long watermark = data.getLong();
                long processingTime = data.getLong();
                requireEnd(data);
                active.operator.advance(watermark, processingTime).sendTo(protocol);
            }
            case CHECKPOINT_BARRIER -> {
                long id = data.getLong();
                long timestamp = data.getLong();
                requireEnd(data);
                byte[] state = active.snapshot(id, timestamp);
                protocol.send(CHECKPOINT_ACK, ByteBuffer.allocate(12 + state.length)
                        .putLong(id).putInt(state.length).put(state).array());
            }
            case RESTORE_CHECKPOINT -> {
                long id = data.getLong();
                byte[] state = readBytes(data);
                requireEnd(data);
                Snapshot snapshot = state.length == 0 ? null : (Snapshot) deserialize(state, loader);
                RunningOperator previous = active;
                active = start(id, snapshot);
                previous.close();
                protocol.send(RESTORE_ACK, ByteBuffer.allocate(8).putLong(id).array());
            }
            default -> throw new IOException("Unexpected frame 0x" + Integer.toHexString(frame.type()));
        }
        return true;
    }

    private void initialize(JsonNode options) throws Exception {
        if (options == null || !options.isObject()) {
            throw new IllegalArgumentException("InitOperator requires a JSON object");
        }
        init = options;
        String jar = init.path("jar_path").asText("");
        URL[] urls = jar.isEmpty() ? new URL[0] : new URL[]{Path.of(jar).toRealPath().toUri().toURL()};
        loader = new URLClassLoader(urls, JvmOperatorWorkerMain.class.getClassLoader());
        Thread.currentThread().setContextClassLoader(loader);
        try {
            active = start(null, null);
        } catch (Throwable failure) {
            closeAfterFailure(this, failure);
            throw failure;
        }
    }

    private Object loadFunction() throws Exception {
        String encoded = init.path("serialized_udf_b64").asText("");
        if (!encoded.isEmpty()) {
            return deserialize(Base64.getDecoder().decode(encoded), loader);
        }
        String className = init.path("operator_class").asText("");
        return loader.loadClass(className).getDeclaredConstructor().newInstance();
    }

    private RunningOperator start(Long checkpointId, Snapshot snapshot) throws Exception {
        Object udf = snapshot != null && snapshot.localUdf() != null
                ? snapshot.localUdf() : loadFunction();
        RunningOperator instance = new RunningOperator(udf, snapshot);
        try {
            instance.open(checkpointId, snapshot);
            return instance;
        } catch (Throwable failure) {
            closeAfterFailure(instance, failure);
            throw failure;
        }
    }

    private static void closeAfterFailure(AutoCloseable resource, Throwable failure) {
        try {
            resource.close();
        } catch (Exception cleanup) {
            // In particular, a failed close() must not turn a fatal open() into a retry.
            if (failure != cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    @Override
    public void close() throws Exception {
        try (URLClassLoader userLoader = loader; RunningOperator current = active) {
            active = null;
            loader = null;
            init = null;
        } finally {
            Thread.currentThread().setContextClassLoader(originalLoader);
        }
    }

    // Keep the M16 record name, serial UID and first three fields. ObjectInputStream
    // supplies null for new fields on old checkpoints. Keyed values still live in Rust.
    private record Snapshot(Object localUdf, OperatorStateHandle managed, boolean sourceFinished,
                            WorkerTimers timers, WorkerRuntimeContext.KeyIndex keyIndex)
            implements Serializable {
        private static final long serialVersionUID = 0L;
    }

    private final class RunningOperator implements AutoCloseable {
        final Object udf;
        final ExecutionConfig config = new ExecutionConfig();
        final WorkerRuntimeContext runtime;
        final WorkerOperator operator;
        final WorkerRuntimeContext.KeyIndex keyIndex;
        final boolean keyed = init.path("keyed").asBoolean(false);
        OperatorStateBackend backend;

        RunningOperator(Object udf, Snapshot snapshot) throws Exception {
            this.udf = udf;
            int parallelism = init.path("parallelism").asInt(1);
            int index = init.path("subtask_index").asInt(0);
            String name = init.path("task_name").asText(udf.getClass().getName());
            keyIndex = snapshot != null && snapshot.keyIndex() != null ? snapshot.keyIndex()
                    : udf instanceof KeyedBroadcastProcessFunction<?, ?, ?, ?>
                    ? new WorkerRuntimeContext.KeyIndex() : null;
            runtime = new WorkerRuntimeContext(new TaskInfoImpl(name, parallelism, index,
                    parallelism, 0), loader, config, protocol, keyIndex);
            WorkerTimers timers = snapshot == null || snapshot.timers() == null
                    ? new WorkerTimers() : snapshot.timers();
            operator = new WorkerOperator(udf, init, runtime, config, timers);
        }

        void open(Long id, Snapshot snapshot) throws Exception {
            if (udf instanceof RichFunction rich) {
                rich.setRuntimeContext(runtime);
            }
            if (snapshot != null) {
                operator.sourceFinished = snapshot.sourceFinished();
            }
            if (udf instanceof CheckpointedFunction || operator.broadcast != null) {
                List<OperatorStateHandle> handles = snapshot == null || snapshot.managed() == null
                        ? List.of() : List.of(snapshot.managed());
                try (CloseableRegistry registry = new CloseableRegistry()) {
                    backend = new DefaultOperatorStateBackendBuilder(
                            loader, config, false, handles, registry).build();
                }
                if (operator.broadcast != null) {
                    operator.broadcast.backend = backend;
                }
                if (udf instanceof CheckpointedFunction function) {
                    function.initializeState(new StateInitializationContextImpl(
                            id, backend, keyed ? runtime : null, List.of(), List.of()));
                }
            }
            if (udf instanceof RichFunction rich) {
                rich.open(DefaultOpenContext.INSTANCE);
            } else if (udf instanceof ScalarFunction scalar) {
                scalar.open(new FunctionContext(runtime, loader, DefaultOpenContext.INSTANCE));
            }
        }

        boolean hasState() {
            if (keyed || runtime.hasState() || operator.hasTimers() || backend != null || udf instanceof SourceFunction<?>) {
                return true;
            }
            // A serializable UDF may maintain counters without implementing CheckpointedFunction.
            for (Class<?> type = udf.getClass(); Serializable.class.isAssignableFrom(type);
                    type = type.getSuperclass()) {
                if (ObjectStreamClass.lookup(type).getFields().length != 0) {
                    return true;
                }
            }
            return false;
        }

        byte[] snapshot(long id, long timestamp) throws Exception {
            if (udf instanceof Flushable flushable) {
                flushable.flush();
            }
            if (udf instanceof CheckpointedFunction function) {
                function.snapshotState(new StateSnapshotContextSynchronousImpl(id, timestamp));
            }
            OperatorStateHandle handle = null;
            if (backend != null) {
                var future = backend.snapshot(id, timestamp,
                        new MemCheckpointStreamFactory(Integer.MAX_VALUE),
                        CheckpointOptions.forCheckpointWithDefaultLocation());
                future.run();
                handle = future.get().getJobManagerOwnedSnapshot();
            }
            if (udf instanceof Serializable || backend != null) {
                Object localUdf = udf instanceof CheckpointedFunction ? null : udf;
                return serialize(new Snapshot(localUdf, handle, operator.sourceFinished, operator.timers, keyIndex));
            }
            return EMPTY;
        }

        @Override
        public void close() throws Exception {
            try (OperatorStateBackend state = backend) {
                if (udf instanceof RichFunction rich) {
                    rich.close();
                } else if (udf instanceof ScalarFunction scalar) {
                    scalar.close();
                } else if (udf instanceof AutoCloseable resource) {
                    resource.close();
                }
            } finally {
                if (backend != null) {
                    backend.dispose();
                }
            }
        }
    }

    static byte[] serialize(Object value) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
        }
        return bytes.toByteArray();
    }

    static Object deserialize(byte[] bytes, ClassLoader loader) throws IOException {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes)) {
            @Override
            protected Class<?> resolveClass(ObjectStreamClass desc)
                    throws IOException, ClassNotFoundException {
                try {
                    return Class.forName(desc.getName(), false, loader);
                } catch (ClassNotFoundException e) {
                    return super.resolveClass(desc); // Includes primitive class literals.
                }
            }
        }) {
            return in.readObject();
        } catch (ClassNotFoundException e) {
            throw new IOException("Unknown serialized class " + e.getMessage(), e);
        }
    }
}
