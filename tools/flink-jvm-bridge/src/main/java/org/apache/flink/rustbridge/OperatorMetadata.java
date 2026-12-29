package org.apache.flink.rustbridge;

import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.WrappingFunction;
import org.apache.flink.api.common.state.AggregatingStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReducingStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.java.typeutils.runtime.PojoSerializer;
import org.apache.flink.api.java.typeutils.runtime.kryo.KryoSerializer;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.type.TypeFactory;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.co.CoFlatMapFunction;
import org.apache.flink.streaming.api.functions.co.CoMapFunction;
import org.apache.flink.streaming.api.functions.co.CoProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.UdfStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.UserFunctionProvider;
import org.apache.flink.streaming.api.operators.co.CoBroadcastWithKeyedOperator;
import org.apache.flink.streaming.api.operators.co.CoBroadcastWithNonKeyedOperator;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.streaming.runtime.operators.windowing.WindowOperator;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.runtime.generated.GeneratedClass;
import org.apache.flink.table.runtime.operators.CodeGenOperatorFactory;
import org.apache.flink.util.FlinkUserCodeClassLoader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.flink.rustbridge.JarGraphExtractorMain.JSON;

/** Classify the implementation, never the user-editable operator name. */
@SuppressWarnings("deprecation")
final class OperatorMetadata {
    private OperatorMetadata() {}

    static Map<String, String> inspect(StreamOperatorFactory<?> factory, String jarPath, boolean keyed)
            throws Exception {
        Map<String, String> metadata = new LinkedHashMap<>();
        Object operator = factory instanceof SimpleOperatorFactory<?> simple ? simple.getOperator() : factory;
        Object implementation = implementation(factory, operator);
        String kind = kind(implementation);

        if (operator instanceof WindowOperator<?, ?, ?, ?, ?> window) {
            metadata.put("m16.window_assigner", window.getWindowAssigner().toString());
            metadata.put("m16.window_trigger", window.getTrigger().toString());
            if (!isUserCode(implementation)) {
                // Incremental windows keep the reduce/aggregate UDF in the state descriptor.
                if (window.getStateDescriptor() instanceof ReducingStateDescriptor<?> state) {
                    implementation = state.getReduceFunction();
                } else if (window.getStateDescriptor() instanceof AggregatingStateDescriptor<?, ?, ?> state) {
                    implementation = state.getAggregateFunction();
                }
            }
            kind = isUserCode(implementation) ? "udf" : "window";
        } else if (factory instanceof CodeGenOperatorFactory<?> codegen) {
            GeneratedClass<?> generated = codegen.getGeneratedClass();
            metadata.put("m16.generated_class", generated.getClassName());
            UserDefinedFunction udf = tableFunction(generated);
            if (udf != null) {
                implementation = udf;
                kind = "udf";
            } else {
                kind = "sql";
            }
        } else if (implementation instanceof DataGeneratorSource<?> source
                && isUserCode(source.getGeneratorFunction())) {
            implementation = source.getGeneratorFunction();
        }

        if (operator instanceof CoBroadcastWithKeyedOperator<?, ?, ?, ?>
                || operator instanceof CoBroadcastWithNonKeyedOperator<?, ?, ?>) {
            List<String> names = new ArrayList<>();
            for (Object descriptor : (List<?>) NativeParameters.field(operator, "broadcastStateDescriptors")) {
                names.add(((MapStateDescriptor<?, ?>) descriptor).getName());
            }
            metadata.put("m16.broadcast_descriptors", JSON.writeValueAsString(names));
        }
        if (implementation instanceof ScalarFunction scalar && isUserCode(scalar)) {
            metadata.put("m16.udf_method", "eval");
            metadata.put("m16.udf_signatures", JSON.writeValueAsString(
                    ScalarInvoker.methods(scalar).stream().map(method -> method.getParameterTypes()).toList()));
        }
        boolean worker = isUserCode(implementation);
        metadata.put("m16.execution_mode", worker ? "jvm_worker" : "rust_native");
        metadata.put("m16.operator_kind", kind);
        if (implementation != null) {
            metadata.put("m16.operator_class", implementation.getClass().getName());
        }
        metadata.put("m16.keyed", Boolean.toString(keyed || operator instanceof KeyedProcessOperator<?, ?, ?>
                || implementation instanceof KeyedProcessFunction<?, ?, ?>
                || implementation instanceof KeyedBroadcastProcessFunction<?, ?, ?, ?>
                || implementation instanceof KeyedCoProcessFunction<?, ?, ?, ?>));
        if (worker) {
            metadata.put("m16.jar_path", jarPath);
            metadata.put("m16.serialized_udf_b64", serialize(implementation));
        } else {
            NativeParameters.collect(implementation, metadata);
        }
        return metadata;
    }

    // StreamGraph has already resolved TypeInformation using the job's SerializerConfig.
    // Carry those instances across the process boundary, including custom serializer options.
    static void types(Map<String, String> metadata, TypeSerializer<?>[] inputs,
                      TypeSerializer<?> output, TypeSerializer<?> key) throws Exception {
        if (inputs != null && inputs.length > 0) {
            type(metadata, "input", inputs[0]);
            if (inputs.length > 1) {
                type(metadata, metadata.get("m16.operator_kind").endsWith("broadcast_process")
                        ? "broadcast_input" : "input2", inputs[1]);
            }
        }
        type(metadata, "output", output);
        type(metadata, "key", key);
    }

    private static void type(Map<String, String> metadata, String port, TypeSerializer<?> serializer)
            throws Exception {
        if (serializer == null) {
            return;
        }
        Class<?> type;
        if (serializer instanceof PojoSerializer<?>) {
            type = (Class<?>) NativeParameters.field(serializer, "clazz");
        } else if (serializer instanceof KryoSerializer<?>) {
            type = (Class<?>) NativeParameters.field(serializer, "type");
        } else {
            type = TypeFactory.defaultInstance().constructType(serializer.getClass())
                    .findSuperType(TypeSerializer.class).containedTypeOrUnknown(0).getRawClass();
        }
        String prefix = "m16." + port + "_";
        metadata.put(prefix + "type_class", type.getName());
        metadata.put(prefix + "serializer_class", serializer.getClass().getName());
        metadata.put(prefix + "serializer_b64", serialize(serializer));
        metadata.put(prefix + "encoding", metadata.containsKey("m16.udf_method")
                ? "text" : RecordCodec.defaultEncoding(serializer));
    }

    private static Object implementation(StreamOperatorFactory<?> factory, Object operator)
            throws ReflectiveOperationException {
        if (factory instanceof SourceOperatorFactory<?> source) {
            return NativeParameters.field(source, "source");
        }
        if (factory instanceof SinkWriterOperatorFactory<?, ?> writer) {
            return writer.getSink();
        }
        Object function;
        if (factory instanceof UdfStreamOperatorFactory<?> udf) {
            function = udf.getUserFunction();
        } else if (operator instanceof UserFunctionProvider<?> provider) {
            function = provider.getUserFunction();
        } else {
            return operator;
        }
        while (function instanceof WrappingFunction<?> wrapper && !isUserCode(function)) {
            function = wrapper.getWrappedFunction();
        }
        return isUserCode(operator) && !isUserCode(function) ? operator : function;
    }

    private static UserDefinedFunction tableFunction(GeneratedClass<?> generated) {
        for (Object ref : generated.getReferences()) {
            if (ref instanceof UserDefinedFunction udf && isUserCode(udf)) {
                return udf;
            }
            if (ref instanceof GeneratedClass<?> nested) {
                UserDefinedFunction udf = tableFunction(nested);
                if (udf != null) {
                    return udf;
                }
            }
        }
        return null;
    }

    private static boolean isUserCode(Object value) {
        if (value == null) {
            return false;
        }
        Class<?> type = value.getClass();
        // The user JAR may itself use an org.apache.flink.* package. Planner classes, on the
        // other hand, can come from Flink's isolated planner loader.
        return type.getClassLoader() instanceof FlinkUserCodeClassLoader
                || !type.getName().startsWith("org.apache.flink.");
    }

    private static String kind(Object value) {
        if (value instanceof Source<?, ?, ?> || value instanceof SourceFunction<?>) {
            return "source";
        }
        if (value instanceof Sink<?> || value instanceof SinkFunction<?>) {
            return "sink";
        }
        if (value instanceof MapFunction<?, ?> || value instanceof CoMapFunction<?, ?, ?>) {
            return "map";
        }
        if (value instanceof FlatMapFunction<?, ?> || value instanceof CoFlatMapFunction<?, ?, ?>) {
            return "flat_map";
        }
        if (value instanceof FilterFunction<?>) {
            return "filter";
        }
        if (value instanceof KeyedBroadcastProcessFunction<?, ?, ?, ?>) {
            return "keyed_broadcast_process";
        }
        if (value instanceof BroadcastProcessFunction<?, ?, ?>) {
            return "broadcast_process";
        }
        if (value instanceof ProcessFunction<?, ?> || value instanceof KeyedProcessFunction<?, ?, ?>
                || value instanceof CoProcessFunction<?, ?, ?> || value instanceof KeyedCoProcessFunction<?, ?, ?, ?>) {
            return "process";
        }
        if (isUserCode(value)) {
            return "udf";
        }
        return value != null && value.getClass().getName().startsWith("org.apache.flink.table.")
                ? "sql" : "operator";
    }

    private static String serialize(Object value) throws IOException {
        try {
            return Base64.getEncoder().encodeToString(JvmOperatorWorkerMain.serialize(value));
        } catch (IOException e) {
            throw new IOException("Cannot serialize " + value.getClass().getName(), e);
        }
    }
}
