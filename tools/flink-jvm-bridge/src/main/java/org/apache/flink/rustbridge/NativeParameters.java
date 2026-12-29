package org.apache.flink.rustbridge;

import org.apache.flink.api.common.io.FileInputFormat;
import org.apache.flink.api.common.io.FileOutputFormat;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.connector.datagen.functions.FromElementsGeneratorFunction;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.AbstractFileSource;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.streaming.api.functions.sink.PrintSink;
import org.apache.flink.streaming.api.functions.sink.legacy.OutputFormatSinkFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.ContinuousFileMonitoringFunction;
import org.apache.flink.streaming.api.functions.source.legacy.FromElementsFunction;
import org.apache.flink.streaming.api.functions.source.legacy.InputFormatSourceFunction;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.apache.flink.rustbridge.JarGraphExtractorMain.JSON;

/** Flink 2.0 connector parameters. Structured values are JSON strings in the metadata map. */
@SuppressWarnings("deprecation")
final class NativeParameters {
    private NativeParameters() {}

    static void collect(Object value, Map<String, String> metadata) throws Exception {
        if (value instanceof Source<?, ?, ?> source) {
            metadata.put("m16.boundedness", source.getBoundedness().name());
        }
        if (value instanceof DataGeneratorSource<?> source
                && source.getGeneratorFunction() instanceof FromElementsGeneratorFunction<?> generator) {
            NumberSequenceSource range = (NumberSequenceSource) field(source, "numberSource");
            elements(metadata, generator, generator.getSerializer(), range.getTo() + 1);
        } else if (value instanceof FromElementsFunction<?> function) {
            elements(metadata, function, function.getSerializer(), function.getNumElements());
        } else if (value instanceof NumberSequenceSource sequence) {
            metadata.put("m16.from", Long.toString(sequence.getFrom()));
            metadata.put("m16.to", Long.toString(sequence.getTo()));
        } else if (value instanceof AbstractFileSource<?, ?> source) {
            paths(metadata, (Path[]) field(source, "inputPaths"));
        } else if (value instanceof ContinuousFileMonitoringFunction<?> monitor) {
            metadata.put("m16.path", field(monitor, "path").toString());
        } else if (value instanceof FileSink<?> sink) {
            metadata.put("m16.path", field(field(sink, "bucketsBuilder"), "basePath").toString());
        } else if (value instanceof InputFormatSourceFunction<?> source) {
            InputFormat<?, ?> input = source.getFormat();
            if (input instanceof FileInputFormat<?> format) {
                paths(metadata, format.getFilePaths());
            }
        } else if (value instanceof OutputFormatSinkFunction<?> sink
                && sink.getFormat() instanceof FileOutputFormat<?> format) {
            metadata.put("m16.path", format.getOutputFilePath().toString());
        } else if (value instanceof PrintSink<?> || value instanceof PrintSinkFunction<?>) {
            boolean legacy = value instanceof PrintSinkFunction<?>;
            Object writer = legacy ? field(value, "writer") : value;
            metadata.put("m16.stderr", field(writer, legacy ? "target" : "stdErr").toString());
            Object identifier = field(writer, "sinkIdentifier");
            if (identifier != null) {
                metadata.put("m16.sink_identifier", identifier.toString());
            }
        }
    }

    private static void paths(Map<String, String> metadata, Path[] paths) throws JsonProcessingException {
        metadata.put("m16.paths", JSON.writeValueAsString(Arrays.stream(paths).map(Path::toString).toList()));
        if (paths.length == 1) {
            metadata.put("m16.path", paths[0].toString());
        }
    }

    private static void elements(Map<String, String> metadata, Object function,
                                 TypeSerializer<?> serializer, long count) throws Exception {
        Object values = field(function, "elements");
        if (values == null) {
            // The original iterable is transient and disappears in a serialized JobGraph.
            DataInputDeserializer input = new DataInputDeserializer((byte[]) field(function, "elementsSerialized"));
            List<Object> decoded = new ArrayList<>();
            for (long i = 0; i < count; i++) {
                decoded.add(serializer.deserialize(input));
            }
            values = decoded;
        }
        try {
            metadata.put("m16.elements", JSON.writeValueAsString(values));
        } catch (JsonProcessingException unsupportedType) {
            // A Flink-serializable value need not be a JSON bean. Preserve its encoded data.
            metadata.put("m16.elements_serializer", serializer.getClass().getName());
            metadata.put("m16.elements_b64", Base64.getEncoder().encodeToString(
                    (byte[]) field(function, "elementsSerialized")));
        }
    }

    // These fields have no public getters in the bundled Flink 2.0.0. Limit access to named
    // connector fields and fail visibly on incompatible layouts.
    static Object field(Object object, String name) throws ReflectiveOperationException {
        for (Class<?> type = object.getClass(); type != null; type = type.getSuperclass()) {
            try {
                Field field = type.getDeclaredField(name);
                field.setAccessible(true);
                return field.get(object);
            } catch (NoSuchFieldException missing) {
                // Some builders and sources inherit their configuration from a base class.
            }
        }
        throw new NoSuchFieldException(object.getClass().getName() + "." + name);
    }
}
