package org.apache.flink.rustbridge;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.BooleanSerializer;
import org.apache.flink.api.common.typeutils.base.ByteSerializer;
import org.apache.flink.api.common.typeutils.base.DoubleSerializer;
import org.apache.flink.api.common.typeutils.base.FloatSerializer;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.ShortSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.Base64;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.flink.rustbridge.JvmOperatorWorkerMain.JSON;

/** One codec per port. Binary payloads are never guessed from potentially ambiguous text. */
final class RecordCodec {
    private final Class<?> type;
    private final ClassLoader loader;
    private final TypeSerializer<Object> serializer;
    private final String encoding;

    @SuppressWarnings("unchecked")
    private RecordCodec(Class<?> type, ClassLoader loader, TypeSerializer<?> serializer, String encoding) {
        this.type = type;
        this.loader = loader;
        this.serializer = (TypeSerializer<Object>) serializer;
        this.encoding = encoding;
    }

    static RecordCodec port(JsonNode init, String port, Class<?> inferred, ClassLoader loader)
            throws Exception {
        String name = init.path(port + "_type_class").asText("");
        Class<?> type = name.isEmpty() || name.equals("java.lang.Object") ? inferred
                : Class.forName(name, false, loader);
        String encoding = init.path(port + "_encoding").asText("");
        String b64 = init.path(port + "_serializer_b64").asText("");
        TypeSerializer<?> serializer = null;
        if (!b64.isEmpty() && (encoding.isEmpty() || encoding.equals("flink"))) {
            serializer = (TypeSerializer<?>) JvmOperatorWorkerMain.deserialize(
                    Base64.getDecoder().decode(b64), loader);
        }
        if (encoding.isEmpty()) {
            encoding = defaultEncoding(serializer);
        }
        if (encoding.equals("flink") && serializer == null) {
            if (type == Object.class) {
                throw new IllegalArgumentException("Missing " + port + "_serializer_b64 or type class");
            }
            serializer = TypeInformation.of(type).createSerializer(new ExecutionConfig().getSerializerConfig());
        }
        return switch (encoding) {
            case "flink", "text", "json", "java" -> new RecordCodec(type, loader, serializer, encoding);
            default -> throw new IllegalArgumentException("Unknown " + port + "_encoding: " + encoding);
        };
    }

    static RecordCodec side(TypeInformation<?> type, ExecutionConfig config, ClassLoader loader) {
        TypeSerializer<?> serializer = type.createSerializer(config.getSerializerConfig());
        return new RecordCodec(type.getTypeClass(), loader, serializer, defaultEncoding(serializer));
    }

    static String defaultEncoding(TypeSerializer<?> serializer) {
        return serializer == null || serializer instanceof StringSerializer
                || serializer instanceof BytePrimitiveArraySerializer || serializer instanceof IntSerializer
                || serializer instanceof LongSerializer || serializer instanceof BooleanSerializer
                || serializer instanceof DoubleSerializer || serializer instanceof FloatSerializer
                || serializer instanceof ShortSerializer || serializer instanceof ByteSerializer
                ? "text" : "flink";
    }

    Object decode(byte[] bytes) throws IOException {
        return switch (encoding) {
            case "flink" -> readFlink(serializer, bytes);
            case "java" -> JvmOperatorWorkerMain.deserialize(bytes, loader);
            case "json" -> JSON.readValue(bytes, type);
            default -> decodeText(bytes);
        };
    }

    private Object decodeText(byte[] bytes) throws IOException {
        if (type == byte[].class) {
            return bytes;
        }
        if (type == Void.class) {
            return null;
        }
        String text = new String(bytes, UTF_8);
        if (type == String.class || type == Object.class || type == CharSequence.class) {
            return text;
        }
        if (type == Integer.class || type == int.class) {
            return Integer.valueOf(text);
        }
        if (type == Long.class || type == long.class) {
            return Long.valueOf(text);
        }
        if (type == Double.class || type == double.class) {
            return Double.valueOf(text);
        }
        if (type == Float.class || type == float.class) {
            return Float.valueOf(text);
        }
        return JSON.readValue(bytes, type);
    }

    byte[] encode(Object value) throws IOException {
        return switch (encoding) {
            case "flink" -> writeFlink(serializer, value);
            case "java" -> JvmOperatorWorkerMain.serialize(value);
            case "json" -> JSON.writeValueAsBytes(value);
            default -> value instanceof byte[] raw ? raw : value.toString().getBytes(UTF_8);
        };
    }

    static <T> T readFlink(TypeSerializer<T> serializer, byte[] bytes) throws IOException {
        DataInputDeserializer input = new DataInputDeserializer(bytes);
        T result = serializer.deserialize(input);
        if (input.available() != 0) {
            throw new IOException("Trailing bytes after " + serializer.getClass().getName());
        }
        return result;
    }

    static <T> byte[] writeFlink(TypeSerializer<T> serializer, T value) throws IOException {
        DataOutputSerializer output = new DataOutputSerializer(64);
        serializer.serialize(value, output);
        return output.getCopyOfBuffer();
    }
}
