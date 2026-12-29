package org.apache.flink.rustbridge;

import org.apache.flink.table.functions.ScalarFunction;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.flink.rustbridge.JvmOperatorWorkerMain.JSON;

/** Invoke the scalar expression identified by the planner, on its evaluated arguments. */
final class ScalarInvoker {
    private final ScalarFunction function;
    private final List<Method> methods;

    static List<Method> methods(ScalarFunction function) {
        return Arrays.stream(function.getClass().getMethods())
                .filter(m -> m.getName().equals("eval") && !m.isBridge() && !m.isSynthetic())
                .sorted(Comparator.comparing(Method::toString)).toList();
    }

    ScalarInvoker(ScalarFunction function) {
        this.function = function;
        methods = methods(function);
        if (methods.isEmpty()) {
            throw new IllegalArgumentException("No public eval on " + function.getClass().getName());
        }
    }

    Object eval(byte[] bytes) throws Exception {
        List<?> args = arguments(bytes);
        Method best = null;
        Object[] converted = null;
        int bestCost = Integer.MAX_VALUE;
        boolean ambiguous = false;
        for (Method method : methods) {
            if (method.getParameterCount() != args.size()) {
                continue;
            }
            Object[] values = new Object[args.size()];
            Class<?>[] types = method.getParameterTypes();
            int cost = 0;
            for (int i = 0; i < types.length; i++) {
                int rank = convert(args.get(i), types[i], values, i);
                if (rank < 0) {
                    cost = Integer.MAX_VALUE;
                    break;
                }
                cost += rank;
            }
            if (cost < bestCost) {
                best = method;
                converted = values;
                bestCost = cost;
                ambiguous = false;
            } else if (cost == bestCost) {
                ambiguous = true;
            }
        }
        if (best == null || ambiguous) {
            throw new IllegalArgumentException((best == null ? "No matching" : "Ambiguous")
                    + " eval for " + args.size() + " arguments on " + function.getClass().getName());
        }
        return best.invoke(function, converted);
    }

    private static List<?> arguments(byte[] bytes) throws IOException {
        String raw = new String(bytes, UTF_8);
        String text = raw.strip();
        if (text.startsWith("[")) {
            return JSON.readValue(text, List.class);
        }
        Object value = raw;
        if (text.startsWith("\"") || text.equals("null") || text.equals("true") || text.equals("false")) {
            value = JSON.readValue(text, Object.class);
        } else if (!text.isEmpty() && "-0123456789".indexOf(text.charAt(0)) >= 0) {
            try {
                value = JSON.readValue(text, Number.class);
            } catch (IOException ignored) {
                // Unquoted strings, including ones starting with a digit, are valid input.
            }
        }
        return Collections.singletonList(value);
    }

    // Exact JSON type, then numeric widening, then textual coercions. Never silently
    // narrow a floating-point value or overflow an integer. Null requires a boxed type.
    private static int convert(Object value, Class<?> type, Object[] out, int index) {
        if (value == null) {
            return type.isPrimitive() ? -1 : 0;
        }
        if (type == int.class) type = Integer.class;
        if (type == long.class) type = Long.class;
        if (type == double.class) type = Double.class;
        if (type == boolean.class) type = Boolean.class;
        if (type == value.getClass()) {
            out[index] = value;
            return 0;
        }
        if (type == Long.class && value instanceof Integer n) {
            out[index] = n.longValue();
            return 1;
        }
        if (type == Double.class && value instanceof Number n) {
            out[index] = n.doubleValue();
            return 2;
        }
        if (type == String.class && (value instanceof Number || value instanceof Boolean)) {
            out[index] = value.toString();
            return 3;
        }
        if (value instanceof String text) {
            try {
                if (type == Integer.class) {
                    out[index] = Integer.valueOf(text);
                } else if (type == Long.class) {
                    out[index] = Long.valueOf(text);
                } else if (type == Double.class) {
                    out[index] = Double.valueOf(text);
                } else if (type == Boolean.class && ("true".equalsIgnoreCase(text) || "false".equalsIgnoreCase(text))) {
                    out[index] = Boolean.valueOf(text);
                } else {
                    return -1;
                }
                return 4;
            } catch (NumberFormatException ignored) {
                return -1;
            }
        }
        if (type.isInstance(value)) {
            out[index] = value;
            return 5;
        }
        return -1;
    }
}
