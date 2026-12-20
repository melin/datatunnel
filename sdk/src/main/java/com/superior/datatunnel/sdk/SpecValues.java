package com.superior.datatunnel.sdk;

import java.math.*;
import java.util.*;

final class SpecValues {
    private SpecValues() {}

    static String text(String value, String path) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(path + " requires non-empty string");
        return value;
    }

    static Map<String, Object> options(Map<?, ?> input) {
        Map<String, Object> copy = new LinkedHashMap<>();
        for (var entry : input.entrySet()) {
            if (!(entry.getKey() instanceof String)) throw new IllegalArgumentException("option name requires string");
            String key = text((String) entry.getKey(), "option name");
            Object value = freeze(entry.getValue());
            if (key.toLowerCase(Locale.ROOT).matches(".*(password|passwd|secret|token|accesskey|privatekey).*")
                    && (!(value instanceof String) || !((String) value).matches("\\$\\{(?:secret|env)\\.[^{}]+\\}")))
                throw new IllegalArgumentException(key + " requires secret reference");
            copy.put(key, value);
        }
        return Collections.unmodifiableMap(copy);
    }

    static Object freeze(Object value) {
        if (value instanceof String
                || value instanceof Boolean
                || value instanceof Integer
                || value instanceof Long
                || value instanceof Short
                || value instanceof Byte
                || value instanceof BigInteger
                || value instanceof BigDecimal) return value;
        if (value instanceof Double || value instanceof Float) return new BigDecimal(value.toString());
        if (value instanceof Map) return options((Map<?, ?>) value);
        if (value instanceof List) {
            var copy = new ArrayList<>();
            for (Object item : (List<?>) value) copy.add(freeze(item));
            return List.copyOf(copy);
        }
        throw new IllegalArgumentException("Only JSON values and unbound references are allowed");
    }
}
