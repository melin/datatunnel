package com.superior.datatunnel.sdk;

import java.math.*;
import java.util.*;

final class OptionScope {
    private OptionScope() {}

    static void add(Map<String, Object> options, String path, String name, Object value) {
        SpecValues.text(name, path);
        for (String key : options.keySet()) {
            if (name.equalsIgnoreCase(key))
                throw new IllegalArgumentException(
                        path + "." + name + " conflicts with " + path + "." + key + " in builder");
        }
        options.put(name, SpecValues.freeze(value));
    }

    static void validate(String path, Map<String, Object> options) {
        Set<String> seen = new HashSet<>();
        for (var e : options.entrySet()) {
            String key = e.getKey();
            String field = path + "." + key;
            if (!seen.add(key.toLowerCase(Locale.ROOT))) throw new IllegalArgumentException("duplicate " + field);
            Object value = e.getValue();
            switch (key) {
                case "jobId":
                    throw new IllegalArgumentException(field + " conflicts with top-level jobId");
                case "maxRetries":
                case "batchSize":
                case "parallelism":
                    int min = key.equals("maxRetries") ? 0 : 1;
                    if (!(value instanceof Integer || value instanceof Long || value instanceof BigInteger)
                            || new BigInteger(value.toString()).compareTo(BigInteger.valueOf(min)) < 0
                            || new BigInteger(value.toString()).bitLength() > 31)
                        throw new IllegalArgumentException(field + " requires integer >= " + min);
                    break;
                case "columns":
                    if (!(value instanceof List)
                            || ((List<?>) value).isEmpty()
                            || ((List<?>) value)
                                    .stream().anyMatch(v -> !(v instanceof String) || ((String) v).isBlank()))
                        throw new IllegalArgumentException(field + " requires nonempty string array");
                    break;
                case "datasource":
                case "tableName":
                case "syncMode":
                case "writeMode":
                case "guarantee":
                    if (!(value instanceof String) || ((String) value).isBlank())
                        throw new IllegalArgumentException(field + " requires string");
                    break;
                default: // Connector-specific options are validated during binding.
            }
        }
    }
}
