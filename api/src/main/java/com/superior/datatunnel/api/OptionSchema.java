package com.superior.datatunnel.api;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;

/** A direction's public option contract. Sensitive defaults are never retained. */
public final class OptionSchema {
    public static final class Field {
        public final String name;

        public final String type;

        public final String label;

        public final boolean required;

        public final boolean sensitive;

        public final Object fallback;

        public final List<String> choices;

        public final Map<String, String> when;

        public Field(
                String name,
                String type,
                String label,
                boolean required,
                boolean sensitive,
                Object fallback,
                List<String> choices,
                Map<String, String> when) {
            if (!name.matches("[A-Za-z_][A-Za-z_0-9]*")
                    || !Set.of("integer", "string", "boolean", "array").contains(type)
                    || when.size() > 1
                    || required && !when.isEmpty()
                    || !choices.isEmpty() && (!type.equals("string") || sensitive)) {
                throw new IllegalArgumentException("Invalid option descriptor " + name);
            }
            this.name = name;
            this.type = type;
            this.label = label;
            this.required = required;
            this.sensitive = sensitive;
            this.choices = List.copyOf(choices);
            this.when = Map.copyOf(when);
            this.fallback = sensitive ? null : fallback;
            if (this.fallback != null) {
                check(this.fallback);
            }
        }

        private void check(Object value) {
            boolean valid;
            switch (type) {
                case "integer":
                    valid = value instanceof Integer || value instanceof Long;
                    break;
                case "boolean":
                    valid = value instanceof Boolean;
                    break;
                case "array":
                    valid = value instanceof List && ((List<?>) value).stream().allMatch(String.class::isInstance);
                    break;
                default:
                    valid = value instanceof String && (choices.isEmpty() || choices.contains(value));
            }
            if (!valid) {
                throw new IllegalArgumentException("Invalid option " + name + ": " + constraint());
            }
        }

        public String constraint() {
            return type
                    + (choices.isEmpty() ? "" : " " + choices)
                    + (when.isEmpty() ? "" : " 必填条件 " + when)
                    + (sensitive ? " 敏感" : "");
        }

        public String displayDefault() {
            return fallback == null ? "" : fallback.toString();
        }
    }

    public final String direction;

    public final List<Field> fields;

    private final Map<String, Field> index = new LinkedHashMap<>();

    public OptionSchema(String direction, List<Field> fields) {
        if (!Set.of("Source", "Sink").contains(direction)) {
            throw new IllegalArgumentException("Invalid option direction");
        }
        this.direction = direction;
        this.fields = List.copyOf(fields);
        for (Field field : fields) {
            if (index.putIfAbsent(field.name, field) != null) {
                throw new IllegalArgumentException("Duplicate option " + field.name);
            }
        }
        for (Field field : fields) {
            field.when.forEach((name, value) -> {
                if (name.equals(field.name) || !index.containsKey(name) || index.get(name).sensitive) {
                    throw new IllegalArgumentException("Invalid condition " + name);
                }
                index.get(name).check(value);
            });
        }
    }

    public void validate(Map<String, ?> values) {
        for (var entry : values.entrySet()) {
            var field = index.get(entry.getKey());
            if (field == null) {
                throw new IllegalArgumentException("Unknown option " + entry.getKey());
            }
            field.check(entry.getValue());
        }
        for (var field : fields) {
            boolean conditional = !field.when.isEmpty()
                    && field.when.entrySet().stream().allMatch(e -> e.getValue().equals(values.get(e.getKey())));
            if ((field.required || conditional) && !values.containsKey(field.name)) {
                throw new IllegalArgumentException("Missing option " + field.name);
            }
        }
    }

    public Map<String, Object> jsonSchema() {
        var properties = new LinkedHashMap<String, Object>();
        var required = new ArrayList<String>();
        var conditions = new ArrayList<Object>();
        for (Field field : fields) {
            var item = new LinkedHashMap<String, Object>();
            item.put("type", field.type);
            item.put("title", field.label);
            if (field.type.equals("array")) {
                item.put("items", Map.of("type", "string"));
            }
            if (field.required) {
                required.add(field.name);
            }
            if (field.sensitive) {
                item.put("writeOnly", true);
            }
            if (field.fallback != null) {
                item.put("default", field.fallback);
            }
            if (!field.choices.isEmpty()) {
                item.put("enum", field.choices);
            }
            field.when.forEach((key, value) -> conditions.add(Map.of(
                    "if", Map.of("required", List.of(key), "properties", Map.of(key, Map.of("const", value))),
                    "then", Map.of("required", List.of(field.name)))));
            properties.put(field.name, item);
        }
        var schema = new LinkedHashMap<String, Object>();
        schema.put("title", direction);
        schema.put("type", "object");
        schema.put("additionalProperties", false);
        schema.put("properties", properties);
        schema.put("required", required);
        if (!conditions.isEmpty()) {
            schema.put("allOf", conditions);
        }
        return schema;
    }

    public String markdown() {
        var table = new StringJoiner("\n");
        table.add("| 方向 | 参数 | 说明 | 类型与约束 | 必填 | 默认值 |");
        table.add("|---|---|---|---|---|---|");
        for (var field : fields) {
            table.add("| " + direction + " | " + field.name + " | " + field.label + " | " + field.constraint() + " | "
                    + (field.required ? "是" : "否") + " | " + field.displayDefault() + " |");
        }
        return table.toString();
    }
}
