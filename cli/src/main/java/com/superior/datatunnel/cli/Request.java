package com.superior.datatunnel.cli;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.stream.Collectors;

final class Request {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    static void check(boolean ok) {
        if (!ok) throw new IllegalArgumentException();
    }

    static ObjectNode object(JsonNode value) {
        check(value != null && value.isObject());
        return (ObjectNode) value;
    }

    static ObjectNode read(Path path) throws Exception {
        return object(JSON.readTree(Files.readString(path)));
    }

    static void keys(ObjectNode value, String... keys) {
        Set<String> valid = Set.of(keys);
        value.fieldNames().forEachRemaining(k -> check(valid.contains(k)));
    }

    static void endpoint(JsonNode value) {
        ObjectNode node = object(value);
        keys(node, "type", "url", "user", "password", "readLimit");
        for (String key : List.of("type", "url"))
            check(node.path(key).isTextual() && !node.path(key).asText().isEmpty());
        check(!node.path("url")
                .asText()
                .matches("(?is).*(://[^/]*@|(?:password|passwd|user|token|secret|init)\\s*=).*"));
        if (node.has("readLimit"))
            check(node.get("readLimit").isInt() && node.get("readLimit").intValue() > 0);
        for (String key : List.of("user", "password"))
            if (node.has(key)) {
                String ref = node.get(key).asText();
                check(ref.matches("\\$\\{env\\.[^{}]+}") && System.getenv(ref.substring(6, ref.length() - 1)) != null);
            }
    }

    static ObjectNode build(Main args) throws Exception {
        String command = args.words.get(0);
        var data = JSON.createObjectNode().put("command", command).put("profile", args.profile);
        if (command.equals("plugins")) return data;
        check(Set.of("validate", "explain", "run").contains(command)
                && args.bindings != null
                && (args.config == null) != (args.sqlFile == null));
        Path file = args.config == null ? args.sqlFile : args.config;
        data.put("input", Files.readString(file).replace("\r\n", "\n").replace('\r', '\n'))
                .put("sql", args.sqlFile != null);
        var origins = data.putObject("origins");
        data.putObject("conf");
        var params = data.putObject("param");
        var common = read(args.bindings);
        if (args.profile == null && !common.has("connections") && !common.has("param") && !common.has("conf"))
            data.set("connections", common);
        else {
            if (args.profile != null) check(Set.of("dev", "test", "prod").contains(args.profile));
            Path overlay = args.bindings.resolveSibling(args.profile + ".json");
            if (args.profile != null)
                check(!Files.isSymbolicLink(overlay) && !Files.isSameFile(args.bindings, overlay));
            data.putObject("connections");
            for (String layer : args.profile == null ? List.of("common") : List.of("common", args.profile)) {
                var values = layer.equals("common") ? common : read(overlay);
                keys(values, "param", "conf", "connections");
                values.fields().forEachRemaining(group -> object(group.getValue())
                        .fields()
                        .forEachRemaining(entry -> {
                            String key = group.getKey();
                            if (key.equals("connections")) endpoint(entry.getValue());
                            else check(entry.getValue().isTextual() && !Configuration.sensitive(entry.getKey()));
                            object(data.get(key)).set(entry.getKey(), entry.getValue());
                            origins.put(key + "." + entry.getKey(), layer);
                        }));
            }
        }
        data.get("connections").forEach(Request::endpoint);
        Set<String> seen = new HashSet<>();
        for (String pair : args.params) {
            String[] kv = pair.split("=", 2);
            check(kv.length == 2 && !kv[0].isEmpty() && !Configuration.sensitive(kv[0]) && seen.add(kv[0]));
            params.put(kv[0], kv[1]);
            if (args.profile != null) origins.put("param." + kv[0], "cli");
        }
        return data;
    }

    // Match the historical json.dumps(sort_keys=True) wire bytes, including ASCII
    // escaping, Unicode scalar order (not UTF-16 order) and separator whitespace.
    static String quote(String value) {
        var out = new StringBuilder("\"");
        for (char c : value.toCharArray()) {
            switch (c) {
                case '"':
                case '\\':
                    out.append('\\').append(c);
                    break;
                case '\n':
                    out.append("\\n");
                    break;
                case '\r':
                    out.append("\\r");
                    break;
                case '\t':
                    out.append("\\t");
                    break;
                case '\b':
                    out.append("\\b");
                    break;
                case '\f':
                    out.append("\\f");
                    break;
                default:
                    if (c < 32 || c > 126) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
            }
        }
        return out.append('"').toString();
    }

    static String encode(JsonNode node) {
        if (node.isTextual()) return quote(node.textValue());
        if (!node.isObject()) return node.toString();
        var keys = new ArrayList<String>();
        node.fieldNames().forEachRemaining(keys::add);
        keys.sort((a, b) ->
                Arrays.compare(a.codePoints().toArray(), b.codePoints().toArray()));
        return keys.stream()
                .map(k -> quote(k) + ": " + encode(node.get(k)))
                .collect(Collectors.joining(", ", "{", "}"));
    }

    static String digest(JsonNode node) throws Exception {
        byte[] bytes = encode(node).getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        return String.format(
                "%064x",
                new java.math.BigInteger(1, MessageDigest.getInstance("SHA-256").digest(bytes)));
    }
}
