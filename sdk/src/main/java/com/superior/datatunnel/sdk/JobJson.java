package com.superior.datatunnel.sdk;

import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.*;
import java.io.IOException;
import java.util.*;

/** Strict JSON boundary. Never instantiate a type named in the input. */
public final class JobJson {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    private JobJson() {}

    static String version(String version) {
        if (version == null || !version.matches("[0-9]+\\.[0-9]+"))
            throw new IllegalArgumentException("specVersion requires major.minor");
        if (!version.startsWith("1."))
            throw new IllegalArgumentException("specVersion " + version + " unsupported, supported 1.x");
        return version;
    }

    public static String write(DataTunnelJobSpec job) {
        try {
            return JSON.writeValueAsString(Objects.requireNonNull(job));
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot serialize JobSpec");
        }
    }

    static String text(JsonNode obj, String key, String path) {
        return SpecValues.text(obj.path(key).textValue(), path + key);
    }

    private static void fields(JsonNode node, String path, String... keys) {
        if (!node.isObject()) throw new IllegalArgumentException(path + " requires object");
        var allowed = Set.of(keys);
        node.fieldNames().forEachRemaining(k -> {
            if (!allowed.contains(k)) throw new IllegalArgumentException("Unknown field " + path + k);
        });
    }

    private static Map<String, Object> options(JsonNode node, String path) {
        if (!node.has("options")) return Map.of();
        if (!node.get("options").isObject()) throw new IllegalArgumentException(path + "options requires object");
        Map<String, Object> out = new LinkedHashMap<>();
        node.get("options")
                .fields()
                .forEachRemaining(e -> out.put(e.getKey(), JSON.convertValue(e.getValue(), Object.class)));
        return out;
    }

    public static DataTunnelJobSpec read(String json) {
        JsonNode root;
        try (JsonParser parser = JSON.createParser(json)) {
            try {
                root = JSON.readTree(parser);
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Invalid JSON or duplicate field at "
                        + parser.getParsingContext().pathAsPointer() + " (JSON)");
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid job JSON");
        }
        if (root == null) throw new IllegalArgumentException("Empty job JSON");
        var b = DataTunnelJobSpec.builder().specVersion(version(text(root, "specVersion", "")));
        fields(root, "", "specVersion", "jobId", "options", "source", "sinks");
        b.jobId(text(root, "jobId", ""));
        options(root, "").forEach(b::option);
        var source = root.path("source");
        fields(source, "source.", "type", "options");
        b.source(new SourceSpec(text(source, "type", "source."), options(source, "source.")));
        if (!root.path("sinks").isArray()) throw new IllegalArgumentException("sinks requires array");
        int i = 0;
        for (var sink : root.get("sinks")) {
            String path = "sinks[" + (i++) + "].";
            fields(sink, path, "type", "options");
            b.sink(new SinkSpec(text(sink, "type", path), options(sink, path)));
        }
        return b.build();
    }
}
