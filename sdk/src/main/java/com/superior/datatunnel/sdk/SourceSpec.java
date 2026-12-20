package com.superior.datatunnel.sdk;

import java.util.*;

public final class SourceSpec {
    public final String type;
    public final Map<String, Object> options;

    SourceSpec(String type, Map<String, Object> options) {
        this.type = SpecValues.text(type, "type");
        this.options = SpecValues.options(options);
    }

    public static SourceSpec of(String type) {
        return new SourceSpec(type, Map.of());
    }

    public SourceSpec option(String key, Object value) {
        var copy = new LinkedHashMap<>(options);
        if (copy.put(key, value) != null) throw new IllegalArgumentException("duplicate option " + key);
        return new SourceSpec(type, copy);
    }
}
