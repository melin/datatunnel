package com.superior.datatunnel.sdk;

import java.util.*;

public final class SinkSpec {
    public final String type;
    public final Map<String, Object> options;

    SinkSpec(String type, Map<String, Object> options) {
        this.type = SpecValues.text(type, "type");
        this.options = SpecValues.options(options);
    }

    public static SinkSpec of(String type) {
        return new SinkSpec(type, Map.of());
    }

    public SinkSpec option(String key, Object value) {
        var copy = new LinkedHashMap<>(options);
        if (copy.put(key, value) != null) throw new IllegalArgumentException("duplicate option " + key);
        return new SinkSpec(type, copy);
    }
}
