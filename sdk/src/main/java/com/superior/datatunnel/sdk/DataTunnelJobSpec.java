package com.superior.datatunnel.sdk;

import java.util.*;

public final class DataTunnelJobSpec {
    public final String specVersion;
    public final String jobId;
    public final Map<String, Object> options;
    public final SourceSpec source;
    public final List<SinkSpec> sinks;

    private DataTunnelJobSpec(Builder b) {
        specVersion = SpecValues.text(b.version, "specVersion");
        jobId = SpecValues.text(b.id, "jobId");
        options = SpecValues.options(b.options);
        source = Objects.requireNonNull(b.source, "source");
        sinks = List.copyOf(b.sinks);
        if (sinks.isEmpty()) throw new IllegalArgumentException("sinks must not be empty");
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String version = "1.0", id;
        private SourceSpec source;
        private final List<SinkSpec> sinks = new ArrayList<>();
        private final Map<String, Object> options = new LinkedHashMap<>();

        public Builder specVersion(String value) {
            version = value;
            return this;
        }

        public Builder jobId(String value) {
            id = value;
            return this;
        }

        public Builder option(String key, Object value) {
            if (options.containsKey(key)) throw new IllegalArgumentException("duplicate option " + key);
            options.put(key, SpecValues.freeze(value));
            return this;
        }

        public Builder source(SourceSpec value) {
            source = value;
            return this;
        }

        public Builder sink(SinkSpec value) {
            sinks.add(value);
            return this;
        }

        public DataTunnelJobSpec build() {
            return new DataTunnelJobSpec(this);
        }
    }
}
