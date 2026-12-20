package com.superior.datatunnel.sdk;

import java.util.*;

public final class DataTunnelJobSpec {
    public final String specVersion;
    public final String jobId;
    public final Map<String, Object> options;
    public final SourceSpec source;
    public final List<SinkSpec> sinks;

    private DataTunnelJobSpec(Builder b) {
        specVersion = JobJson.version(b.version);
        jobId = SpecValues.text(b.id, "jobId");
        options = SpecValues.options(b.options);
        source = Objects.requireNonNull(b.source, "source");
        sinks = List.copyOf(b.sinks);
        OptionScope.validate("options", options);
        OptionScope.validate("source.options", source.options);
        for (int i = 0; i < sinks.size(); i++) OptionScope.validate("sinks[" + i + "].options", sinks.get(i).options);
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
            if (id != null) throw new IllegalArgumentException("conflicting builder jobId");
            id = SpecValues.text(value, "jobId");
            return this;
        }

        public Builder option(String key, Object value) {
            OptionScope.add(options, "options", key, value);
            return this;
        }

        public Builder source(SourceSpec value) {
            if (source != null) throw new IllegalArgumentException("conflicting builder source");
            source = Objects.requireNonNull(value);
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
