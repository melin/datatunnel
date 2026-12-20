package com.superior.datatunnel.sdk;

import java.util.*;

/** A capability decision for a single source and explicitly bound targets. */
public final class ExecutionPlan {
    public enum Guarantee {
        AT_LEAST_ONCE,
        IDEMPOTENT
    }

    public static final class Target {
        public final Set<String> modes;
        public final Guarantee guarantee;
        public final int limit;

        public Target(Set<String> modes, Guarantee guarantee, int limit) {
            this.modes = Set.copyOf(modes);
            this.guarantee = Objects.requireNonNull(guarantee);
            this.limit = positive(limit);
        }
    }

    public final DataTunnelJobSpec job;
    public final int parallelism, limit;
    public final String strategySource, readMode;
    public final List<String> writeModes;
    public final List<Guarantee> guarantees;

    private static int positive(int value) {
        if (value < 1) throw new IllegalArgumentException("limit must be positive");
        return value;
    }

    private static String option(Map<String, Object> options, String key, String fallback) {
        return options.getOrDefault(key, fallback).toString().toUpperCase(Locale.ROOT);
    }

    public ExecutionPlan(
            DataTunnelJobSpec job, Set<String> reads, int sourceLimit, int resourceLimit, List<Target> targets) {
        this.job = job;
        if (targets.size() != job.sinks.size()) throw new IllegalArgumentException("Missing target capabilities");
        int max = Math.min(positive(resourceLimit), positive(sourceLimit));
        var gaps = new ArrayList<String>();
        readMode = option(job.source.options, "syncMode", "FULL");
        if (!reads.contains(readMode)) gaps.add("source.syncMode " + readMode);
        var writes = new ArrayList<String>();
        var provided = new ArrayList<Guarantee>();
        String requested = option(job.options, "guarantee", "AT_LEAST_ONCE");
        for (int i = 0; i < targets.size(); i++) {
            var caps = targets.get(i);
            var opts = job.sinks.get(i).options;
            String mode = option(opts, "writeMode", "APPEND");
            String guarantee = option(opts, "guarantee", requested);
            max = Math.min(max, caps.limit);
            String path = "sinks[" + i + "]";
            if (!caps.modes.contains(mode)) gaps.add(path + ".writeMode " + mode);
            for (String requirement : List.of(requested, guarantee)) {
                if (!requirement.equals("AT_LEAST_ONCE") && !requirement.equals(caps.guarantee.name()))
                    gaps.add(path + " requires " + requirement + ", available " + caps.guarantee);
            }
            writes.add(mode);
            provided.add(caps.guarantee);
        }
        if (!gaps.isEmpty())
            throw new IllegalArgumentException("Capability gaps: " + String.join(", ", new LinkedHashSet<>(gaps)));
        writeModes = List.copyOf(writes);
        guarantees = List.copyOf(provided);
        limit = max;
        var requestedParallelism = (Number) job.source.options.get("parallelism");
        strategySource = requestedParallelism == null ? "resource and connector limits" : "source.options.parallelism";
        parallelism = requestedParallelism == null ? max : Math.min(max, requestedParallelism.intValue());
    }
}
