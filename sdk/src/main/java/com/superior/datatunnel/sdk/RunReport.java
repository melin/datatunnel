package com.superior.datatunnel.sdk;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Objects;

public final class RunReport {
    public enum State {
        SUCCEEDED,
        FAILED,
        CANCELLED
    }

    public final String jobId, runId, unitId;
    public final int attempt;
    public final State state;
    /** A null counter means UNKNOWN. */
    public final Long readRows, committedRows;

    public final java.util.Map<String, String> origins;

    public RunReport(
            String jobId, String runId, String unitId, int attempt, State state, Long readRows, Long committedRows) {
        this(jobId, runId, unitId, attempt, state, readRows, committedRows, null);
    }

    @JsonCreator
    public RunReport(
            @JsonProperty("jobId") String jobId,
            @JsonProperty("runId") String runId,
            @JsonProperty("unitId") String unitId,
            @JsonProperty("attempt") int attempt,
            @JsonProperty("state") State state,
            @JsonProperty("readRows") Long readRows,
            @JsonProperty("committedRows") Long committedRows,
            @JsonProperty("origins") java.util.Map<String, String> origins) {
        this.origins = origins == null ? java.util.Map.of() : java.util.Map.copyOf(origins);
        this.jobId = SpecValues.text(jobId, "jobId");
        this.runId = SpecValues.text(runId, "runId");
        this.unitId = SpecValues.text(unitId, "unitId");
        if (attempt < 1 || (readRows != null && readRows < 0) || (committedRows != null && committedRows < 0))
            throw new IllegalArgumentException("invalid attempt or row count");
        this.attempt = attempt;
        this.state = Objects.requireNonNull(state);
        this.readRows = readRows;
        this.committedRows = committedRows;
    }

    public static RunReport fromJson(String json) {
        try {
            return new ObjectMapper().readValue(json, RunReport.class);
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("Invalid run report");
        }
    }
}
