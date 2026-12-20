package com.superior.datatunnel.core;

import com.superior.datatunnel.sdk.RunReport;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Observation;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

/** One explicit attempt. No automatic replay of writes. */
public final class SparkRun {
    public enum State {
        PLANNED,
        RUNNING,
        SUCCEEDED,
        CANCELLED,
        FAILED
    }

    public final String jobId;

    public final String unitId;

    public final String runId = UUID.randomUUID().toString();

    public final int attempt;

    private final Semaphore permits;

    private final SparkSession parent;

    private final List<State> events = new CopyOnWriteArrayList<>();

    private volatile State state = State.PLANNED;

    private boolean cancelled;

    private boolean retried;

    private volatile boolean sinkStarted;

    public SparkRun(SparkSession session, String jobId, String unitId, Semaphore permits) {
        this(session, jobId, unitId, permits, 1);
    }

    private SparkRun(SparkSession session, String jobId, String unitId, Semaphore permits, int attempt) {
        if (jobId == null || jobId.isBlank() || unitId == null || unitId.isBlank()) {
            throw new IllegalArgumentException("Missing job or unit");
        }
        this.parent = Objects.requireNonNull(session);
        this.jobId = jobId;
        this.unitId = unitId;
        this.permits = Objects.requireNonNull(permits);
        this.attempt = attempt;
        events.add(state);
    }

    public synchronized SparkRun nextAttempt() {
        if (sinkStarted && (state == State.FAILED || state == State.CANCELLED)) {
            throw new IllegalStateException(
                    "UNKNOWN commit, reconcile before retry: " + unitId + " run=" + runId + " attempt=" + attempt);
        }
        if (retried || state == State.PLANNED || state == State.RUNNING || state == State.SUCCEEDED) {
            throw new IllegalStateException("No retry available");
        }
        retried = true;
        return new SparkRun(parent, jobId, unitId, permits, Math.incrementExact(attempt));
    }

    public List<State> events() {
        return List.copyOf(events);
    }

    public State state() {
        return state;
    }

    private void transition(State next) {
        events.add(next);
        state = next;
    }

    public synchronized void cancel() {
        if (state == State.PLANNED) {
            cancelled = true;
            transition(State.CANCELLED);
        } else if (state == State.RUNNING) {
            cancelled = true;
            parent.sparkContext().cancelJobGroup(runId);
        }
    }

    public synchronized void checkActive() {
        if (cancelled) {
            throw new CancellationException(runId);
        }
    }

    private volatile Long readRows;

    public RunReport report() {
        State current = state;
        if (current == State.PLANNED || current == State.RUNNING) {
            throw new IllegalStateException("Run has no terminal report");
        }
        var scope = sinkStarted && current != State.SUCCEEDED
                ? java.util.Map.of("commit", "UNKNOWN", "reconcileUnit", unitId)
                : java.util.Map.<String, String>of();
        return new RunReport(
                jobId, runId, unitId, attempt, RunReport.State.valueOf(current.name()), readRows, null, scope);
    }

    /** The sink must synchronously consume the frame. No extra source scan for counters. */
    public RunReport transfer(Function<SparkSession, Dataset<Row>> read, Consumer<Dataset<Row>> sink) {
        execute(session -> {
            var observation = new Observation(runId);
            var data = read.apply(session)
                    .observe(observation, functions.count(functions.lit(1)).as("readRows"));
            checkActive();
            sinkStarted = true;
            sink.accept(data);
            try {
                var metrics = scala.concurrent.Await.result(
                        observation.future(), scala.concurrent.duration.Duration.create(10, "seconds"));
                readRows = metrics.getLong(0);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception missing) {
                // A missing observation cannot establish the number of committed rows.
                readRows = null;
            }
            return null;
        });
        return report();
    }

    public <T> T execute(Function<SparkSession, T> work) {
        var context = parent.sparkContext();
        var previous = context.getLocalProperties();
        synchronized (this) {
            checkActive();
            if (state != State.PLANNED) {
                throw new IllegalStateException("Attempt already used");
            }
            if (!permits.tryAcquire()) {
                throw new IllegalStateException("No run permit");
            }
            transition(State.RUNNING);
        }
        boolean success = false;
        try {
            context.setLocalProperties((java.util.Properties) previous.clone());
            context.setJobGroup(runId, unitId, true);
            var session = parent.newSession();
            checkActive();
            T result = work.apply(session);
            synchronized (this) {
                checkActive();
                success = true;
                transition(State.SUCCEEDED);
            }
            return result;
        } finally {
            synchronized (this) {
                if (!success) {
                    transition(cancelled ? State.CANCELLED : State.FAILED);
                }
            }
            try {
                context.setLocalProperties(previous);
            } finally {
                permits.release();
            }
        }
    }
}
