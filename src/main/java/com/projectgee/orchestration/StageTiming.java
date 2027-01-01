package com.projectgee.orchestration;

import com.projectgee.orchestration.AgentOrchestrator.Event;
import com.projectgee.orchestration.AgentOrchestrator.Metrics;
import com.projectgee.orchestration.AgentOrchestrator.Stage;
import com.projectgee.orchestration.AgentOrchestrator.StageResult;
import java.util.EnumMap;
import java.util.function.LongSupplier;

/** One request. The caller freezes the five numeric slots before interrupting a late worker. */
final class StageTiming {
    private record Sample(StageResult result, long nanos) {}

    private final LongSupplier clock;
    private final EnumMap<Stage, Sample> samples = new EnumMap<>(Stage.class);
    private Stage active;
    private long started;
    private long stopped;
    private long deadline;
    private boolean sealed;

    StageTiming(LongSupplier clock) {
        this.clock = clock;
    }

    // Set once by the caller before submission. Only differences of monotonic ticks matter.
    void deadline(long nanos) {
        deadline = nanos;
    }

    synchronized void begin(Stage stage) {
        if (sealed) return;
        active = stage;
        started = clock.getAsLong();
    }

    synchronized void end(StageResult result) {
        if (sealed) return;
        long now = clock.getAsLong();
        // A dependency can return after the deadline but before the next caller poll.
        if (active != Stage.WORKER && now - deadline >= 0) result = StageResult.TIMED_OUT;
        samples.put(active, new Sample(result, now - started));
        active = null;
    }

    synchronized void seal() {
        if (sealed) return;
        stopped = clock.getAsLong();
        sealed = true;
    }

    void report(Event outcome, Metrics observer) {
        seal();
        if (active != null) {
            StageResult result = switch (outcome) {
                case TIMED_OUT -> StageResult.TIMED_OUT;
                case CANCELLED, INTERRUPTED -> StageResult.STOPPED;
                default -> StageResult.FAILED;
            };
            samples.put(active, new Sample(result, stopped - started));
        }
        // After seal the worker cannot change the samples. Never call observers under the lock.
        samples.forEach((stage, sample) -> {
            try {
                observer.measure(stage, sample.result(), sample.nanos());
            } catch (RuntimeException ignored) {
                // A faulty observer must not suppress the remaining measurements or terminal event.
            }
        });
    }
}
