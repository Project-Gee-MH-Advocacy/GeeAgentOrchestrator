package com.projectgee.orchestration;

import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/** Monotonic elapsed time prevents wall-clock corrections from increasing the request budget. */
final class RequestBudget {
    private static final long POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private final long start;
    private final long budgetNanos;
    private final LongSupplier nanoTime;
    private final BooleanSupplier cancelled;
    private volatile boolean closed;

    RequestBudget(long start, Duration budget, LongSupplier nanoTime, BooleanSupplier cancelled) {
        this.start = start;
        this.budgetNanos = budget.toNanos();
        this.nanoTime = nanoTime;
        this.cancelled = cancelled;
    }

    Duration remaining() throws InterruptedException, TimeoutException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException();
        }
        if (closed || cancelled.getAsBoolean()) {
            throw new CancellationException();
        }
        long elapsed = nanoTime.getAsLong() - start;
        if (elapsed < 0 || elapsed >= budgetNanos) {
            throw new TimeoutException();
        }
        return Duration.ofNanos(budgetNanos - elapsed);
    }

    AgentOrchestrator.Result await(Future<AgentOrchestrator.Result> task)
            throws TimeoutException, ExecutionException, InterruptedException {
        while (true) {
            long wait = Math.min(POLL_NANOS, remaining().toNanos());
            try {
                return task.get(wait, TimeUnit.NANOSECONDS);
            } catch (ExecutionException failure) {
                // A worker can fail between the pre-poll check and completion.
                // Preserve fatal errors, but let caller state win over a late adapter failure.
                if (!(failure.getCause() instanceof Error)) {
                    remaining();
                }
                throw failure;
            } catch (TimeoutException pollElapsed) {
                // Recheck cancellation and the original deadline even if an adapter is blocked.
            }
        }
    }

    void close() {
        closed = true;
    }
}
