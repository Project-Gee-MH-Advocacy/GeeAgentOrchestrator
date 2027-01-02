package com.projectgee.orchestration;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/** Coordinates one confirmed request. Share only when all adapters are thread-safe. */
public final class AgentOrchestrator {
    public enum Event { STARTED, READY, UNAVAILABLE, TIMED_OUT, CANCELLED, INTERRUPTED }

    public enum Stage { WORKER, LOOKUP, RETRY, DRAFT, CHECK }
    public enum StageResult { OK, REJECTED, INVALID, FAILED, TIMED_OUT, STOPPED }

    /** The caller confirms the selection, checks the topic mapping and retains the count preference. */
    public record Selection(int intent, List<Integer> topics, String style, String edition) {
        public Selection {
            topics = List.copyOf(topics);
        }

        @Override public final String toString() { return "Selection[redacted]"; }
    }

    /** An original reviewed passage, with a source key and one-based index such as GUIDE:1. */
    public record Passage(String id, String edition, String text) {
        @Override public final String toString() { return "Passage[redacted]"; }
    }

    public record Draft(List<String> segments, String ask, List<String> citations) {
        public Draft {
            segments = List.copyOf(segments);
            citations = List.copyOf(citations);
        }

        @Override public final String toString() { return "Draft[redacted]"; }
    }

    /**
     * Count factual claims and list each supporting passage ID once, even when claims share it.
     * The checker must independently validate the suggestion.
     */
    public record Verdict(boolean accepted, int supportedClaims, int totalClaims, List<String> passageIds) {
        public Verdict {
            passageIds = List.copyOf(passageIds);
        }

        @Override public final String toString() { return "Verdict[redacted]"; }
    }

    /** Only READY contains a draft and verdict. All other outcomes leave prepared guidance intact. */
    public record Result(Event outcome, Draft draft, Verdict verdict) {
        public Result {
            Objects.requireNonNull(outcome);
            if (outcome == Event.STARTED || (outcome == Event.READY
                    ? draft == null || verdict == null || !verdict.accepted()
                    : draft != null || verdict != null)) {
                throw new IllegalArgumentException("Invalid result shape");
            }
        }

        static Result fallback(Event outcome) {
            return new Result(outcome, null, null);
        }

        @Override public final String toString() { return "Result[" + outcome + "]"; }
    }

    @FunctionalInterface
    public interface Catalogue {
        /** Return only current, approved passages for this selection. The read must be local and idempotent. */
        List<Passage> lookup(Selection selection, Duration remaining) throws Exception;
    }

    @FunctionalInterface
    public interface Generator {
        /** Produce at most one candidate. Enforce the remaining budget in the underlying client. */
        Draft generate(Selection selection, List<Passage> evidence, Duration remaining) throws Exception;
    }

    @FunctionalInterface
    public interface Checker {
        /** Verify the candidate against the original material, with no automatic retries. */
        Verdict verify(Selection selection, List<Passage> evidence, Draft draft, Duration remaining) throws Exception;
    }

    @FunctionalInterface
    public interface Metrics {
        /** Increment a service counter synchronously in memory. Never perform I/O or wait for a flush. */
        void emit(Event event);

        /** Optional numeric diagnostics on the caller thread, just before the terminal event. */
        default void measure(Stage stage, StageResult result, long elapsedNanos) {}
    }

    /** Signals a retryable read of a local catalogue. Other failures are terminal. */
    public static final class TransientCatalogueException extends Exception {
        private static final long serialVersionUID = 1L;

        public TransientCatalogueException() {}

        public TransientCatalogueException(Throwable cause) {
            super(cause);
        }
    }

    private final ExecutorService workers;
    private final Catalogue catalogue;
    private final Generator generator;
    private final Checker checker;
    private final Metrics metrics;
    private final LongSupplier nanoTime;

    /** The caller owns this bounded pool and must shut it down when the service stops. */
    public static ExecutorService newWorkers(int concurrency) {
        return new ThreadPoolExecutor(concurrency, concurrency, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(concurrency), new ThreadPoolExecutor.AbortPolicy());
    }

    /** Use a dedicated, bounded executor that rejects overflow. Never run adapters on the calling thread. */
    public AgentOrchestrator(ExecutorService workers, Catalogue catalogue, Generator generator,
                             Checker checker, Metrics metrics) {
        this(workers, catalogue, generator, checker, metrics, System::nanoTime);
    }

    AgentOrchestrator(ExecutorService workers, Catalogue catalogue, Generator generator,
                      Checker checker, Metrics metrics, LongSupplier nanoTime) {
        this.workers = Objects.requireNonNull(workers);
        this.catalogue = Objects.requireNonNull(catalogue);
        this.generator = Objects.requireNonNull(generator);
        this.checker = Objects.requireNonNull(checker);
        this.metrics = Objects.requireNonNull(metrics);
        this.nanoTime = Objects.requireNonNull(nanoTime);
    }

    /**
     * Block up to one shared budget including queue time. A nonblocking, thread-safe cancellation
     * signal must stay true once triggered. Interrupting this thread also stops the attempt.
     */
    public Result run(Selection selection, Duration budget, BooleanSupplier cancelled) {
        long start = nanoTime.getAsLong();
        var timing = new StageTiming(nanoTime);
        emit(Event.STARTED);
        Result result;
        try {
            RequestBudget clock = new RequestBudget(start, budget, nanoTime, cancelled);
            clock.remaining();
            timing.deadline(start + budget.toNanos());
            result = Contracts.valid(selection)
                    ? execute(selection, clock, timing)
                    : Result.fallback(Event.UNAVAILABLE);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            result = Result.fallback(Event.INTERRUPTED);
        } catch (ExecutionException workerFailure) {
            result = failure(workerFailure.getCause());
        } catch (TimeoutException | RuntimeException rejected) {
            result = failure(rejected);
        }
        timing.report(result.outcome(), metrics);
        emit(result.outcome());
        return result;
    }

    private Result execute(Selection selection, RequestBudget clock, StageTiming timing)
            throws InterruptedException, ExecutionException, TimeoutException {
        timing.begin(Stage.WORKER);
        Future<Result> task;
        try {
            task = workers.submit(() -> {
                timing.end(StageResult.OK);
                return evaluate(selection, clock, timing);
            });
        } catch (RejectedExecutionException rejected) {
            timing.end(StageResult.REJECTED);
            throw rejected;
        }
        try {
            Result result = clock.await(task);
            clock.remaining();
            return result;
        } finally {
            // A client might ignore interruption. The closed budget also gates all later stages.
            clock.close();
            timing.seal();
            task.cancel(true);
        }
    }

    private Result evaluate(Selection selection, RequestBudget clock, StageTiming timing) throws Exception {
        List<Passage> evidence = lookup(selection, clock, timing);
        boolean current = Contracts.matches(selection, evidence);
        timing.end(current ? StageResult.OK : StageResult.INVALID);
        if (!current) {
            return Result.fallback(Event.UNAVAILABLE);
        }
        Duration remaining = clock.remaining();
        timing.begin(Stage.DRAFT);
        Draft draft = generator.generate(selection, evidence, remaining);
        boolean cited = Contracts.cites(draft, evidence);
        timing.end(cited ? StageResult.OK : StageResult.INVALID);
        if (!cited) {
            return Result.fallback(Event.UNAVAILABLE);
        }
        remaining = clock.remaining();
        timing.begin(Stage.CHECK);
        Verdict verdict = checker.verify(selection, evidence, draft, remaining);
        boolean covered = Contracts.covers(verdict, draft, evidence);
        timing.end(covered ? StageResult.OK : verdict != null && !verdict.accepted()
                ? StageResult.REJECTED : StageResult.INVALID);
        return covered
                ? new Result(Event.READY, draft, verdict)
                : Result.fallback(Event.UNAVAILABLE);
    }

    private List<Passage> lookup(Selection selection, RequestBudget clock, StageTiming timing) throws Exception {
        Duration remaining = clock.remaining();
        timing.begin(Stage.LOOKUP);
        try {
            return List.copyOf(catalogue.lookup(selection, remaining));
        } catch (TransientCatalogueException transientRead) {
            timing.end(StageResult.FAILED);
            Duration delay = Duration.ofMillis(ThreadLocalRandom.current().nextLong(5, 16));
            if (clock.remaining().compareTo(delay) <= 0) {
                throw transientRead;
            }
            TimeUnit.NANOSECONDS.sleep(delay.toNanos());
            remaining = clock.remaining();
            timing.begin(Stage.RETRY);
            return List.copyOf(catalogue.lookup(selection, remaining));
        }
    }

    private static Result failure(Throwable error) {
        if (error instanceof CancellationException) {
            return Result.fallback(Event.CANCELLED);
        }
        if (error instanceof TimeoutException) {
            return Result.fallback(Event.TIMED_OUT);
        }
        if (error instanceof InterruptedException) {
            return Result.fallback(Event.INTERRUPTED);
        }
        if (error instanceof Error fatal) {
            throw fatal;
        }
        return Result.fallback(Event.UNAVAILABLE);
    }

    private void emit(Event event) {
        try {
            metrics.emit(event);
        } catch (RuntimeException ignored) {
            // Service counters are best effort. A failed increment must never rerun the pipeline.
        }
    }
}
