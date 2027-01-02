package com.projectgee.orchestration;

import com.projectgee.orchestration.AgentOrchestrator.Catalogue;
import com.projectgee.orchestration.AgentOrchestrator.Checker;
import com.projectgee.orchestration.AgentOrchestrator.Draft;
import com.projectgee.orchestration.AgentOrchestrator.Event;
import com.projectgee.orchestration.AgentOrchestrator.Generator;
import com.projectgee.orchestration.AgentOrchestrator.Passage;
import com.projectgee.orchestration.AgentOrchestrator.Result;
import com.projectgee.orchestration.AgentOrchestrator.Selection;
import com.projectgee.orchestration.AgentOrchestrator.Stage;
import com.projectgee.orchestration.AgentOrchestrator.StageResult;
import com.projectgee.orchestration.AgentOrchestrator.TransientCatalogueException;
import com.projectgee.orchestration.AgentOrchestrator.Verdict;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public final class OrchestrationTest {
    private static final Selection CHOICE = new Selection(1, List.of(7), "plain", "may.1");
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private static final String FACT = "The Blue Room opens by appointment only.";
    private static final Passage GUIDE = new Passage("GUIDE:1", "may.1", FACT);
    private static final List<Passage> EVIDENCE = List.of(GUIDE);
    private static final Draft DRAFT = new Draft(List.of(FACT), "How can I book?", List.of("GUIDE"));
    private static final Verdict PASS = new Verdict(true, 1, 1, List.of(GUIDE.id()));

    private final ExecutorService workers = AgentOrchestrator.newWorkers(1);
    private final List<Event> events = new ArrayList<>();
    private final AtomicLong ticks = new AtomicLong();
    private final Catalogue catalogue = (s, d) -> EVIDENCE;
    private final Generator generator = (s, e, d) -> DRAFT;
    private final Checker checker = (s, e, a, d) -> PASS;

    public static void main(String[] args) throws Exception {
        OrchestrationTest suite = new OrchestrationTest();
        try {
            suite.sharedDeadline();
            suite.stageMeasurements();
            sealedTimingIgnoresLateStart();
            suite.workerFailureAtCompletion();
            suite.boundaries();
            suite.adapterFailures();
            contractLimits();
            suite.proofMustMatchCitations();
            suite.proofIdsMustBeDistinct();
            recordDiagnostics();
            suite.retryPolicy();
            suite.metricsFailure();
            suite.blockedWork(false);
            suite.blockedWork(true);
            suite.interruption();
            suite.overload();
        } finally {
            suite.workers.shutdownNow();
            check(suite.workers.awaitTermination(5, TimeUnit.SECONDS), "worker leaked");
        }
        System.out.println("GeeAgentOrchestrator checks passed");
    }

    private AgentOrchestrator service(Catalogue lookup, Generator generate, Checker verify) {
        return new AgentOrchestrator(workers, lookup, generate, verify, events::add, ticks::get);
    }

    private record Measurement(Stage stage, StageResult result, long nanos) {}

    private AgentOrchestrator measured(Catalogue lookup, Generator generate, Checker verify,
                                       List<Measurement> samples) {
        var observer = new AgentOrchestrator.Metrics() {
            @Override public void emit(Event event) { events.add(event); }

            @Override public void measure(Stage stage, StageResult result, long nanos) {
                check(events.equals(List.of(Event.STARTED)), "measurement after ending");
                samples.add(new Measurement(stage, result, nanos));
                if (stage == Stage.WORKER) throw new IllegalStateException("observer failed");
            }
        };
        return new AgentOrchestrator(workers, lookup, generate, verify, observer, ticks::get);
    }

    private void stageMeasurements() {
        var samples = new ArrayList<Measurement>();
        var reads = new AtomicInteger();
        var runner = measured((s, d) -> {
            ticks.addAndGet(11);
            if (reads.incrementAndGet() == 1) throw new TransientCatalogueException();
            return EVIDENCE;
        }, (s, e, d) -> {
            ticks.addAndGet(17);
            return DRAFT;
        }, (s, e, a, d) -> {
            ticks.addAndGet(23);
            return PASS;
        }, samples);
        expect(runner.run(CHOICE, BUDGET, () -> false), Event.READY);
        check(samples.equals(List.of(
                new Measurement(Stage.WORKER, StageResult.OK, 0),
                new Measurement(Stage.LOOKUP, StageResult.FAILED, 11),
                new Measurement(Stage.RETRY, StageResult.OK, 11),
                new Measurement(Stage.DRAFT, StageResult.OK, 17),
                new Measurement(Stage.CHECK, StageResult.OK, 23))), "retry or timing drift");
        samples.clear();
        expect(runner.run(CHOICE, BUDGET, () -> true), Event.CANCELLED);
        check(samples.isEmpty(), "no work before dispatch");
        expect(measured((s, d) -> List.of(), generator, checker, samples)
                .run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        check(samples.size() == 2 && samples.getLast().equals(
                new Measurement(Stage.LOOKUP, StageResult.INVALID, 0)), "missing evidence");
        samples.clear();
        expect(measured(catalogue, (s, e, d) -> null, checker, samples)
                .run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        check(samples.size() == 3 && samples.getLast().equals(
                new Measurement(Stage.DRAFT, StageResult.INVALID, 0)), "bad draft");
        samples.clear();
        expect(measured(catalogue, generator, (s, e, a, d) -> null, samples)
                .run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        check(samples.size() == 4 && samples.getLast().equals(
                new Measurement(Stage.CHECK, StageResult.INVALID, 0)), "absent verdict");
        samples.clear();
        var late = measured(catalogue, (s, e, d) -> {
            ticks.addAndGet(d.toNanos());
            return DRAFT;
        }, checker, samples);
        expect(late.run(CHOICE, BUDGET, () -> false), Event.TIMED_OUT);
        check(samples.size() == 3 && samples.getLast().equals(
                new Measurement(Stage.DRAFT, StageResult.TIMED_OUT, BUDGET.toNanos())), "deadline at return");
        for (var result : List.of(StageResult.INVALID, StageResult.REJECTED, StageResult.FAILED,
                StageResult.TIMED_OUT)) {
            samples.clear();
            var review = measured(catalogue, generator, (s, e, a, d) -> {
                if (result == StageResult.FAILED) throw new IllegalStateException();
                if (result == StageResult.TIMED_OUT) throw new TimeoutException();
                return new Verdict(result != StageResult.REJECTED, 0, 1, List.of());
            }, samples);
            expect(review.run(CHOICE, BUDGET, () -> false),
                    result == StageResult.TIMED_OUT ? Event.TIMED_OUT : Event.UNAVAILABLE);
            check(samples.size() == 4 && samples.getLast().equals(
                    new Measurement(Stage.CHECK, result, 0)), "checker classification");
        }
    }

    private static void sealedTimingIgnoresLateStart() {
        var clock = new AtomicLong();
        var timing = new StageTiming(clock::get);
        timing.begin(Stage.WORKER);
        clock.set(30);
        timing.seal();
        clock.set(50);
        timing.begin(Stage.LOOKUP);
        timing.end(StageResult.OK);
        var samples = new ArrayList<Measurement>();
        timing.report(Event.CANCELLED, new AgentOrchestrator.Metrics() {
            @Override public void emit(Event event) { throw new AssertionError(event); }
            @Override public void measure(Stage stage, StageResult result, long nanos) {
                samples.add(new Measurement(stage, result, nanos));
            }
        });
        check(samples.equals(List.of(new Measurement(Stage.WORKER, StageResult.STOPPED, 30))),
                "late start changed the cancelled stage");
    }

    private void sharedDeadline() {
        var runner = service((selection, time) -> {
            check(time.equals(BUDGET), "initial budget");
            ticks.addAndGet(TimeUnit.SECONDS.toNanos(1));
            return EVIDENCE;
        }, (selection, evidence, time) -> {
            check(time.equals(Duration.ofSeconds(4)), "generation budget");
            ticks.addAndGet(TimeUnit.SECONDS.toNanos(1));
            return DRAFT;
        }, (selection, evidence, draft, time) -> {
            check(time.equals(Duration.ofSeconds(3)), "audit budget");
            check(evidence.equals(EVIDENCE) && draft.equals(DRAFT), "audit input");
            return PASS;
        });
        expect(runner.run(CHOICE, BUDGET, () -> false), Event.READY);
        expect(runner.run(CHOICE, Duration.ZERO, () -> false), Event.TIMED_OUT);
        expect(runner.run(CHOICE, BUDGET, () -> true), Event.CANCELLED);
    }

    private void workerFailureAtCompletion() throws Exception {
        AtomicBoolean cancelled = new AtomicBoolean();
        var clock = new RequestBudget(ticks.get(), BUDGET, ticks::get, cancelled::get);
        try {
            clock.await(failureDuringPoll(() -> ticks.addAndGet(BUDGET.toNanos())));
            throw new AssertionError("missed deadline");
        } catch (TimeoutException expected) {
            // The adapter failed exactly at the deadline.
        }
        clock = new RequestBudget(ticks.get(), BUDGET, ticks::get, cancelled::get);
        try {
            clock.await(failureDuringPoll(() -> cancelled.set(true)));
            throw new AssertionError("missed cancellation");
        } catch (CancellationException expected) {
            // Cancellation became visible before retrieval of the failed result.
        }
        clock = new RequestBudget(ticks.get(), BUDGET, ticks::get, () -> false);
        try {
            clock.await(failureDuringPoll(() -> Thread.currentThread().interrupt()));
            throw new AssertionError("missed interruption");
        } catch (InterruptedException expected) {
            check(Thread.interrupted(), "caller interrupt flag lost");
        }
    }

    // Inject a state change after the initial poll check, without a scheduling race.
    private static CompletableFuture<Result> failureDuringPoll(Runnable change) {
        return new CompletableFuture<Result>() {
            @Override
            public Result get(long timeout, TimeUnit unit) throws ExecutionException {
                change.run();
                throw new ExecutionException(new IllegalStateException("adapter failed"));
            }
        };
    }

    private void boundaries() {
        Generator forbidden = (s, e, d) -> { throw new AssertionError("unexpected generation"); };
        Checker noAudit = (s, e, a, d) -> { throw new AssertionError("unexpected audit"); };
        var invalid = service((s, d) -> { throw new AssertionError("unexpected lookup"); }, forbidden, noAudit);
        for (Selection bad : List.of(
                new Selection(0, List.of(1, 1), "plain", "may.1"),
                new Selection(9, List.of(1), "plain", "may.1"),
                new Selection(1, List.of(), "plain", "may.1"),
                new Selection(1, List.of(1), "unknown", "may.1"))) {
            expect(invalid.run(bad, BUDGET, () -> false), Event.UNAVAILABLE);
        }
        for (List<Passage> bad : List.of(List.<Passage>of(), List.of(GUIDE, GUIDE),
                List.of(new Passage("GUIDE:1", "old", FACT)), List.of(new Passage("GUIDE", "may.1", FACT)))) {
            expect(service((s, d) -> bad, forbidden, noAudit).run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        }
        for (List<String> bad : List.of(List.<String>of(), List.of("OTHER"), List.of("GUIDE", "GUIDE"))) {
            var runner = service(catalogue, (s, e, d) -> new Draft(DRAFT.segments(), DRAFT.ask(), bad), noAudit);
            expect(runner.run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        }
        for (Verdict bad : List.of(new Verdict(false, 1, 1, List.of(GUIDE.id())),
                new Verdict(true, 1, 2, List.of(GUIDE.id())), new Verdict(true, 1, 1, List.of("GUIDE:9")),
                new Verdict(true, 0, 0, List.of()))) {
            var runner = service(catalogue, generator, (s, e, a, d) -> bad);
            expect(runner.run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        }
    }

    private void adapterFailures() throws Exception {
        try {
            new RequestBudget(1, BUDGET, () -> 0, () -> false).remaining();
            throw new AssertionError("backwards time accepted");
        } catch (TimeoutException expected) {
            // A clock correction cannot extend the budget.
        }
        var interrupted = service((s, d) -> { throw new InterruptedException(); }, generator, checker);
        expect(interrupted.run(CHOICE, BUDGET, () -> false), Event.INTERRUPTED);
        check(!Thread.currentThread().isInterrupted(), "worker interrupted the caller");
        var fatal = new AssertionError("worker failure");
        var broken = service((s, d) -> { throw fatal; }, generator, checker);
        try {
            broken.run(CHOICE, BUDGET, () -> false);
            throw new AssertionError("fatal error swallowed");
        } catch (AssertionError error) {
            check(error == fatal, "wrong error");
            check(events.equals(List.of(Event.STARTED)), "false ending reported");
            events.clear();
        }
        var cause = new IllegalStateException();
        check(new TransientCatalogueException(cause).getCause() == cause, "cause lost");
    }

    private static void contractLimits() {
        check(!Contracts.valid(null), "missing selection");
        for (var invalid : List.of(
                new Selection(-1, List.of(1), "plain", "v1"),
                new Selection(1, List.of(-1), "plain", "v1"),
                new Selection(1, List.of(10000), "plain", "v1"),
                new Selection(1, List.of(1,2,3,4,5,6,7,8,9), "plain", "v1"),
                new Selection(1, List.of(1), null, "v1"),
                new Selection(1, List.of(1), "plain", null),
                new Selection(1, List.of(1), "plain", "-bad"))) {
            check(!Contracts.valid(invalid), "bad selection accepted");
        }
        check(Contracts.valid(new Selection(8, List.of(0, 9999), "plain", "v1")), "inclusive limits");
        var sources = java.util.stream.IntStream.range(0, 8)
                .mapToObj(i -> new Passage("S" + i + ":1", CHOICE.edition(), FACT)).toList();
        check(Contracts.matches(CHOICE, sources.subList(0, 7)), "seven sources rejected");
        check(!Contracts.matches(CHOICE, sources), "eight sources accepted");
        check(!Contracts.matches(CHOICE, java.util.Collections.nCopies(129, GUIDE)), "oversize evidence");
        check(!Contracts.matches(CHOICE, List.of(new Passage(null, CHOICE.edition(), FACT))), "no id");
        for (String bad : new String[] {null, " ", "x".repeat(721)}) {
            check(!Contracts.matches(CHOICE, List.of(new Passage(GUIDE.id(), CHOICE.edition(), bad))), "bad text");
        }
        check(!Contracts.cites(null, EVIDENCE), "no draft");
        for (List<String> invalid : List.of(List.<String>of(), java.util.Collections.nCopies(13, FACT),
                List.of(" "), List.of("x".repeat(579), "x"))) {
            check(!Contracts.cites(new Draft(invalid, DRAFT.ask(), DRAFT.citations()), EVIDENCE), "bad segments");
        }
        for (String ask : List.of(" ", "No question")) {
            check(!Contracts.cites(new Draft(DRAFT.segments(), ask, DRAFT.citations()), EVIDENCE), "bad ask");
        }
        check(!Contracts.covers(null, DRAFT, EVIDENCE), "no verdict");
        for (var invalid : List.of(new Verdict(true, 13, 13, PASS.passageIds()),
                new Verdict(true, 1, 1, List.of()), new Verdict(true, 1, 1, List.of("GUIDE:1", "GUIDE:2")))) {
            check(!Contracts.covers(invalid, DRAFT, EVIDENCE), "bad proof");
        }
        rejectResult(Event.STARTED, null, null);
        rejectResult(Event.READY, null, PASS);
        rejectResult(Event.READY, DRAFT, null);
        rejectResult(Event.READY, DRAFT, new Verdict(false, 0, 1, List.of()));
        rejectResult(Event.CANCELLED, DRAFT, null);
        rejectResult(Event.UNAVAILABLE, null, PASS);
    }

    private static void rejectResult(Event outcome, Draft draft, Verdict verdict) {
        try {
            new Result(outcome, draft, verdict);
            throw new AssertionError("invalid result accepted");
        } catch (IllegalArgumentException expected) {
            check("Invalid result shape".equals(expected.getMessage()), "unexpected rejection");
        }
    }

    private void proofMustMatchCitations() {
        var entrance = new Passage("GUIDE:2", CHOICE.edition(), "Use the north entrance.");
        var hours = new Passage("HOURS:1", CHOICE.edition(), "The Blue Room opens on Saturdays.");
        var map = new Passage("MAP:1", CHOICE.edition(), "The Blue Room is upstairs.");
        var originals = List.of(GUIDE, entrance, hours, map);
        var draft = new Draft(List.of(FACT, hours.text()), DRAFT.ask(), List.of("HOURS", "GUIDE"));
        Catalogue lookup = (selection, time) -> originals;
        Generator generate = (selection, evidence, time) -> draft;

        // Citation order need not match the order in which claims are verified.
        var proof = new Verdict(true, 2, 2, List.of(GUIDE.id(), hours.id()));
        var valid = service(lookup, generate, (s, e, a, d) -> proof);
        Result answer = valid.run(CHOICE, BUDGET, () -> false);
        check(answer.equals(new Result(Event.READY, draft, proof)), "lost valid multi-source answer");
        check(events.equals(List.of(Event.STARTED, Event.READY)), "incorrect multi-source counters");
        events.clear();

        // Each ID exists in the original edition. Even unanimous counts cannot excuse a missing
        // cited source, a substituted source or an extra source the reader would never see.
        for (List<String> mismatched : List.of(List.of(GUIDE.id(), entrance.id()),
                List.of(GUIDE.id(), map.id()), List.of(GUIDE.id(), hours.id(), map.id()))) {
            int count = mismatched.size();
            Checker inconsistent = (s, e, a, d) -> new Verdict(true, count, count, mismatched);
            var runner = service(lookup, generate, inconsistent);
            expect(runner.run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        }
    }

    private void proofIdsMustBeDistinct() {
        var choice = new Selection(1, List.of(1), "plain", "v1");
        var passage = new Passage("LIB:1", "v1", "The library opens at noon. Entry is free.");
        var draft = new Draft(List.of("The library opens at noon.", "Entry is free."), "Which day?", List.of("LIB"));
        Catalogue lookup = (s, d) -> List.of(passage);
        Generator generate = (s, e, d) -> draft;

        // Two supported claims can share a single proof reference.
        var shared = new Verdict(true, 2, 2, List.of("LIB:1"));
        var result = service(lookup, generate, (s, e, a, d) -> shared).run(choice, BUDGET, () -> false);
        check(result.equals(new Result(Event.READY, draft, shared)), "shared passage rejected");
        check(events.equals(List.of(Event.STARTED, Event.READY)), "incorrect shared proof counters");
        events.clear();

        var originals = List.of(passage, new Passage("LIB:2", "v1", "Entry is free."));
        var distinct = List.of("LIB:1", "LIB:2");
        check(Contracts.covers(new Verdict(true, 2, 2, distinct), draft, originals), "same source rejected");
        check(!Contracts.covers(new Verdict(true, 1, 1, distinct), draft, originals), "excess proof accepted");

        for (String extra : List.of("LIB:1", "LIB:9")) {
            var samples = new ArrayList<Measurement>();
            var invalid = new Verdict(true, 2, 2, List.of("LIB:1", extra));
            var runner = measured(lookup, generate, (s, e, a, d) -> invalid, samples);
            expect(runner.run(choice, BUDGET, () -> false), Event.UNAVAILABLE);
            check(samples.getLast().equals(new Measurement(Stage.CHECK, StageResult.INVALID, 0)),
                    "duplicate or unknown proof misclassified");
        }
    }

    private static void recordDiagnostics() {
        var choice = new Selection(1, List.of(1), "plain", "synthetic-edition");
        var passage = new Passage("SYNTHETIC:1", choice.edition(), "Synthetic evidence.");
        var draft = new Draft(List.of("Synthetic answer."), "Synthetic question?", List.of("SYNTHETIC"));
        var verdict = new Verdict(true, 1, 1, List.of(passage.id()));
        var result = new Result(Event.READY, draft, verdict);
        check(choice.toString().equals("Selection[redacted]"), "selection exposed");
        check(passage.toString().equals("Passage[redacted]"), "passage exposed");
        check(draft.toString().equals("Draft[redacted]"), "draft exposed");
        check(verdict.toString().equals("Verdict[redacted]"), "proof exposed");
        check(result.toString().equals("Result[READY]"), "answer exposed");
        check(Result.fallback(Event.UNAVAILABLE).toString().equals("Result[UNAVAILABLE]"), "outcome lost");
        check(passage.text().equals("Synthetic evidence.") && result.draft().ask().equals("Synthetic question?")
                && result.draft().segments().equals(List.of("Synthetic answer."))
                && result.verdict().passageIds().equals(List.of("SYNTHETIC:1")), "record contents changed");
        check(!result.equals(new Result(Event.READY, DRAFT, PASS)), "redaction changed value equality");
    }

    private void retryPolicy() {
        AtomicInteger lookups = new AtomicInteger();
        var runner = service((s, d) -> {
            if (lookups.getAndIncrement() == 0) {
                throw new TransientCatalogueException();
            }
            return EVIDENCE;
        }, generator, checker);
        expect(runner.run(CHOICE, BUDGET, () -> false), Event.READY);
        check(lookups.get() == 2, "one transient retry");
        lookups.set(0);
        var offline = service((s, d) -> {
            lookups.incrementAndGet();
            throw new TransientCatalogueException();
        }, generator, checker);
        expect(offline.run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        check(lookups.get() == 2, "bounded retry");
        expect(offline.run(CHOICE, Duration.ofMillis(1), () -> false), Event.UNAVAILABLE);
        check(lookups.get() == 3, "backoff would exceed budget");
        var external = new AtomicInteger();
        var failed = service(catalogue, (s, e, d) -> {
            external.incrementAndGet();
            throw new TransientCatalogueException();
        }, checker);
        expect(failed.run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
        var timedOut = service(catalogue, generator, (s, e, a, d) -> {
            external.incrementAndGet();
            throw new TimeoutException();
        });
        expect(timedOut.run(CHOICE, BUDGET, () -> false), Event.TIMED_OUT);
        check(external.get() == 2, "generation and audit may each run only once");
    }

    private void metricsFailure() {
        var runner = new AgentOrchestrator(workers, catalogue, generator, checker, event -> {
            events.add(event);
            throw new IllegalStateException();
        });
        expect(runner.run(CHOICE, BUDGET, () -> false), Event.READY);
    }

    private void blockedWork(boolean cancel) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean checked = new AtomicBoolean();
        var samples = new ArrayList<Measurement>();
        var runner = measured(catalogue, (s, e, d) -> {
            entered.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                // Simulate a dependency that still returns an answer after interruption.
            }
            return DRAFT;
        }, (s, e, a, d) -> {
            checked.set(true);
            return PASS;
        }, samples);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            var pending = caller.submit(() -> runner.run(CHOICE, BUDGET, cancelled::get));
            check(entered.await(5, TimeUnit.SECONDS), "generation never started");
            if (cancel) {
                cancelled.set(true);
            } else {
                ticks.addAndGet(BUDGET.toNanos());
            }
            expect(pending.get(3, TimeUnit.SECONDS), cancel ? Event.CANCELLED : Event.TIMED_OUT);
        } finally {
            release.countDown();
            caller.shutdownNow();
        }
        workers.submit(() -> {}).get(5, TimeUnit.SECONDS);
        check(!checked.get() && events.isEmpty(), "late generation triggered more work");
        check(samples.size() == 3 && samples.getLast().equals(new Measurement(Stage.DRAFT,
                cancel ? StageResult.STOPPED : StageResult.TIMED_OUT, cancel ? 0 : BUDGET.toNanos())),
                "late reply overwrote blocked stage");
    }

    private void interruption() {
        Thread.currentThread().interrupt();
        Result stopped = service(catalogue, generator, checker).run(CHOICE, BUDGET, () -> false);
        check(Thread.interrupted(), "lost caller interruption");
        expect(stopped, Event.INTERRUPTED);
    }

    private void overload() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var first = workers.submit(() -> {
            entered.countDown();
            return release.await(5, TimeUnit.SECONDS);
        });
        try {
            check(entered.await(5, TimeUnit.SECONDS), "pool never started");
            workers.submit(() -> {});
            var samples = new ArrayList<Measurement>();
            expect(measured(catalogue, generator, checker, samples).run(CHOICE, BUDGET, () -> false), Event.UNAVAILABLE);
            check(samples.equals(List.of(new Measurement(Stage.WORKER, StageResult.REJECTED, 0))),
                    "rejected dispatch reported work");
        } finally {
            release.countDown();
        }
        check(first.get(5, TimeUnit.SECONDS), "pool remained saturated");
    }

    private void expect(Result result, Event expected) {
        check(result.outcome() == expected, "wrong outcome for " + expected);
        check(events.equals(List.of(Event.STARTED, expected)), "incorrect service counters");
        events.clear();
        if (expected == Event.READY) {
            check(DRAFT.equals(result.draft()) && PASS.equals(result.verdict()), "answer changed");
        } else {
            check(result.draft() == null && result.verdict() == null, "withheld content leaked");
        }
    }

    private static void check(boolean condition, String reason) {
        if (!condition) {
            throw new AssertionError(reason);
        }
    }
}
