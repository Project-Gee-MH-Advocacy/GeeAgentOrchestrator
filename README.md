# GeeAgentOrchestrator

[ProjectGee.com](https://projectgee.com/) · [How Gee works](https://projectgee.com/rights/how-it-works) · [Technical documentation](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation#readme) · [Request flow](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/README.md#request-flow)

Run one Java 21 answer attempt under a single deadline. The orchestrator coordinates retrieval, drafting
and verification. Only `READY` includes a draft and verdict. Every other outcome leaves the caller in
control of the prepared guidance.

[What happens after Send](#1-what-happens-after-send) · [Run the checks](#2-run-the-checks) ·
[Java contract](#3-java-contract) · [Failure and recovery](#4-failure-and-recovery) ·
[Engineering standards](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/documentation/standards/engineering.md)

> **Local verification** · Run `bash scripts/test.sh` with JDK 21.
>
> GitHub Actions is paused. Record the revision, commands and results in your review.
> Keep Actions disabled until the owner explicitly resumes it.

## 1. What happens after Send

In the private Java DEV agent, `GeeAgentBusinessLogicImpl` connects a catalogue, a simulated drafter and
a checker to this coordinator. The backend supplies the worker pool, deadline, cancellation signal and
metrics observer. The caller checks access and the selection before passing approved codes to `run`.

The [website source](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/README.md#java-and-bash-migration)
has a separate Java 21 gateway. It delegates Bedrock drafting to `gee-find-answer` and review to
`gee-fact-check`. A passing DEV test establishes the behaviour of the coordinator with fictional inputs.
Check the deployed revisions separately before attributing website behaviour to this library.

```mermaid
flowchart TD
    accTitle: One attempt shares one deadline
    accDescr: A local read can retry once. Drafting and verification run at most once. Every returned result closes the service attempt.
    A["Count STARTED"] --> B{"Valid selection and time left?"}
    B -->|Yes| C["Read current evidence"]
    C -->|First transient error| R["Wait 5–15 ms if time permits"]
    R --> C
    C -->|Current edition| D["Draft once"]
    D -->|Valid citations| E["Check against originals"]
    E --> F{"Full proof and still active?"}
    F -->|Yes| G["READY with draft and proof"]
    B -->|No| H["Outcome without text"]
    C -->|Stale or failed| H
    D -->|Invalid or failed| H
    E -->|Failed| H
    F -->|No| H
    G --> J["Count the first ending"]
    H --> J
```

[AgentOrchestrator](src/main/java/com/projectgee/orchestration/AgentOrchestrator.java) coordinates adapters.
[Contracts](src/main/java/com/projectgee/orchestration/Contracts.java) checks data at their boundaries.
[RequestBudget](src/main/java/com/projectgee/orchestration/RequestBudget.java) bounds queueing, reads, retry delay,
generation and checking together. Cancellation and timeout apply at every stage.

### Who decides whether the draft can leave the service?

| Boundary | Decision |
| --- | --- |
| Private `GeeRpcFormat` v1 | Does the decoded message match the expected schema? A valid audit may reject a claim. |
| Private `GeeAgentBusinessLogicImpl` | Which prompt and cited originals should the reviewer see? It passes all retrieved evidence to the Fact Checker. |
| [Fact Checker](https://github.com/Project-Gee-MH-Advocacy/GeeAgentFactChecker) | Does the original edition support each claim, including numbers and conditions? |
| This coordinator | Do the proof references cover exactly the citations, with time remaining and the request still active? |

The caller maps events to [service counters](https://github.com/Project-Gee-MH-Advocacy/GeeAgentTelemetry).
This library uses Java records and callbacks. Its standalone tests require no private packages,
credentials or live endpoints.

## 2. Run the checks

From the repository root, use Bash and JDK 21 as specified in
[.java-version](.java-version). The [test wrapper](scripts/test.sh) compiles with warnings treated as errors,
uses a temporary output directory and removes it on exit. No network or cloud account is needed.

```bash
bash scripts/test.sh
```

Expect the compiler version and `GeeAgentOrchestrator checks passed`. Any failed assertion exits nonzero.
The [suite](src/test/java/com/projectgee/orchestration/OrchestrationTest.java) uses a controlled clock and
latches to test blocked dependencies, timeouts, cancellation, overload and late replies without a live model.

**Worked example.** A fictional catalogue returns `GUIDE:1` in edition `may.1` for a question about the Blue Room.
The draft preserves the appointment condition and cites `GUIDE`. One verified claim with proof `GUIDE:1`
returns `READY`. Substitute `GUIDE:9` in the verdict and the coordinator returns `UNAVAILABLE` with no draft.
See `sharedDeadline` and `boundaries` in the suite.

**Two sources.** In `proofMustMatchCitations`, a draft cites `HOURS` and `GUIDE`. Proof from `GUIDE:1` and
`HOURS:1` passes in either order. Replacing `HOURS:1` with `GUIDE:2` leaves the hours claim without its cited
source, even when the checker reports two supported claims out of two. Adding uncited `MAP:1` also withholds
the reply. This test simulates an inconsistent checker to exercise the coordinator's source matching.
The Fact Checker verifies that each passage supports the wording of its claim.

## 3. Java contract

The public types are nested under `com.projectgee.orchestration.AgentOrchestrator`. Use a bounded worker pool
dedicated to these calls. `newWorkers(n)` allows n running tasks and n queued tasks. The owner must shut it down.
Call `run` from a separate thread. Inline executors, caller-runs policies and silent task rejection can violate deadlines.

| Input        | Contract                                                                                                                                                                                                         |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Selection    | Intent 0–8, one to eight distinct topic codes from 0–9999, style `next`, `plain`, `words` or `written`, edition up to 64 characters. Check code membership in the caller.                                        |
| Catalogue    | Resolve current approved local evidence only. Return one to 128 unique passages from up to seven sources. Each ID combines a source key and positive passage number. Each text is at most 720 Java string units. |
| Generator    | Draft one to twelve nonblank segments, at most 580 units joined with spaces. Supply a question ending in `?` within 195 units and one to three distinct source keys.                                             |
| Checker      | Verify each segment, qualifications, conflicts, numbers and suggestion safety independently. Accept only fully supported drafts. Return one to twelve factual claims and the proof IDs for all cited sources.    |
| Budget       | Positive `Duration` representable in nanoseconds. Adapters receive the time left and must set their client timeouts accordingly.                                                                                 |
| Cancellation | A nonblocking, thread-safe `BooleanSupplier` that stays true after cancellation. The coordinator checks before each dependency, during waits and before returning.                                               |

Collection arguments must be non-null and contain no null elements. Records defensively copy these values.
Validate decoded sizes before constructing records. The checker owns the content decision. The coordinator checks
the verdict shape and evidence references. A caller must still reject a result for an obsolete browser request.

## 4. Failure and recovery

If a worker fails during a poll, the caller checks for interruption, cancellation and an expired deadline
in that order before classifying the adapter failure. Fatal JVM errors still propagate.

| Result        | Cause                                                                       | Caller action                                                         |
| ------------- | --------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `READY`       | The accepted verdict covers all citations.                                  | Deliver the draft and proof only to the current request.              |
| `UNAVAILABLE` | Invalid selection, busy executor, dependency failure or unsupported answer. | Keep prepared help. Review invalid input, capacity or source edition. |
| `TIMED_OUT`   | The overall deadline or a dependency timeout expires.                       | Discard the late reply.                                               |
| `CANCELLED`   | The cancellation signal fires or a future is cancelled.                     | Leave the cleared request closed.                                     |
| `INTERRUPTED` | The caller or an adapter is interrupted.                                    | Stop work. Caller interruption preserves the thread flag.             |

Only a local `TransientCatalogueException` permits one retry, with 5–15 ms of jitter when time permits.
Generation and checking each run at most once. Disable redundant retries in external adapters.
The coordinator polls blocked work at intervals of at most 10 ms and requests interruption on exit.
A remote operation already accepted may still finish. A new paid request requires fresh reader confirmation.

`Metrics.emit` receives only `STARTED` before validation and one terminal event for a returned result.
Keep it an in-memory increment. Export aggregates off the request thread. Counter exceptions cannot trigger another
model call. Keep these service events separate from browser attempts. Do not log records, source IDs, text or raw errors.

An observer can also override `Metrics.measure(stage, result, elapsedNanos)`.
Existing event-only observers need no changes. The caller reports up to five steps just before
the ending. Worker time runs from submission to entry. Lookup and its one optional retry are
separate reads, excluding backoff. Draft and check include their local validation.
Only entered steps produce samples. A rejected submission reports a worker rejection.

An explicit negative verdict is `REJECTED`. Missing or inconsistent proof is `INVALID`.
An adapter error is `FAILED`. When a deadline or cancellation cuts a step short, the caller
freezes that step as `TIMED_OUT` or `STOPPED` before a late reply can change it.
The [timing tests](src/test/java/com/projectgee/orchestration/OrchestrationTest.java)
cover elapsed times, refused submissions, observer failure and a blocked generator.
To stop consuming these samples, keep only the original `emit` callback.

To change a limit, update [Contracts](src/main/java/com/projectgee/orchestration/Contracts.java), add passing and
failing boundary cases and run the suite. Verify the caller, prompt edition and checker together before release.
On regressions, disable the optional path, restore the previous compatible revisions and rerun the synthetic trace.
Report defects through repository issues with fictional inputs, the revision and the observed event sequence.
