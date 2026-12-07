# TaskProbe --- Project Specification & Agent Execution Brief

**Document type:** Product Requirements + Technical Design +
Implementation Plan\
**Project:** `taskprobe`\
**Status:** Proposed / v0.1.0 planning baseline\
**Primary language:** Python 3.11+\
**License:** MIT (proposed)\
**Package target:** PyPI\
**Primary audience:** Python backend engineers building asynchronous
workers and background-task systems

------------------------------------------------------------------------

# Part I --- Product Definition

## 1. Executive summary

TaskProbe is an open-source Python testing library for validating the
correctness and resilience of asynchronous background workers.

It helps developers test what happens when tasks are retried, cancelled,
delayed, timed out, executed concurrently, interrupted at critical
lifecycle points, or delivered more than once.

TaskProbe is a **testing framework**, not a task queue, worker runtime,
message broker, workflow engine, or production orchestration platform.
It should test application code and supported worker integrations
without attempting to replace Celery, Dramatiq, RQ, ARQ, Taskiq, Redis
Streams, RabbitMQ, or Kafka.

### One-line description

> Deterministic testing for asynchronous workers: inject failures,
> control time, explore concurrency, and verify recovery and side-effect
> correctness.

### Proposed tagline

> Find worker failures in tests, not in production.

## 2. Problem statement

Background workers are difficult to test beyond the happy path. Common
failure scenarios include:

-   A worker crashes after performing a side effect but before
    acknowledging a task.
-   A task is delivered more than once.
-   A retry happens too early, too late, or indefinitely.
-   Cancellation occurs while a task is awaiting I/O.
-   A timeout leaves resources or state inconsistent.
-   Multiple workers race to process the same logical task.
-   A lock expires while work is still in progress.
-   A worker is restarted and receives a task again.
-   A task partially completes and then fails.
-   Time-dependent behavior requires slow, flaky tests based on real
    sleeps.

Teams often write custom test harnesses for these cases. Those harnesses
are difficult to reuse, maintain, and make deterministic.

TaskProbe should provide reusable primitives to construct these
scenarios and assert observable outcomes.

## 3. Product goals

### Primary goals

1.  Make asynchronous worker behavior testable with a concise Python
    API.
2.  Provide deterministic control over task execution order where
    possible.
3.  Inject failures at explicit lifecycle checkpoints.
4.  Test retries, cancellation, timeout handling, and recovery.
5.  Detect duplicate side effects and missing task outcomes through
    explicit test instrumentation.
6.  Provide concurrency-testing primitives for race-sensitive code.
7.  Provide virtual-time facilities for retry/backoff and timeout tests.
8.  Integrate naturally with `pytest` and `asyncio`.
9.  Keep the core lightweight and independent of external brokers.
10. Offer optional adapters for real worker frameworks and brokers.

### Secondary goals

-   Produce useful structured test reports.
-   Support replayable scenario descriptions where deterministic replay
    is technically possible.
-   Offer extension points for custom task runners, fault types,
    observers, and assertions.
-   Make the project approachable for maintainers and contributors.

## 4. Non-goals

TaskProbe will NOT:

-   Run production background jobs.
-   Replace a task queue or message broker.
-   Provide distributed consensus or distributed locking.
-   Guarantee exactly-once execution or exactly-once business effects.
-   Claim to reproduce every operating-system process crash in an
    in-process test.
-   Automatically infer all side effects made by arbitrary application
    code.
-   Replace load-testing, chaos-engineering, or production observability
    platforms.
-   Require Redis, Docker, or a broker for basic unit tests.
-   Promise deterministic scheduling for arbitrary external I/O or
    uncontrolled third-party code.

The documentation must distinguish simulated faults from real
process/container failures.

## 5. Target users and use cases

-   FastAPI and other Python backend developers using background
    workers.
-   Teams implementing retry and idempotency logic.
-   Developers building event-driven services.
-   Maintainers of Python task-processing libraries.
-   Engineers validating concurrency limits, cancellation, and timeout
    behavior.

Representative use cases:

1.  Verify a task retries after a transient exception.
2.  Verify a task does not repeat a business side effect after
    redelivery.
3.  Verify cancellation propagates and cleanup executes.
4.  Verify a concurrency limit is respected.
5.  Verify a lock or lease expiration edge case.
6.  Verify a task eventually reaches a terminal state.
7.  Verify a worker can recover after a simulated interruption.
8.  Verify backoff behavior without real waiting.

------------------------------------------------------------------------

# Part II --- Product Principles

## 6. Core design principles

### 6.1 Core-first architecture

The core package must work without Redis, Docker, or any broker. Broker
and framework integrations are optional packages or extras.

### 6.2 Explicit instrumentation

TaskProbe must not pretend it can observe arbitrary external side
effects. Side effects must be recorded through explicit probes,
callbacks, wrappers, or adapter-provided instrumentation.

### 6.3 Determinism by design

Use controlled scheduling, explicit synchronization points, seeded
randomness where applicable, and virtual time. Do not rely on arbitrary
`asyncio.sleep()` calls to coordinate tests.

### 6.4 Async-native, not async-only

The initial focus is `asyncio`. Synchronous helper APIs may be provided
where useful, but the core execution model should be explicit and
consistent.

### 6.5 Small public API

Keep public concepts limited and stable. Internal implementation details
should remain private until proven necessary.

### 6.6 Honest guarantees

Document what the framework simulates, what it observes, and what it
cannot guarantee.

### 6.7 Adapter isolation

The core must not import optional integration dependencies at import
time.

------------------------------------------------------------------------

# Part III --- User Experience and API

## 7. Proposed user experience

The following is an illustrative target API, not a pre-existing
implementation. The agent must refine it against the architecture and
tests before committing to it.

``` python
import pytest

from taskprobe import WorkerScenario, Fault


@pytest.mark.asyncio
async def test_payment_worker_recovers_after_redelivery():
    scenario = WorkerScenario(payment_worker)

    scenario.enqueue({
        "payment_id": "p-100",
        "amount": 100,
    })

    scenario.fail_at(
        "before_ack",
        Fault.crash(),
    )

    result = await scenario.run()

    assert result.recovered
    assert result.delivery_count == 2
    assert result.effect_count("charge-created") == 1
```

Another illustrative test:

``` python
from taskprobe import WorkerScenario, Fault, VirtualClock


async def test_retry_backoff():
    clock = VirtualClock()
    scenario = WorkerScenario(
        flaky_worker,
        clock=clock,
        max_attempts=3,
    )

    scenario.fail_next_attempts(2)

    result = await scenario.run()

    assert result.completed
    assert result.attempt_count == 3
    assert result.retry_delays == [1.0, 2.0]
```

The API must not imply that TaskProbe can force a real broker
acknowledgement unless an adapter owns and controls that acknowledgement
path.

## 8. Proposed public concepts

Keep the first public API focused:

-   `WorkerScenario`: configure and execute a worker test scenario.
-   `Fault`: describe a supported injected fault.
-   `VirtualClock`: control test time.
-   `Probe`: record observable execution events and side effects.
-   `ScenarioResult`: immutable or read-only summary of a run.
-   `expect`: optional assertion helper namespace, only if it materially
    improves usability.
-   `pytest` fixtures/plugin: convenient test integration.

Possible methods (subject to API review):

-   `scenario.enqueue(payload, ...)`
-   `scenario.inject(fault, at=...)`
-   `scenario.fail_at(checkpoint, fault)`
-   `scenario.run(...)`
-   `scenario.advance_time(seconds)`
-   `scenario.record_effect(name, key=...)`
-   `result.effect_count(name)`
-   `result.attempt_count`
-   `result.delivery_count`
-   `result.timeline`

Avoid exposing a large DSL before real use cases validate it.

## 9. Lifecycle model

Use a documented lifecycle model, but do not force every worker
framework into the same state transitions if its semantics differ.

Suggested conceptual states:

``` text
CREATED
   |
ENQUEUED
   |
DELIVERED
   |
RUNNING
   |
   +------> RETRY_SCHEDULED ------> DELIVERED
   |
   +------> FAILED
   |
   +------> CANCELLED
   |
   +------> COMPLETED
```

Acknowledgement, lease release, visibility timeout, and broker-specific
delivery semantics should be represented by adapters or explicit
lifecycle events, not assumed to be universal states.

## 10. Fault model

Initial fault categories:

### Execution faults

-   Raise a configured exception at a checkpoint.
-   Abort/cancel an in-process task.
-   Pause execution at a synchronization point.
-   Inject a controlled delay.
-   Simulate timeout behavior through the clock/scheduler.

### Delivery faults

-   Duplicate delivery.
-   Redelivery after a simulated interruption.
-   Reorder a set of deliveries.
-   Drop a delivery in a simulated transport, only where the adapter can
    model it.

### Worker faults

-   Simulated worker interruption.
-   Worker unavailable during a selected interval.
-   Concurrency slot exhaustion.
-   Controlled worker restart in an adapter-managed test harness.

### Important distinction

An in-process exception or cancellation is not equivalent to killing an
operating-system process. A true process crash test requires a
subprocess/container integration and must be described as such.

## 11. Checkpoints

The core should define a small checkpoint protocol. Initial conceptual
checkpoints:

-   `before_execute`
-   `after_execute`
-   `before_effect`
-   `after_effect`
-   `before_ack`
-   `after_ack`
-   `before_retry`
-   `after_retry_scheduled`
-   `on_cancel`
-   `on_timeout`

Not every adapter can support every checkpoint. Adapters must declare
their supported capabilities. Unsupported checkpoints should fail
clearly rather than silently doing nothing.

------------------------------------------------------------------------

# Part IV --- Technical Architecture

## 12. High-level architecture

``` text
                    User Test / pytest
                           |
                           v
                    Public API Layer
                           |
                           v
                    Scenario Orchestrator
                           |
             +-------------+-------------+
             |             |             |
             v             v             v
        Scheduler       Fault Engine   Virtual Clock
             |             |             |
             +-------------+-------------+
                           |
                           v
                    Execution Runtime
                           |
             +-------------+-------------+
             |                           |
             v                           v
      Worker Runner                 Probe / Recorder
             |                           |
             v                           v
      Adapter Protocols             Event Timeline
             |
       +-----+------+
       |            |
       v            v
   asyncio       Optional integrations
                 Redis / frameworks
                           |
                           v
                    Result & Assertions
                           |
                           v
                  JSON / pytest report
```

## 13. Package structure

Use a `src/` layout.

``` text
taskprobe/
├── pyproject.toml
├── README.md
├── LICENSE
├── CHANGELOG.md
├── CONTRIBUTING.md
├── CODE_OF_CONDUCT.md
├── SECURITY.md
├── .gitignore
├── .pre-commit-config.yaml
├── docs/
│   ├── index.md
│   ├── getting-started.md
│   ├── concepts/
│   │   ├── lifecycle.md
│   │   ├── determinism.md
│   │   ├── fault-model.md
│   │   └── guarantees-and-limitations.md
│   ├── guides/
│   │   ├── retries.md
│   │   ├── idempotency.md
│   │   ├── cancellation.md
│   │   ├── timeouts.md
│   │   └── concurrency.md
│   └── integrations/
│       └── integration-template.md
├── src/
│   └── taskprobe/
│       ├── __init__.py
│       ├── py.typed
│       ├── _version.py
│       ├── exceptions.py
│       ├── types.py
│       ├── core/
│       │   ├── __init__.py
│       │   ├── scenario.py
│       │   ├── execution.py
│       │   ├── lifecycle.py
│       │   ├── scheduler.py
│       │   ├── checkpoints.py
│       │   └── context.py
│       ├── faults/
│       │   ├── __init__.py
│       │   ├── base.py
│       │   ├── execution.py
│       │   ├── delivery.py
│       │   └── worker.py
│       ├── clock/
│       │   ├── __init__.py
│       │   ├── protocol.py
│       │   ├── real.py
│       │   └── virtual.py
│       ├── concurrency/
│       │   ├── __init__.py
│       │   ├── coordinator.py
│       │   ├── barriers.py
│       │   └── limits.py
│       ├── probes/
│       │   ├── __init__.py
│       │   ├── recorder.py
│       │   ├── effects.py
│       │   └── timeline.py
│       ├── assertions/
│       │   ├── __init__.py
│       │   ├── execution.py
│       │   ├── recovery.py
│       │   └── effects.py
│       ├── adapters/
│       │   ├── __init__.py
│       │   ├── protocols.py
│       │   └── asyncio/
│       │       ├── __init__.py
│       │       └── runner.py
│       ├── pytest_plugin/
│       │   ├── __init__.py
│       │   └── fixtures.py
│       └── reporting/
│           ├── __init__.py
│           ├── models.py
│           └── json.py
├── tests/
│   ├── unit/
│   │   ├── core/
│   │   ├── faults/
│   │   ├── clock/
│   │   ├── concurrency/
│   │   └── probes/
│   ├── integration/
│   │   └── asyncio/
│   ├── contract/
│   ├── property/
│   └── conftest.py
├── examples/
│   ├── basic_worker.py
│   ├── retry_and_backoff.py
│   ├── idempotency.py
│   ├── cancellation.py
│   └── concurrency.py
└── .github/
    ├── workflows/
    │   ├── tests.yml
    │   ├── lint.yml
    │   └── publish.yml
    └── ISSUE_TEMPLATE/
```

Do not create empty packages simply to match this tree. Add modules when
their responsibility is implemented and tested. Keep the initial
implementation smaller if the design proves that some modules are
unnecessary.

## 14. Core abstractions and protocols

Prefer `typing.Protocol` for extension boundaries.

Potential interfaces:

``` python
from typing import Protocol, Any


class Clock(Protocol):
    def now(self) -> float: ...
    async def sleep(self, delay: float) -> None: ...


class WorkerRunner(Protocol):
    async def execute(self, payload: Any) -> Any: ...


class Fault(Protocol):
    async def apply(self, context: "ExecutionContext") -> None: ...


class Recorder(Protocol):
    def record(self, event: "ProbeEvent") -> None: ...
```

These are conceptual examples. The agent must decide whether methods
should be synchronous or asynchronous based on actual call paths, and
avoid unnecessary abstraction.

### Core responsibilities

-   Scenario configuration and validation.
-   Execution context and attempt identity.
-   Lifecycle event recording.
-   Checkpoint dispatch.
-   Controlled task scheduling.
-   Fault application.
-   Virtual-time coordination.
-   Result aggregation.

### Adapter responsibilities

-   Translate framework-specific task execution into core events.
-   Expose only checkpoints the integration can genuinely observe.
-   Model broker-specific delivery/acknowledgement semantics.
-   Manage integration test resources.
-   Declare adapter capabilities and limitations.

## 15. Deterministic scheduler requirements

This is a key differentiator and a technically difficult component.

The scheduler should:

-   Coordinate registered tasks and checkpoint waits.
-   Allow tests to release tasks in a controlled order.
-   Use explicit barriers/events instead of timing guesses.
-   Avoid relying on wall-clock sleeps for ordering.
-   Detect deadlocks and fail with useful diagnostics.
-   Record scheduling decisions in the scenario timeline.
-   Support seeded randomized exploration only as a later optional
    feature.

Do not claim full deterministic replay of arbitrary asyncio programs.
The guarantee should be limited to TaskProbe-controlled scheduling
points and instrumented operations.

## 16. Virtual clock requirements

The virtual clock should:

-   Implement a small clock protocol.
-   Maintain monotonic virtual time.
-   Support controlled advancement.
-   Wake registered sleepers when their deadlines are reached.
-   Work with retry/backoff and timeout logic that uses the injected
    clock.
-   Avoid monkey-patching global time functions.
-   Clearly document that code calling `time.sleep()` or unrelated
    real-time APIs is outside virtual-time control.

## 17. Probe and side-effect recording

TaskProbe cannot safely infer every side effect. Provide explicit
recording:

``` python
probe.record_effect(
    name="charge-created",
    key="payment:p-100",
)
```

The recorder can then expose assertions such as:

-   Count of a named effect.
-   Unique effect keys.
-   Duplicate effect keys.
-   Missing expected effects.
-   Ordering of observed effects.

Do not treat an in-memory probe as proof that an external database
transaction or payment provider performed exactly one operation. For
external effects, provide integration hooks and state the limits.

## 18. Result model

A `ScenarioResult` should provide:

-   Final status.
-   Task/attempt/delivery counts where applicable.
-   Recorded lifecycle events.
-   Faults injected and whether they were reached.
-   Retry schedule observed.
-   Recorded effects.
-   Worker-level outcomes.
-   Deadlock/timeout diagnostics.
-   Reproducibility metadata (seed, scenario configuration, version).

Results should be inspectable and serializable to JSON without
serializing arbitrary application objects or secrets.

------------------------------------------------------------------------

# Part V --- Testing and Quality

## 19. Test strategy

### Unit tests

Test every core component independently:

-   Lifecycle transitions.
-   Scenario validation.
-   Fault configuration.
-   Checkpoint dispatch.
-   Virtual clock.
-   Scheduler coordination.
-   Recorder behavior.
-   Result serialization.

### Integration tests

Test real asyncio tasks and worker functions, including:

-   Exception and retry.
-   Cancellation during await.
-   Timeout behavior.
-   Controlled concurrent execution.
-   Redelivery simulation.
-   Side-effect recording.
-   Recovery after injected failure.

### Property-based tests

Consider Hypothesis for invariants such as:

-   A terminal task state cannot transition back to running.
-   Attempt counters are monotonic.
-   Invalid configurations are rejected.
-   Result event ordering remains internally consistent.
-   Virtual clock never moves backwards.

### Contract tests

Every adapter must pass a shared contract suite for the capabilities it
claims to support.

### Flakiness requirements

-   No arbitrary sleeps as synchronization in tests.
-   No dependence on test execution order.
-   Use bounded timeouts to prevent hanging CI.
-   Ensure cancellation and background tasks are cleaned up.
-   Run tests repeatedly in CI for concurrency-sensitive components
    where practical.

## 20. Quality gates

Before a release:

-   All tests pass on supported Python versions.
-   Ruff lint and format checks pass.
-   Type checking passes.
-   Package builds successfully.
-   Package installs in a clean environment.
-   Public API imports work without optional dependencies.
-   Documentation examples execute.
-   No secrets or credentials are present.
-   License and dependency metadata are correct.
-   Compatibility and limitations are documented.

Suggested tools:

-   `pytest`
-   `pytest-asyncio`
-   `hypothesis` (optional development dependency)
-   `ruff`
-   `mypy` or `pyright`
-   `build`
-   `twine check`
-   `coverage`

------------------------------------------------------------------------

# Part VI --- Roadmap

## 21. Phased implementation plan

### Phase 0 --- Research and API validation

Deliverables:

-   Review existing tools and projects to avoid duplicating them.
-   Write a short competitive analysis.
-   Validate the problem with 3--5 concrete worker scenarios.
-   Finalize the smallest viable public API.
-   Define explicit guarantees and non-goals.

Exit criteria:

-   The API can express the selected initial use cases.
-   Every advertised feature has a testable definition.
-   The project has a clear differentiation.

### Phase 1 --- Minimal async testing core

Implement:

-   Package skeleton and packaging metadata.
-   `WorkerScenario`.
-   Basic asyncio runner.
-   Execution context.
-   Lifecycle events.
-   Probe/recorder.
-   Basic `ScenarioResult`.
-   Basic assertions.

Exit criteria:

-   A developer can run and inspect a worker scenario without Redis or
    Docker.
-   Unit and integration tests cover the supported path.

### Phase 2 --- Fault injection and recovery

Implement:

-   Configured exception injection.
-   Controlled cancellation.
-   Controlled delay.
-   Timeout simulation.
-   Lifecycle checkpoints.
-   Retry observation.
-   Redelivery simulation where the runner can model it.

Exit criteria:

-   Tests can inject a fault at a documented checkpoint.
-   Results show what happened and why.
-   Unsupported fault/checkpoint combinations fail clearly.

### Phase 3 --- Virtual time and deterministic coordination

Implement:

-   Clock protocol.
-   Virtual clock.
-   Sleep registration and advancement.
-   Scheduler barriers.
-   Controlled checkpoint release.
-   Deadlock diagnostics.

Exit criteria:

-   Backoff and timeout tests do not require real waiting.
-   Concurrency tests can coordinate execution without arbitrary sleeps.

### Phase 4 --- pytest integration and reporting

Implement:

-   pytest fixtures/plugin.
-   Useful assertion messages.
-   JSON report export.
-   Timeline output.
-   Example projects and tutorials.

Exit criteria:

-   Installation and first test are documented in a short
    getting-started guide.
-   Failures are understandable without debugging TaskProbe internals.

### Phase 5 --- First external integration

Choose one integration only after the core is stable. Candidate order:

1.  A minimal adapter for a widely used Python worker/task framework,
    selected after research.
2.  Redis Streams adapter if the adapter can genuinely control and
    observe relevant delivery/acknowledgement behavior.
3.  Additional integrations only after the adapter contract is stable.

Do not implement Celery, Redis, RabbitMQ, Kafka, ARQ, Dramatiq, and
Taskiq simultaneously.

Exit criteria:

-   Adapter capability matrix is documented.
-   Shared contract tests pass.
-   Integration dependencies remain optional.

### Phase 6 --- v0.1.0 public release

Deliverables:

-   Stable minimal API.
-   README with problem, quick start, and limitations.
-   Documentation.
-   Examples.
-   CI. 
-   MIT license.
-   Contribution and security policies.
-   Changelog.
-   PyPI package.
-   GitHub release with known limitations.

### Later roadmap (not v0.1.0 commitments)

-   Subprocess-based crash testing.
-   Container integration.
-   More worker framework adapters.
-   Seeded schedule exploration.
-   Hypothesis strategies.
-   Rich HTML reports.
-   Distributed integration test helpers.
-   Performance benchmarks for TaskProbe overhead.

------------------------------------------------------------------------

# Part VII --- Repository and Community

## 22. README structure

The README should be concise and developer-oriented:

1.  Project name and tagline.
2.  One-paragraph explanation.
3.  Why TaskProbe exists.
4.  Minimal example.
5.  Supported features.
6.  What is and is not deterministic.
7.  Installation.
8.  Documentation link.
9.  Adapter support and capability table.
10. Roadmap.
11. Contributing.
12. License.

Do not claim compatibility with a framework until an integration test
suite proves it.

## 23. Open-source standards

Include:

-   MIT license (unless a deliberate alternative is chosen).
-   `CONTRIBUTING.md`.
-   `CODE_OF_CONDUCT.md`.
-   `SECURITY.md`.
-   Issue templates.
-   Pull request template.
-   Versioning policy.
-   Changelog.
-   GitHub Actions for tests, lint, type checks, and release.
-   Clear support policy for Python versions.

## 24. Success metrics

Initial project success should be measured by engineering quality, not
GitHub stars alone.

-   A new user can install and run the first test in under ten minutes.
-   The core works without external infrastructure.
-   At least five realistic failure scenarios are covered.
-   Concurrency-sensitive tests are repeatable.
-   Public API is typed and documented.
-   A contributor can add a fault or adapter using documented extension
    points.
-   The first release has no known critical correctness defects.

------------------------------------------------------------------------

# Part VIII --- Risks and Technical Decisions

## 25. Main risks

### Risk: Scope becomes too broad

Mitigation: v0.1.0 focuses on asyncio workers and a small set of
deterministic in-process scenarios. One external adapter at most.

### Risk: False claims about exactly-once behavior

Mitigation: distinguish delivery count, execution attempts, and recorded
business effects. Explain idempotency and external transaction
boundaries.

### Risk: Determinism is overstated

Mitigation: define deterministic guarantees narrowly around
TaskProbe-controlled checkpoints, virtual time, and instrumented
operations.

### Risk: Testing a simulated crash is mistaken for testing a real process crash

Mitigation: name simulation modes accurately; reserve
subprocess/container crash testing for a later phase.

### Risk: Abstractions are designed before use cases

Mitigation: build tests and examples first, then extract protocols when
multiple implementations or real extension needs justify them.

### Risk: Adapter complexity dominates the core

Mitigation: keep adapters optional and capability-driven. The core must
remain useful alone.

## 26. Decisions that must be validated before implementation

The agent should explicitly resolve these questions and record decisions
in `docs/adr/`:

1.  Is the first release a generic callable/asyncio worker harness, or
    does it target a specific worker framework?
2.  What is the exact semantic difference between a task attempt, a
    delivery, and an execution?
3.  Which lifecycle checkpoints can the core guarantee, and which
    require adapters?
4.  How will a task be paused at a checkpoint without relying on
    wall-clock timing?
5.  How will virtual time interact with retry policies supplied by user
    code?
6.  What does `Fault.crash()` mean in-process, and how is it
    distinguished from process termination?
7.  How will side effects be recorded without pretending arbitrary
    external effects are observable?
8.  Which result fields are stable public API?
9.  Which adapter is the best first integration based on user demand and
    technical feasibility?

Do not silently make broad claims or add features before these decisions
are resolved.

------------------------------------------------------------------------

# Part IX --- Agent Execution Brief

## 27. Agent role

You are the lead Python library engineer and software architect
responsible for designing and implementing TaskProbe as a high-quality
open-source project.

Work as if this library will be used by other backend teams in
production test suites. Prioritize correctness, clear semantics,
maintainability, excellent developer experience, and honest
documentation.

Do not treat this as a demo or tutorial-only repository.

## 28. Mission

Build TaskProbe according to this specification:

-   A Python library for testing asynchronous background worker
    correctness and resilience.
-   Asyncio-first core.
-   Deterministic coordination at explicit, controlled checkpoints.
-   Fault injection for supported lifecycle events.
-   Virtual time for instrumented time-dependent behavior.
-   Explicit side-effect recording.
-   Pytest integration.
-   Optional adapters, not mandatory infrastructure.
-   Clear distinction between simulation and real process/broker
    behavior.

## 29. Mandatory working rules

1.  Inspect the existing repository before changing anything.
2.  If the repository already contains code, identify its structure,
    conventions, tests, and current state. Do not overwrite or
    restructure blindly.
3.  If it is empty, create the project using the proposed `src/` layout.
4.  Do not create the entire directory tree with empty files. Create
    modules when they have a real implemented responsibility.
5.  Do not add imports from modules that do not yet exist.
6.  Implement in the phases below, in order.
7.  After each phase, run relevant tests and quality checks.
8.  Fix regressions before proceeding.
9.  Do not fabricate test results, compatibility, benchmarks, or package
    publication.
10. Do not claim a feature is complete unless code, tests, and
    documentation support it.
11. Prefer small, reviewable changes over giant rewrites.
12. Keep public API minimal; avoid speculative abstractions.
13. Use type hints throughout public and internal interfaces.
14. Avoid global monkey-patching and hidden event-loop manipulation.
15. Do not use arbitrary `asyncio.sleep()` as a concurrency
    synchronization mechanism.
16. Ensure tasks created by the library are awaited or cancelled and
    cleaned up.
17. Preserve cancellation semantics; do not swallow
    `asyncio.CancelledError` accidentally.
18. Avoid blocking operations in async code.
19. Keep optional dependencies optional and lazily imported.
20. Never claim exactly-once execution or effects without a rigorously
    defined and supported mechanism.

## 30. Required implementation sequence

### Step A --- Repository assessment

-   Inspect files, Git status, project metadata, Python version, and
    tests.
-   Identify existing implementation and missing pieces.
-   Report a concise assessment.
-   Do not start a large implementation before understanding the
    repository.

### Step B --- Research and architecture decisions

-   Review adjacent projects and libraries, including Choreo and
    relevant worker testing tools.
-   Identify overlap and differentiation.
-   Validate the first release's use cases.
-   Create concise Architecture Decision Records for significant
    choices.
-   Finalize API names and semantics before broad implementation.

### Step C --- Project foundation

-   Create `pyproject.toml`.
-   Configure package build, Ruff, type checking, pytest, and coverage.
-   Create `src/taskprobe`.
-   Add package metadata and `py.typed`.
-   Add license and minimal README.
-   Verify clean installation and imports.

### Step D --- Minimal working core

Implement in this order:

1.  Public exceptions and shared types.
2.  Lifecycle event model.
3.  Execution context.
4.  Probe/recorder.
5.  Worker runner protocol and basic asyncio runner.
6.  Scenario configuration and validation.
7.  Scenario execution.
8.  Result model.
9.  Basic assertions.

Add tests for each item before moving on.

### Step E --- Fault injection

Implement only faults whose semantics can be clearly tested:

1.  Injected exception.
2.  Controlled cancellation.
3.  Controlled delay/pause.
4.  Timeout behavior.
5.  Retry observation.
6.  Simulated redelivery.

Add checkpoint capability validation and explicit error behavior for
unsupported combinations.

### Step F --- Virtual time and scheduling

-   Implement clock protocol and real clock.
-   Implement virtual clock.
-   Add controlled sleepers.
-   Add scheduler barriers/checkpoints.
-   Add bounded deadlock detection.
-   Add repeatability tests.

Do not claim arbitrary asyncio code is deterministic.

### Step G --- pytest and reports

-   Add pytest fixtures/plugin.
-   Ensure plugin registration does not break normal pytest startup.
-   Add structured JSON output.
-   Add readable failure diagnostics.
-   Add executable examples.

### Step H --- One integration

Only after the core is stable:

-   Recommend the first integration based on research.
-   Define its capabilities.
-   Implement the smallest useful adapter.
-   Run adapter contract tests.
-   Keep dependencies optional.

### Step I --- Release readiness

-   Complete documentation.
-   Run all tests and quality checks.
-   Build and inspect distributions.
-   Verify installation in a clean environment.
-   Review public API and backward-compatibility expectations.
-   Prepare changelog and release notes.
-   Do not publish to PyPI or create a GitHub release unless explicitly
    authorized.

## 31. Definition of done for every feature

A feature is complete only when:

-   Its behavior and limitations are defined.
-   Implementation exists.
-   Unit tests cover normal and edge cases.
-   Integration tests cover relevant async behavior.
-   Cancellation and cleanup are verified where applicable.
-   Type checking and linting pass.
-   Public documentation and examples are updated.
-   Unsupported configurations fail clearly.
-   No unrelated regressions are introduced.

## 32. Required agent response format

At the end of each implementation phase, report:

1.  **Completed:** exact modules and behaviors implemented.
2.  **Architecture decisions:** decisions made and why.
3.  **Files changed:** paths and purpose.
4.  **Tests executed:** exact commands and actual results.
5.  **Known limitations:** what is not supported yet.
6.  **Next phase:** the next bounded implementation step.

Do not dump huge amounts of code into the final response if the
repository has been edited directly. Summarize changes and point to
exact paths.

## 33. First task to execute now

Do NOT attempt to implement the entire project in one pass.

Start with **Step A and Step B only**:

1.  Inspect the repository.
2.  Research the current landscape and identify overlap with TaskProbe.
3.  Validate or revise the proposed MVP.
4.  Propose the smallest stable public API.
5.  Write initial ADRs for the key design decisions.
6.  Return the assessment, proposed MVP scope, risks, and implementation
    plan.

Do not begin broad coding until the user reviews and approves the
architecture and MVP.

------------------------------------------------------------------------

# Appendix A --- Initial MVP acceptance scenarios

The first MVP should be judged against concrete scenarios, not a feature
checklist.

## Scenario 1: Basic successful execution

Given a worker and a payload, when the scenario runs, the worker
executes and the result records successful completion.

## Scenario 2: Failure then retry

Given a worker that fails once and then succeeds, when the scenario runs
under a configured retry policy, the result records two attempts and a
successful terminal outcome.

## Scenario 3: Cancellation cleanup

Given a worker awaiting an instrumented operation, when cancellation is
injected, the worker receives cancellation and its cleanup/finally logic
executes.

## Scenario 4: Duplicate effect detection

Given a worker that records a named effect, when the scenario causes two
executions, the recorder exposes duplicate effect keys. The framework
does not infer uninstrumented external effects.

## Scenario 5: Virtual retry delay

Given a retry policy using the injected clock, when the virtual clock
advances, the retry becomes eligible without waiting for real wall-clock
time.

## Scenario 6: Controlled concurrency

Given two tasks blocked at explicit checkpoints, the test releases them
in a selected order and verifies the resulting observable behavior.

## Scenario 7: Unsupported checkpoint

Given an adapter that does not support a requested checkpoint, scenario
validation fails with a clear, actionable error.

# Appendix B --- Terminology

-   **Task:** The logical unit of background work.
-   **Delivery:** One handoff of a task to a worker.
-   **Attempt:** One execution attempt associated with a delivery or
    retry policy; exact mapping must be documented by each adapter.
-   **Worker:** The execution component that handles tasks.
-   **Checkpoint:** An explicit, observable point in the execution
    lifecycle.
-   **Fault injection:** Controlled introduction of a failure condition.
-   **Redelivery:** A task being delivered again after an earlier
    delivery.
-   **Idempotency:** Repeating an operation does not repeat its intended
    business effect.
-   **Side effect:** An observable state change or external action,
    recorded explicitly by a probe or integration.
-   **Virtual time:** Test-controlled time used by code that depends on
    the injected clock.
-   **Deterministic scheduling:** Reproducible ordering among operations
    controlled by the test scheduler; not a guarantee about all external
    or uncontrolled concurrency.

------------------------------------------------------------------------

**End of specification.**
