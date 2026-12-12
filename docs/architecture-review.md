# TaskProbe Architecture Review

Status: Accepted as the design baseline; updated through the first optional
integration.

## Initial repository assessment

At the initial review, the repository contained only the project specification
and an empty Git history. The Python environment was Python 3.14.7; no project
metadata, source, tests, or competing implementation was present.

## Competitive landscape

TaskProbe is not entering a vacant testing market, but no reviewed tool provides
the same cross-worker lifecycle and deterministic in-process scenario API.

- **pytest-asyncio** executes async pytest tests but does not model deliveries,
  retries, worker lifecycles, virtual worker time, or worker faults.
- **pytest-timeout** detects hangs and adds bounded timeouts; it does not provide
  deterministic scheduling or fault injection.
- **Freezegun** and similar wall-clock patchers change observable time, but they
  do not provide an asyncio-aware virtual clock and should not be a
  TaskProbe dependency.
- **Celery eager mode** executes tasks inline and is explicitly not a faithful
  worker simulation. Celery also has framework-specific pytest and Docker
  integration tools, but no broker-independent lifecycle fault harness.
- **Dramatiq** provides unit-testing guidance and middleware-based worker
  behavior, but testing remains framework-specific.
- **ARQ** is a Redis-backed asyncio queue that explicitly permits repeated job
  delivery, but its PyPI page now identifies it as maintenance-only. Redis is
  also unavailable in the current integration-test environment, so ARQ is not
  selected as the first adapter.
- **Taskiq** is an asyncio-first distributed task queue with an `InMemoryBroker`
  that supports local receiver execution without a broker service. TaskProbe's
  first Taskiq integration is explicitly limited to that local execution path;
  it does not test external-broker acknowledgements or redelivery.
- **Heisenloop** explores deterministic simulation for asyncio, distributed
  systems, faulted networks, and replay. It overlaps substantially in
  simulation philosophy, but it is not worker-delivery-focused and is not
  evidence of an existing TaskProbe-compatible testing API.

Differentiation: TaskProbe should own a small worker scenario lifecycle,
explicitly instrumented effects, narrow scheduling guarantees, and
capability-aware adapters. It should not recreate pytest, time-patching,
broker, or chaos tooling.

## Validated MVP scope

The MVP is an asyncio-first, broker-independent in-process harness with:

- Successful execution of a callable worker.
- A payload queue containing one or more deliveries.
- Exception, cancellation, and delay fault injection at explicitly supported
  core checkpoints.
- Simulated duplicate/redelivery behavior.
- Core-owned retry scheduling with a configured maximum attempt count and
  optional injected virtual clock.
- Controlled pause/release barriers for concurrency tests.
- Explicit probe recording for named effects and effect keys.
- Immutable/read-only result summaries and JSON serialization of primitive
  fields only.
- Clear unsupported-checkpoint errors.

Deferred until after the stable core:

- External framework and broker adapters.
- Process/container crash testing.
- Seeded randomized schedule exploration.
- Hypothesis strategies.
- HTML reports.
- Distributed coordination.
- General-purpose worker DSLs.

## Small stable public API

The review proposal keeps the stable core API to:

```python
from taskprobe import (
    Fault,
    Probe,
    ScenarioResult,
    VirtualClock,
    WorkerScenario,
)
```

Illustrative core API:

```python
scenario = WorkerScenario(
    worker,
    clock=VirtualClock(),
    max_attempts=3,
    retry_on=(TransientError,),
    timeout=5.0,
)
scenario.enqueue(payload, task_key="payment-p-100")
scenario.inject(
    Fault.exception(TransientError("temporary")),
    at="before_execute",
    task_key="payment-p-100",
    count=2,
)
result = await scenario.run()

assert result.status == "completed"
assert result.delivery_count == 1
assert result.attempt_count == 3
```

For concurrency tests, the scenario is also started and controlled explicitly:

```python
run = asyncio.create_task(scenario.run())
await scenario.wait_for_checkpoint("before_execute")
scenario.release_checkpoint("before_execute")
result = await run
```

No `expect` namespace or pytest fixtures are proposed for v0.1. The minimum
public methods are:

- `WorkerScenario.enqueue(payload, delivery_id=None, task_key=None)`
- `WorkerScenario.redeliver(task_key, source_delivery_id=None, count=1)`
- `WorkerScenario.inject(fault, at=checkpoint, task_key=None, count=1)`
- `WorkerScenario.run()`
- `WorkerScenario.cancel_attempt(task_key=None)`
- `WorkerScenario.pause_at(checkpoint, task_key=None, guard_timeout=5.0)`
- `WorkerScenario.wait_for_checkpoint(checkpoint, timeout=..., task_key=None)`
- `WorkerScenario.release_checkpoint(checkpoint, task_key=None)`
- `Probe.record_effect(name, key=None)`
- `ScenarioResult.effect_count(name)`
- `ScenarioResult.duplicate_effect_keys(name)`
- `ScenarioResult.to_dict()` / `ScenarioResult.to_json()`
- `VirtualClock.now()`, `VirtualClock.sleep(delay)`, and
  `VirtualClock.advance(seconds)`

Pytest integration remains optional. The core API list does not include
framework-specific integration modules; optional adapter APIs are documented
separately. Internal protocols and schedulers remain private.

## Resolved design decisions

The initial ADR set records the decisions for:

- a generic asyncio callable rather than a framework-specific first release;
- delivery, attempt, and execution terminology;
- core versus adapter checkpoint support;
- explicit event barriers and bounded checkpoint waiting;
- virtual time as an injected dependency with no global monkey-patching;
- `Fault.crash()` as in-process interruption, not OS/process termination;
- explicit probe recording only;
- stable result fields;
- an optional Taskiq in-memory runner as the first integration, with no
  external-broker capability claim.

## Top technical risks

1. **Determinism overstated:** arbitrary third-party async I/O cannot be
   scheduled. The guarantee must explicitly cover TaskProbe-controlled
   checkpoints and sleeper registration.
2. **Retry and worker semantics diverge:** core retry, user-code retry, and
   framework retry are different mechanisms. The MVP must label which mechanism
   produced each retry.
3. **Checkpoint blocking:** an awaited barrier must have a bounded timeout and
   always release or cancel the registered task on teardown.
4. **Virtual-clock integration:** arbitrary application code calling
   `asyncio.sleep()` or `time.sleep()` cannot use the virtual clock.
5. **Exactly-once confusion:** delivery counts, attempts, and recorded effects
   remain independent and never imply external exactly-once behavior.
6. **Adapter drift:** capability declarations and shared contract tests are
   mandatory before an adapter is advertised as supported.
7. **Public API churn:** deferring extras and keeping result fields narrow
   reduces compatibility risk.
8. **Cancellation cleanup:** cancellation may be injected or occur during
   awaiting; `CancelledError` must be preserved and cleanup completed.

## Recommended implementation sequence

1. Write acceptance tests and define lifecycle/result dataclasses.
2. Add package foundation and quality tooling.
3. Implement the basic async runner, execution context, probe, result, and
   scenario.
4. Add only clearly modeled faults and checkpoint capability validation.
5. Implement virtual clock and explicit barriers/scheduler.
6. Add pytest integration and JSON/report ergonomics only after core tests pass.
7. Implement and contract-test the Taskiq in-memory runner as the first
   optional integration; select any external-broker adapter separately and only
   after its delivery and acknowledgement semantics can be validated.
8. Prepare release documentation and quality gates; do not publish or release
   unless explicitly authorized.

## Focused architecture audit

The following corrections were made during review:

- Added an explicit lifecycle and terminal-state transition model.
- Replaced the ambiguous separate execution counter with the attempt as the
  worker invocation and lifecycle execution period.
- Defined retry as same-delivery work and redelivery as a new delivery.
- Defined exception, cancellation, timeout, and retry policy semantics
  independently.
- Added named barrier task keys so concurrent tasks can be released
  unambiguously.
- Added an explicit fault/checkpoint matrix.
- Clarified virtual-clock delay and timeout behavior.
- Removed `worker_outcome` from the stable result because it duplicated status.
- Added a redelivery method and retry/timeout constructor options to the
  minimal API.

Remaining open questions before implementation:

- None for MVP architecture. Implementation details such as concrete exception
  class names and internal dataclass fields remain implementation choices
  governed by these decisions.

Resolved in the second audit:

- Timeout is an attempt policy, not a public `Fault`.
- Logical tasks and deliveries have separate lifecycle and result models.
- Mixed scenario outcomes remain independently observable.
- `after_execute` means success only; `after_attempt` covers every attempt outcome.
- Cancellation cleanup has a bounded grace and never claims forcible stop.
- `retry_on` excludes cancellation and timeout outcomes.
- Barrier guard expiry is distinguished from proven application deadlock.
- Equal-deadline virtual sleepers wake in stable registration order.

## First optional integration

ADR 0012 selects Taskiq's `InMemoryBroker` as a local execution adapter. The
supported contract covers Taskiq task registration, receiver execution,
success/failure propagation, and cancellation propagation through
`WorkerScenario`. TaskProbe retains ownership of retries and simulated
redelivery. This adapter does not validate real broker delivery, acknowledgement,
or worker-process failure semantics.

| Capability | Taskiq in-memory adapter |
|---|---|
| Register and invoke one-payload worker through Taskiq | Supported |
| Observe successful and failed invocation outcomes | Supported |
| Propagate cooperative cancellation into the worker | Supported |
| Core retry policy | Supported; TaskProbe-owned |
| Scenario checkpoints and fault injection | Core-owned around the adapter call; not Taskiq lifecycle hooks |
| External broker delivery or acknowledgements | Unsupported |
| Broker redelivery or process-failure behavior | Unsupported; only core simulation is available |

The optional dependency is isolated in the `integration-taskiq` extra. The
integration tests run without Redis or Docker. Taskiq exceptions are returned
as failed `TaskiqResult` values by the in-memory receiver, so the adapter must
re-raise the stored exception for TaskProbe's retry policy to see the original
failure.
