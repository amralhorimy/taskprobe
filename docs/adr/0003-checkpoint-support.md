# ADR 0003: Core and Adapter Checkpoints

## Status

Accepted for MVP planning.

## Context

A checkpoint is meaningful only if the runtime can observe or control it.
Adapters often cannot expose broker and acknowledgement internals.

## Decision

The generic core guarantees these checkpoint names:

| Checkpoint | Core behavior |
| --- | --- |
| `before_execute` | Runs immediately before one worker invocation. |
| `after_execute` | Runs after a worker invocation returns successfully. |
| `after_attempt` | Runs after an attempt has completed or cleanup, for success, exception, cancellation, timeout, or deadlock. |
| `before_retry` | Runs after retry eligibility is confirmed and immediately before retry scheduling. |
| `after_retry_scheduled` | Runs after a retry delay is registered or virtual time becomes eligible. |
| `on_cancel` | Runs as cancellation reaches the active attempt. |
| `on_timeout` | Runs as timeout cancellation reaches the active attempt. |

`before_effect` and `after_effect` are recorder events, not public fault
or pause checkpoints in the generic core. They become available only where
application code calls the Probe API. Broker-specific `before_ack` and
`after_ack` checkpoints require adapters.

Adapters declare supported checkpoints. Injecting a fault or pausing at an
unsupported checkpoint raises a configuration error before execution.
The fault/checkpoint matrix is explicit:

| Fault | Supported core checkpoints |
| --- | --- |
| `Fault.exception(...)` | `before_execute` |
| `Fault.cancel()` | `before_execute`, `on_cancel` |
| `Fault.delay(...)` | `before_execute`, `after_retry_scheduled` |

`Fault.timeout(...)` is not an MVP public fault. Timeout behavior is an
`WorkerScenario(timeout=...)` attempt policy. This keeps timeout injection
separate from a fault that simulates an already-timed-out attempt.

`after_execute` is emitted only after a successful worker return. It is not
emitted for exceptions, cancellation, timeout, or deadlock. `after_attempt`
is emitted once for every attempt that reaches a terminal attempt outcome,
after cooperative cleanup completes or a documented cleanup limit is reached.
The event is recorded before any `after_attempt` barrier wait, so a barrier arrival is
observable before the wait is released.

At `on_cancel`, `Fault.cancel()` is observable as a reached cancellation fault injection.
It participates in the same cooperative cleanup and cancellation propagation as the
cancellation that reached the checkpoint; it does not attempt to terminate a worker that
does not cooperate.

Other combinations are unsupported and rejected. `count=1` is the default for
`inject(..., count=N)`; `N` counts invocations of the selected checkpoint,
not payload or delivery identities.

## Consequences

The public lifecycle is capability-driven. Documentation must never imply that
TaskProbe can control a real broker acknowledgement.
