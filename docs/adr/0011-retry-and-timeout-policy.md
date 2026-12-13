# ADR 0011: Retry and Timeout Policy

## Status

Accepted for MVP planning.

## Context

Core retry behavior needs an explicit policy. Otherwise `max_attempts` can be
interpreted inconsistently and cancellation or timeout may be accidentally
converted into ordinary failures.

## Decision

`WorkerScenario` accepts:

- `max_attempts: int = 1`
- `retry_on: tuple[type[Exception], ...] = (Exception,)`
- `timeout: float | None = None`
- `retry_cancelled: bool = False`
- `retry_timed_out: bool = False`
- `cleanup_timeout: float = 1.0`

`timeout` is a positive float in seconds or `None`. `cleanup_timeout` is a
positive real-time guard in seconds. Timeout and retry policy apply to each
attempt of a delivery. Timeout uses the injected clock for deadline
registration.

The timeout applies to async worker execution. Synchronous worker code that
blocks the event loop cannot be interrupted or timed out by this in-process
asyncio runner; TaskProbe does not claim to stop it.

`retry_on` names exception classes derived from `Exception`. It must not contain
`asyncio.CancelledError` or `BaseException` itself. Configuration raises a clear
validation error for those values. The default `(Exception,)` retries ordinary
application exceptions. `CancelledError` is cancellation, not exception retry,
and is controlled only by `retry_cancelled`. Timeout is controlled only by
`retry_timed_out`; timeout objects are not matched through `retry_on`.

`max_attempts` is the maximum attempt count for one delivery. It must be at least
1. A retry is scheduled only if another attempt is available and the failure
matches `retry_on`. Cancellation and timeout retry only when their corresponding
retry flags are true.

`before_retry` is emitted exactly once for an eligible retry, after the failed,
cancelled, or timed-out attempt outcome is known and after retry policy accepts
it, but immediately before `RETRY_SCHEDULED` and retry delay registration.
It is not emitted when an attempt is terminal, when retry is exhausted, or when
`retry_on`, `retry_cancelled`, or `retry_timed_out` rejects it.

Core retry uses no implicit backoff. Backoff is registered only when application
code or an adapter waits through the injected clock and records the resulting
delay. A later virtual-time phase may add a core backoff policy.

For core-managed retries, `retry_delays` contains one non-negative float in
seconds for each actual retry scheduling operation, in chronological order.
The MVP records `0.0` for an immediate retry and no entry for an attempt that
does not retry. Application-code backoff outside the core clock is not inferred;
an adapter may populate the field only when it can observe its delay accurately.

Timeout starts for a delivery attempt and is canceled by the attempt completing
first. On timeout, the core records `on_timeout`, cancels the active invocation,
waits for its cleanup to finish, and either schedules a retry or makes the task
terminal `timed_out`.

When explicit cancellation and timeout are both ready when the attempt resolves,
explicit cancellation takes precedence. If the worker and timeout are both ready,
worker completion takes precedence over timeout. Explicit cancellation also takes
precedence over simultaneous worker completion. These rules describe arbitration
when the core observes the ready events; they do not imply that an event-loop
callback that has not run is already ready.

An application exception with no retry match is terminal `failed`. An application
exception that matches `retry_on` but exhausts attempts is terminal `failed`;
the retry schedule and terminal exception are not separate task states.

Redelivery is separate:

- `redeliver(task_key, source_delivery_id=None, count=1)` creates new delivery
  IDs under the logical task and does not inherit prior attempt numbering.
- Retry never calls `redeliver`.
- Duplicate delivery increments `delivery_count` and begins with attempt number
  1 for each new delivery.

## Consequences

The MVP needs no framework retry syntax. The public API has explicit retry
identity, cancellation, timeout, and redelivery behavior. Adapters must map
their own retry policy to these fields rather than silently combining it with
core retry.
