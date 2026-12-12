# ADR 0006: Treat Crash as In-Process Interruption

## Status

Accepted for MVP planning.

## Context

An exception or task cancellation does not reproduce an operating-system
process termination. Naming it a crash could falsely imply process-loss
semantics.

## Decision

TaskProbe will not expose a public `Fault.crash()` promise in the MVP. Supported
faults will be named `Fault.exception(...)`, `Fault.cancel()`, and
`Fault.delay(...)`.

An interruption is modeled as in-process exception/cancellation or controlled
runner restart. It will be documented as simulated interruption. Real process
and container crash testing remains a later integration.

Cancellation and failure are separate:

- `Fault.cancel()` or `cancel_attempt()` cancels the active asyncio attempt,
  runs the worker's `finally` cleanup, and records a cancellation outcome for
  that attempt. The task is terminal `cancelled` only if cancellation is not
  retried or retry attempts are exhausted.
- Cancellation is distinct from timeout. Timeout occurs only when the active
  attempt's configured `WorkerScenario(timeout=...)` deadline expires; it
  follows `on_timeout`, cancels the attempt, and executes `finally`. `timed_out`
  is terminal only if timeout is not retried or retry attempts are exhausted.
- `Fault.exception(...)` is an ordinary failed attempt. A retry is eligible only
  while `max_attempts` remains and retry policy permits the exception.
- Unhandled application exceptions with no retry policy produce `failed`.

## Consequences

Tests and reports will not claim process, memory, OS, or container crash
coverage.

Cancellation and timeout cleanup are bounded by `cleanup_timeout` on
`WorkerScenario`.
The default is 1.0 seconds. TaskProbe cancels the active asyncio task,
allows cooperative `finally` cleanup to finish, and allows no longer than the
configured cleanup grace.

If the worker suppresses `asyncio.CancelledError` and returns normally, the
attempt remains cancelled: TaskProbe records cancellation outcome and the
worker's returned value is discarded. If cleanup is still pending when the
cleanup grace expires, TaskProbe issues one additional cancellation request,
records `cancellation_cleanup_timeout` in diagnostics, and no longer awaits
that invocation as a cooperative completion.

For a timeout cancellation, suppression or cleanup timeout does not change the
attempt outcome to ordinary cancellation: the outcome remains `timed_out`.
The diagnostic identifies whether cleanup exceeded `cleanup_timeout`.

TaskProbe never forcibly stops arbitrary coroutine code. A coroutine that
continues to suppress repeated cancellation is outside the bounded
cancellation guarantee and may remain in-process; TaskProbe must not represent
it as successfully stopped.
