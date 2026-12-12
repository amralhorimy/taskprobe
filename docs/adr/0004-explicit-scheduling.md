# ADR 0004: Explicit Scheduling and Checkpoint Barriers

## Status

Accepted for MVP planning.

## Context

Wall-clock sleeps are not reliable synchronization, and arbitrary asyncio tasks
cannot be fully ordered.

## Decision

TaskProbe will use explicit asyncio events/barriers for operations registered
with its scheduler. `pause_at(checkpoint, task_key=..., guard_timeout=...)`
registers a barrier for the named core checkpoint. `wait_for_checkpoint(
checkpoint, timeout=..., task_key=...)` waits until a matching barrier is
reached. `release_checkpoint(checkpoint, task_key=...)` releases it. Scheduling
decisions and releases are recorded in the timeline.

An unkeyed pause is a broadcast gate: all deliveries reaching that checkpoint
wait there, and an unkeyed release releases all of them. A keyed pause, wait,
and release control only the matching logical task.

Both `guard_timeout` and `wait_for_checkpoint(..., timeout=...)` default to
5.0 real seconds and must be positive. The wait timeout limits waiting for the
checkpoint to be reached and sets the release guard when it is reached. The
guard is diagnostic only; it is not the mechanism that orders task execution.

`task_key` is optional and its unkeyed behavior is broadcast, not ambiguous.
Tests that need to release tasks in a selected order use a task key for each.

Pause/release coordination uses no wall-clock sleep for ordering.
`wait_for_checkpoint` uses a bounded real asyncio wait as a liveness guard; it
does not determine execution order. If an attempt reaches a barrier, it remains
blocked until release or guard expiry. On expiry, the blocked delivery receives
`DEADLOCKED` status for TaskProbe scheduling purposes and records the checkpoint
name.

Barrier guard expiry is a timeout diagnostic, not proof of application-level
deadlock. The blocked delivery receives `DEADLOCKED` status for TaskProbe
scheduling purposes; other deliveries continue. The logical task's final status
is aggregated from all its delivery results.

TaskProbe will not guarantee determinism for external I/O or uncontrolled
asyncio tasks.

## Consequences

The implementation is deterministic only around instrumented operations and
TaskProbe-controlled scheduling.
