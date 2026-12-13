# ADR 0008: Keep v0.1 Result Fields Narrow

## Status

Accepted for MVP planning.

## Context

Scenario results are a public compatibility surface and should not expose
arbitrary application objects or implementation internals.

## Decision

The stable v0.1 result fields are:

- `status`
- `delivery_count`
- `attempt_count`
- `task_results`
- `delivery_results`
- `lifecycle_events`
- `faults`
- `retry_delays`
- `effects`
- `diagnostics`
- `seed`
- `scenario_version`

`worker_outcome` is removed as a public field because it duplicates terminal
status and could imply a framework acknowledgement outcome. `status` is one of
`completed`, `failed`, `mixed`, `cancelled`, `timed_out`, or `deadlocked`.

`TaskResult` is a minimal read-only summary for one logical task:
`task_key`, `status`, `delivery_count`, `attempt_count`, and `delivery_results`.
`DeliveryResult` is a minimal read-only summary for one delivery:
`delivery_id`, `task_key`, `status`, `attempt_count`, `retry_delays`, and
`terminal_reason`.
`AttemptResult` provides the smallest useful per-attempt view: `attempt`, `outcome`,
`error`, and `retry_scheduled`. It is serialized alongside `DeliveryResult` and does
not add timestamps or application payload objects. `outcome` uses one of the
lowercase values `completed`, `failed`, `cancelled`, `timed_out`, or `deadlocked`.

Mixed scenario outcomes use `status="mixed"`. A scenario is `completed` only
when every logical task is terminal `completed`; `failed` only when tasks exist
and every task is terminal `failed`; `cancelled`, `timed_out`, or `deadlocked`
only when every task has that same terminal outcome. Any combination of
terminal task outcomes uses `mixed`. A scenario run is not stopped by one task
failure, cancellation, timeout, or deadlock; all independently scheduled tasks
continue until they reach terminal outcomes or cleanup limits.

The `ScenarioResult` is read-only and serializes only primitive types and nested
primitive structures. Arbitrary payloads and exception objects are excluded.

## Consequences

Result JSON remains safe by default. Rich payload inspection may be omitted or
provided in explicitly opt-in, user-owned serialization later.
