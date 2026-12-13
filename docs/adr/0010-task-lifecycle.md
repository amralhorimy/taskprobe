# ADR 0010: Task and Delivery Lifecycle

## Status

Accepted for MVP planning.

## Context

The original architecture text did not distinguish a logical task from a
delivery and showed a terminal task transitioning back to running.

## Decision

TaskProbe tracks scenario, logical task, delivery, and attempt outcomes.

Logical task states:
`CREATED`, `ENQUEUED`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`,
`TIMED_OUT`, or `DEADLOCKED`.

Delivery states:
`DELIVERED`, `RUNNING`, `RETRY_SCHEDULED`, `COMPLETED`, `FAILED`,
`CANCELLED`, `TIMED_OUT`, or `DEADLOCKED`.

Attempt outcomes are serialized as lowercase strings:
`completed`, `failed`, `cancelled`, `timed_out`, or `deadlocked`.
The `AttemptResult.retry_scheduled` field is true exactly when the corresponding
attempt emitted a `RETRY_SCHEDULED` lifecycle event; retry eligibility alone is
not enough.

Allowed transitions:

```text
Logical task:
  CREATED -> ENQUEUED -> RUNNING
                         |-> COMPLETED
                         |-> FAILED
                         |-> CANCELLED
                         |-> TIMED_OUT
                         -> DEADLOCKED

Delivery:
  DELIVERED -> RUNNING
                |-> RETRY_SCHEDULED -> DELIVERED
                |-> COMPLETED
                |-> FAILED
                |-> CANCELLED
                |-> TIMED_OUT
                -> DEADLOCKED
```

One `enqueue()` creates one logical task and one initial delivery. Additional
deliveries may be registered while the logical task is `ENQUEUED` or `RUNNING`;
the former allows a scenario to configure duplicate delivery before `run()`.
They may execute concurrently. A redelivery creates a new delivery ID under
the existing logical task and resets attempt number to 1. `redeliver()` rejects
a terminal or unknown logical task.

The logical task remains `RUNNING` while at least one delivery is active.
It becomes `COMPLETED` only when no delivery is active and at least one delivery
is `COMPLETED`. It becomes `FAILED`, `CANCELLED`, `TIMED_OUT`, or `DEADLOCKED`
only when no delivery is active and every delivery has that corresponding
terminal outcome. If terminal delivery outcomes are mixed with no success, the
logical task is `FAILED` and its delivery results remain individually
observable.

A retry is a new attempt in the same delivery and does not increment
`delivery_count`. A redelivery increments `delivery_count` and never changes a
previously completed or terminal delivery.

Terminal logical task states cannot transition back to `RUNNING`. Terminal
deliveries cannot transition back to `RUNNING`; their retries or redeliveries
must create a new delivery object.

An injected exception or worker exception creates a failed attempt. An eligible
retry transitions through `RETRY_SCHEDULED` and then `DELIVERED`. Exhaustion
terminates that delivery as `FAILED`.

Cancellation or timeout creates that attempt outcome. If retry is enabled,
the delivery transitions through `RETRY_SCHEDULED`; otherwise the delivery
becomes terminal `CANCELLED` or `TIMED_OUT`.

A barrier guard timeout marks only the blocked delivery `DEADLOCKED`. It does
not prove application-level deadlock and does not affect other pending
deliveries. The logical task's final status is aggregated from all deliveries.

Ownership and uniqueness:

- `task_key` is caller-owned and optional. If omitted, TaskProbe generates a
  unique scenario-local key. A caller-provided key must be unique among logical
  tasks in the scenario.
- `delivery_id` is caller-owned and optional. If omitted, TaskProbe generates a
  unique scenario-local ID. Every delivery ID must be unique.
- Redelivery identifies the logical task by `task_key`. It cannot revive a
  terminal task. A source `delivery_id` may be supplied, but the new delivery
  always receives a distinct ID.

Lifecycle events use immutable sequence-ordered records containing logical task
ID, delivery ID, attempt number, state, virtual or real timestamp, and optional
reason.

## Consequences

Redelivery cannot revive a terminal logical task. Delivery and attempt
outcomes remain separately observable, and adapters must map acknowledgement
and redelivery semantics without assuming broker state.
