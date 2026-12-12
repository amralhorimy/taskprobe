# ADR 0002: Separate Delivery, Attempt, and Execution

## Status

Accepted for MVP planning.

## Context

Retrying, redelivery, and execution look similar in logs but represent distinct
operations. Combining them can make result counts misleading.

## Decision

TaskProbe will use these meanings:

- **Task:** the logical unit of work identified by the scenario payload.
- **Delivery:** one handoff of a task to the runner.
- **Attempt:** one runner-owned invocation of application worker code for a
  delivery or retry.
- **Execution:** the period and lifecycle events associated with that invocation.

A retry is a new attempt in the same delivery. It is not a redelivery. A
redelivery creates a new delivery and resettable attempt numbering for that
delivery; the scenario's `attempt_count` is the total across deliveries.

In the generic runner, every attempt invokes the worker exactly once. The
scenario exposes a stable `attempt_count` and `delivery_count`; it does not expose
a separate public execution counter because execution is the attempt itself.
Adapters must document whether their retry or redelivery mechanisms map to
TaskProbe deliveries and attempts in the same way.

## Consequences

ScenarioResult exposes separate, monotonic delivery and attempt counters. It
does not infer either count from side-effect records or expose execution_count
as a duplicate public counter.
