# ADR 0007: Record Only Explicitly Instrumented Side Effects

## Status

Accepted for MVP planning.

## Context

Arbitrary application code may make database calls or external API requests.
TaskProbe cannot observe or infer those operations reliably.

## Decision

Side effects must be recorded explicitly through `Probe.record_effect(name,
key=...)` or a capability-aware adapter hook. The recorder counts names and
detects duplicate keys; it may order observed events.

Recorded effects prove only that application code reached the probe call. They
do not prove database commit, external provider acceptance, or exactly-once
delivery.

## Consequences

Documentation must include an instrumentation example. Result fields will
distinguish delivered, attempted, executed, and effect-recorded operations.
