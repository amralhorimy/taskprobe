# ADR 0009: Defer the First Adapter

## Status

Superseded by [ADR 0012](0012-taskiq-in-memory-adapter.md).

## Context

The specification asks for one first adapter after core stability. At the time
of this decision, ARQ was an asyncio-native candidate whose repeated-delivery
semantics appeared relevant to TaskProbe.

## Decision

Do not select ARQ without verifying its maintenance status and proving that
acknowledgement and redelivery can be instrumented accurately. This decision
deferred adapter implementation pending those checks; it does not commit
TaskProbe to ARQ.

## Consequences

The core remains independent of framework and broker dependencies. The first
optional adapter selection is recorded separately in ADR 0012.
