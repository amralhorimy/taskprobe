# ADR 0001: Start with a Generic Asyncio Harness

## Status

Accepted for the core; optional integration scope clarified by
[ADR 0012](0012-taskiq-in-memory-adapter.md).

## Context

The proposed library could target one framework or provide a generic callable
worker harness first. Framework semantics differ, and a first adapter would
require broker and framework dependency decisions before core behavior is
stable.

## Decision

TaskProbe's core remains a generic `asyncio` callable worker harness and makes
no framework or broker compatibility claim. Optional integrations are separate
packages/modules with explicitly bounded capabilities. ADR 0012 selects a
Taskiq in-memory execution adapter without claiming compatibility with
Taskiq's external brokers.

## Consequences

- Core tests require no external infrastructure.
- The public API cannot assume acknowledgement or broker visibility semantics.
- Adapter support is introduced separately behind documented capability
  declarations and contract tests.
