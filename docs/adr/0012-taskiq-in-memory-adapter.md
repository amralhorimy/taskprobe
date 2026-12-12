# ADR 0012: Taskiq In-Memory Adapter

## Status

Accepted.

## Context

The core scenario runner is stable enough for the first optional integration.
ARQ's PyPI project page labels it maintenance-only, and meaningful ARQ testing
would require Redis. Taskiq is asyncio-first and provides an `InMemoryBroker`
with in-place execution and a `wait_all()` testing helper. At decision time,
its latest release was 0.13.0. This permits an integration contract to run
without external services.

Taskiq's `InMemoryBroker` executes locally; `listen()` is unsupported. It does
not reproduce a production broker's delivery, acknowledgement, or worker
process behavior. This decision therefore selects a Taskiq task-execution
adapter, not a distributed-broker simulator.

## Decision

Add an optional `TaskiqInMemoryRunner` that registers a one-payload worker with
Taskiq's `InMemoryBroker` and exposes it as a callable to `WorkerScenario`.
Require explicit async context management to start and shut down the broker.
Use in-place execution so each scenario invocation awaits the Taskiq receiver.
Translate Taskiq failed results back into their original exception so core
retry classification remains effective.

The adapter contract covers task registration, local receiver execution,
successful and failed outcomes, and cancellation propagation. TaskProbe's core
continues to own scenario retries, timeouts, redelivery simulation, checkpoint
coordination, and result aggregation.

It does not claim support for external broker acknowledgements, process
failure, broker retries, or redelivery. Those capabilities require a separate
adapter decision and integration tests against the relevant broker.

## Consequences

- Taskiq is installed only through the `integration-taskiq` optional extra;
  importing TaskProbe core does not import Taskiq.
- The adapter is tested without Redis or Docker using Taskiq's in-memory
  implementation.
- A Taskiq result with `is_err=True` must raise its stored exception rather
  than appear as a successful `None` result.
- Taskiq may log the worker exception before returning the failed result.
- Taskiq support is limited to the declared 0.13 minor series until a
  compatibility update is tested.
- The adapter validates Taskiq's local execution integration, not the
  production behavior of any Taskiq broker.

## References

- [Taskiq 0.13.0 release](https://github.com/taskiq-python/taskiq/releases/tag/0.13.0)
- [Taskiq InMemoryBroker source](https://github.com/taskiq-python/taskiq/blob/master/taskiq/brokers/inmemory_broker.py)
- [Taskiq PyPI project](https://pypi.org/project/taskiq/)
- [ARQ PyPI project](https://pypi.org/project/arq/)
- [ADR 0009: Defer the First Adapter](0009-first-adapter-selection.md)
