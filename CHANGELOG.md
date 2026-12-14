# Changelog

Notable changes to TaskProbe are recorded here.

## [0.1.1] - 2026-12-13

### Fixed

- Made per-attempt outcomes and retry scheduling consistent and explicit.
- Hardened cancellation cleanup, timeout/cancellation race handling, and
  virtual-clock input validation and sleeper cleanup.
- Prevented finite VirtualClock inputs from producing infinity through
  overflow, without changing clock state after a failed operation.
- Exported `AttemptOutcome` from the public package API.

### Packaging

- Added project URLs and package metadata, and verified the typing marker and
  pytest plugin entry point in built distributions.
- Added CI verification that installs and exercises the built wheel from a fresh
  environment outside the source tree.

## [0.1.0] - 2026-12-13

### Added

- Asyncio-first worker scenarios with task, delivery, attempt, and lifecycle
  results.
- Configurable exception retry, attempt timeouts, cooperative cancellation,
  simulated redelivery, explicit effects, and virtual time.
- Explicit checkpoint barriers and bounded deadlock diagnostics.
- Optional pytest fixture integration.
- Optional Taskiq `InMemoryBroker` runner with local execution, failure, and
  cancellation coverage.
- MIT license, architecture decisions, examples, and contributor guidance.

### Limitations

- Taskiq support covers its in-memory receiver only, not external brokers or
  acknowledgement/redelivery behavior.
- TaskProbe does not forcibly stop arbitrary coroutine code or blocking
  synchronous work.
