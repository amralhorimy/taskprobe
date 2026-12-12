# ADR 0005: Inject Virtual Time Instead of Patching Globals

## Status

Accepted for MVP planning.

## Context

Retry and timeout tests often use real sleeps. Replacing global modules or
event-loop internals creates hidden behavior and may affect unrelated code.

## Decision

TaskProbe will provide a small `Clock` protocol and a `VirtualClock`
implementation. `advance()` moves monotonic virtual time and wakes registered
sleep deadlines. The core runner and retry scheduler receive the clock
explicitly.

Application code is virtual-time-compatible only when it waits through the
injected clock or an adapter that translates the relevant wait. `time.sleep()`,
`asyncio.sleep()`, third-party timers, and OS timers remain outside this
guarantee.

Core retry eligibility and core timeout deadlines use the same clock instance.
`advance()` does not require a wall-clock sleep and may wake sleepers before
the test yields control to the event loop. Tests must await the resulting task
or an explicit checkpoint for deterministic observation; they must not use
`asyncio.sleep()` as scheduling synchronization.
`Fault.delay(...)` uses `clock.sleep(...)` and therefore follows virtual time
when a VirtualClock is injected.

When several sleepers have the equal deadline, they wake in registration order:
the sleeper registered first is eligible first. Equal-deadline ordering is
stable, but tests must use checkpoints or sequence observations rather than
event-loop timing for dependencies between wakeups.

## Consequences

No global monkey-patching is allowed. The clock protocol remains small and
synchronous `now()` plus asynchronous `sleep()` operations.
