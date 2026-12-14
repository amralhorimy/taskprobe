# TaskProbe User Guide

TaskProbe runs asynchronous workers in-process so tests can control explicit
execution checkpoints and inspect task, delivery, and attempt outcomes.

## Install

```shell
pip install "taskprobe[test]"
```

The core package has no mandatory runtime dependencies. The `test` extra
installs pytest and pytest-asyncio for the fixture integration.

`AttemptOutcome` is a public type alias for per-attempt outcomes:
`completed`, `failed`, `cancelled`, `timed_out`, and `deadlocked`.

## Run a worker scenario

```python
from taskprobe import WorkerScenario


async def worker(payload):
    return payload["id"]


async def test_worker():
    scenario = WorkerScenario(worker, max_attempts=3)
    scenario.enqueue({"id": "job-1"})
    result = await scenario.run()

    assert result.status == "completed"
    assert result.delivery_count == 1
    assert result.attempt_count == 1
```

Use `scenario.inject(...)` for supported faults and `scenario.pause_at(...)`,
`wait_for_checkpoint(...)`, and `release_checkpoint(...)` to coordinate
concurrent work. These controls use explicit events and bounded waits rather
than sleeps for synchronization.

## pytest fixture

Install the `test` extra and use the `taskprobe` fixture to construct a
`WorkerScenario`:

```python
async def test_worker(taskprobe):
    scenario = taskprobe(worker, max_attempts=2)
    scenario.enqueue({"id": "job-1"})
    result = await scenario.run()
    assert result.status == "completed"
```

The fixture does not replace pytest-asyncio or change its event loop.

## Time, faults, and limits

`VirtualClock` controls only waits that use the injected clock. It does not
patch global time functions or ordinary `asyncio.sleep()`. Cancellation is
cooperative; cleanup is bounded, but TaskProbe cannot forcibly stop arbitrary
Python coroutine code or blocking synchronous work.

Redelivery is simulated by TaskProbe. It does not reproduce an external
broker's acknowledgements, persistence, or process-failure behavior. The
optional Taskiq integration uses Taskiq's in-memory broker only. See the
[adapter capability table](architecture-review.md#first-optional-integration)
before relying on framework-specific behavior.

For architecture decisions and the project roadmap, see the
[architecture review](architecture-review.md) and [ADRs](adr/).
