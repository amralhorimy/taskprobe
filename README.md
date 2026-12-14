# TaskProbe

Deterministic testing for asynchronous background workers.

TaskProbe is an asyncio-first testing library for injecting failures,
coordinating controlled checkpoints, and inspecting worker outcomes without
requiring Redis, Docker, or an external broker.

Background-worker failures can be difficult to reproduce when tests depend on
timing, external services, or a real queue. TaskProbe runs workers in-process
and lets tests coordinate explicit checkpoints, retries, cancellation, and
simulated redelivery.

## Installation

```shell
pip install taskprobe
```

For pytest users, install the fixture and test dependencies too:

```shell
pip install "taskprobe[test]"
```

The minimum Python version is 3.11; CI tests CPython 3.11 through 3.14 on
Linux and Windows.

## Supported behavior

- Async worker execution with per-task, per-delivery, and per-attempt results.
- Configurable exception retries and per-attempt timeout.
- Cooperative cancellation with bounded cleanup.
- Simulated duplicate delivery and explicit effect recording.
- Virtual clock and explicit checkpoint barriers.
- Optional pytest fixture and Taskiq in-memory execution adapter.

`AttemptOutcome` is exported from the package root for type annotations and
public result inspection. Its supported values are `completed`, `failed`,
`cancelled`, `timed_out`, and `deadlocked`.

TaskProbe is deterministic only at its controlled checkpoints and instrumented
operations. It cannot control arbitrary external I/O, calls to ordinary
`asyncio.sleep()`, blocking synchronous code, or real process and broker
failures. Simulated redelivery is not evidence of broker acknowledgement
behavior or exactly-once processing.

## Minimal example

```python
from taskprobe import WorkerScenario


async def worker(payload):
    return payload["payment_id"]


async def test_worker():
    scenario = WorkerScenario(worker)
    scenario.enqueue({"payment_id": "p-100"})
    result = await scenario.run()

    assert result.status == "completed"
    assert result.attempt_count == 1
    assert result.delivery_count == 1
```

TaskProbe records simulated behavior only. It does not infer external side
effects or claim exactly-once execution.

Core features include asyncio worker calls, exception retries, cooperative
cancellation with bounded cleanup, per-attempt timeouts for async work,
concurrent duplicate deliveries, explicit effect recording, and a virtual
clock. Timeouts use the injected clock. Blocking synchronous code and arbitrary
external I/O are not forcibly controlled.

## pytest

Install the test extra to enable the `taskprobe` pytest fixture:

```shell
pip install "taskprobe[test]"
```

```python
import pytest


@pytest.mark.asyncio
async def test_worker(taskprobe):
    async def worker(payload):
        return payload["id"]

    scenario = taskprobe(worker)
    scenario.enqueue({"id": "job-1"})
    result = await scenario.run()

    assert result.status == "completed"
```

The fixture is a convenience alias for constructing `WorkerScenario`; it does
not alter pytest's event loop or scheduling behavior.

## Optional Taskiq integration

The Taskiq adapter runs a worker through Taskiq's in-memory broker while
retaining TaskProbe's scenario controls:

```shell
pip install "taskprobe[integration-taskiq]"
```

```python
from taskprobe import WorkerScenario
from taskprobe.adapters.taskiq import TaskiqInMemoryRunner


async def worker(payload):
    return payload["id"]


async def test_taskiq_worker():
    async with TaskiqInMemoryRunner(worker) as runner:
        scenario = WorkerScenario(runner)
        scenario.enqueue({"id": "job-1"})
        result = await scenario.run()

    assert result.status == "completed"
```

This exercises Taskiq task registration and its in-process receiver only. It
does not validate external broker delivery, acknowledgements, worker processes,
or broker redelivery; TaskProbe's redelivery behavior remains simulated by the
core scenario.

## Adapter support

| Integration | Supported behavior | Not covered |
|---|---|---|
| Core `WorkerScenario` | In-process worker lifecycle and simulated delivery/retry behavior | External broker guarantees |
| Taskiq `InMemoryBroker` | Task registration, in-process receiver execution, outcome and cancellation propagation | External Taskiq brokers, acknowledgements, broker redelivery, worker processes |

See the [user guide](docs/index.md) and [architecture review](docs/architecture-review.md)
for details and limitations.

## Roadmap

The v0.1 scope focuses on the asyncio core, pytest support, and one optional
Taskiq in-memory integration. Real broker/process crash testing, additional
framework adapters, randomized schedule exploration, and rich reports remain
future work.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) for development and testing instructions,
and [CHANGELOG.md](CHANGELOG.md) for release notes. TaskProbe is
distributed under the [MIT License](LICENSE). See [VERSIONING.md](VERSIONING.md)
for the versioning policy and [SECURITY.md](SECURITY.md) for vulnerability
reporting.
