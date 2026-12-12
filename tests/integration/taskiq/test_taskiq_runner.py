import asyncio

import pytest

pytest.importorskip("taskiq")


@pytest.mark.asyncio
async def test_taskiq_in_memory_runner_executes_worker():
    from taskprobe import WorkerScenario
    from taskprobe.adapters.taskiq import TaskiqInMemoryRunner

    async def worker(payload):
        return payload["value"] * 2

    async with TaskiqInMemoryRunner(worker) as runner:
        scenario = WorkerScenario(runner)
        scenario.enqueue({"value": 21})
        result = await scenario.run()

    assert result.status == "completed"
    assert result.delivery_count == 1
    assert result.attempt_count == 1


@pytest.mark.asyncio
async def test_taskiq_exception_preserves_retry_semantics():
    from taskprobe import WorkerScenario
    from taskprobe.adapters.taskiq import TaskiqInMemoryRunner

    attempts = 0

    async def worker(_payload):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ValueError("transient")
        return "ok"

    async with TaskiqInMemoryRunner(worker) as runner:
        scenario = WorkerScenario(runner, max_attempts=2)
        scenario.enqueue({})
        result = await scenario.run()

    assert result.status == "completed"
    assert result.attempt_count == 2


@pytest.mark.asyncio
async def test_taskiq_cancellation_propagates_to_worker():
    from taskprobe import WorkerScenario
    from taskprobe.adapters.taskiq import TaskiqInMemoryRunner

    started = asyncio.Event()
    cleaned = asyncio.Event()

    async def worker(_payload):
        started.set()
        try:
            await asyncio.Future()
        finally:
            cleaned.set()

    async with TaskiqInMemoryRunner(worker) as runner:
        scenario = WorkerScenario(runner)
        scenario.enqueue({})
        running = asyncio.create_task(scenario.run())
        await asyncio.wait_for(started.wait(), 1.0)
        scenario.cancel_attempt()
        result = await asyncio.wait_for(running, 1.0)

    assert result.status == "cancelled"
    assert cleaned.is_set()
