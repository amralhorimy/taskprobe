import asyncio
import json
from typing import get_args

import pytest

from taskprobe import (
    AttemptOutcome,
    AttemptResult,
    Fault,
    Probe,
    ScenarioConfigurationError,
    UnsupportedCheckpointError,
    VirtualClock,
    WorkerScenario,
)


@pytest.mark.asyncio
async def test_basic_success():
    async def worker(payload):
        return payload["value"]

    scenario = WorkerScenario(worker)
    scenario.enqueue({"value": 42})

    result = await scenario.run()

    assert result.status == "completed"
    assert result.delivery_count == 1
    assert result.attempt_count == 1


@pytest.mark.asyncio
async def test_exception_retry_then_success():
    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("temporary")
        return "ok"

    scenario = WorkerScenario(worker, max_attempts=3)
    scenario.enqueue({})

    result = await scenario.run()

    assert result.status == "completed"
    assert result.delivery_count == 1
    assert result.attempt_count == 3
    assert result.retry_delays == (0.0, 0.0)
    states = [event.state for event in result.lifecycle_events]
    assert states.count("before_retry") == 2
    assert states.count("after_execute") == 1
    assert states.count("after_attempt") == 3


@pytest.mark.asyncio
async def test_injected_exception_is_recorded_and_retried():
    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1

    scenario = WorkerScenario(worker, max_attempts=2)
    scenario.enqueue({}, task_key="injected")
    scenario.inject(
        Fault.exception(ValueError("injected")),
        at="before_execute",
        task_key="injected",
    )

    result = await scenario.run()

    assert result.status == "completed"
    assert result.attempt_count == 2
    fault_record = result.faults[0]
    assert fault_record.checkpoint == "before_execute"
    assert fault_record.kind == "exception"
    assert fault_record.task_key == "injected"
    assert fault_record.reached


@pytest.mark.asyncio
async def test_cancel_fault_can_retry_when_explicitly_enabled():
    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1

    scenario = WorkerScenario(worker, max_attempts=2, retry_cancelled=True)
    scenario.enqueue({}, task_key="cancel-retry")
    scenario.inject(
        Fault.cancel(),
        at="before_execute",
        task_key="cancel-retry",
    )

    result = await scenario.run()

    assert result.status == "completed"
    assert result.attempt_count == 2
    assert calls == 1
    assert sum(event.state == "before_retry" for event in result.lifecycle_events) == 1


@pytest.mark.asyncio
async def test_non_matching_exception_is_terminal_without_before_retry():
    async def worker(_payload):
        raise ValueError("not retryable")

    scenario = WorkerScenario(
        worker,
        max_attempts=3,
        retry_on=(KeyError,),
    )
    scenario.enqueue({})

    result = await scenario.run()

    assert result.status == "failed"
    assert result.attempt_count == 1
    assert not any(event.state == "before_retry" for event in result.lifecycle_events)
    assert not any(event.state == "after_execute" for event in result.lifecycle_events)
    assert sum(event.state == "after_attempt" for event in result.lifecycle_events) == 1


def test_scenario_can_be_configured_before_event_loop_starts():
    async def worker(_payload):
        return None

    scenario = WorkerScenario(worker)
    assert scenario.enqueue({})


def test_pytest_fixture_provides_scenario_factory(taskprobe):
    async def worker(_payload):
        return "ok"

    scenario = taskprobe(worker)
    assert isinstance(scenario, WorkerScenario)


@pytest.mark.asyncio
async def test_cancellation_runs_cleanup():
    cleaned = asyncio.Event()
    started = asyncio.Event()

    async def worker(_payload):
        started.set()
        try:
            await asyncio.Future()
        finally:
            cleaned.set()

    scenario = WorkerScenario(worker)
    scenario.enqueue({})
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(started.wait(), 1.0)
    scenario.cancel_attempt()
    result = await asyncio.wait_for(run_task, 1.0)

    assert result.status == "cancelled"
    assert cleaned.is_set()


@pytest.mark.asyncio
async def test_duplicate_effect_keys_are_observable():
    probe = Probe()

    async def worker(_payload):
        probe.record_effect("charge-created", key="payment:p-100")
        probe.record_effect("charge-created", key="payment:p-100")

    scenario = WorkerScenario(worker, probe=probe)
    scenario.enqueue({})

    result = await scenario.run()

    assert result.effect_count("charge-created") == 2
    assert result.duplicate_effect_keys("charge-created") == ["payment:p-100"]
    assert json.loads(result.to_json())["effects"][0] == {
        "name": "charge-created",
        "key": "payment:p-100",
    }
    with pytest.raises(AttributeError):
        result.effects[0].name = "changed"


@pytest.mark.asyncio
async def test_virtual_retry_delay():
    sleep_registered = asyncio.Event()

    class ObservedVirtualClock(VirtualClock):
        async def sleep(self, delay):
            sleep_registered.set()
            await super().sleep(delay)

    clock = ObservedVirtualClock()
    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("retry")
        return "ok"

    scenario = WorkerScenario(worker, clock=clock, max_attempts=2)
    scenario.enqueue({}, task_key="virtual-retry")
    scenario.inject(
        Fault.delay(1.0),
        at="after_retry_scheduled",
        task_key="virtual-retry",
    )
    run_task = asyncio.create_task(scenario.run())

    await asyncio.wait_for(sleep_registered.wait(), 1.0)
    scenario.advance_time(1.0)
    result = await asyncio.wait_for(run_task, 1.0)

    assert result.status == "completed"
    assert result.attempt_count == 2
    assert result.retry_delays == (1.0,)


@pytest.mark.asyncio
async def test_controlled_barrier():
    started = asyncio.Event()

    async def worker(_payload):
        started.set()
        await asyncio.Future()

    scenario = WorkerScenario(worker)
    scenario.enqueue({})
    scenario.pause_at("before_execute")
    run_task = asyncio.create_task(scenario.run())

    assert await scenario.wait_for_checkpoint("before_execute", timeout=1.0)
    scenario.release_checkpoint("before_execute")
    await asyncio.wait_for(started.wait(), 1.0)
    scenario.cancel_attempt()
    result = await asyncio.wait_for(run_task, 1.0)
    assert result.status == "cancelled"


@pytest.mark.asyncio
async def test_keyed_checkpoints_control_two_worker_start_order():
    started = {
        "first": asyncio.Event(),
        "second": asyncio.Event(),
    }
    execution_order = []

    async def worker(payload):
        key = payload["key"]
        execution_order.append(key)
        started[key].set()

    scenario = WorkerScenario(worker)
    scenario.enqueue({"key": "first"}, task_key="first")
    scenario.enqueue({"key": "second"}, task_key="second")
    scenario.pause_at("before_execute", task_key="first")
    scenario.pause_at("before_execute", task_key="second")
    run_task = asyncio.create_task(scenario.run())

    assert await scenario.wait_for_checkpoint(
        "before_execute",
        task_key="first",
    )
    assert await scenario.wait_for_checkpoint(
        "before_execute",
        task_key="second",
    )
    scenario.release_checkpoint("before_execute", task_key="second")
    await asyncio.wait_for(started["second"].wait(), 1.0)
    scenario.release_checkpoint("before_execute", task_key="first")
    await asyncio.wait_for(started["first"].wait(), 1.0)
    result = await asyncio.wait_for(run_task, 1.0)

    assert execution_order == ["second", "first"]
    assert result.status == "completed"


@pytest.mark.asyncio
async def test_virtual_clock_wakes_equal_deadlines_in_registration_order():
    clock = VirtualClock()
    registered = {
        "first": asyncio.Event(),
        "second": asyncio.Event(),
    }
    wake_order = []

    async def sleeper(key):
        registered[key].set()
        await clock.sleep(2.0)
        wake_order.append(key)

    first = asyncio.create_task(sleeper("first"))
    await asyncio.wait_for(registered["first"].wait(), 1.0)
    second = asyncio.create_task(sleeper("second"))
    await asyncio.wait_for(registered["second"].wait(), 1.0)

    clock.advance(2.0)
    await asyncio.gather(first, second)

    assert wake_order == ["first", "second"]


@pytest.mark.asyncio
async def test_barrier_guard_timeout_marks_delivery_deadlocked():
    called = False

    async def worker(_payload):
        nonlocal called
        called = True

    scenario = WorkerScenario(worker)
    scenario.enqueue({}, task_key="blocked")
    scenario.pause_at("before_execute", task_key="blocked")
    run_task = asyncio.create_task(scenario.run())

    assert await scenario.wait_for_checkpoint(
        "before_execute",
        timeout=1.0,
        task_key="blocked",
    )
    result = await asyncio.wait_for(run_task, 2.0)

    assert result.status == "deadlocked"
    assert result.delivery_results[0].status == "deadlocked"
    assert not called
    assert any("checkpoint barrier timeout" in item for item in result.diagnostics)


@pytest.mark.asyncio
async def test_unsupported_checkpoint():
    async def worker(_payload):
        return None

    scenario = WorkerScenario(worker)
    with pytest.raises(UnsupportedCheckpointError):
        scenario.inject(Fault.exception(RuntimeError("x")), at="after_ack")
    with pytest.raises(UnsupportedCheckpointError):
        scenario.release_checkpoint("before_execute")


@pytest.mark.asyncio
async def test_attempt_timeout_runs_cleanup_and_keeps_other_task_running():
    cleaned = asyncio.Event()

    async def worker(payload):
        if payload["kind"] == "hang":
            try:
                await asyncio.Future()
            finally:
                cleaned.set()
        return "ok"

    scenario = WorkerScenario(worker, timeout=0.01)
    scenario.enqueue({"kind": "hang"}, task_key="slow")
    scenario.enqueue({"kind": "fast"}, task_key="fast")

    result = await asyncio.wait_for(scenario.run(), 1.0)

    assert result.status == "mixed"
    assert {task.task_key: task.status for task in result.task_results} == {
        "slow": "timed_out",
        "fast": "completed",
    }
    assert cleaned.is_set()


@pytest.mark.asyncio
async def test_redeliveries_for_same_task_execute_concurrently_and_aggregate_correctly():
    both_started = asyncio.Event()
    release = asyncio.Event()
    active = 0
    max_active = 0

    async def worker(_payload):
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        if active == 2:
            both_started.set()
        try:
            await release.wait()
        finally:
            active -= 1

    scenario = WorkerScenario(worker)
    scenario.enqueue({"id": "job"}, task_key="job")
    scenario.redeliver("job", count=1)
    run_task = asyncio.create_task(scenario.run())

    await asyncio.wait_for(both_started.wait(), 1.0)
    release.set()
    result = await asyncio.wait_for(run_task, 1.0)

    assert max_active == 2
    assert result.delivery_count == 2
    assert result.attempt_count == 2
    assert result.task_results[0].delivery_count == 2
    assert result.task_results[0].status == "completed"


@pytest.mark.asyncio
async def test_worker_can_schedule_redelivery_while_logical_task_is_running():
    second_started = asyncio.Event()
    release = asyncio.Event()
    calls = 0
    scenario: WorkerScenario

    async def worker(_payload):
        nonlocal calls
        calls += 1
        if calls == 1:
            scenario.redeliver("active-task")
        else:
            second_started.set()
        await release.wait()

    scenario = WorkerScenario(worker)
    scenario.enqueue({}, task_key="active-task")
    run_task = asyncio.create_task(scenario.run())

    await asyncio.wait_for(second_started.wait(), 1.0)
    release.set()
    result = await asyncio.wait_for(run_task, 1.0)

    assert result.delivery_count == 2
    assert result.attempt_count == 2
    assert result.task_results[0].delivery_count == 2
    assert result.status == "completed"


@pytest.mark.asyncio
async def test_redelivery_after_task_is_terminal_is_rejected():
    async def worker(_payload):
        return None

    scenario = WorkerScenario(worker)
    scenario.enqueue({}, task_key="done")
    await scenario.run()

    with pytest.raises(ScenarioConfigurationError, match="terminal"):
        scenario.redeliver("done")


@pytest.mark.asyncio
async def test_timeout_retry_can_complete():
    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.Future()
        return "ok"

    scenario = WorkerScenario(
        worker,
        timeout=0.01,
        max_attempts=2,
        retry_timed_out=True,
    )
    scenario.enqueue({}, task_key="retry-timeout")

    result = await asyncio.wait_for(scenario.run(), 1.0)

    assert result.status == "completed"
    assert result.attempt_count == 2
    assert result.delivery_results[0].retry_delays == (0.0,)


@pytest.mark.asyncio
async def test_virtual_timeout_advancement_retries_without_wall_clock_wait():
    timeout_registered = asyncio.Event()
    first_attempt_started = asyncio.Event()

    class ObservedVirtualClock(VirtualClock):
        async def sleep(self, delay):
            timeout_registered.set()
            await super().sleep(delay)

    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_attempt_started.set()
            await asyncio.Future()
        return "ok"

    clock = ObservedVirtualClock()
    scenario = WorkerScenario(
        worker,
        clock=clock,
        timeout=3.0,
        max_attempts=2,
        retry_timed_out=True,
    )
    scenario.enqueue({}, task_key="virtual-timeout")
    run_task = asyncio.create_task(scenario.run())

    await asyncio.wait_for(first_attempt_started.wait(), 1.0)
    await asyncio.wait_for(timeout_registered.wait(), 1.0)
    scenario.advance_time(3.0)
    result = await asyncio.wait_for(run_task, 1.0)

    assert result.status == "completed"
    assert result.attempt_count == 2


@pytest.mark.asyncio
async def test_cleanup_grace_is_bounded_when_worker_suppresses_cancellation():
    cleanup_started = asyncio.Event()
    allow_cleanup = asyncio.Event()
    cleanup_finished = asyncio.Event()

    async def worker(_payload):
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cleanup_started.set()
            await allow_cleanup.wait()
            cleanup_finished.set()

    scenario = WorkerScenario(worker, timeout=0.01, cleanup_timeout=0.01)
    scenario.enqueue({}, task_key="slow-cleanup")

    result = await asyncio.wait_for(scenario.run(), 1.0)

    assert result.status == "timed_out"
    assert cleanup_started.is_set()
    assert any("cancellation_cleanup_timeout" in item for item in result.diagnostics)
    allow_cleanup.set()
    await asyncio.wait_for(cleanup_finished.wait(), 1.0)


def test_virtual_clock_rejects_non_finite_time_values():
    with pytest.raises(ValueError):
        VirtualClock(float("nan"))
    with pytest.raises(ValueError):
        Fault.delay(float("inf"))
    with pytest.raises(ValueError):
        Fault.delay(True)
    with pytest.raises(ValueError):
        Fault.delay("1")


@pytest.mark.parametrize(
    "value",
    [True, "1", None, 1j, float("nan"), float("inf"), float("-inf")],
)
def test_virtual_clock_start_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        VirtualClock(value)


@pytest.mark.parametrize(
    "value",
    [True, "1", None, 1j, float("nan"), float("inf"), float("-inf"), -1],
)
@pytest.mark.asyncio
async def test_virtual_clock_sleep_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        await VirtualClock().sleep(value)


@pytest.mark.parametrize(
    "value",
    [True, "1", None, 1j, float("nan"), float("inf"), float("-inf"), -1],
)
def test_virtual_clock_advance_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        VirtualClock().advance(value)


@pytest.mark.parametrize("value", [0, 1, 0.0, 1.5])
def test_virtual_clock_accepts_valid_start_and_advance_values(value):
    clock = VirtualClock(value)
    assert clock.now() == value
    clock.advance(0)
    assert clock.now() == value


@pytest.mark.parametrize(
    "start, delta",
    [(1e308, 1e308), (1.7976931348623157e308, 1e308)],
)
def test_virtual_clock_advance_rejects_overflow_without_mutation(start, delta):
    clock = VirtualClock(start)
    sleepers = list(clock._sleepers)

    with pytest.raises(ValueError, match="finite"):
        clock.advance(delta)

    assert clock.now() == start
    assert clock._sleepers == sleepers


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "start, delay",
    [(1e308, 1e308), (1.7976931348623157e308, 1e308)],
)
async def test_virtual_clock_sleep_rejects_overflow_without_mutation(start, delay):
    clock = VirtualClock(start)
    sleeper_count = len(clock._sleepers)

    with pytest.raises(ValueError, match="finite"):
        await clock.sleep(delay)

    assert clock.now() == start
    assert len(clock._sleepers) == sleeper_count


@pytest.mark.asyncio
async def test_virtual_clock_accepts_zero_and_integer_sleep_values():
    clock = VirtualClock()
    await clock.sleep(0)
    sleeper = asyncio.create_task(clock.sleep(1))
    await asyncio.sleep(0)
    clock.advance(1)
    await sleeper


def test_attempt_outcome_is_exported_with_documented_values():
    import taskprobe

    assert "AttemptOutcome" in taskprobe.__all__
    assert get_args(AttemptOutcome) == (
        "completed",
        "failed",
        "cancelled",
        "timed_out",
        "deadlocked",
    )
    assert AttemptResult is not None


@pytest.mark.asyncio
async def test_attempt_result_supports_all_lowercase_terminal_outcomes():
    async def completed_worker(_payload):
        return "ok"

    async def failed_worker(_payload):
        raise ValueError("terminal")

    async def blocked_worker(_payload):
        await asyncio.Future()

    scenarios = {
        "completed": WorkerScenario(completed_worker),
        "failed": WorkerScenario(failed_worker, retry_on=()),
        "timed_out": WorkerScenario(blocked_worker, timeout=0.01),
        "deadlocked": WorkerScenario(completed_worker),
    }
    scenarios["completed"].enqueue({})
    scenarios["failed"].enqueue({})
    scenarios["timed_out"].enqueue({})
    scenarios["deadlocked"].enqueue({})
    scenarios["deadlocked"].pause_at("before_execute", guard_timeout=0.01)

    results = {outcome: await scenario.run() for outcome, scenario in scenarios.items()}

    cancelled_started = asyncio.Event()

    async def cancelled_worker(_payload):
        cancelled_started.set()
        await asyncio.Future()

    cancelled_scenario = WorkerScenario(cancelled_worker)
    cancelled_scenario.enqueue({})
    cancelled_run = asyncio.create_task(cancelled_scenario.run())
    await asyncio.wait_for(cancelled_started.wait(), 1.0)
    cancelled_scenario.cancel_attempt()
    results["cancelled"] = await asyncio.wait_for(cancelled_run, 1.0)

    for outcome, result in results.items():
        attempt = result.delivery_results[0].attempt_results[0]
        assert attempt.outcome == outcome
        assert (
            json.loads(result.to_json())["delivery_results"][0]["attempt_results"][0]["outcome"]
            == outcome
        )


@pytest.mark.asyncio
async def test_virtual_clock_compacts_mixed_sleeper_workloads(monkeypatch):
    clock = VirtualClock()
    woke = []
    active_count = 4

    async def register_sleepers(entries):
        registered = asyncio.Event()
        started = 0

        async def sleeper(key, delay):
            nonlocal started
            started += 1
            if started == len(entries):
                registered.set()
            await clock.sleep(delay)
            woke.append(key)

        tasks = [asyncio.create_task(sleeper(key, delay)) for key, delay in entries]
        await asyncio.wait_for(registered.wait(), 1.0)
        return tasks

    active_entries = [(f"active-{index}", 5) for index in range(active_count)]
    active_tasks = await register_sleepers(active_entries)
    cancelled_total = 0
    for batch in range(4):
        entries = [(f"cancelled-{batch}-{index}", 1000) for index in range(300)]
        tasks = await register_sleepers(entries)
        cancelled_total += len(tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        assert len(clock._sleepers) <= active_count + 127

    assert cancelled_total == 1200
    clock.advance(4)
    assert woke == []
    clock.advance(1)
    await asyncio.gather(*active_tasks)
    assert woke == [f"active-{index}" for index in range(active_count)]
    clock.advance(995)
    assert woke == [f"active-{index}" for index in range(active_count)]
    assert clock._sleepers == []


def _assert_no_new_pending_tasks(existing_tasks):
    current = asyncio.current_task()
    pending = [
        task
        for task in asyncio.all_tasks()
        if task is not current and task not in existing_tasks and not task.done()
    ]
    assert pending == []


@pytest.mark.asyncio
async def test_completion_and_timeout_both_ready_select_completion():
    class ControlledClock:
        def __init__(self):
            self.started = asyncio.Event()
            self.deadline_ready = asyncio.Event()
            self.expired = False
            self._deadline = None

        def now(self):
            return 0.0

        async def sleep(self, _delay):
            self._deadline = asyncio.get_running_loop().create_future()
            self.started.set()
            self.deadline_ready.set()
            await self._deadline

        def expire(self):
            self.expired = True
            self._deadline.set_result(None)

    clock = ControlledClock()
    worker_started = asyncio.Event()
    worker_completed = asyncio.Event()

    async def worker(_payload):
        worker_started.set()
        await clock.deadline_ready.wait()
        clock.expire()
        worker_completed.set()
        return "ok"

    scenario = WorkerScenario(worker, clock=clock, timeout=1)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(worker_started.wait(), 1.0)
    await asyncio.wait_for(clock.started.wait(), 1.0)
    result = await asyncio.wait_for(run_task, 1.0)

    assert clock.expired and worker_completed.is_set()
    assert result.status == "completed"
    assert result.delivery_results[0].attempt_results[0].outcome == "completed"
    states = [event.state for event in result.lifecycle_events]
    assert states.index("COMPLETED") < states.index("after_execute") < states.index("after_attempt")
    assert "on_timeout" not in states
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
async def test_timeout_ready_before_worker_completion_selects_timeout():
    class ControlledClock:
        def __init__(self):
            self.started = asyncio.Event()
            self._deadline = None

        def now(self):
            return 0.0

        async def sleep(self, _delay):
            self._deadline = asyncio.get_running_loop().create_future()
            self.started.set()
            await self._deadline

        def expire(self):
            self._deadline.set_result(None)

    clock = ControlledClock()
    worker_started = asyncio.Event()
    cleaned = asyncio.Event()

    async def worker(_payload):
        worker_started.set()
        try:
            await asyncio.Future()
        finally:
            cleaned.set()

    scenario = WorkerScenario(worker, clock=clock, timeout=1)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(worker_started.wait(), 1.0)
    await asyncio.wait_for(clock.started.wait(), 1.0)
    clock.expire()
    result = await asyncio.wait_for(run_task, 1.0)

    assert result.status == "timed_out"
    assert cleaned.is_set()
    assert result.delivery_results[0].attempt_results[0].outcome == "timed_out"
    states = [event.state for event in result.lifecycle_events]
    assert states.index("on_timeout") < states.index("TIMED_OUT") < states.index("after_attempt")
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
async def test_worker_completion_before_timeout_cancels_deadline():
    class ControlledClock:
        def __init__(self):
            self.started = asyncio.Event()
            self._deadline = None

        def now(self):
            return 0.0

        async def sleep(self, _delay):
            self._deadline = asyncio.get_running_loop().create_future()
            self.started.set()
            await self._deadline

    clock = ControlledClock()
    worker_started = asyncio.Event()

    async def worker(_payload):
        worker_started.set()
        return "ok"

    scenario = WorkerScenario(worker, clock=clock, timeout=1)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(worker_started.wait(), 1.0)
    await asyncio.wait_for(clock.started.wait(), 1.0)
    result = await asyncio.wait_for(run_task, 1.0)

    assert result.status == "completed"
    assert clock._deadline.cancelled()
    states = [event.state for event in result.lifecycle_events]
    assert states.index("after_execute") < states.index("after_attempt")
    assert "on_timeout" not in states
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
async def test_completion_and_explicit_cancellation_both_ready_select_cancellation():
    started = asyncio.Event()
    completed = asyncio.Event()
    cancellation_callback_ran = asyncio.Event()
    scenario: WorkerScenario

    async def worker(_payload):
        started.set()

        def cancel_callback():
            cancellation_callback_ran.set()
            scenario.cancel_attempt()

        asyncio.get_running_loop().call_soon(cancel_callback)
        completed.set()
        return "ok"

    scenario = WorkerScenario(worker)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(started.wait(), 1.0)
    await asyncio.wait_for(completed.wait(), 1.0)
    await asyncio.wait_for(cancellation_callback_ran.wait(), 1.0)
    result = await asyncio.wait_for(run_task, 1.0)

    assert started.is_set() and completed.is_set()
    assert result.status == "cancelled"
    assert result.delivery_results[0].attempt_results[0].outcome == "cancelled"
    states = [event.state for event in result.lifecycle_events]
    assert states.index("on_cancel") < states.index("CANCELLED") < states.index("after_attempt")
    assert "after_execute" not in states
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
async def test_completion_before_explicit_cancellation_keeps_completion():
    started = asyncio.Event()
    finish_worker = asyncio.Event()
    completed = asyncio.Event()
    cancellation_was_set_after_completion = asyncio.Future()

    async def worker(_payload):
        started.set()
        await finish_worker.wait()
        completed.set()
        return "ok"

    scenario = WorkerScenario(worker)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(started.wait(), 1.0)
    worker_tasks = [task for tasks in scenario._active_tasks.values() for task in tasks]
    assert len(worker_tasks) == 1

    def cancel_after_completion(_task):
        scenario.cancel_attempt()
        cancellation_was_set_after_completion.set_result(
            any(event.is_set() for events in scenario._cancel_events.values() for event in events)
        )

    worker_tasks[0].add_done_callback(cancel_after_completion)
    finish_worker.set()
    await asyncio.wait_for(completed.wait(), 1.0)
    result = await asyncio.wait_for(run_task, 1.0)
    await asyncio.wait_for(cancellation_was_set_after_completion, 1.0)

    assert result.status == "completed"
    states = [event.state for event in result.lifecycle_events]
    assert states.index("after_execute") < states.index("after_attempt")
    assert "on_cancel" not in states
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
async def test_explicit_cancellation_and_timeout_both_ready_select_cancellation():
    class ControlledClock:
        def __init__(self):
            self.started = asyncio.Event()
            self.expired = False
            self._deadline = None

        def now(self):
            return 0.0

        async def sleep(self, _delay):
            self._deadline = asyncio.get_running_loop().create_future()
            self.started.set()
            await self._deadline

        def expire(self):
            self.expired = True
            self._deadline.set_result(None)

    clock = ControlledClock()
    worker_started = asyncio.Event()

    async def worker(_payload):
        worker_started.set()
        await asyncio.Future()

    scenario = WorkerScenario(worker, clock=clock, timeout=1)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(worker_started.wait(), 1.0)
    await asyncio.wait_for(clock.started.wait(), 1.0)
    scenario.cancel_attempt()
    clock.expire()
    result = await asyncio.wait_for(run_task, 1.0)

    assert clock.expired
    assert clock._deadline.done()
    assert result.status == "cancelled"
    states = [event.state for event in result.lifecycle_events]
    assert "on_cancel" in states and "on_timeout" not in states
    assert states.index("on_cancel") < states.index("after_attempt")
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
async def test_explicit_cancellation_before_timeout_cancels_deadline():
    class ControlledClock:
        def __init__(self):
            self.started = asyncio.Event()
            self._deadline = None

        def now(self):
            return 0.0

        async def sleep(self, _delay):
            self._deadline = asyncio.get_running_loop().create_future()
            self.started.set()
            await self._deadline

    clock = ControlledClock()
    worker_started = asyncio.Event()

    async def worker(_payload):
        worker_started.set()
        await asyncio.Future()

    scenario = WorkerScenario(worker, clock=clock, timeout=1)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(worker_started.wait(), 1.0)
    await asyncio.wait_for(clock.started.wait(), 1.0)
    scenario.cancel_attempt()
    result = await asyncio.wait_for(run_task, 1.0)

    assert result.status == "cancelled"
    assert clock._deadline.cancelled()
    states = [event.state for event in result.lifecycle_events]
    assert "on_cancel" in states and "on_timeout" not in states
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
async def test_worker_finishing_during_cancellation_cleanup_keeps_cancelled_outcome():
    started = asyncio.Event()
    cleanup_started = asyncio.Event()
    allow_cleanup = asyncio.Event()
    cleanup_finished = asyncio.Event()

    async def worker(_payload):
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cleanup_started.set()
            await allow_cleanup.wait()
            cleanup_finished.set()
            return "late success"

    scenario = WorkerScenario(worker, cleanup_timeout=1)
    scenario.enqueue({})
    existing_tasks = set(asyncio.all_tasks())
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(started.wait(), 1.0)
    scenario.cancel_attempt()
    await asyncio.wait_for(cleanup_started.wait(), 1.0)
    assert not run_task.done()
    allow_cleanup.set()
    result = await asyncio.wait_for(run_task, 1.0)

    assert cleanup_finished.is_set()
    assert result.status == "cancelled"
    states = [event.state for event in result.lifecycle_events]
    assert states.index("on_cancel") < states.index("CANCELLED") < states.index("after_attempt")
    assert "after_execute" not in states
    _assert_no_new_pending_tasks(existing_tasks)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("checkpoint", "expected_retry_scheduled"),
    [("before_retry", False), ("after_retry_scheduled", True)],
)
async def test_attempt_retry_scheduled_reflects_lifecycle_event(
    checkpoint,
    expected_retry_scheduled,
):
    async def worker(_payload):
        raise ValueError("retry")

    scenario = WorkerScenario(worker, max_attempts=2)
    scenario.enqueue({})
    scenario.pause_at(checkpoint, guard_timeout=0.01)

    result = await scenario.run()

    attempt = result.delivery_results[0].attempt_results[0]
    assert result.status == "deadlocked"
    assert attempt.outcome == "deadlocked"
    assert attempt.retry_scheduled is expected_retry_scheduled
    has_schedule_event = any(event.state == "RETRY_SCHEDULED" for event in result.lifecycle_events)
    assert has_schedule_event is expected_retry_scheduled


@pytest.mark.asyncio
async def test_after_attempt_runs_once_per_actual_attempt():
    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("temporary")
        return "ok"

    scenario = WorkerScenario(worker, max_attempts=3)
    scenario.enqueue({})

    result = await scenario.run()

    assert result.status == "completed"
    assert calls == 3
    assert sum(event.state == "after_attempt" for event in result.lifecycle_events) == 3


@pytest.mark.asyncio
async def test_after_attempt_runs_for_terminal_exception():
    async def worker(_payload):
        raise KeyError("terminal")

    scenario = WorkerScenario(worker, max_attempts=3, retry_on=(ValueError,))
    scenario.enqueue({})

    result = await scenario.run()

    assert result.status == "failed"
    assert sum(event.state == "after_attempt" for event in result.lifecycle_events) == 1
    assert result.delivery_results[0].attempt_results[0].outcome == "failed"


@pytest.mark.asyncio
async def test_after_attempt_runs_for_explicit_cancellation():
    started = asyncio.Event()

    async def worker(_payload):
        started.set()
        await asyncio.Future()

    scenario = WorkerScenario(worker)
    scenario.enqueue({})
    run_task = asyncio.create_task(scenario.run())
    await asyncio.wait_for(started.wait(), 1.0)
    scenario.cancel_attempt()

    result = await asyncio.wait_for(run_task, 1.0)

    assert result.status == "cancelled"
    assert sum(event.state == "after_attempt" for event in result.lifecycle_events) == 1
    assert result.delivery_results[0].attempt_results[0].outcome == "cancelled"


@pytest.mark.asyncio
async def test_after_attempt_runs_for_timeout():
    async def worker(_payload):
        await asyncio.Future()

    scenario = WorkerScenario(worker, timeout=0.01)
    scenario.enqueue({})

    result = await asyncio.wait_for(scenario.run(), 1.0)

    assert result.status == "timed_out"
    assert sum(event.state == "after_attempt" for event in result.lifecycle_events) == 1
    assert result.delivery_results[0].attempt_results[0].outcome == "timed_out"


@pytest.mark.asyncio
async def test_on_cancel_fault_is_recorded_and_cancellation_is_propagated():
    async def worker(_payload):
        return None

    scenario = WorkerScenario(worker)
    scenario.enqueue({}, task_key="cancelled")
    scenario.inject(Fault.cancel(), at="before_execute", task_key="cancelled")
    scenario.inject(Fault.cancel(), at="on_cancel", task_key="cancelled")

    result = await scenario.run()

    assert result.status == "cancelled"
    assert [record.checkpoint for record in result.faults] == [
        "before_execute",
        "on_cancel",
    ]
    assert sum(event.state == "on_cancel" for event in result.lifecycle_events) == 1


@pytest.mark.asyncio
async def test_cancelled_sleeper_heap_stays_bounded_and_order_is_stable():
    clock = VirtualClock()

    async def sleeper() -> None:
        await clock.sleep(100.0)

    tasks = [asyncio.create_task(sleeper()) for _ in range(500)]
    await asyncio.sleep(0)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    assert len(clock._sleepers) <= 500

    tasks = [asyncio.create_task(sleeper()) for _ in range(500)]
    await asyncio.sleep(0)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    assert len(clock._sleepers) <= 100


@pytest.mark.asyncio
async def test_attempt_results_expose_each_actual_attempt():
    calls = 0

    async def worker(_payload):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("temporary")
        return "ok"

    scenario = WorkerScenario(worker, max_attempts=3)
    scenario.enqueue({})

    result = await scenario.run()
    attempts = result.delivery_results[0].attempt_results

    assert len(attempts) == 3
    assert [attempt.attempt for attempt in attempts] == [1, 2, 3]
    assert [attempt.outcome for attempt in attempts] == [
        "failed",
        "failed",
        "completed",
    ]
    assert attempts[0].error == "ValueError"
    assert attempts[0].retry_scheduled is True
    assert attempts[2].retry_scheduled is False


@pytest.mark.asyncio
async def test_mixed_task_outcomes_are_not_misclassified():
    async def completed_worker(payload):
        if payload["ok"]:
            return "ok"
        raise ValueError("bad")

    scenario = WorkerScenario(completed_worker)
    scenario.enqueue({"ok": True}, task_key="ok")
    scenario.enqueue({"ok": False}, task_key="bad")

    result = await scenario.run()

    assert result.status == "mixed"


@pytest.mark.asyncio
async def test_after_attempt_event_is_visible_before_barrier_release():
    async def worker(_payload):
        return "ok"

    scenario = WorkerScenario(worker)
    scenario.enqueue({})
    scenario.pause_at("after_attempt")
    run_task = asyncio.create_task(scenario.run())

    assert await scenario.wait_for_checkpoint("after_attempt", timeout=1.0)
    assert sum(event.state == "after_attempt" for event in scenario._lifecycle_events) == 1

    scenario.release_checkpoint("after_attempt")
    result = await asyncio.wait_for(run_task, 1.0)
    assert result.status == "completed"


def test_important_public_configuration_is_validated_early():
    async def worker(_payload):
        return None

    with pytest.raises(ScenarioConfigurationError):
        WorkerScenario(None)
    with pytest.raises(ScenarioConfigurationError):
        WorkerScenario(worker, max_attempts=True)
    with pytest.raises(ScenarioConfigurationError):
        WorkerScenario(worker, timeout=True)
    with pytest.raises(ScenarioConfigurationError):
        WorkerScenario(worker, retry_on=(Exception, asyncio.CancelledError))
    with pytest.raises(ScenarioConfigurationError):
        WorkerScenario(worker, retry_cancelled=1)
    with pytest.raises(ScenarioConfigurationError):
        WorkerScenario(worker, retry_timed_out="yes")
    with pytest.raises(ScenarioConfigurationError):
        WorkerScenario(worker, probe=object())

    scenario = WorkerScenario(worker)
    with pytest.raises(ScenarioConfigurationError):
        scenario.enqueue({}, task_key="")
    with pytest.raises(ScenarioConfigurationError):
        scenario.enqueue({}, delivery_id=123)
