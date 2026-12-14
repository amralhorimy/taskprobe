from __future__ import annotations

import asyncio
import inspect
import math
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

from ..clock.real import RealClock
from ..exceptions import ScenarioConfigurationError, UnsupportedCheckpointError
from ..faults import Fault
from ..probes.recorder import Probe
from ..types import (
    AttemptOutcome,
    AttemptResult,
    DeliveryResult,
    FaultRecord,
    LifecycleEvent,
    ScenarioResult,
    TaskResult,
)

Worker = Callable[[Any], Any | Awaitable[Any]]


class Clock(Protocol):
    def now(self) -> float: ...

    async def sleep(self, delay: float) -> None: ...


CORE_CHECKPOINTS = frozenset(
    {
        "before_execute",
        "after_execute",
        "after_attempt",
        "before_retry",
        "after_retry_scheduled",
        "on_cancel",
        "on_timeout",
    }
)

FAULT_CHECKPOINTS = {
    "exception": {"before_execute"},
    "cancel": {"before_execute", "on_cancel"},
    "delay": {"before_execute", "after_retry_scheduled"},
}


@dataclass(slots=True)
class _FaultInjection:
    fault: Fault
    checkpoint: str
    task_key: str | None
    remaining: int


@dataclass(slots=True)
class _Barrier:
    released: asyncio.Event
    reached: asyncio.Event
    expired: asyncio.Event
    guard_timeout: float
    timer: asyncio.TimerHandle | None = None
    diagnostic_recorded: bool = False


class _CheckpointTimedOut(Exception):
    def __init__(self, checkpoint: str) -> None:
        self.checkpoint = checkpoint
        super().__init__(checkpoint)


class WorkerScenario:
    def __init__(
        self,
        worker: Worker,
        *,
        clock: Clock | None = None,
        max_attempts: int = 1,
        retry_on: tuple[type[Exception], ...] = (Exception,),
        timeout: float | None = None,
        retry_cancelled: bool = False,
        retry_timed_out: bool = False,
        cleanup_timeout: float = 1.0,
        probe: Probe | None = None,
    ) -> None:
        if not callable(worker):
            raise ScenarioConfigurationError("worker must be callable")
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise ScenarioConfigurationError("max_attempts must be at least 1")
        if timeout is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ScenarioConfigurationError("timeout must be positive or None")
        if (
            isinstance(cleanup_timeout, bool)
            or not isinstance(cleanup_timeout, (int, float))
            or not math.isfinite(cleanup_timeout)
            or cleanup_timeout <= 0
        ):
            raise ScenarioConfigurationError("cleanup_timeout must be positive")
        if not isinstance(retry_on, tuple) or any(
            not isinstance(exc, type) or not issubclass(exc, Exception) for exc in retry_on
        ):
            raise ScenarioConfigurationError("retry_on must be a tuple of Exception subclasses")
        if not isinstance(retry_cancelled, bool):
            raise ScenarioConfigurationError("retry_cancelled must be a boolean")
        if not isinstance(retry_timed_out, bool):
            raise ScenarioConfigurationError("retry_timed_out must be a boolean")
        if clock is not None and (
            not callable(getattr(clock, "now", None)) or not callable(getattr(clock, "sleep", None))
        ):
            raise ScenarioConfigurationError("clock must provide now() and async sleep()")
        if probe is not None and not isinstance(probe, Probe):
            raise ScenarioConfigurationError("probe must be a Probe")

        self.worker = worker
        self.clock = clock if clock is not None else RealClock()
        self.max_attempts = max_attempts
        self.retry_on = retry_on
        self.timeout = timeout
        self.retry_cancelled = retry_cancelled
        self.retry_timed_out = retry_timed_out
        self.cleanup_timeout = cleanup_timeout
        self.probe = probe if probe is not None else Probe()

        self._payloads: list[tuple[str, str, Any]] = []
        self._task_delivery_ids: dict[str, list[str]] = {}
        self._task_states: dict[str, str] = {}
        self._faults: list[_FaultInjection] = []
        self._checkpoint_hits: dict[str, int] = {}
        self._barriers: dict[str, _Barrier] = {}
        self._active_tasks: dict[str, set[asyncio.Task[Any]]] = {}
        self._cancel_events: dict[str, set[asyncio.Event]] = {}
        self._delivery_results: dict[str, DeliveryResult] = {}
        self._lifecycle_events: list[LifecycleEvent] = []
        self._fault_records: list[FaultRecord] = []
        self._retry_delays: list[float] = []
        self._diagnostics: list[str] = []
        self._task_group: asyncio.TaskGroup | None = None
        self._run_started = False

    def enqueue(
        self,
        payload: Any,
        *,
        delivery_id: str | None = None,
        task_key: str | None = None,
    ) -> str:
        if self._run_started:
            raise ScenarioConfigurationError("enqueue must be called before run")
        resolved_task_key = self._resolve_id(task_key, "task")
        if resolved_task_key in self._task_delivery_ids:
            raise ScenarioConfigurationError(f"duplicate task_key: {resolved_task_key}")
        resolved_delivery_id = self._resolve_id(delivery_id, "delivery")
        if self._delivery_id_exists(resolved_delivery_id):
            raise ScenarioConfigurationError(f"duplicate delivery_id: {resolved_delivery_id}")

        self._payloads.append((resolved_delivery_id, resolved_task_key, payload))
        self._task_delivery_ids[resolved_task_key] = [resolved_delivery_id]
        self._task_states[resolved_task_key] = "ENQUEUED"
        self._record("CREATED", resolved_task_key, resolved_delivery_id)
        self._record("ENQUEUED", resolved_task_key, resolved_delivery_id)
        return resolved_delivery_id

    @staticmethod
    def _resolve_id(value: str | None, kind: str) -> str:
        if value is None:
            return str(uuid.uuid4())
        if not isinstance(value, str) or not value:
            raise ScenarioConfigurationError(f"{kind}_id/key must not be empty")
        return value

    def _delivery_id_exists(self, delivery_id: str) -> bool:
        return any(existing_id == delivery_id for existing_id, _, _ in self._payloads)

    def redeliver(
        self,
        task_key: str,
        source_delivery_id: str | None = None,
        *,
        count: int = 1,
    ) -> list[str]:
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ScenarioConfigurationError("redelivery count must be at least 1")
        if not isinstance(task_key, str) or not task_key:
            raise ScenarioConfigurationError("task_key must be a non-empty string")
        if task_key not in self._task_delivery_ids:
            raise ScenarioConfigurationError(f"unknown task_key: {task_key}")
        if self._task_states[task_key] not in {"ENQUEUED", "RUNNING"}:
            raise ScenarioConfigurationError(f"cannot redeliver terminal task: {task_key}")

        source_ids = self._task_delivery_ids[task_key]
        if source_delivery_id is not None and source_delivery_id not in source_ids:
            raise ScenarioConfigurationError(f"unknown delivery_id for task: {source_delivery_id}")

        source_id = source_delivery_id if source_delivery_id is not None else source_ids[0]
        source_payload = next(
            payload for delivery_id, _, payload in self._payloads if delivery_id == source_id
        )
        new_ids: list[str] = []
        for _ in range(count):
            delivery_id = str(uuid.uuid4())
            if self._delivery_id_exists(delivery_id):
                raise ScenarioConfigurationError("generated duplicate delivery_id")
            self._payloads.append((delivery_id, task_key, source_payload))
            self._task_delivery_ids[task_key].append(delivery_id)
            new_ids.append(delivery_id)
            if self._task_group is not None:
                self._task_group.create_task(
                    self._execute_delivery(delivery_id, task_key, source_payload)
                )
        return new_ids

    def inject(
        self,
        fault: Fault,
        *,
        at: str,
        task_key: str | None = None,
        count: int = 1,
    ) -> None:
        if not isinstance(fault, Fault):
            raise ScenarioConfigurationError("fault must be a Fault")
        if not isinstance(at, str):
            raise ScenarioConfigurationError("checkpoint name must be a string")
        if at not in CORE_CHECKPOINTS:
            raise UnsupportedCheckpointError(f"unsupported checkpoint: {at}")
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ScenarioConfigurationError("fault count must be at least 1")
        supported_at = FAULT_CHECKPOINTS.get(fault.kind)
        if supported_at is None:
            raise UnsupportedCheckpointError(f"unsupported fault kind: {fault.kind}")
        if at not in supported_at:
            raise UnsupportedCheckpointError(
                f"{fault.kind} fault is unsupported at checkpoint {at}"
            )
        if task_key is not None and task_key not in self._task_delivery_ids:
            raise ScenarioConfigurationError(f"unknown task_key: {task_key}")
        self._faults.append(_FaultInjection(fault, at, task_key, count))

    def pause_at(
        self,
        checkpoint: str,
        task_key: str | None = None,
        *,
        guard_timeout: float = 5.0,
    ) -> None:
        if checkpoint not in CORE_CHECKPOINTS:
            raise UnsupportedCheckpointError(f"unsupported checkpoint: {checkpoint}")
        if (
            isinstance(guard_timeout, bool)
            or not isinstance(guard_timeout, (int, float))
            or not math.isfinite(guard_timeout)
            or guard_timeout <= 0
        ):
            raise ScenarioConfigurationError("barrier guard timeout must be positive")
        key = self._barrier_key(checkpoint, task_key)
        self._barriers[key] = _Barrier(
            released=asyncio.Event(),
            reached=asyncio.Event(),
            expired=asyncio.Event(),
            guard_timeout=guard_timeout,
        )

    def _barrier_key(self, checkpoint: str, task_key: str | None) -> str:
        return f"{task_key or '__scenario__'}:{checkpoint}"

    def wait_for_checkpoint(
        self,
        checkpoint: str,
        *,
        timeout: float = 5.0,
        task_key: str | None = None,
    ) -> Awaitable[bool]:
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ScenarioConfigurationError("checkpoint timeout must be positive")
        key = self._barrier_key(checkpoint, task_key)
        barrier = self._barriers.get(key)
        if barrier is None:
            raise UnsupportedCheckpointError(
                f"checkpoint {checkpoint} was not configured for pause"
            )
        barrier.guard_timeout = timeout

        async def wait() -> bool:
            try:
                await asyncio.wait_for(barrier.reached.wait(), timeout)
                if not barrier.released.is_set() and not barrier.expired.is_set():
                    loop = asyncio.get_running_loop()
                    if barrier.timer is not None:
                        barrier.timer.cancel()
                    barrier.timer = loop.call_later(timeout, barrier.expired.set)
                return True
            except TimeoutError:
                barrier.expired.set()
                barrier.diagnostic_recorded = True
                self._diagnostics.append(
                    f"checkpoint barrier timeout: {checkpoint}; task_key={task_key}"
                )
                return False

        return wait()

    def release_checkpoint(
        self,
        checkpoint: str,
        task_key: str | None = None,
    ) -> None:
        barrier = self._barriers.get(self._barrier_key(checkpoint, task_key))
        if barrier is None:
            raise UnsupportedCheckpointError(
                f"checkpoint {checkpoint} was not configured for pause"
            )
        if barrier.timer is not None:
            barrier.timer.cancel()
        barrier.released.set()

    def cancel_attempt(self, task_key: str | None = None) -> None:
        keys = [task_key] if task_key is not None else list(self._active_tasks)
        for key in keys:
            for event in self._cancel_events.get(key, set()):
                event.set()
            for task in self._active_tasks.get(key, set()):
                if not task.done():
                    task.cancel()

    def advance_time(self, seconds: float) -> None:
        advance = getattr(self.clock, "advance", None)
        if advance is None:
            raise ScenarioConfigurationError("clock does not support virtual advancement")
        advance(seconds)

    def _record(
        self,
        state: str,
        task_key: str,
        delivery_id: str,
        attempt: int = 0,
        reason: str | None = None,
    ) -> None:
        self._lifecycle_events.append(
            LifecycleEvent(
                sequence=len(self._lifecycle_events) + 1,
                task_key=task_key,
                delivery_id=delivery_id,
                attempt=attempt,
                state=state,
                clock=self.clock.now(),
                reason=reason,
            )
        )

    def _fault_for(self, checkpoint: str, task_key: str) -> Fault | None:
        for injection in self._faults:
            if injection.remaining <= 0:
                continue
            if injection.checkpoint != checkpoint:
                continue
            if injection.task_key is not None and injection.task_key != task_key:
                continue
            injection.remaining -= 1
            self._fault_records.append(
                FaultRecord(
                    checkpoint=checkpoint,
                    kind=injection.fault.kind,
                    task_key=task_key,
                    reached=True,
                )
            )
            return injection.fault
        return None

    async def _checkpoint(self, checkpoint: str, task_key: str) -> None:
        exact = self._barriers.get(self._barrier_key(checkpoint, task_key))
        scenario = self._barriers.get(self._barrier_key(checkpoint, None))
        barrier = exact if exact is not None else scenario
        if barrier is None:
            return
        barrier.reached.set()
        if barrier.timer is None and not barrier.released.is_set():
            loop = asyncio.get_running_loop()
            barrier.timer = loop.call_later(
                barrier.guard_timeout,
                barrier.expired.set,
            )
        release_waiter = asyncio.create_task(barrier.released.wait())
        expiry_waiter = asyncio.create_task(barrier.expired.wait())
        try:
            done, _ = await asyncio.wait(
                {release_waiter, expiry_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if expiry_waiter in done:
                if not barrier.diagnostic_recorded:
                    barrier.diagnostic_recorded = True
                    self._diagnostics.append(
                        f"checkpoint barrier timeout: {checkpoint}; task_key={task_key}"
                    )
                raise _CheckpointTimedOut(checkpoint)
        finally:
            for waiter in (release_waiter, expiry_waiter):
                if not waiter.done():
                    waiter.cancel()
            await asyncio.gather(release_waiter, expiry_waiter, return_exceptions=True)

    async def _cancel_worker(
        self,
        worker_task: asyncio.Task[Any],
        *,
        task_key: str,
        delivery_id: str,
    ) -> None:
        if not worker_task.done() and worker_task.cancelling() == 0:
            worker_task.cancel()
        done, _ = await asyncio.wait({worker_task}, timeout=self.cleanup_timeout)
        if worker_task in done:
            try:
                worker_task.result()
            except (asyncio.CancelledError, Exception):
                pass
        else:
            self._diagnostics.append(
                f"cancellation_cleanup_timeout: task_key={task_key}; delivery_id={delivery_id}"
            )
            worker_task.add_done_callback(self._consume_background_result)

    @staticmethod
    def _consume_background_result(task: asyncio.Task[Any]) -> None:
        try:
            task.result()
        except (asyncio.CancelledError, Exception):
            pass

    def _register_active(
        self,
        task_key: str,
        worker_task: asyncio.Task[Any],
        cancel_event: asyncio.Event,
    ) -> None:
        self._active_tasks.setdefault(task_key, set()).add(worker_task)
        self._cancel_events.setdefault(task_key, set()).add(cancel_event)

    def _unregister_active(
        self,
        task_key: str,
        worker_task: asyncio.Task[Any],
        cancel_event: asyncio.Event,
    ) -> None:
        self._active_tasks.get(task_key, set()).discard(worker_task)
        self._cancel_events.get(task_key, set()).discard(cancel_event)

    async def _call_worker(self, payload: Any) -> Any:
        result = self.worker(payload)
        if inspect.isawaitable(result):
            return await result
        return result

    async def _run_attempt(
        self,
        payload: Any,
        *,
        task_key: str,
        delivery_id: str,
        attempt: int,
    ) -> tuple[AttemptOutcome, Exception | None, str | None]:
        worker_task = asyncio.create_task(self._call_worker(payload))
        cancel_event = asyncio.Event()
        self._register_active(task_key, worker_task, cancel_event)

        cancel_waiter = asyncio.create_task(cancel_event.wait())
        deadline_task: asyncio.Task[Any] | None = None
        if self.timeout is not None:
            deadline_task = asyncio.create_task(self.clock.sleep(self.timeout))

        wait_set: set[asyncio.Task[Any]] = {worker_task, cancel_waiter}
        if deadline_task is not None:
            wait_set.add(deadline_task)
        outcome: AttemptOutcome = "completed"
        error: Exception | None = None
        reason: str | None = None
        try:
            done, _ = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
            if cancel_waiter in done:
                outcome = "cancelled"
                reason = "CancelledError"
            elif worker_task in done:
                try:
                    worker_task.result()
                except asyncio.CancelledError:
                    outcome = "cancelled"
                    reason = "CancelledError"
                except Exception as exc:
                    outcome = "failed"
                    error = exc
                    reason = type(exc).__name__
            elif cancel_event.is_set():
                outcome = "cancelled"
                reason = "CancelledError"
            elif deadline_task is not None and deadline_task in done and worker_task not in done:
                outcome = "timed_out"
                reason = "TimeoutError"
                self._record("on_timeout", task_key, delivery_id, attempt)
                await self._cancel_worker(
                    worker_task,
                    task_key=task_key,
                    delivery_id=delivery_id,
                )
                await self._checkpoint("on_timeout", task_key)

            if outcome in {"cancelled", "timed_out"}:
                if outcome == "cancelled":
                    self._record("on_cancel", task_key, delivery_id, attempt)
                    await self._cancel_worker(
                        worker_task,
                        task_key=task_key,
                        delivery_id=delivery_id,
                    )
                    self._fault_for("on_cancel", task_key)
                    await self._checkpoint("on_cancel", task_key)
            return outcome, error, reason
        except asyncio.CancelledError:
            cancel_event.set()
            await self._cancel_worker(
                worker_task,
                task_key=task_key,
                delivery_id=delivery_id,
            )
            raise
        finally:
            for helper in (cancel_waiter, deadline_task):
                if helper is not None and not helper.done():
                    helper.cancel()
            await asyncio.gather(
                *(task for task in (cancel_waiter, deadline_task) if task is not None),
                return_exceptions=True,
            )
            self._unregister_active(task_key, worker_task, cancel_event)

    async def _schedule_retry(
        self,
        *,
        task_key: str,
        delivery_id: str,
        attempt: int,
    ) -> float:
        self._record("before_retry", task_key, delivery_id, attempt)
        await self._checkpoint("before_retry", task_key)
        self._record("RETRY_SCHEDULED", task_key, delivery_id, attempt)

        delay_fault = self._fault_for("after_retry_scheduled", task_key)
        delay = delay_fault.value if delay_fault is not None else 0.0
        self._retry_delays.append(delay)
        self._record("after_retry_scheduled", task_key, delivery_id, attempt)
        await self._checkpoint("after_retry_scheduled", task_key)
        if delay > 0:
            await self.clock.sleep(delay)
        return delay

    async def _execute_delivery(
        self,
        delivery_id: str,
        task_key: str,
        payload: Any,
    ) -> DeliveryResult:
        attempt_count = 0
        delivery_retry_delays: list[float] = []
        attempt_results: list[AttemptResult] = []
        terminal_status = "failed"
        terminal_reason: str | None = None
        try:
            while attempt_count < self.max_attempts:
                attempt_count += 1
                attempt_outcome: AttemptOutcome = "failed"
                attempt_error: str | None = None
                retry_scheduled = False
                self._record("DELIVERED", task_key, delivery_id, attempt_count)
                self._record("RUNNING", task_key, delivery_id, attempt_count)
                outcome_error: Exception | None = None
                try:
                    try:
                        await self._checkpoint("before_execute", task_key)
                    except _CheckpointTimedOut:
                        terminal_status = "deadlocked"
                        terminal_reason = "checkpoint_guard_timeout"
                        attempt_outcome = "deadlocked"
                        attempt_error = terminal_reason
                        self._record(
                            "DEADLOCKED",
                            task_key,
                            delivery_id,
                            attempt_count,
                            terminal_reason,
                        )
                        break

                    fault = self._fault_for("before_execute", task_key)
                    if fault is not None and fault.kind == "exception":
                        outcome_error = fault.value
                        terminal_status = "failed"
                        terminal_reason = type(outcome_error).__name__
                        attempt_outcome = "failed"
                        attempt_error = terminal_reason
                        self._record(
                            "FAILED",
                            task_key,
                            delivery_id,
                            attempt_count,
                            terminal_reason,
                        )
                    elif fault is not None and fault.kind == "cancel":
                        terminal_status = "cancelled"
                        terminal_reason = "Fault.cancel"
                        attempt_outcome = "cancelled"
                        attempt_error = terminal_reason
                        self._record("CANCELLED", task_key, delivery_id, attempt_count)
                        self._record("on_cancel", task_key, delivery_id, attempt_count)
                        self._fault_for("on_cancel", task_key)
                        await self._checkpoint("on_cancel", task_key)
                    else:
                        if fault is not None and fault.kind == "delay":
                            await self.clock.sleep(fault.value)
                        try:
                            outcome, outcome_error, reason = await self._run_attempt(
                                payload,
                                task_key=task_key,
                                delivery_id=delivery_id,
                                attempt=attempt_count,
                            )
                            terminal_status = outcome
                            terminal_reason = reason
                            attempt_outcome = outcome
                            attempt_error = reason
                            if outcome == "completed":
                                self._record(
                                    "COMPLETED",
                                    task_key,
                                    delivery_id,
                                    attempt_count,
                                )
                                self._record(
                                    "after_execute",
                                    task_key,
                                    delivery_id,
                                    attempt_count,
                                )
                                await self._checkpoint("after_execute", task_key)
                            else:
                                self._record(
                                    outcome.upper(),
                                    task_key,
                                    delivery_id,
                                    attempt_count,
                                    reason,
                                )
                        except asyncio.CancelledError:
                            terminal_status = "cancelled"
                            terminal_reason = "scenario_cancelled"
                            attempt_outcome = "cancelled"
                            attempt_error = terminal_reason
                            self._record("CANCELLED", task_key, delivery_id, attempt_count)
                            raise

                    if outcome_error is not None:
                        retry = (
                            any(isinstance(outcome_error, kind) for kind in self.retry_on)
                            and attempt_count < self.max_attempts
                        )
                    elif terminal_status == "cancelled":
                        retry = self.retry_cancelled and attempt_count < self.max_attempts
                    elif terminal_status == "timed_out":
                        retry = self.retry_timed_out and attempt_count < self.max_attempts
                    else:
                        retry = False

                    retry_scheduled = retry
                    if not retry:
                        break
                finally:
                    self._record(
                        "after_attempt",
                        task_key,
                        delivery_id,
                        attempt_count,
                        terminal_reason,
                    )
                    try:
                        await self._checkpoint("after_attempt", task_key)
                    except _CheckpointTimedOut as exc:
                        terminal_status = "deadlocked"
                        terminal_reason = f"checkpoint_guard_timeout:{exc.checkpoint}"
                        attempt_outcome = "deadlocked"
                        attempt_error = terminal_reason
                        retry_scheduled = False
                        self._record(
                            "DEADLOCKED",
                            task_key,
                            delivery_id,
                            attempt_count,
                            terminal_reason,
                        )
                    attempt_results.append(
                        AttemptResult(
                            attempt=attempt_count,
                            outcome=attempt_outcome,
                            error=attempt_error,
                            retry_scheduled=retry_scheduled,
                        )
                    )

                if terminal_status == "deadlocked":
                    break
                delay = await self._schedule_retry(
                    task_key=task_key,
                    delivery_id=delivery_id,
                    attempt=attempt_count,
                )
                delivery_retry_delays.append(delay)
        except _CheckpointTimedOut as exc:
            terminal_status = "deadlocked"
            terminal_reason = f"checkpoint_guard_timeout:{exc.checkpoint}"
            self._record(
                "DEADLOCKED",
                task_key,
                delivery_id,
                attempt_count,
                terminal_reason,
            )
            if attempt_results:
                previous = attempt_results[-1]
                retry_scheduled = any(
                    event.delivery_id == delivery_id
                    and event.attempt == attempt_count
                    and event.state == "RETRY_SCHEDULED"
                    for event in self._lifecycle_events
                )
                attempt_results[-1] = AttemptResult(
                    attempt=previous.attempt,
                    outcome="deadlocked",
                    error=terminal_reason,
                    retry_scheduled=retry_scheduled,
                )
        except asyncio.CancelledError:
            terminal_status = "cancelled"
            terminal_reason = "scenario_cancelled"
            raise

        result = DeliveryResult(
            delivery_id=delivery_id,
            task_key=task_key,
            status=terminal_status,
            attempt_count=attempt_count,
            retry_delays=tuple(delivery_retry_delays),
            terminal_reason=terminal_reason,
            attempt_results=tuple(attempt_results),
        )
        self._delivery_results[delivery_id] = result
        return result

    async def run(self) -> ScenarioResult:
        if self._run_started:
            raise ScenarioConfigurationError("scenario can only be run once")
        if not self._payloads:
            raise ScenarioConfigurationError("at least one payload must be enqueued")
        self._run_started = True
        for task_key in self._task_states:
            self._task_states[task_key] = "RUNNING"

        async with asyncio.TaskGroup() as task_group:
            self._task_group = task_group
            for delivery_id, task_key, payload in list(self._payloads):
                task_group.create_task(self._execute_delivery(delivery_id, task_key, payload))
        self._task_group = None

        task_results: list[TaskResult] = []
        for task_key, delivery_ids in self._task_delivery_ids.items():
            deliveries = tuple(self._delivery_results[delivery_id] for delivery_id in delivery_ids)
            statuses = {delivery.status for delivery in deliveries}
            if "completed" in statuses:
                task_status = "completed"
            elif len(statuses) == 1:
                task_status = next(iter(statuses))
            else:
                task_status = "failed"
            self._task_states[task_key] = task_status.upper()
            task_results.append(
                TaskResult(
                    task_key=task_key,
                    status=task_status,
                    delivery_count=len(deliveries),
                    attempt_count=sum(delivery.attempt_count for delivery in deliveries),
                    delivery_results=deliveries,
                )
            )

        statuses = {task.status for task in task_results}
        if statuses == {"completed"}:
            status = "completed"
        elif len(statuses) == 1:
            status = next(iter(statuses))
        else:
            status = "mixed"

        delivery_results = tuple(self._delivery_results.values())
        return ScenarioResult(
            status=status,
            delivery_count=len(delivery_results),
            attempt_count=sum(delivery.attempt_count for delivery in delivery_results),
            task_results=tuple(task_results),
            delivery_results=delivery_results,
            lifecycle_events=tuple(self._lifecycle_events),
            faults=tuple(self._fault_records),
            retry_delays=tuple(self._retry_delays),
            effects=self.probe.snapshot(),
            diagnostics=tuple(self._diagnostics),
        )
