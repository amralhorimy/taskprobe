"""Taskiq's in-memory broker adapter for local scenario execution."""

from __future__ import annotations

from collections.abc import Callable
from types import TracebackType
from typing import Any

from taskiq import InMemoryBroker, SendTaskError


class TaskiqInMemoryRunner:
    """Run a one-payload worker through Taskiq's InMemoryBroker.

    This adapter exercises Taskiq task registration and its in-process receiver.
    It does not model an external broker, acknowledgements, or redelivery.
    """

    def __init__(
        self,
        worker: Callable[[Any], Any],
        *,
        task_name: str | None = None,
    ) -> None:
        self._broker = InMemoryBroker(
            await_inplace=True,
            propagate_exceptions=True,
        )
        self._task = self._broker.register_task(worker, task_name=task_name)
        self._started = False

    async def __aenter__(self) -> TaskiqInMemoryRunner:
        if self._started:
            raise RuntimeError("TaskiqInMemoryRunner is already started")
        await self._broker.startup()
        self._started = True
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        del exc_type, exc, traceback
        if not self._started:
            return
        try:
            await self._broker.wait_all()
        finally:
            await self._broker.shutdown()
            self._started = False

    async def __call__(self, payload: Any) -> Any:
        if not self._started:
            raise RuntimeError("TaskiqInMemoryRunner must be used as an async context manager")
        try:
            task = await self._task.kiq(payload)
        except SendTaskError as exc:
            if exc.__cause__ is not None:
                raise exc.__cause__ from exc
            raise
        result = await task.get_result()
        if result.is_err:
            if result.error is not None:
                raise result.error
            raise RuntimeError("Taskiq returned a failed result without an error")
        return result.return_value
