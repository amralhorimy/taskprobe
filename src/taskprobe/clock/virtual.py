import asyncio
import heapq
import itertools
import math
from typing import Any


class VirtualClock:
    def __init__(self, start: float = 0.0) -> None:
        self._time = self._validate_seconds(start, "clock start")
        self._sleepers: list[tuple[float, int, asyncio.Future[Any]]] = []
        self._sleepers_by_future: set[asyncio.Future[Any]] = set()
        self._cancelled_sleepers: set[asyncio.Future[Any]] = set()
        self._sequence = itertools.count()

    def now(self) -> float:
        return self._time

    async def sleep(self, delay: float) -> None:
        delay = self._validate_seconds(delay, "sleep delay")
        if delay < 0:
            raise ValueError("sleep delay must be non-negative")
        if delay == 0:
            await asyncio.sleep(0)
            return

        loop = asyncio.get_running_loop()
        future = loop.create_future()
        deadline = self._add_finite(self._time, delay, "sleep deadline")
        entry = (deadline, next(self._sequence), future)
        heapq.heappush(self._sleepers, entry)
        self._sleepers_by_future.add(future)
        try:
            await future
        finally:
            if future.cancelled() and future in self._sleepers_by_future:
                self._cancelled_sleepers.add(future)
            self._compact_cancelled_sleepers()

    def _compact_cancelled_sleepers(self) -> None:
        if len(self._sleepers) < 128:
            return
        if len(self._cancelled_sleepers) * 2 < len(self._sleepers):
            return
        live = [entry for entry in self._sleepers if entry[2] not in self._cancelled_sleepers]
        heapq.heapify(live)
        self._sleepers = live
        self._sleepers_by_future = {entry[2] for entry in live}
        self._cancelled_sleepers.clear()

    def advance(self, seconds: float) -> None:
        seconds = self._validate_seconds(seconds, "time advancement")
        if seconds < 0:
            raise ValueError("clock cannot move backwards")
        new_time = self._add_finite(self._time, seconds, "time advancement")
        self._time = new_time
        while self._sleepers and self._sleepers[0][0] <= self._time:
            _, _, future = heapq.heappop(self._sleepers)
            self._sleepers_by_future.discard(future)
            self._cancelled_sleepers.discard(future)
            if not future.done():
                future.set_result(None)

    @staticmethod
    def _add_finite(left: float, right: float, name: str) -> float:
        result = left + right
        if not math.isfinite(result):
            raise ValueError(f"{name} must produce a finite time")
        return result

    @staticmethod
    def _validate_seconds(value: object, name: str) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{name} must be a finite number")
        try:
            number = float(value)
        except OverflowError:
            raise ValueError(f"{name} must be finite") from None
        if not math.isfinite(number):
            raise ValueError(f"{name} must be finite")
        return number
