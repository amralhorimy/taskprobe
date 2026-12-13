import asyncio
import heapq
import itertools
import math
from typing import Any


class VirtualClock:
    def __init__(self, start: float = 0.0) -> None:
        if (
            isinstance(start, bool)
            or not isinstance(start, (int, float))
            or not math.isfinite(start)
        ):
            raise ValueError("clock start must be finite")
        self._time = start
        self._sleepers: list[tuple[float, int, asyncio.Future[Any]]] = []
        self._sequence = itertools.count()

    def now(self) -> float:
        return self._time

    async def sleep(self, delay: float) -> None:
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("sleep delay must be non-negative")
        if delay == 0:
            await asyncio.sleep(0)
            return

        loop = asyncio.get_running_loop()
        future = loop.create_future()
        entry = (self._time + delay, next(self._sequence), future)
        heapq.heappush(self._sleepers, entry)
        try:
            await future
        finally:
            self._compact_cancelled_sleepers()

    def _compact_cancelled_sleepers(self) -> None:
        if len(self._sleepers) < 128:
            return
        stale_count = sum(1 for _, _, future in self._sleepers if future.done())
        if stale_count * 2 < len(self._sleepers):
            return
        live = [entry for entry in self._sleepers if not entry[2].done()]
        heapq.heapify(live)
        self._sleepers = live

    def advance(self, seconds: float) -> None:
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError("clock cannot move backwards")
        self._time += seconds
        while self._sleepers and self._sleepers[0][0] <= self._time:
            _, _, future = heapq.heappop(self._sleepers)
            if not future.done():
                future.set_result(None)
