import math
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class Fault:
    kind: str
    value: Any = None

    @classmethod
    def exception(cls, exc: BaseException) -> "Fault":
        if not isinstance(exc, Exception):
            raise ValueError("Fault.exception requires Exception, not BaseException")
        return cls("exception", exc)

    @classmethod
    def cancel(cls) -> "Fault":
        return cls("cancel")

    @classmethod
    def delay(cls, seconds: float) -> "Fault":
        if (
            isinstance(seconds, bool)
            or not isinstance(seconds, (int, float))
            or not math.isfinite(seconds)
            or seconds < 0
        ):
            raise ValueError("Fault delay must be finite and non-negative")
        return cls("delay", seconds)
