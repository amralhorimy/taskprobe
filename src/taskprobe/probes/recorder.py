from threading import Lock

from ..types import EffectRecord


class Probe:
    def __init__(self) -> None:
        self._effects: list[EffectRecord] = []
        self._lock = Lock()

    def record_effect(self, name: str, key: str | None = None) -> None:
        if not name:
            raise ValueError("effect name must not be empty")
        with self._lock:
            self._effects.append(EffectRecord(name=name, key=key))

    def snapshot(self) -> tuple[EffectRecord, ...]:
        with self._lock:
            return tuple(self._effects)
