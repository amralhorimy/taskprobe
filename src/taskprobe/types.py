from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any, Literal

AttemptOutcome = Literal["completed", "failed", "cancelled", "timed_out", "deadlocked"]


@dataclass(frozen=True, slots=True)
class LifecycleEvent:
    sequence: int
    task_key: str
    delivery_id: str
    attempt: int
    state: str
    clock: float
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class FaultRecord:
    checkpoint: str
    kind: str
    task_key: str
    reached: bool


@dataclass(frozen=True, slots=True)
class EffectRecord:
    name: str
    key: str | None


@dataclass(frozen=True, slots=True)
class AttemptResult:
    attempt: int
    outcome: AttemptOutcome
    error: str | None = None
    retry_scheduled: bool = False


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    delivery_id: str
    task_key: str
    status: str
    attempt_count: int
    retry_delays: tuple[float, ...] = ()
    terminal_reason: str | None = None
    attempt_results: tuple[AttemptResult, ...] = ()


@dataclass(frozen=True, slots=True)
class TaskResult:
    task_key: str
    status: str
    delivery_count: int
    attempt_count: int
    delivery_results: tuple[DeliveryResult, ...] = ()


@dataclass(frozen=True, slots=True)
class ScenarioResult:
    status: str
    delivery_count: int
    attempt_count: int
    task_results: tuple[TaskResult, ...] = ()
    delivery_results: tuple[DeliveryResult, ...] = ()
    lifecycle_events: tuple[LifecycleEvent, ...] = ()
    faults: tuple[FaultRecord, ...] = ()
    retry_delays: tuple[float, ...] = ()
    effects: tuple[EffectRecord, ...] = ()
    diagnostics: tuple[str, ...] = ()
    seed: int | None = None
    scenario_version: str = "0.1"

    def effect_count(self, name: str) -> int:
        return sum(effect.name == name for effect in self.effects)

    def duplicate_effect_keys(self, name: str) -> list[str]:
        counts: dict[str, int] = {}
        for effect in self.effects:
            if effect.name == name and effect.key is not None:
                key = effect.key
                counts[key] = counts.get(key, 0) + 1
        return sorted(key for key, count in counts.items() if count > 1)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)
