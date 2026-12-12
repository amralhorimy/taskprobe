"""Optional pytest fixture integration for TaskProbe."""

from collections.abc import Callable

import pytest

from .core.scenario import WorkerScenario

ScenarioFactory = Callable[..., WorkerScenario]


@pytest.fixture
def taskprobe() -> ScenarioFactory:
    """Provide the WorkerScenario constructor as a test fixture."""
    return WorkerScenario
