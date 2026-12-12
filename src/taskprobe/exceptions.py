class TaskProbeError(Exception):
    """Base exception for TaskProbe."""


class ScenarioConfigurationError(TaskProbeError):
    """Raised when scenario configuration is invalid."""


class UnsupportedCheckpointError(TaskProbeError):
    """Raised when a fault or pause targets an unsupported checkpoint."""
