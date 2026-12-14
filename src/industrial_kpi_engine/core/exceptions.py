"""Domain exception hierarchy; callers should not infer failure from strings."""


class KPIEngineError(Exception):
    """Base class for expected engine failures."""


class ConfigurationError(KPIEngineError):
    """Configuration could not be loaded or validated."""


class PluginError(KPIEngineError):
    """A trusted plugin could not be discovered or validated."""


class DuplicatePluginError(PluginError):
    """Two plugins declared the same stable KPI identifier."""


class ComputationError(KPIEngineError):
    """A KPI calculation failed without invalidating unrelated KPIs."""


class DataQualityError(ComputationError):
    """Inputs or output failed declared quality requirements."""


class UnsupportedSQLError(KPIEngineError):
    """SQL cannot be safely analyzed or translated."""


class CheckpointError(KPIEngineError):
    """A durable checkpoint operation violated ordering or consistency."""


class StaleVersionError(KPIEngineError):
    """A write would replace state with an older source or result version."""


class InfrastructureUnavailableError(KPIEngineError):
    """An external dependency is unavailable; success must not be reported."""
