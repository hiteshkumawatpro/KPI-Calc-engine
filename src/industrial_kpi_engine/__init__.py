"""Industrial KPI Engine foundational package."""

from industrial_kpi_engine.models.enums import Granularity, ResultDataType
from industrial_kpi_engine.models.kpi import KPIDefinition, KPIResult

__all__ = ["Granularity", "KPIDefinition", "KPIResult", "ResultDataType"]
__version__ = "0.1.0"
