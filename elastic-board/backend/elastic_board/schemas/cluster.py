from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class Period(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)
    cluster: str = Field(min_length=1)
    resource_pool: str = ""
    start: float = Field(ge=0)
    end: float = Field(lt=253402214400)

    @model_validator(mode="after")
    def ordered(self):
        if self.start >= self.end:
            raise ValueError("Invalid period")
        return self


class FilterOption(BaseModel):
    cluster: str
    resource_pools: list[str]


class FilterOptions(BaseModel):
    items: list[FilterOption]


class GPUMetrics(BaseModel, extra="allow"):
    gpu_source: str
    gpu_series: list[int | float | None]
    gpu_utilization: int | float | None


class PeriodMetrics(GPUMetrics):
    total_jobs: int
    measured_jobs: int
    mean_seconds: int | float | None
    p50_seconds: int | float | None
    p95_seconds: int | float | None
    queue_p50_seconds: int | float | None
    effective_events: int


class Overview(BaseModel, extra="allow"):
    metrics: PeriodMetrics
    activity: dict[str, dict]
    jobs: list[dict]


class BaselineForm(BaseModel):
    model_config = ConfigDict(strict=True, allow_inf_nan=False)
    cluster: str
    name: str
    kind: Literal["disabled", "enabled"]
    start: int | float
    end: int | float
    confirmed: bool
    resource_pool: str | None = None
    strategy: str | None = None
    preview_cutoff: int | float | None = None
    preview_id: str | None = None


class Baseline(BaseModel, extra="allow"):
    id: str
    cluster: str
    resource_pool: str
    name: str
    kind: str
    start: int | float
    end: int | float
    metrics: dict


class Baselines(BaseModel):
    items: list[Baseline]
