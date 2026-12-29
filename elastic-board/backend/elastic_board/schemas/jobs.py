from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

Filter = Annotated[str, Field(min_length=1, max_length=512)]


class JobFilters(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cluster: Filter | None = None
    job_type: Filter | None = None
    resource_pool: Filter | None = None


class JCTFilters(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    cluster: Filter | None = None
    namespace: Filter | None = None
    submitted_from: float | None = None
    submitted_to: float | None = None
    elasticity_enabled: Literal["true", "false"] | None = None


class Job(BaseModel, extra="allow"):
    uid: str
    name: str
    cluster: str
    namespace: str
    status: str
    submitted_at: int | float | None
    completed_at: int | float | None
    elasticity_enabled: bool | None


class JobList(BaseModel):
    items: list[Job]


class JCTStatistics(BaseModel, extra="allow"):
    generated_at: int | float
    total_jobs: int
    measured_jobs: int
    excluded_jobs: int
    mean_seconds: int | float | None
    p50_seconds: int | float | None
    p95_seconds: int | float | None
    jobs: list[Job]


class JobTiming(BaseModel, extra="allow"):
    actual_seconds: int | float | None
    elapsed_seconds: int | float | None
    measurement_status: Literal["unavailable", "running", "completed"]
    baseline_seconds: int | float | None


class PlanSummary(BaseModel, extra="allow"):
    attempted: int | None
    succeeded: int | None
    failed: int | None
    complete: bool


class TrainingSeries(BaseModel, extra="allow"):
    work_unit: str
    windows: list[dict]
    points: list[dict]


class Dashboard(BaseModel, extra="allow"):
    schema_version: int
    generated_at: int | float
    job: Job
    jct: JobTiming
    latest_evaluation: dict | None
    summary: PlanSummary
    series: TrainingSeries
    events: list[dict]
    missing_data: list[str]
