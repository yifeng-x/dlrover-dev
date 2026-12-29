"""Keep collector extensions and distinguish absent fields from explicit nulls."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

Timestamp = Annotated[int | float, Field(ge=0)]
Identifier = Annotated[str, Field(min_length=1, max_length=512, pattern=r"\S")]


class CollectorRecord(BaseModel):
    model_config = ConfigDict(strict=True, extra="allow", allow_inf_nan=False)


class JobIdentity(CollectorRecord):
    job_uid: Identifier
    job_name: str | None = None
    cluster: str | None = None
    namespace: str | None = None


class Event(CollectorRecord):
    schema_version: int = Field(ge=1, le=1)
    event_id: Identifier
    event_type: Identifier
    occurred_at: Timestamp
    job: JobIdentity


class JobSnapshot(JobIdentity):
    lifecycle_observed_at: Timestamp
    submitted_at: Timestamp | None = None
    completed_at: Timestamp | None = None
    status: Literal["unknown", "running", "completed", "failed", "cancelled"] = "unknown"
    elasticity_enabled: bool | None = None
    job_type: Literal["Job", "Common", "ElasticJob"] | None = None


class Receipt(BaseModel):
    recorded: bool
    inserted: bool
