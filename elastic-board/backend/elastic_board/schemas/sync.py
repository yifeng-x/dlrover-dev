from typing import Literal

from pydantic import BaseModel, StrictBool


class SyncScope(BaseModel):
    cluster: str = ""
    resource_pool: str = ""
    history_day: str | int = ""


class SyncRequest(SyncScope, strict=True):
    force: StrictBool = False


class SyncStatus(BaseModel):
    state: Literal["idle", "running", "done", "failed"]
    last_success_at: int | float | None
    cached: bool = False
