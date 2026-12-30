from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Response

from elastic_board.api.body import JSONRoute
from elastic_board.api.dependencies import Sync
from elastic_board.common.error_codes import AppErrorCode
from elastic_board.schemas.sync import SyncRequest, SyncScope, SyncStatus
from elastic_board.service.task_sync import sync_scope

router = APIRouter(tags=["task-sync"], route_class=JSONRoute)


@router.get("/task-sync", response_model=SyncStatus, response_model_exclude_unset=True)
def sync_status(sync: Sync, filters: Annotated[SyncScope, Query()]):
    try:
        scope = sync_scope(filters.model_dump())
    except (ValueError, TypeError):
        raise HTTPException(422, AppErrorCode.INVALID_FILTER.code) from None
    return sync.status(scope)


@router.post(
    "/task-sync",
    response_model=SyncStatus,
    response_model_exclude_unset=True,
    responses={202: {"model": SyncStatus}},
)
def synchronize(sync: Sync, value: SyncRequest, response: Response):
    scope = sync_scope(value.model_dump())
    state = sync.request(scope, value.force)
    if state["state"] == "running":
        response.status_code = 202
    return state
