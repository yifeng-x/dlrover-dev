from typing import Annotated

from fastapi import Depends, Request

from elastic_board.service.dashboard import DashboardService
from elastic_board.service.task_sync import TaskSync


async def get_service(request: Request) -> DashboardService:
    return request.app.state.service


async def get_task_sync(request: Request) -> TaskSync:
    return request.app.state.task_sync


Service = Annotated[DashboardService, Depends(get_service)]
Sync = Annotated[TaskSync, Depends(get_task_sync)]
