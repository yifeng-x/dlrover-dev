from typing import Annotated
from urllib.parse import parse_qs

from fastapi import APIRouter, HTTPException, Query, Request

from elastic_board.api.dependencies import Service
from elastic_board.common.config import get_settings
from elastic_board.common.error_codes import AppErrorCode
from elastic_board.integrations.gpu import mock_gpu_metrics
from elastic_board.schemas.cluster import GPUMetrics, Period
from elastic_board.schemas.mock import PlatformResponse
from elastic_board.service import mock_low_code

platform = APIRouter(tags=["mock"])
router = APIRouter(tags=["mock"])


@platform.get(mock_low_code.QUEUE_PATH, response_model=PlatformResponse)
@platform.get(mock_low_code.PATH, response_model=PlatformResponse)
def mock_platform(request: Request, service: Service):
    anchor = get_settings().low_code_mock_baseline_start
    if not anchor:
        raise HTTPException(404, AppErrorCode.NOT_FOUND.code)
    query = parse_qs(request.url.query, keep_blank_values=True)
    respond = (
        mock_low_code.queue_response
        if request.url.path == mock_low_code.QUEUE_PATH
        else mock_low_code.finished_task_response
    )
    try:
        return respond(service, query, anchor)
    except ValueError:
        raise HTTPException(422, AppErrorCode.INVALID_FILTER.code) from None


@router.get("/mock/gpu-utilization", response_model=GPUMetrics)
def mock_gpu(period: Annotated[Period, Query()]):
    return mock_gpu_metrics(period.cluster, period.resource_pool, period.start, period.end)
