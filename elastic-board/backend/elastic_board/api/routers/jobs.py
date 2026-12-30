from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from elastic_board.api.dependencies import Service
from elastic_board.common.error_codes import AppErrorCode
from elastic_board.common.filter_options import pool_filter
from elastic_board.schemas.jobs import (
    Dashboard,
    JCTFilters,
    JCTStatistics,
    JobFilters,
    JobList,
)

router = APIRouter(tags=["jobs"])


async def unique_filters(request: Request):
    query = request.query_params
    if any(len(query.getlist(key)) != 1 or len(value) > 512 for key, value in query.items()):
        raise HTTPException(422, AppErrorCode.INVALID_FILTER.code)


@router.get("/jobs", dependencies=[Depends(unique_filters)], response_model=JobList)
def jobs(service: Service, filters: Annotated[JobFilters, Query()]):
    params = filters.model_dump(exclude_none=True)
    if "resource_pool" in params and not pool_filter(params["resource_pool"]):
        del params["resource_pool"]
    return service.jobs(**params)


@router.get("/jct-statistics", dependencies=[Depends(unique_filters)], response_model=JCTStatistics)
def jct_statistics(service: Service, filters: Annotated[JCTFilters, Query()]):
    try:
        return service.jct_statistics(**filters.model_dump(exclude_none=True))
    except ValueError:
        raise HTTPException(422, AppErrorCode.INVALID_FILTER.code) from None


@router.get("/jobs/{uid:path}/dashboard", response_model=Dashboard)
def dashboard(service: Service, uid: str):
    if not uid or len(uid) > 512:
        raise HTTPException(422, AppErrorCode.INVALID_JOB_UID.code)
    try:
        return service.dashboard(uid)
    except KeyError:
        raise HTTPException(404, AppErrorCode.JOB_NOT_FOUND.code) from None
