from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from elastic_board.api.body import JSONRoute
from elastic_board.api.dependencies import Service
from elastic_board.common.error_codes import AppErrorCode
from elastic_board.common.filter_options import filter_options
from elastic_board.schemas.cluster import (
    Baseline,
    BaselineForm,
    Baselines,
    FilterOptions,
    Overview,
    Period,
)
from elastic_board.service import baselines as baseline_service
from elastic_board.service.overview import period_metrics

router = APIRouter(tags=["cluster"], route_class=JSONRoute)


@router.get("/filter-options", response_model=FilterOptions)
def filters():
    try:
        return {"items": filter_options()}
    except ValueError:
        raise HTTPException(503, AppErrorCode.FILTER_OPTIONS_UNAVAILABLE.code) from None


@router.get("/overview", response_model=Overview)
def overview(service: Service, period: Annotated[Period, Query()]):
    return period_metrics(
        service, period.cluster, period.resource_pool, period.start, period.end, service.clock()
    )


@router.get("/baselines", response_model=Baselines)
def baselines(
    service: Service, cluster: str = "", kind: str | None = None, resource_pool: str | None = None
):
    return baseline_service.list_baselines(service, cluster, kind, resource_pool)


def _baseline(action, service, value: BaselineForm):
    try:
        return action(service, value.model_dump(exclude_unset=True))
    except baseline_service.BaselineConflict as exc:
        raise HTTPException(409, {"message": str(exc)}) from None
    except ValueError as exc:
        raise HTTPException(
            422, {"code": AppErrorCode.INVALID_BASELINE.code, "message": str(exc)}
        ) from None


@router.post("/baselines/preview", response_model=Baseline)
def preview_baseline(service: Service, value: BaselineForm):
    return _baseline(baseline_service.preview, service, value)


@router.post("/baselines", response_model=Baseline)
def save_baseline(service: Service, value: BaselineForm):
    return _baseline(baseline_service.save, service, value)
