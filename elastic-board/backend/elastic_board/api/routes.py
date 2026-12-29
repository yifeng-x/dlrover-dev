"""Dashboard HTTP contract. Synchronous handlers run in FastAPI's worker pool."""

import asyncio
import json
import os
from typing import Annotated
from urllib.parse import parse_qs

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse

from elastic_board.api import mock_low_code
from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import StoreUnavailable
from elastic_board.common.filter_options import filter_options, pool_filter
from elastic_board.common.log import logger
from elastic_board.common.values import finite
from elastic_board.integrations.gpu import mock_gpu_metrics
from elastic_board.services.baselines import preview
from elastic_board.services.overview import period_metrics
from elastic_board.services.task_sync import sync_scope

router = APIRouter()
api = APIRouter(prefix="/api/v1/elastic")


def _error(code, status=422):
    return JSONResponse({"code": code}, status_code=status)


@router.get("/healthz")
async def healthz():
    return {"status": "alive"}


@router.get("/readyz")
def readyz(request: Request):
    try:
        request.app.state.service.store.health()
    except StoreUnavailable as exc:
        logger.warning("Dashboard readiness failed, error=%s.", failure_detail(exc))
        return JSONResponse({"status": "not_ready"}, status_code=503)
    return {"status": "ready"}


@api.get("/filter-options")
def filters():
    try:
        return {"items": filter_options()}
    except ValueError:
        return _error("FILTER_OPTIONS_UNAVAILABLE", 503)


@router.get(mock_low_code.QUEUE_PATH)
@router.get(mock_low_code.PATH)
def mock_platform(request: Request):
    anchor = os.getenv("DLROVER_LOW_CODE_MOCK_BASELINE_START")
    if not anchor:
        return _error("NOT_FOUND", 404)
    query = parse_qs(request.url.query, keep_blank_values=True)
    respond = (
        mock_low_code.queue_response
        if request.url.path == mock_low_code.QUEUE_PATH
        else mock_low_code.finished_task_response
    )
    try:
        return respond(request.app.state.service, query, anchor)
    except ValueError:
        return _error("INVALID_FILTER")


@api.get("/task-sync")
def sync_status(request: Request):
    params = {k: v[0] for k, v in parse_qs(request.url.query).items()}
    try:
        scope = sync_scope(params)
    except (ValueError, TypeError):
        return _error("INVALID_FILTER")
    return request.app.state.task_sync.status(scope)


@api.get("/baselines")
def baselines(
    request: Request, cluster: str = "", kind: str | None = None, resource_pool: str | None = None
):
    return {"items": request.app.state.service.store.baselines(cluster, kind, resource_pool)}


def _period(cluster: str, start: float, end: float, resource_pool: str = ""):
    if not cluster or not (finite(start) and finite(end) and 0 <= start < end < 253402214400):
        raise HTTPException(422, "INVALID_FILTER")
    return cluster, resource_pool, start, end


@api.get("/overview")
def overview(request: Request, period=Depends(_period)):
    service = request.app.state.service
    return period_metrics(service, *period, service.clock())


@api.get("/mock/gpu-utilization")
def mock_gpu(period=Depends(_period)):
    return mock_gpu_metrics(*period)


def _filters(request, allowed):
    query = request.query_params
    if any(
        key not in allowed or len(query.getlist(key)) != 1 or not value or len(value) > 512
        for key, value in query.items()
    ):
        raise HTTPException(422, "INVALID_FILTER")
    return dict(query)


@api.get("/jobs")
def jobs(request: Request):
    params = _filters(request, {"job_type", "cluster", "resource_pool"})
    if "resource_pool" in params and not pool_filter(params["resource_pool"]):
        del params["resource_pool"]
    return request.app.state.service.jobs(**params)


@api.get("/jct-statistics")
def jct_statistics(request: Request):
    params = _filters(
        request, {"cluster", "namespace", "submitted_from", "submitted_to", "elasticity_enabled"}
    )
    try:
        for key in ("submitted_from", "submitted_to"):
            if key in params:
                params[key] = float(params[key])
        return request.app.state.service.jct_statistics(**params)
    except ValueError:
        return _error("INVALID_FILTER")


@api.get("/jobs/{uid:path}/dashboard")
def dashboard(request: Request, uid: str):
    if not uid or len(uid) > 512:
        return _error("INVALID_JOB_UID")
    try:
        return request.app.state.service.dashboard(uid)
    except KeyError:
        return _error("JOB_NOT_FOUND", 404)


async def _payload(request: Request):
    # Existing collectors also send JSON without an application/json header.
    if request.headers.get("transfer-encoding"):
        raise HTTPException(400, "CONTENT_LENGTH_REQUIRED")
    length = int(request.headers.get("content-length", "0"))
    if not 0 < length <= 1024 * 1024:
        raise HTTPException(413, "INVALID_BODY_SIZE")
    try:
        raw = await asyncio.wait_for(request.body(), timeout=5)
    except asyncio.TimeoutError:
        raise HTTPException(408, "INVALID_RECORD") from None
    if len(raw) != length:
        raise HTTPException(422, "INVALID_RECORD")
    return json.loads(raw)


Payload = Annotated[object, Depends(_payload)]


@api.post("/task-sync")
def synchronize(request: Request, value: Payload):
    if not isinstance(value, dict) or not isinstance(value.get("force", False), bool):
        return _error("INVALID_FILTER")
    try:
        scope = sync_scope(value)
    except (TypeError, ValueError):
        return _error("INVALID_RECORD")
    state = request.app.state.task_sync.request(scope, value.get("force", False))
    return JSONResponse(state, status_code=202 if state["state"] == "running" else 200)


def _preview(request: Request, value: Payload):
    try:
        return preview(request.app.state.service, value)
    except ValueError as exc:
        raise HTTPException(422, {"code": "INVALID_BASELINE", "message": str(exc)}) from None


@api.post("/baselines/preview")
def preview_baseline(snapshot=Depends(_preview)):
    return snapshot


@api.post("/baselines")
def save_baseline(request: Request, value: Payload, snapshot=Depends(_preview)):
    if value.get("preview_id") != snapshot["id"]:
        return JSONResponse({"message": "数据已变化，请重新计算后保存"}, status_code=409)
    saved = request.app.state.service.store.save_baseline(snapshot)
    logger.info("Dashboard baseline saved, id=%s, cluster=%r.", snapshot["id"], snapshot["cluster"])
    return saved


def _ingest(write, value, operation):
    if not isinstance(value, dict):
        return _error("INVALID_RECORD")
    try:
        inserted = write(value)
    except (TypeError, ValueError) as exc:
        logger.warning("Dashboard rejected %s, error=%s.", operation, failure_detail(exc))
        return _error("INVALID_RECORD")
    heartbeat = operation == "job-snapshots" and value.get("status") == "running"
    identity = value.get("job") if operation == "events" else value
    uid = identity.get("job_uid") if isinstance(identity, dict) else None
    log = logger.info if inserted and not heartbeat else logger.debug
    log("Dashboard ingest, operation=%s, job_uid=%.512r, changed=%s.", operation, uid, inserted)
    return {"recorded": True, "inserted": inserted}


@api.post("/events")
def events(request: Request, value: Payload):
    return _ingest(request.app.state.service.store.append, value, "events")


@api.post("/job-snapshots")
def job_snapshots(request: Request, value: Payload):
    return _ingest(request.app.state.service.store.register, value, "job-snapshots")


router.include_router(api)
