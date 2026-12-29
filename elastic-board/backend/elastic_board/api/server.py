# Copyright 2026 The DLRover Authors. All rights reserved.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""FastAPI application and lifecycle for the internal dashboard."""

import os
import time
from contextlib import ExitStack, asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from elastic_board.api.routes import router
from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import StoreUnavailable
from elastic_board.common.log import logger
from elastic_board.integrations.gpu import GPUUnavailable
from elastic_board.integrations.low_code import LowCodeUnavailable
from elastic_board.integrations.prometheus import PrometheusBenefits
from elastic_board.services.dashboard import DashboardService
from elastic_board.services.task_sync import TaskSync
from elastic_board.storage.mysql_store import MySQLEventStore


def _service(cleanup):
    store = MySQLEventStore.from_env()
    cleanup.callback(store.close)
    url = os.getenv("DLROVER_PROMETHEUS_URL")
    metrics = PrometheusBenefits(url, os.getenv("DLROVER_PROMETHEUS_TOKEN")) if url else None
    logger.info(
        "Dashboard configured, storage=mysql, local_cluster=%r, prometheus_enabled=%s.",
        os.getenv("DLROVER_CLUSTER", "").strip(),
        metrics is not None,
    )
    return DashboardService(store, metrics)


async def _http(request: Request, call_next):
    started = time.monotonic()
    try:
        response = await call_next(request)
    except Exception as exc:
        # Keep unexpected SQL errors and request data out of server tracebacks.
        logger.error("Unhandled dashboard request, error=%s.", failure_detail(exc))
        response = JSONResponse({"code": "INTERNAL_ERROR"}, status_code=500)
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Content-Type-Options"] = "nosniff"
    operation = getattr(request.scope.get("route"), "name", "unknown")
    if operation not in ("healthz", "readyz") or response.status_code >= 400:
        log = logger.warning if response.status_code >= 400 else logger.debug
        log(
            "Elastic API, method=%s, operation=%s, status=%d, elapsed_ms=%.1f.",
            request.method,
            operation,
            response.status_code,
            (time.monotonic() - started) * 1000,
        )
    return response


async def _unavailable(request, exc):
    code = "DATA_UNAVAILABLE"
    if request.method == "POST":
        code = "STORE_UNAVAILABLE"
        if request.url.path.startswith("/api/v1/elastic/baselines"):
            code = "BASELINE_STORAGE_UNAVAILABLE"
            if isinstance(exc, LowCodeUnavailable):
                code = "LOW_CODE_TASKS_UNAVAILABLE"
            elif isinstance(exc, GPUUnavailable):
                code = "GPU_UTILIZATION_UNAVAILABLE"
    logger.warning("Dashboard unavailable, code=%s, error=%s.", code, failure_detail(exc))
    return JSONResponse({"code": code}, status_code=503)


async def _invalid(request, exc):
    if request.method == "POST":
        return JSONResponse({"code": "INVALID_RECORD"}, status_code=422)
    if isinstance(exc, RequestValidationError):
        return JSONResponse({"code": "INVALID_FILTER"}, status_code=422)
    return await _unavailable(request, exc)


async def _http_error(request, exc):
    body = exc.detail if isinstance(exc.detail, dict) else {"code": exc.detail}
    return JSONResponse(body, status_code=exc.status_code)


async def _not_found(request, exc):
    return JSONResponse({"code": "NOT_FOUND"}, status_code=404)


def create_app(service=None, *, task_sync=None):
    """Injected services retain ownership of their store."""

    @asynccontextmanager
    async def lifespan(app):
        with ExitStack() as cleanup:
            active = service if service is not None else _service(cleanup)
            app.state.service = active
            app.state.task_sync = task_sync if task_sync is not None else TaskSync(active.store)
            cleanup.callback(app.state.task_sync.close)
            yield

    app = FastAPI(
        title="Elastic Board",
        lifespan=lifespan,
        redirect_slashes=False,
        openapi_url=None,
        exception_handlers={
            HTTPException: _http_error,
            404: _not_found,
            405: _not_found,
            RequestValidationError: _invalid,
            ValueError: _invalid,
            StoreUnavailable: _unavailable,
        },
    )
    app.middleware("http")(_http)
    app.include_router(router)
    return app


app = create_app()
