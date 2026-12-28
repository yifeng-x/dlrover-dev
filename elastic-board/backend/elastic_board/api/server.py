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

"""Small standalone API. Put user/tenant authorization in the same-origin gateway."""

import json
import os
import sqlite3
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from elastic_board.api import mock_low_code
from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import StoreUnavailable, ValidationError
from elastic_board.common.filter_options import filter_options, pool_filter
from elastic_board.common.log import logger
from elastic_board.common.values import finite
from elastic_board.integrations.gpu import GPUUnavailable, mock_gpu_metrics
from elastic_board.integrations.low_code import LowCodeUnavailable
from elastic_board.services.baselines import preview
from elastic_board.services.overview import period_metrics
from elastic_board.services.task_sync import TaskSync, sync_scope


class ElasticAPI(ThreadingHTTPServer):
    # server_close waits for bounded in-flight requests during SIGTERM draining.
    daemon_threads = False

    def __init__(self, address, service):
        self.service = service
        self.draining = False
        super().__init__(address, Handler)
        self.task_sync = TaskSync(service.store)

    def handle_error(self, request, client_address):
        # BaseServer prints the entire traceback, potentially including SQL.
        logger.error("Unhandled Dashboard request, error=%s.", failure_detail(sys.exc_info()[1]))

    def server_close(self):
        super().server_close()
        if hasattr(self, "task_sync"):
            self.task_sync.close()


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def log_message(self, *_):
        # Avoid logging identity-bearing paths.
        pass

    def send_json(self, status, body):
        elapsed_ms = (time.monotonic() - self.request_started) * 1000
        if status >= 400:
            logger.warning(
                "Elastic API, method=%s, operation=%s, status=%d, reason=%s, elapsed_ms=%.1f.",
                self.command, self.operation, status,
                body.get("code", body.get("status")), elapsed_ms,
            )
        elif "inserted" in body:
            # Ingest already logs the job and event details.
            logger.debug(
                "Elastic API, method=%s, operation=%s, status=%d, inserted=%s, elapsed_ms=%.1f.",
                self.command, self.operation, status, body["inserted"], elapsed_ms,
            )
        elif self.operation not in ("healthz", "readyz"):
            polling = self.operation in ("filter-options", "task-sync-status")
            log = logger.debug if polling else logger.info
            log(
                "Elastic API, method=%s, operation=%s, status=%d, elapsed_ms=%.1f.",
                self.command, self.operation, status, elapsed_ms,
            )
        payload = json.dumps(body, ensure_ascii=False, allow_nan=False).encode(
            "utf-8"
        )
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def invalid_filter(self, exc):
        logger.warning("Dashboard filter rejected, operation=%s, error=%s.",
                       self.operation, failure_detail(exc))
        self.send_json(422, {"code": "INVALID_FILTER"})

    def do_GET(self):
        self.request_started = time.monotonic()
        self.operation = "unknown"
        path = urlsplit(self.path).path
        if path == "/healthz":
            self.operation = "healthz"
            return self.send_json(200, {"status": "alive"})
        if path == "/readyz":
            self.operation = "readyz"
            try:
                if self.server.draining:
                    raise StoreUnavailable("Draining")
                self.server.service.store.health()
                return self.send_json(200, {"status": "ready"})
            except (StoreUnavailable, sqlite3.Error) as exc:
                logger.warning("Dashboard readiness failed, draining=%s, error=%s.",
                               self.server.draining, failure_detail(exc))
                return self.send_json(503, {"status": "not_ready"})
        try:
            if path == "/api/v1/elastic/filter-options":
                self.operation = "filter-options"
                try:
                    options = filter_options()
                except ValueError as exc:
                    logger.warning("Dashboard filter-options unavailable, error=%s.", exc)
                    return self.send_json(503, {"code": "FILTER_OPTIONS_UNAVAILABLE"})
                return self.send_json(200, {"items": options})
            if path in (mock_low_code.PATH, mock_low_code.QUEUE_PATH):
                self.operation = "mock-low-code-finished-tasks"
                anchor = os.getenv("DLROVER_LOW_CODE_MOCK_BASELINE_START")
                if not anchor:
                    return self.send_json(404, {"code": "NOT_FOUND"})
                query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                try:
                    if path == mock_low_code.QUEUE_PATH:
                        self.operation = "mock-low-code-queue"
                        result = mock_low_code.queue_response(self.server.service, query, anchor)
                    else:
                        result = mock_low_code.finished_task_response(self.server.service, query, anchor)
                except ValueError as exc:
                    return self.invalid_filter(exc)
                return self.send_json(200, result)
            if path == "/api/v1/elastic/task-sync":
                self.operation = "task-sync-status"
                try:
                    scope = sync_scope({k: v[0] for k, v in parse_qs(urlsplit(self.path).query).items()})
                except (ValueError, TypeError) as exc:
                    return self.invalid_filter(exc)
                return self.send_json(200, self.server.task_sync.status(scope))
            if path == "/api/v1/elastic/baselines":
                self.operation = "baselines"
                query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                items = self.server.service.store.baselines(
                    query.get("cluster", [""])[0], query.get("kind", [None])[0],
                    query.get("resource_pool", [None])[0],
                )
                return self.send_json(200, {"items": items})
            if path in ("/api/v1/elastic/overview", "/api/v1/elastic/mock/gpu-utilization"):
                self.operation = "cluster-overview"
                query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                try:
                    cluster = query["cluster"][0]
                    pool = query.get("resource_pool", [""])[0]
                    start, end = float(query["start"][0]), float(query["end"][0])
                    if not cluster or not (finite(start) and finite(end) and 0 <= start < end < 253402214400):
                        raise ValidationError("invalid scope")
                except (KeyError, ValueError) as exc:
                    return self.invalid_filter(exc)
                if path.endswith("/mock/gpu-utilization"):
                    self.operation = "mock-gpu-utilization"
                    return self.send_json(200, mock_gpu_metrics(cluster, pool, start, end))
                service = self.server.service
                return self.send_json(200, period_metrics(
                    service, cluster, pool, start, end, service.clock()))
            if path == "/api/v1/elastic/jobs":
                self.operation = "jobs"
                query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                if any(k not in ("job_type", "cluster", "resource_pool") or len(v) != 1
                       or not v[0] or len(v[0]) > 512 for k, v in query.items()):
                    return self.send_json(422, {"code": "INVALID_FILTER"})
                filters = {k: v[0] for k, v in query.items()}
                if "resource_pool" in filters and not pool_filter(filters["resource_pool"]):
                    del filters["resource_pool"]
                result = self.server.service.jobs(**filters)
                return self.send_json(200, result)
            if path == "/api/v1/elastic/jct-statistics":
                self.operation = "jct-statistics"
                query = parse_qs(
                    urlsplit(self.path).query, keep_blank_values=True
                )
                if any(
                    key not in ("cluster", "namespace", "submitted_from", "submitted_to", "elasticity_enabled")
                    or len(values) != 1
                    or not values[0]
                    or len(values[0]) > 512
                    for key, values in query.items()
                ):
                    return self.send_json(422, {"code": "INVALID_FILTER"})
                try:
                    filters = {key: values[0] for key, values in query.items()}
                    for key in ("submitted_from", "submitted_to"):
                        if key in filters:
                            filters[key] = float(filters[key])
                    result = self.server.service.jct_statistics(**filters)
                except ValueError as exc:
                    return self.invalid_filter(exc)
                return self.send_json(200, result)
            prefix, suffix = "/api/v1/elastic/jobs/", "/dashboard"
            if path.startswith(prefix) and path.endswith(suffix):
                self.operation = "job-dashboard"
                uid = unquote(
                    path[len(prefix) : -len(suffix)], errors="strict"
                )
                if not uid or len(uid) > 512:
                    return self.send_json(422, {"code": "INVALID_JOB_UID"})
                return self.send_json(200, self.server.service.dashboard(uid))
            self.send_json(404, {"code": "NOT_FOUND"})
        except KeyError:
            logger.warning("Dashboard lookup failed, operation=%s, reason=not_found.", self.operation)
            self.send_json(404, {"code": "JOB_NOT_FOUND"})
        except (ValueError, sqlite3.Error, StoreUnavailable) as exc:
            logger.warning("Dashboard read failed, operation=%s, error=%s.", self.operation, failure_detail(exc))
            self.send_json(503, {"code": "DATA_UNAVAILABLE"})

    def do_POST(self):
        # Internal component endpoint for Master and platform collectors.
        self.request_started = time.monotonic()
        self.operation = "unknown"
        path = urlsplit(self.path).path
        if path not in (
            "/api/v1/elastic/task-sync",
            "/api/v1/elastic/baselines",
            "/api/v1/elastic/baselines/preview",
            "/api/v1/elastic/events",
            "/api/v1/elastic/job-snapshots",
        ):
            return self.send_json(404, {"code": "NOT_FOUND"})
        self.operation = path.rsplit("/", 1)[1]
        uid = None
        state_name = None
        try:
            if self.headers.get("Transfer-Encoding"):
                return self.send_json(400, {"code": "CONTENT_LENGTH_REQUIRED"})
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1024 * 1024:
                return self.send_json(413, {"code": "INVALID_BODY_SIZE"})
            self.connection.settimeout(5)
            raw = self.rfile.read(length)
            if len(raw) != length:
                raise ValidationError("Incomplete body")
            value = json.loads(raw)
            if path == "/api/v1/elastic/task-sync":
                if not isinstance(value, dict) or not isinstance(value.get("force", False), bool):
                    return self.send_json(422, {"code": "INVALID_FILTER"})
                scope = sync_scope(value)
                state = self.server.task_sync.request(scope, value.get("force", False))
                return self.send_json(202 if state["state"] == "running" else 200, state)
            if path.startswith("/api/v1/elastic/baselines"):
                try:
                    snapshot = preview(self.server.service, value)
                except ValueError as exc:
                    logger.warning("Baseline validation failed, operation=%s, reason=%.256r.",
                                   self.operation, str(exc))
                    return self.send_json(422, {"code": "INVALID_BASELINE", "message": str(exc)})
                logger.info("Dashboard baseline computed, id=%s, cluster=%r, pool=%r, kind=%s.",
                             snapshot["id"], snapshot["cluster"], snapshot["resource_pool"], snapshot["kind"])
                if path.endswith("/preview"):
                    return self.send_json(200, snapshot)
                if value.get("preview_id") != snapshot["id"]:
                    logger.warning("Dashboard baseline preview mismatch, cluster=%r, pool=%r, current_id=%s.",
                                   snapshot["cluster"], snapshot["resource_pool"], snapshot["id"])
                    return self.send_json(409, {"message": "数据已变化，请重新计算后保存"})
                saved = self.server.service.store.save_baseline(snapshot)
                logger.info("Dashboard baseline saved, id=%s, cluster=%r, pool=%r, kind=%s, start=%s, end=%s.",
                            snapshot["id"], snapshot["cluster"], snapshot["resource_pool"],
                            snapshot["kind"], snapshot["start"], snapshot["end"])
                return self.send_json(200, saved)
            if isinstance(value, dict):
                state_name = value.get("status" if self.operation == "job-snapshots" else "event_type")
                if not isinstance(state_name, str) or not state_name.replace("_", "").isalnum():
                    state_name = None
                identity = value.get("job") if path.endswith("/events") else value
                if isinstance(identity, dict) and isinstance(identity.get("job_uid"), str):
                    uid = identity["job_uid"][:512]
            store = self.server.service.store
            inserted = (
                store.append(value)
                if path.endswith("/events")
                else store.register(value)
            )
            heartbeat = self.operation == "job-snapshots" and state_name == "running"
            log = logger.info if inserted and not heartbeat else logger.debug
            log("Dashboard ingest, operation=%s, job_uid=%r, state=%.64r, changed=%s.",
                self.operation, uid, state_name, inserted)
            self.send_json(200, {"recorded": True, "inserted": inserted})
        except (ValueError, TypeError, UnicodeError) as exc:
            logger.warning("Dashboard rejected record, operation=%s, job_uid=%r, state=%.64r, error=%s.",
                           self.operation, uid, state_name, failure_detail(exc))
            self.send_json(422, {"code": "INVALID_RECORD"})
        except (sqlite3.Error, StoreUnavailable) as exc:
            if path.startswith("/api/v1/elastic/baselines"):
                code = "BASELINE_STORAGE_UNAVAILABLE"
                if isinstance(exc, LowCodeUnavailable):
                    code = "LOW_CODE_TASKS_UNAVAILABLE"
                elif isinstance(exc, GPUUnavailable):
                    code = "GPU_UTILIZATION_UNAVAILABLE"
                logger.warning("Baseline dependency failed, operation=%s, cluster=%r, pool=%r, start=%r, end=%r, code=%s, error=%s.",
                               self.operation, value.get("cluster"), value.get("resource_pool"),
                               value.get("start"), value.get("end"), code, failure_detail(exc))
                return self.send_json(503, {"code": code})
            logger.warning("Dashboard write failed, operation=%s, job_uid=%r, state=%.64r, error=%s.",
                           self.operation, uid, state_name, failure_detail(exc))
            self.send_json(503, {"code": "STORE_UNAVAILABLE"})
