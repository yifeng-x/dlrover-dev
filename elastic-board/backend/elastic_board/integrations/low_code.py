"""Read finished tasks and queue metrics from the low-code platform (Shanghai wall time)."""
import json
import os
from datetime import datetime, timedelta
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import StoreUnavailable, ValidationError
from elastic_board.common.log import logger
from elastic_board.common.values import finite

ZONE = ZoneInfo("Asia/Shanghai")
FORMAT = "%Y-%m-%d %H:%M:%S"


class LowCodeUnavailable(StoreUnavailable):
    """Finished-task provider unavailable."""


def timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        return datetime.strptime(value, FORMAT).replace(tzinfo=ZONE).timestamp()
    except ValueError:
        return None


FINISHED_PATH = "/api/metrics-manage/v1/finished-task-list"
QUEUE_PATH = "/api/metrics-manage/v1/queue-info-metrics"


def _platform_url(path):
    if os.getenv("DLROVER_LOW_CODE_MOCK", "").strip().lower() == "true":
        base = os.getenv("DLROVER_LOW_CODE_MOCK_URL", "").strip() or "http://127.0.0.1:8080"
    else:
        base = os.getenv("DLROVER_LOW_CODE_BASE_URL", "").strip()
        if not base:
            # Support deployments created before the shared base URL.
            tasks = os.getenv("DLROVER_LOW_CODE_FINISHED_TASK_URL", "").strip()
            if path == QUEUE_PATH:
                queue = os.getenv("DLROVER_LOW_CODE_QUEUE_INFO_URL", "").strip()
                if queue:
                    return queue
            elif tasks:
                return tasks
            base = tasks
    if not base:
        return ""
    return urlsplit(base)._replace(path=path, fragment="").geturl()


def _date_params(cluster, start, end):
    """Convert [start, end) to inclusive Shanghai calendar dates."""
    params = dict(
        startDate=datetime.fromtimestamp(start, ZONE).date().isoformat(),
        endDate=(datetime.fromtimestamp(end, ZONE) - timedelta(microseconds=1)).date().isoformat(),
    )
    if cluster:
        params["clusterName"] = cluster
    return params


def finished_tasks(cluster, pool, start, end):
    try:
        url = _platform_url(FINISHED_PATH)
        endpoint = urlsplit(url)
        valid_endpoint = endpoint.scheme in ("http", "https") and bool(endpoint.hostname)
    except ValueError:
        valid_endpoint = False
    if not valid_endpoint:
        logger.warning("Low-code finished task endpoint missing or invalid, cluster=%r, pool=%r.", cluster, pool)
        raise LowCodeUnavailable("Low-code finished task endpoint is not configured")
    params = _date_params(cluster, start, end)
    try:
        rows = _platform_rows(url, params)
        tasks = {}
        for item in rows:
            if not isinstance(item, dict):
                raise ValidationError("Invalid platform task")
            name = item.get("clusterName")
            if item.get("taskSource") != "low_code" or not isinstance(name, str) or not name:
                continue
            if cluster and name != cluster:
                continue
            if pool and item.get("resourcePool") != pool:
                continue
            finish = timestamp(item.get("finishTime"))
            if finish is None:
                raise ValidationError("Missing finishTime")
            if not start <= finish < end:
                continue
            task_id = item.get("taskId")
            if not isinstance(task_id, str) or not task_id.strip():
                raise ValidationError("Missing taskId")
            wait = item.get("totalQueueTime")
            tasks[name, task_id] = dict(platform_task_id=task_id, platform_type="low_code",
                name=item.get("taskName") or task_id, cluster=name,
                resource_pool=item.get("resourcePool"), status="completed",
                submitted_at=timestamp(item.get("createdTime")), completed_at=finish,
                last_queue_at=timestamp(item.get("lastQueueTime")),
                queue_seconds=wait if finite(wait) and wait >= 0 else None,
                schedule_type=item.get("scheduleType"), namespace="")
        logger.info("Low-code finished tasks, cluster=%r, pool=%r, start=%s, end=%s, received=%d, selected=%d.",
                    cluster, pool, start, end, len(rows), len(tasks))
        return list(tasks.values())
    except (OSError, ValueError) as exc:
        logger.warning("Low-code finished tasks query failed, cluster=%r, pool=%r, start=%s, end=%s, error=%s.",
                       cluster, pool, start, end, failure_detail(exc))
        raise LowCodeUnavailable("Low-code finished task query failed") from exc


def _platform_rows(url, params):
    endpoint = urlsplit(url)
    query = "&".join(filter(None, (endpoint.query, urlencode(params))))
    request = Request(endpoint._replace(query=query, fragment="").geturl(),
                      headers={"Accept": "application/json"}, method="GET")
    with urlopen(request, timeout=8) as response:
        raw = response.read(16 * 1024 * 1024 + 1)
    if len(raw) > 16 * 1024 * 1024:
        raise ValidationError("Response too large")
    body = json.loads(raw)
    if not isinstance(body, dict) or body.get("returnCode") != "SUC0000" or not isinstance(body.get("body"), list):
        raise ValidationError("Invalid platform response")
    return body["body"]


def queue_metrics(cluster, start, end):
    """The platform accepts inclusive Shanghai calendar dates."""
    empty = dict(jobs=None, waitMinutes=None, gpus=None)
    params = _date_params(cluster, start, end)
    try:
        url = _platform_url(QUEUE_PATH)
        if not url:
            logger.warning("Queue metrics skipped, cluster=%r, reason=endpoint_unset.", cluster)
            return empty
        if urlsplit(url).scheme not in ("http", "https"):
            raise ValidationError("Invalid queue endpoint")
        rows = _platform_rows(url, params)
        matches = [row for row in rows if isinstance(row, dict)
                   and (not cluster or row.get("clusterName") == cluster)]
        logger.info("Queue metrics, cluster=%r, received=%d, matched=%d.", cluster, len(rows), len(matches))
        if not matches:
            return empty
        if cluster and len(matches) > 1:
            raise ValidationError("Duplicate cluster queue metrics")

        def total(*fields):
            values = [row.get(field) for row in matches for field in fields]
            if any(not finite(value) or value < 0 for value in values):
                return None
            return round(sum(values), 2)

        return dict(
            jobs=total("queueTaskCount"),
            waitMinutes=total("commonQueueTotalDuration", "elasticQueueTotalDuration"),
            gpus=total("commonQueueGpuCount", "elasticQueueGpuCount"),
        )
    except (OSError, ValueError) as exc:
        logger.warning("Low-code queue query failed, cluster=%r, start=%s, end=%s, error=%s.",
                       cluster, start, end, failure_detail(exc))
        return empty
