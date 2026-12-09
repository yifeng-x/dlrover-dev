"""Read finished tasks from the low-code platform (Shanghai wall time)."""
import json
import os
from datetime import datetime
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from dlrover.python.common.log import default_logger as logger

from .store import StoreUnavailable, finite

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


def finished_tasks(cluster, pool, start, end):
    url = os.getenv("DLROVER_LOW_CODE_FINISHED_TASK_URL", "")
    if os.getenv("DLROVER_LOW_CODE_MOCK", "").strip().lower() == "true":
        url = os.getenv("DLROVER_LOW_CODE_MOCK_URL",
                        "http://127.0.0.1:8080/api/metrics-manage/v1/finished-task-list")
        logger.info("Using mock low-code finished tasks cluster=%r pool=%r", cluster, pool)
    try:
        endpoint = urlsplit(url)
        valid_endpoint = endpoint.scheme in ("http", "https") and bool(endpoint.hostname)
    except ValueError:
        valid_endpoint = False
    if not valid_endpoint:
        logger.warning("Low-code finished task endpoint missing or invalid cluster=%r pool=%r", cluster, pool)
        raise LowCodeUnavailable("Low-code finished task endpoint is not configured")
    params = dict(cluster=cluster, resource_pool=pool,
                  startDate=datetime.fromtimestamp(start, ZONE).strftime(FORMAT),
                  endDate=datetime.fromtimestamp(end, ZONE).strftime(FORMAT))
    request = Request(url + "?" + urlencode(params), headers={"Accept": "application/json"})
    try:
        with urlopen(request, timeout=8) as response:
            raw = response.read(16 * 1024 * 1024 + 1)
        if len(raw) > 16 * 1024 * 1024:
            raise ValueError("Response too large")
        body = json.loads(raw)
        if not isinstance(body, dict) or body.get("returnCode") != "SUC0000" or not isinstance(body.get("body"), list):
            raise ValueError("Invalid platform response")
        tasks = {}
        for item in body["body"]:
            if not isinstance(item, dict):
                raise ValueError("Invalid platform task")
            if item.get("taskSource") != "low_code" or item.get("clusterName") != cluster:
                continue
            if pool and item.get("resourcePool") != pool:
                continue
            finish = timestamp(item.get("finishTime"))
            if finish is None:
                raise ValueError("Missing finishTime")
            if not start <= finish < end:
                continue
            task_id = item.get("taskId")
            if not isinstance(task_id, str) or not task_id.strip():
                raise ValueError("Missing taskId")
            wait = item.get("totalQueueTime")
            tasks[task_id] = dict(platform_task_id=task_id, platform_type="low_code",
                name=item.get("taskName") or task_id, cluster=cluster,
                resource_pool=item.get("resourcePool"), status="completed",
                submitted_at=timestamp(item.get("createdTime")), completed_at=finish,
                last_queue_at=timestamp(item.get("lastQueueTime")),
                queue_seconds=wait if finite(wait) and wait >= 0 else None,
                schedule_type=item.get("scheduleType"), namespace="")
        logger.info("Low-code finished tasks cluster=%r pool=%r start=%s end=%s received=%d selected=%d",
                    cluster, pool, start, end, len(body["body"]), len(tasks))
        return list(tasks.values())
    except (OSError, ValueError) as exc:
        logger.warning("Low-code finished tasks query failed cluster=%r pool=%r start=%s end=%s error=%s status=%s",
                       cluster, pool, start, end, type(exc).__name__, getattr(exc, "code", None))
        raise LowCodeUnavailable("Low-code finished task query failed") from exc
