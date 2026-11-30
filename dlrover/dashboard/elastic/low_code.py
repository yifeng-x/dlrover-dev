"""Read finished tasks from the low-code platform (Shanghai wall time)."""
import json
import os
from datetime import datetime
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from .store import StoreUnavailable, finite

ZONE = ZoneInfo("Asia/Shanghai")
FORMAT = "%Y-%m-%d %H:%M:%S"


def timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        return datetime.strptime(value, FORMAT).replace(tzinfo=ZONE).timestamp()
    except ValueError:
        return None


def finished_tasks(cluster, pool, start, end):
    url = os.getenv("DLROVER_LOW_CODE_FINISHED_TASK_URL", "")
    if urlsplit(url).scheme not in ("http", "https"):
        raise StoreUnavailable("Low-code finished task endpoint is not configured")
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
        return list(tasks.values())
    except (OSError, ValueError) as exc:
        raise StoreUnavailable("Low-code finished task query failed") from exc
