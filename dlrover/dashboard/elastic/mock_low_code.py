"""Low-code HTTP fixture for exercising the dashboard with real Master reports."""
import os
from datetime import datetime

from .filter_options import filter_options
from .kubernetes_jobs import local_cluster_name
from .low_code import FORMAT, ZONE, timestamp
from .store import StoreUnavailable, finite

PATH = "/api/metrics-manage/v1/finished-task-list"


def finished_task_response(service, query, baseline_start):
    def parameter(key):
        values = query.get(key)
        if values is None or len(values) != 1:
            raise ValueError("Missing or duplicate parameter")
        return values[0]

    cluster = parameter("cluster")
    pool = parameter("resource_pool")
    start = timestamp(parameter("startDate"))
    end = timestamp(parameter("endDate"))
    if not cluster or start is None or end is None or end < start:
        raise ValueError("Invalid scope")

    anchor = timestamp(baseline_start)
    if anchor is None:
        raise StoreUnavailable("Invalid low-code mock baseline start")
    rows = []
    response = dict(returnCode="SUC0000", errorMsg=None, body=rows)
    local = local_cluster_name()
    allowed = [local] if local else [item["cluster"] for item in filter_options()]
    if cluster not in allowed:
        return response
    fixture_pool = os.getenv("DLROVER_LOW_CODE_MOCK_POOL", "mock-pool")
    now = service.clock()

    def wall_time(seconds):
        return datetime.fromtimestamp(seconds, ZONE).strftime(FORMAT)

    def add(task_id, name, task_pool, schedule, submitted, finished, queue):
        if pool and pool != task_pool:
            return
        if not (finite(submitted) and finite(finished) and 0 <= submitted <= finished <= now):
            return
        if not start <= int(finished) < end:
            return
        if queue is None:
            queue = min(30, int(finished) - int(submitted))
        rows.append(dict(taskId=task_id, taskName=name, clusterName=cluster,
                         taskSource="low_code", resourcePool=task_pool, scheduleType=schedule,
                         createdTime=wall_time(submitted), finishTime=wall_time(finished),
                         lastQueueTime=wall_time(submitted) if queue else None, totalQueueTime=queue))

    # A fixed anchor keeps a saved baseline reproducible across restarts.
    for i, (offset, duration, queue) in enumerate(((0, 3600, 0), (600, 4800, 300)), 1):
        name = f"mock-common-{i}"
        add(f"{name}-{int(anchor)}", name, fixture_pool, "普通调度",
            anchor + offset, anchor + offset + duration, queue)

    for job in service.store.jobs(cluster=cluster, job_type="ElasticJob"):
        if job["status"] != "completed" or job.get("platform_type") == "high_code":
            continue
        add(job.get("platform_task_id") or job["uid"], job["name"],
            job.get("resource_pool") or fixture_pool, "弹性调度",
            job["submitted_at"], job["completed_at"], job.get("queue_seconds"))
    return response
