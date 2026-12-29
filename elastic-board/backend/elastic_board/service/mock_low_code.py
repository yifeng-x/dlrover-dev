"""Low-code HTTP fixture for exercising the dashboard with real Master reports."""
from collections import defaultdict
from datetime import datetime, timedelta

from elastic_board.common.config import Settings
from elastic_board.common.errors import StoreUnavailable
from elastic_board.common.filter_options import filter_options
from elastic_board.common.values import finite
from elastic_board.integrations.kubernetes_jobs import local_cluster_name
from elastic_board.integrations.low_code import FINISHED_PATH as PATH
from elastic_board.integrations.low_code import FORMAT, QUEUE_PATH, ZONE, timestamp

__all__ = ["PATH", "QUEUE_PATH", "finished_task_response", "queue_response"]


def queue_response(service, query, baseline_start):
    response = finished_task_response(service, query, baseline_start)
    groups = defaultdict(list)
    for row in response["body"]:
        groups[row["clusterName"]].append(row)
    response["body"] = [
        dict(
            clusterName=cluster,
            queueTaskCount=sum(row["totalQueueTime"] > 0 for row in rows),
            commonQueueTotalDuration=sum(row["totalQueueTime"] for row in rows
                                         if row["scheduleType"] == "普通调度") / 60,
            elasticQueueTotalDuration=sum(row["totalQueueTime"] for row in rows
                                          if row["scheduleType"] == "弹性调度") / 60,
        ) for cluster, rows in groups.items()
    ]
    return response


def finished_task_response(service, query, baseline_start):
    def parameter(key):
        values = query.get(key)
        if values is None or len(values) != 1:
            raise ValueError("Missing or duplicate parameter")
        return values[0]

    cluster = parameter("clusterName") if "clusterName" in query else ""
    start_date = datetime.strptime(parameter("startDate"), "%Y-%m-%d")
    end_date = datetime.strptime(parameter("endDate"), "%Y-%m-%d")
    if end_date < start_date:
        raise ValueError("Invalid scope")
    start = start_date.replace(tzinfo=ZONE).timestamp()
    end = (end_date + timedelta(days=1)).replace(tzinfo=ZONE).timestamp()

    anchor = timestamp(baseline_start)
    if anchor is None:
        raise StoreUnavailable("Invalid low-code mock baseline start")
    rows = []
    response = dict(returnCode="SUC0000", errorMsg=None, body=rows)
    local = local_cluster_name()
    allowed = [local] if local else [item["cluster"] for item in filter_options()]
    for name in allowed:
        if not cluster or cluster == name:
            rows.extend(_cluster_tasks(service, name, start, end, anchor))
    return response


def _cluster_tasks(service, cluster, start, end, anchor):
    rows = []
    fixture_pool = Settings.from_env().low_code_mock_pool
    now = service.clock()

    def wall_time(seconds):
        return datetime.fromtimestamp(seconds, ZONE).strftime(FORMAT)

    def add(task_id, name, task_pool, schedule, submitted, finished, queue):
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
    return rows
