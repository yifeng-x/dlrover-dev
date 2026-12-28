"""Measurements for the cluster overview and its immutable baseline snapshots."""

from statistics import median
from urllib.parse import quote

from elastic_board.common.filter_options import pool_filter
from elastic_board.common.log import logger
from elastic_board.common.values import finite
from elastic_board.domain.events import aggregate_plan, execution_started, group_events
from elastic_board.domain.jct import durations, statistics
from elastic_board.integrations.gpu import gpu_metrics
from elastic_board.integrations.low_code import finished_tasks, queue_metrics
from elastic_board.services.task_matching import sync_platform_tasks


def _in_scope(job, matches, task_pools, pool, start, end):
    task_id = job.get("platform_task_id") or job["uid"]
    if job.get("platform_type") == "high_code":
        return False
    job_pool = job.get("resource_pool")
    if len(matches[task_id]) == 1:
        job_pool = task_pools.get(task_id, job_pool)
    if pool and job_pool != pool:
        return False
    if finite(job.get("completed_at")) and job["completed_at"] < start:
        return False
    if finite(job.get("submitted_at")) and job["submitted_at"] >= end:
        return False
    return True


def _job_activity(job, records, start, end, cutoff):
    completed = []
    started = failed_attempts = 0
    for key, group in group_events([r for r in records if r["occurred_at"] <= cutoff]).items():
        event = aggregate_plan(key, group)[0]
        if any(
            start <= r["occurred_at"] < end
            and (execution_started(r) or r.get("execution_status") == "completed")
            for r in group
        ):
            started += 1
            failed_attempts += event["execution_status"] == "failed"
        if start <= event["occurred_at"] < end and event["execution_status"] == "completed":
            completed.append(event)
    effective_records = [
        {k: event[k] for k in ("id", "occurred_at", "type")}
        for event in completed
        if event["conclusion"] in ("accepted", "prediction_passed")
    ]
    effective_records.sort(key=lambda event: event["occurred_at"], reverse=True)
    return dict(
        name=job["name"],
        started=started,
        failed_attempts=failed_attempts,
        job_type=job["job_type"],
        elasticity_enabled=job["elasticity_enabled"],
        expanded=sum(e["type"] == "expand" for e in completed),
        shrunk=sum(e["type"] == "shrink" for e in completed),
        adjusted=len(completed),
        effective=len(effective_records),
        scaling_records=[
            {k: event[k] for k in ("id", "occurred_at", "type")}
            for event in completed
            if event["type"] in ("expand", "shrink")
        ],
        effective_records=effective_records,
        complete=False,
    )


def _attach_job(task, linked, cluster, cutoff):
    job = linked[0] if len(linked) == 1 else {}
    job_type = {"弹性调度": "ElasticJob", "普通调度": "Common"}.get(
        task["schedule_type"], job.get("job_type")
    )
    enabled = False if job_type == "Common" else job.get("elasticity_enabled")
    task.update(
        uid=job.get("uid")
        or "low_code:" + quote(cluster, safe="") + ":" + quote(task["platform_task_id"], safe=""),
        job_type=job_type,
        dlrover_uid=job.get("uid") if job.get("job_type") == "ElasticJob" else None,
        namespace=job.get("namespace", ""),
        actual_seconds=durations(task, cutoff)["actual_seconds"],
        elasticity_enabled=None if enabled is None else bool(enabled),
    )


def period_metrics(service, cluster, pool, start, end, cutoff):
    pool = pool_filter(pool)
    tasks = finished_tasks(cluster, pool, start, end)
    local = service.store.jobs(cluster=cluster)
    matches = sync_platform_tasks(service.store, local, tasks)
    task_pools = {t["platform_task_id"]: t["resource_pool"] for t in tasks}
    activity = {}
    for job in local:
        if _in_scope(job, matches, task_pools, pool, start, end):
            _, records = service.store.read(job["uid"])
            activity[job["uid"]] = _job_activity(job, records, start, end, cutoff)
    for task in tasks:
        _attach_job(task, matches[task["platform_task_id"]], cluster, cutoff)
    stats = statistics(tasks, cutoff)
    metrics = {
        k: stats[k]
        for k in ("total_jobs", "measured_jobs", "mean_seconds", "p50_seconds", "p95_seconds")
    }
    waits = [t["queue_seconds"] for t in tasks if t["queue_seconds"] is not None]
    metrics.update(gpu_metrics(cluster, pool, start, end, service.prometheus))
    metrics.update(
        queue_source="queue_info_metrics",
        queue_p50_seconds=median(waits) if waits else None,
        queue=queue_metrics(cluster, start, end),
        effective_events=sum(a["effective"] for a in activity.values()),
    )
    logger.info(
        "Dashboard period metrics, cluster=%r, pool=%r, start=%s, end=%s, finished_jobs=%d, "
        "jct_samples=%d, queue_samples=%d, gpu_source=%s, effective_events=%d.",
        cluster,
        pool,
        start,
        end,
        len(tasks),
        metrics["measured_jobs"],
        len(waits),
        metrics["gpu_source"],
        metrics["effective_events"],
    )
    return {"metrics": metrics, "activity": activity, "jobs": tasks}
