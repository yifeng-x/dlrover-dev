"""Measurements for the cluster overview and its immutable baseline snapshots."""
import hashlib
import json
import math
import os
from collections import defaultdict
from statistics import median
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen

from dlrover.python.common.elastic_logging import ValidationError, failure_detail
from dlrover.python.common.log import default_logger as logger

from .aggregate import aggregate_plan, execution_started, group_events
from .filter_options import pool_filter
from .jct import durations, statistics
from .low_code import finished_tasks, queue_metrics
from .store import StoreUnavailable, finite, seconds


class GPUUnavailable(StoreUnavailable):
    """GPU utilization provider unavailable."""


def mock_gpu_metrics(cluster, pool, start, end):
    # Stable for preview/save and for repeated requests of the same period.
    scope = hashlib.sha256((cluster + "\0" + pool).encode()).digest()[0]
    series = [round(65 + 12 * math.sin(scope + (start + (end-start)*i/24)/3600), 1)
              for i in range(24)]
    return dict(gpu_source="mock", gpu_series=series, gpu_coverage=100,
                gpu_utilization=round(sum(series)/len(series), 2))


def gpu_metrics(cluster, pool, start, end, prometheus=None):
    if prometheus is not None:
        try:
            return prometheus.cluster_gpu_utilization(start, end)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            logger.warning("Prometheus utilization query failed, start=%s, end=%s, error=%s.",
                           start, end, failure_detail(exc))
            raise GPUUnavailable("Prometheus utilization query failed") from exc

    url = os.getenv("DLROVER_GPU_UTILIZATION_URL", "").strip()
    if not url:
        return mock_gpu_metrics(cluster, pool, start, end)

    params = urlencode(dict(cluster=cluster, resource_pool=pool, start=start, end=end))
    try:
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValidationError("Invalid GPU utilization endpoint")
        query = "&".join(filter(None, (parts.query, params)))
        endpoint = parts._replace(query=query, fragment="").geturl()
        request = Request(endpoint, headers={"Accept": "application/json"})
        with urlopen(request, timeout=8) as response:
            payload = response.read(1024 * 1024 + 1)
        if len(payload) > 1024 * 1024:
            raise ValidationError("GPU response too large")
        data = json.loads(payload)
        if not isinstance(data, dict):
            raise ValidationError("Invalid GPU response")
        series = data.get("gpu_series")
        if not isinstance(series, list) or "gpu_utilization" not in data:
            raise ValidationError("Missing GPU metrics")
        average = data["gpu_utilization"]
        coverage = data.get("gpu_coverage")
        if any(v is not None and not (finite(v) and 0 <= v <= 100)
               for v in [average, coverage, *series]):
            raise ValidationError("Invalid GPU percentage")
        metrics = dict(gpu_source="mock" if data.get("gpu_source") == "mock" else "api",
                    gpu_utilization=average, gpu_coverage=coverage, gpu_series=series)
        resources = data.get("resource_series")
        if isinstance(resources, list) and len(resources) == len(series):
            fields = ("total_gpus", "allocated_gpus", "running_jobs", "queued_jobs")
            metrics["resource_series"] = [
                {k: row[k] for k in fields if type(row.get(k)) is int and row[k] >= 0}
                if isinstance(row, dict) else None for row in resources
            ]
        return metrics
    except (OSError, ValueError) as exc:
        logger.warning("GPU utilization query failed, cluster=%r, pool=%r, start=%s, end=%s, error=%s.",
                       cluster, pool, start, end, failure_detail(exc))
        raise GPUUnavailable("GPU utilization query failed") from exc


def sync_platform_tasks(store, local, tasks):
    # Caller scopes both lists to the same cluster. Never join by display name.
    matches = defaultdict(list)
    for job in local:
        if job.get("platform_type") in ("low_code", "kubernetes", None):
            matches[job.get("platform_task_id") or job["uid"]].append(job)

    updates = []
    unmatched = ambiguous = 0
    for task in tasks:
        linked = matches[task["platform_task_id"]]
        if task.get("schedule_type") != "弹性调度":
            continue
        if not linked:
            unmatched += 1
            continue
        if len(linked) > 1:
            ambiguous += 1
            continue
        job = linked[0]
        values = (seconds(task["submitted_at"]), seconds(task["completed_at"]),
                  seconds(task["queue_seconds"]), task["resource_pool"])
        previous = tuple(job.get(k) for k in (
            "platform_submitted_at", "platform_completed_at", "queue_seconds", "resource_pool"))
        if job.get("job_type") not in (None, "ElasticJob"):
            continue
        if values != previous or job.get("job_type") is None:
            updates.append((*values, job["uid"]))
            job["job_type"] = "ElasticJob"
    if updates:
        store.update_platform_tasks(updates)
    if tasks:
        logger.info("Dashboard platform task matching, cluster=%r, platform_jobs=%d, local_jobs=%d, "
                     "updated=%d, unmatched_elastic=%d, ambiguous_elastic=%d.",
                     tasks[0].get("cluster"), len(tasks), len(local), len(updates), unmatched, ambiguous)
    return matches


def period_metrics(service, cluster, pool, start, end, cutoff):
    pool = pool_filter(pool)
    tasks = finished_tasks(cluster, pool, start, end)
    local = service.store.jobs(cluster=cluster)
    matches = sync_platform_tasks(service.store, local, tasks)
    task_pools = {t["platform_task_id"]: t["resource_pool"] for t in tasks}
    activity = {}
    for job in local:
        task_id = job.get("platform_task_id") or job["uid"]
        if job.get("platform_type") == "high_code":
            continue
        job_pool = job.get("resource_pool")
        if len(matches[task_id]) == 1:
            job_pool = task_pools.get(task_id, job_pool)
        if pool and job_pool != pool:
            continue
        if finite(job.get("completed_at")) and job["completed_at"] < start:
            continue
        if finite(job.get("submitted_at")) and job["submitted_at"] >= end:
            continue
        _, records = service.store.read(job["uid"])
        completed = []
        started = failed_attempts = 0
        for key, group in group_events([r for r in records if r["occurred_at"] <= cutoff]).items():
            event = aggregate_plan(key, group)[0]
            if any(start <= r["occurred_at"] < end and
                   (execution_started(r) or r.get("execution_status") == "completed") for r in group):
                started += 1
                failed_attempts += event["execution_status"] == "failed"
            if start <= event["occurred_at"] < end and event["execution_status"] == "completed":
                completed.append(event)
        effective_records = [
            {k: event[k] for k in ("id", "occurred_at", "type")}
            for event in completed if event["conclusion"] in ("accepted", "prediction_passed")
        ]
        effective_records.sort(key=lambda event: event["occurred_at"], reverse=True)
        activity[job["uid"]] = dict(
            name=job["name"], started=started, failed_attempts=failed_attempts,
            job_type=job["job_type"], elasticity_enabled=job["elasticity_enabled"],
            expanded=sum(e["type"] == "expand" for e in completed),
            shrunk=sum(e["type"] == "shrink" for e in completed),
            adjusted=len(completed), effective=len(effective_records),
            scaling_records=[
                {k: event[k] for k in ("id", "occurred_at", "type")}
                for event in completed if event["type"] in ("expand", "shrink")
            ],
            effective_records=effective_records,
            complete=False,
        )
    for task in tasks:
        linked = matches[task["platform_task_id"]]
        job = linked[0] if len(linked) == 1 else {}
        job_type = {"弹性调度": "ElasticJob", "普通调度": "Common"}.get(
            task["schedule_type"], job.get("job_type")
        )
        enabled = False if job_type == "Common" else job.get("elasticity_enabled")
        task.update(uid=job.get("uid") or "low_code:" + quote(cluster, safe="") + ":" + quote(task["platform_task_id"], safe=""),
                    job_type=job_type, dlrover_uid=job.get("uid") if job.get("job_type") == "ElasticJob" else None, namespace=job.get("namespace", ""),
                    actual_seconds=durations(task, cutoff)["actual_seconds"],
                    elasticity_enabled=None if enabled is None else bool(enabled))
    stats = statistics(tasks, cutoff)
    metrics = {k: stats[k] for k in (
        "total_jobs", "measured_jobs", "mean_seconds", "p50_seconds", "p95_seconds"
    )}
    waits = [t["queue_seconds"] for t in tasks if t["queue_seconds"] is not None]
    metrics.update(gpu_metrics(cluster, pool, start, end, service.prometheus))
    metrics.update(queue_source="queue_info_metrics", queue_p50_seconds=median(waits) if waits else None,
                   queue=queue_metrics(cluster, start, end),
                   effective_events=sum(a["effective"] for a in activity.values()))
    logger.info("Dashboard period metrics, cluster=%r, pool=%r, start=%s, end=%s, finished_jobs=%d, "
                "jct_samples=%d, queue_samples=%d, gpu_source=%s, effective_events=%d.",
                cluster, pool, start, end, len(tasks), metrics["measured_jobs"], len(waits),
                metrics["gpu_source"], metrics["effective_events"])
    return {"metrics": metrics, "activity": activity, "jobs": tasks}
