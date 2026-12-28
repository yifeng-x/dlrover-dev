"""Match platform task IDs to unique training jobs within one cluster."""
from collections import defaultdict

from elastic_board.common.log import logger
from elastic_board.common.values import seconds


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
