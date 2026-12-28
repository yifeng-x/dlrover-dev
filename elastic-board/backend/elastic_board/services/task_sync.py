"""On-demand, process-local synchronization of the task analysis read model."""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import StoreUnavailable, ValidationError
from elastic_board.common.filter_options import filter_options, pool_filter
from elastic_board.common.log import logger
from elastic_board.integrations.kubernetes_jobs import (
    cluster_elasticjobs,
    local_cluster_name,
    reconcile,
)
from elastic_board.integrations.low_code import finished_tasks
from elastic_board.services.task_matching import sync_platform_tasks


def sync_scope(params):
    cluster = params.get("cluster", "")
    pool = params.get("resource_pool", "")
    day = params.get("history_day", "")
    if any(not isinstance(v, str) or len(v) > 512 for v in (cluster, pool)):
        raise ValidationError("Invalid scope")
    if day != "":
        day = int(day)
        if not 0 <= day <= time.time() // 86400:
            raise ValidationError("Invalid history day")
    return cluster, pool_filter(pool), day


def synchronize(store, scope, previous, now):
    cluster, pool, day = scope
    local_cluster = local_cluster_name()
    clusters = [cluster] if cluster else [item["cluster"] for item in filter_options()]
    logger.info("Task sync started, clusters=%d, local_cluster=%r, pool=%r, history_day=%r.",
                len(clusters), local_cluster, pool, day)
    incomplete = False
    for name in clusters:
        jobs = store.jobs(cluster=name)
        start = max(0, previous - 300 if previous is not None else now - 86400)
        platform_synced = False
        try:
            tasks = finished_tasks(name, pool, start, now)
            if day != "" and day * 86400 < start:
                tasks += finished_tasks(name, pool, day * 86400, min(start, (day + 1) * 86400))
            sync_platform_tasks(store, jobs, tasks)
            platform_synced = True
        except Exception as exc:
            logger.warning("Platform task synchronization failed, cluster=%r, pool=%r, error=%s.",
                           name, pool, failure_detail(exc))
            incomplete = True
        if name != local_cluster:
            logger.info("Kubernetes sync skipped, cluster=%r, local_cluster=%r, reason=%s.",
                        name, local_cluster, "remote_cluster" if local_cluster else "DLROVER_CLUSTER_unset")
            continue
        running = [j for j in store.jobs(cluster=name, job_type="ElasticJob")
                   if j["status"] == "running"
                   and (not pool or j.get("resource_pool") == pool)]
        logger.info("Kubernetes sync, cluster=%r, pool=%r, running_candidates=%d.",
                    name, pool, len(running))
        for namespace in sorted({j["namespace"] for j in running}):
            try:
                observed = time.time()
                result = cluster_elasticjobs(namespace)
                items = result["items"]
                if not isinstance(items, list) or result.get("metadata", {}).get("continue"):
                    raise ValidationError("Incomplete Kubernetes list")
                candidates = {j["uid"] for j in running if j["namespace"] == namespace}
                if not platform_synced:
                    # A missing CR may already have finished on the platform.
                    # Only apply states we can observe directly during an outage.
                    candidates.intersection_update(item["metadata"]["uid"] for item in items)
                reconcile(store, items, name, namespace, candidates, now=observed)
            except Exception as exc:
                logger.warning("Task reconciliation failed, cluster=%r, namespace=%r, error=%s.",
                               name, namespace, failure_detail(exc))
                incomplete = True
    if incomplete:
        raise StoreUnavailable("Task synchronization incomplete")


class TaskSync:
    def __init__(self, store, run=synchronize, clock=time.time):
        self.store, self.run, self.clock = store, run, clock
        self.lock = threading.Lock()
        self.states = {}
        self.worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="dashboard-task-sync")

    def close(self):
        self.worker.shutdown(wait=True, cancel_futures=True)

    def status(self, scope):
        with self.lock:
            return dict(self.states.get(scope, {"state": "idle", "last_success_at": None}))

    def request(self, scope, force=False):
        with self.lock:
            now = self.clock()
            old = self.states.get(scope, {})
            previous = old.get("last_success_at")
            if old.get("state") == "running":
                logger.debug("Dashboard task sync already running, scope=%r.", scope)
                return dict(old)
            if not force and old.get("state") == "done" and now - previous < 300:
                logger.debug("Dashboard task sync reused cached result, scope=%r.", scope)
                return dict(old, cached=True)
            if scope not in self.states and len(self.states) >= 256:
                idle = next((key for key, state in self.states.items() if state["state"] != "running"), None)
                if idle is None:
                    logger.warning("Task sync queue full, scopes=%d.", len(self.states))
                    raise StoreUnavailable("Task synchronization queue full")
                del self.states[idle]
            state = {"state": "running", "last_success_at": previous}
            self.states[scope] = state
            logger.info("Dashboard task sync queued, scope=%r, force=%s, last_success_at=%s.", scope, force, previous)
            self.worker.submit(self._run, scope, previous)
            return dict(state)

    def _run(self, scope, previous):
        timer = time.monotonic()
        started = self.clock()
        try:
            self.run(self.store, scope, previous, started)
        except Exception as exc:
            logger.warning("Task synchronization incomplete, scope=%r, error=%s.",
                           scope, failure_detail(exc))
            result = {"state": "failed", "last_success_at": previous}
        else:
            logger.info("Dashboard task sync completed, scope=%r, duration_ms=%.0f.",
                        scope, (time.monotonic() - timer) * 1000)
            result = {"state": "done", "last_success_at": started}
        with self.lock:
            self.states[scope] = result
