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

"""Translate durable events into the React contract, without inventing samples."""

import time

from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import ValidationError
from elastic_board.common.log import logger
from elastic_board.common.values import finite, positive_time
from elastic_board.domain.events import aggregate_plan, group_events, throughput_windows
from elastic_board.domain.jct import durations, estimate_baseline, statistics


def task_timing(job):
    start, end = job.get("platform_submitted_at"), job.get("platform_completed_at")
    if finite(start) and finite(end) and 0 <= start <= end:
        status = job["status"] if job["status"] in ("failed", "cancelled") else "completed"
        return dict(
            job, submitted_at=start, completed_at=end, status=status, timing_source="platform"
        )
    return dict(job, timing_source="component")


def public_job(job):
    if job.get("job_type") == "Job":
        job = dict(job, job_type="Common")
    return {
        key: (
            bool(job[key])
            if key == "elasticity_enabled" and job.get(key) is not None
            else job.get(key)
        )
        for key in (
            "queue_seconds",
            "timing_source",
            "uid",
            "name",
            "cluster",
            "namespace",
            "status",
            "resource_pool",
            "job_type",
            "platform_type",
            "platform_task_id",
            "elasticity_enabled",
            "submitted_at",
            "completed_at",
        )
    }


def _validate_submission_range(submitted_from, submitted_to):
    if (submitted_from is None) != (submitted_to is None):
        raise ValidationError("Both submission bounds are required")
    if submitted_from is not None and not (
        finite(submitted_from) and finite(submitted_to) and 0 <= submitted_from < submitted_to
    ):
        raise ValidationError("Invalid submission range")


def _filter_elasticity(jobs, elasticity_enabled):
    if elasticity_enabled not in (None, "true", "false"):
        raise ValidationError("Invalid elasticity filter")
    if elasticity_enabled is not None:
        enabled = elasticity_enabled == "true"
        jobs = [
            j
            for j in jobs
            if j.get("elasticity_enabled") is not None and bool(j["elasticity_enabled"]) == enabled
        ]
    return jobs


def _plan_counts(plans):
    counts = dict(attempted=None, succeeded=None, failed=None, complete=False)
    # Observed counts are lower bounds; the UI explicitly labels them as such.
    if plans:
        counts.update(
            attempted=sum(p[1] for p in plans),
            succeeded=sum(p[1] and p[0]["execution_status"] == "completed" for p in plans),
            failed=sum(p[1] and p[0]["execution_status"] == "failed" for p in plans),
        )
    return counts


class DashboardService:
    def __init__(self, store, prometheus=None, clock=time.time):
        self.store, self.prometheus, self.clock = store, prometheus, clock

    def check_readiness(self):
        self.store.health()

    def jobs(self, **filters):
        now = self.clock()
        items = [
            dict(public_job(job), actual_seconds=durations(job, now)["actual_seconds"])
            for job in map(task_timing, self.store.jobs(**filters))
        ]
        logger.info(
            "Dashboard jobs listed, cluster=%r, pool=%r, count=%d.",
            filters.get("cluster"),
            filters.get("resource_pool"),
            len(items),
        )
        return {"items": items}

    def jct_statistics(
        self,
        cluster=None,
        namespace=None,
        submitted_from=None,
        submitted_to=None,
        elasticity_enabled=None,
    ):
        _validate_submission_range(submitted_from, submitted_to)
        jobs = [
            job
            for job in self.store.jobs()
            if (cluster is None or job["cluster"] == cluster)
            and (namespace is None or job["namespace"] == namespace)
        ]
        scoped = len(jobs)
        unknown_config = sum(j.get("elasticity_enabled") is None for j in jobs)
        jobs = _filter_elasticity(jobs, elasticity_enabled)
        group_size = len(jobs)
        missing = sum(not finite(job.get("submitted_at")) for job in jobs)
        if submitted_from is not None:
            jobs = [
                job
                for job in jobs
                if finite(job.get("submitted_at"))
                and submitted_from <= job["submitted_at"] < submitted_to
            ]
        now = self.clock()
        result = dict(
            statistics(jobs, now),
            unassigned_jobs=missing,
            submitted_from=submitted_from,
            submitted_to=submitted_to,
            scope=dict(cluster=cluster, namespace=namespace),
            jobs=[dict(public_job(j), **durations(j, now)) for j in jobs],
        )

        logger.info(
            "JCT statistics, cluster=%r, namespace=%r, elasticity_enabled=%s, window=[%s,%s), "
            "scoped=%d, unknown_config=%d, matching_config=%d, total_jobs=%d, measured_jobs=%d, unassigned_jobs=%d.",
            cluster,
            namespace,
            elasticity_enabled,
            submitted_from,
            submitted_to,
            scoped,
            unknown_config,
            group_size,
            result["total_jobs"],
            result["measured_jobs"],
            missing,
        )
        return result

    def _gpu_history(self, job, raw, now, missing):
        if not self.prometheus:
            missing.append("未配置 DLROVER_PROMETHEUS_URL，GPU 时序不可用")
            return []
        try:
            end = positive_time(job.get("completed_at")) or now
            start = positive_time(job.get("submitted_at"))
            if start is None:
                start = min(
                    (e["occurred_at"] for e in raw),
                    default=end - 86400,
                )
                missing.append("GPU 查询起点缺少提交时间，使用事件起点或最近一天")
            return self.prometheus.gpu_history(job, start, min(end, now))
        except Exception as exc:
            logger.warning(
                "Prometheus GPU history query failed, job_uid=%r, error=%s.",
                job.get("uid"),
                failure_detail(exc),
            )
            missing.append("Prometheus GPU 时序查询暂不可用")
            return []

    def _latest_evaluation(self, job, plans, missing):
        evaluated = [p for p in plans if p[2] is not None]
        if evaluated:
            return max(evaluated, key=lambda p: p[2])[0]["evaluation"], "events"
        if not self.prometheus:
            return None, "unavailable"
        try:
            latest = self.prometheus.latest(job)
        except Exception as exc:
            logger.warning(
                "Prometheus benefit query failed, job_uid=%r, error=%s.",
                job.get("uid"),
                failure_detail(exc),
            )
            missing.append("Prometheus 收益查询暂不可用")
            return None, "unavailable"
        return latest, "prometheus" if latest else "unavailable"

    def dashboard(self, uid):
        job, raw = self.store.read(uid)
        job = task_timing(job)
        now = self.clock()
        jct = durations(job, now)
        baseline = estimate_baseline(job, raw)
        plans = [aggregate_plan(key, records) for key, records in group_events(raw).items()]
        events = sorted(
            (p[0] for p in plans),
            key=lambda e: (e["occurred_at"], e["id"]),
            reverse=True,
        )
        missing = [
            "事件记录为 best-effort，不能保证全生命周期完整",
        ]
        if baseline["baseline_seconds"] is None:
            missing.append(
                "缺少排队时间" if baseline["baseline_basis"] else "JCT 不调整基线尚未冻结"
            )
        points = self._gpu_history(job, raw, now, missing)
        if not any(p["gpus"] is not None for p in points):
            missing.append("暂无有效运行 Worker GPU 采样")
        if job["status"] == "unknown":
            missing.append("作业生命周期尚未接入；弹性计划完成不代表训练完成")
        if job["status"] in ("completed", "running") and jct["measurement_status"] == "unavailable":
            missing.append("JCT 时间缺失或无效；需同步平台提交及完成时间")
        latest, evaluation_source = self._latest_evaluation(job, plans, missing)
        if latest is None:
            missing.append("暂无收益评估")
        unit = latest["work_unit"] if latest else "unknown"
        windows = throughput_windows(raw, unit)
        if not windows:
            missing.append("暂无训练吞吐观测窗口")
        counts = _plan_counts(plans)
        logger.info(
            "Dashboard aggregated, job_uid=%r, status=%s, records=%d, plans=%d, gpu_points=%d, "
            "throughput_windows=%d, jct=%s, baseline=%s, evaluation_source=%s.",
            uid,
            job["status"],
            len(raw),
            len(plans),
            len(points),
            len(windows),
            jct["measurement_status"],
            baseline["baseline_source"],
            evaluation_source,
        )
        return dict(
            schema_version=1,
            generated_at=now,
            job=public_job(job),
            jct=dict(
                **jct,
                submitted_at=job["submitted_at"],
                completed_at=job["completed_at"],
                **baseline,
            ),
            latest_evaluation=latest,
            summary=counts,
            series=dict(
                work_unit=unit,
                windows=windows,
                points=points,
            ),
            events=events,
            missing_data=missing,
        )
