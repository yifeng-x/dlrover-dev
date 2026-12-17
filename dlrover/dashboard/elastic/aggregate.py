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
from collections import defaultdict

from dlrover.python.common.elastic_logging import ValidationError, failure_detail
from dlrover.python.common.log import default_logger as logger

from .jct import durations, estimate_baseline, statistics
from .store import finite


def obj(value):
    return value if isinstance(value, dict) else {}


def num(value):
    return value if finite(value) else None


def positive_time(value):
    return value if finite(value) and value > 0 else None


def choice(value, allowed, default="unknown"):
    return value if value in allowed else default


def task_timing(job):
    start, end = job.get("platform_submitted_at"), job.get("platform_completed_at")
    if finite(start) and finite(end) and 0 <= start <= end:
        status = job["status"] if job["status"] in ("failed", "cancelled") else "completed"
        return dict(
            job, 
            submitted_at=start, 
            completed_at=end, 
            status=status, 
            timing_source="platform"
        )
    return dict(job, timing_source="component")


def public_job(job):
    if job.get("job_type") == "Job":
        job = dict(job, job_type="Common")
    return {
        key: (bool(job[key]) if key == "elasticity_enabled" and job.get(key) is not None else job.get(key))
        for key in ("queue_seconds", "timing_source", "uid", "name", "cluster", "namespace", "status", "resource_pool", "job_type", "platform_type", "platform_task_id", "elasticity_enabled", "submitted_at", "completed_at")
    }


def evaluation(event, exploration=False):
    benefit = obj(event.get("benefit"))
    trial = obj(event.get("exploration")) if exploration else {}
    values = obj((trial if exploration else benefit).get("estimates"))
    evidence = obj(benefit.get("evidence"))
    training = obj(evidence.get("training"))
    objective = choice(
        benefit.get("objective", trial.get("objective")),
        ("time", "gpu_hours", "cluster_jct"),
    )
    windows = num(trial.get("windows"))
    windows = (
        int(windows)
        if windows is not None and windows >= 0 and windows == int(windows)
        else None
    )
    state = (
        str(trial.get("status", "unknown")).lower() if exploration else None
    )
    gpu = (
        num(values.get("gpu_seconds_saved"))
        if exploration
        else num(values.get("gpu_hours_saved"))
    )
    if not exploration and gpu is not None:
        gpu = num(gpu * 3600)
    ratio = num(values.get("gain_ratio"))
    if (
        ratio is None
        and not exploration
        and objective in ("time", "gpu_hours")
    ):
        gain = num(
            values.get(
                "time_gain_seconds"
                if objective == "time"
                else "gpu_hours_saved"
            )
        )
        baseline = num(
            values.get(
                "baseline_seconds"
                if objective == "time"
                else "baseline_gpu_hours"
            )
        )
        if gain is not None and baseline is not None and baseline > 0:
            ratio = num(gain / baseline)
    result = dict(
        stage="exploration" if exploration else "prediction",
        objective=objective,
        work_unit=choice(
            values.get("unit", training.get("unit")),
            ("steps", "samples", "tokens"),
        ),
        data_source=choice(
            values.get("data_source", training.get("data_source")),
            ("mock", "http"),
        ),
        observed_at=positive_time(
            trial.get("observed_at")
            if exploration
            else obj(training.get("end")).get("observed_at")
        ),
        max_age_seconds=(
            benefit["max_age_seconds"]
            if finite(benefit.get("max_age_seconds"))
            and benefit["max_age_seconds"] >= 0
            else None
        ),
        time_gain_seconds=num(values.get("time_gain_seconds")),
        gpu_seconds_saved=gpu,
        gain_ratio=ratio,
        min_gain_ratio=num(benefit.get("min_gain_ratio")),
        baseline_throughput=num(
            values.get(
                "baseline_throughput" if exploration else "current_throughput"
            )
        ),
        candidate_throughput=num(values.get("candidate_throughput")),
        windows=windows,
        state=state,
        reported=trial.get("reported")
        if isinstance(trial.get("reported"), bool)
        else None,
    )
    valid = (
        (
            windows is not None
            and windows >= 2
            and state
            in (
                "accepted",
                "retained",
                "inconclusive",
                "failed",
                "rolled_back",
            )
        )
        if exploration
        else (
            benefit.get("mode") != "off"
            and benefit.get("evaluation_status") in ("positive", "negative")
        )
    )
    result["valid"] = bool(
        valid
        and all(
            result[k] is not None
            for k in (
                "baseline_throughput",
                "candidate_throughput",
                "gain_ratio",
                "time_gain_seconds",
                "gpu_seconds_saved",
            )
        )
    )
    if benefit.get("mode") == "off" and not exploration:
        for key in ("time_gain_seconds", "gpu_seconds_saved", "gain_ratio"):
            result[key] = None
    return result


PHASES = {
    "preparing": "准备调整",
    "resumed": "重启续接计划",
    "save_checkpoint": "开始保存 checkpoint",
    "replacing_workers": "开始替换 Worker",
    "tune_param": "开始调整训练参数",
    "rendezvous_ready": "等待训练进程就绪",
    "failed": "执行失败",
    "skipped": "跳过调整",
    "completed": "控制执行完成",
}
STAGES = {
    "checkpoint_ready": "checkpoint 完成",
    "control_completed": "控制执行完成",
    "workers_restarted": "替换训练进程已启动",
    "training_recovered": "确认训练恢复",
    "exploration_decided": "探索评估完成",
}


def group_events(events):
    request_plans = defaultdict(set)
    for event in events:
        if event.get("request_id") and event.get("plan_id"):
            request_plans[event["request_id"]].add(event["plan_id"])
    grouped = defaultdict(list)
    for event in events:
        plan = event.get("plan_id")
        request = event.get("request_id")
        if not plan and len(request_plans[request]) == 1:
            plan = next(iter(request_plans[request]))
        key = (
            "plan:" + plan
            if plan
            else "request:" + (request or event["event_id"])
        )
        grouped[key].append(event)
    return grouped


def execution_started(event):
    return (event["event_type"] == "phase_changed" and event.get("phase") in (
        "save_checkpoint", "replacing_workers", "tune_param", "rendezvous_ready", "resumed"
    )) or event["event_type"] in ("checkpoint_ready", "control_completed", "training_recovered")


def aggregate_plan(key, records):
    context, stages, latest, latest_at = {}, [], None, None
    attempted = False
    checkpoint_seen = control_seen = False
    for event in records:
        context.update(event)
        event_type = event["event_type"]
        if event_type == "evaluated":
            latest, latest_at = evaluation(event), event["occurred_at"]
        if event_type in ("exploration_decided", "exploration_updated"):
            observed = evaluation(event, True)

            # A delayed delivery acknowledgement is not a new evaluation.
            def compared(value):
                return {
                    k: v for k, v in (value or {}).items() if k != "reported"
                }

            if compared(observed) != compared(latest):
                latest_at = event["occurred_at"]
            latest = observed
        phase = event.get("phase")
        if execution_started(event):
            attempted = True
        label = (
            PHASES.get(phase)
            if event_type == "phase_changed"
            else STAGES.get(event_type)
        )
        if event_type == "evaluated":
            label = (
                "收益门禁拒绝"
                if obj(event.get("benefit")).get("decision") == "reject"
                else "调整前收益评估"
            )
        if (
            event_type == "finished"
            and event.get("execution_status") == "failed"
        ):
            label = "执行失败"
        if event_type == "finished" and event.get("execution_status") == "completed":
            label = "完成"
        if event_type == "checkpoint_ready":
            if checkpoint_seen:
                continue
            checkpoint_seen = True
            # Older Masters first reported readiness after starting replacement.
            replacement = next((i for i, s in enumerate(stages) if s["name"] == PHASES["replacing_workers"]), None)
            if replacement is not None:
                stages.insert(replacement, {"name": label, "at": stages[replacement]["at"],
                                            "reported_at": event["occurred_at"], "time_upper_bound": True})
                continue
        if label == "控制执行完成":
            if control_seen:
                continue
            control_seen = True
        if label:
            stage = {"name": label, "at": event["occurred_at"]}
            if not stages or stage != stages[-1]:
                stages.append(stage)
    resources = obj(context.get("resources"))
    before, target = obj(resources.get("before")), obj(resources.get("target"))
    actual = (
        obj(resources.get("final"))
        if any(e["event_type"] == "finished" for e in records)
        else obj(resources.get("actual_after"))
    )
    action = context.get("action")
    kind = {"add_gpus": "expand", "reduce_gpus": "shrink"}.get(action, "other")
    if finite(before.get("total_gpus")) and finite(target.get("total_gpus")):
        delta = target["total_gpus"] - before["total_gpus"]
        kind = "expand" if delta > 0 else "shrink" if delta < 0 else "other"
    execution = choice(
        context.get("execution_status"),
        ("pending", "running", "completed", "failed", "skipped"),
    )
    if execution == "pending" and attempted:
        execution = "running"
    benefit = obj(context.get("benefit"))
    state = str(obj(context.get("exploration")).get("status", "")).lower()
    conclusion = choice(
        state, ("accepted", "retained", "inconclusive", "failed")
    )
    if not state and benefit.get("decision") == "reject":
        conclusion = "rejected"
    if execution == "failed" and conclusion == "unknown":
        conclusion = "failed"
    if execution == "unknown" and context.get("request_result") in (
        "rejected",
        "reject",
        "skipped",
    ):
        execution, conclusion = "skipped", "rejected"
    if (not state and benefit.get("decision") == "allow"
            and benefit.get("evaluation_status") == "positive"
            and benefit.get("mode") != "off"):
        conclusion = "prediction_passed"

    start = next((e["occurred_at"] for e in records
                  if e["event_type"] == "phase_changed"
                  and e.get("phase") == "save_checkpoint"), None)
    timestamps = {e["event_type"]: e["occurred_at"] for e in reversed(records)}
    recovery = str(context.get("recovery_status") or "unknown")
    end = timestamps.get("training_recovered")
    basis = "training_progress"
    if end is not None:
        recovery = "recovered"
    else:
        end = timestamps.get("workers_restarted")
        basis = "worker_processes"
        if end is not None and recovery != "verified_by_exploration":
            recovery = "workers_restarted"
        if end is None and execution == "completed":
            end = timestamps.get("control_completed")
            basis = "control_estimate"
            if recovery == "pending" and end is not None:
                observed = obj(context.get("resource_observation"))
                recovery = (
                    "resources_restored" if observed.get("matches_target") is True
                    else "awaiting_progress"
                )
    if start is None or end is None or end < start:
        start = end = basis = None
    trigger = context.get("trigger_source")
    if trigger == "rpc" and action == "manual":
        trigger = "manual"
    item = dict(
        id=key,
        plan_id=context.get("plan_id"),
        occurred_at=min(e["occurred_at"] for e in records),
        ended_at=timestamps.get("finished"),
        type=kind,
        trigger=str(trigger or "unknown"),
        before_gpus=num(before.get("total_gpus")),
        target_gpus=num(target.get("total_gpus")),
        actual_gpus=num(actual.get("total_gpus")),
        execution_status=execution,
        recovery_status=recovery,
        conclusion=conclusion,
        reason=str(
            context.get("reason_code")
            or benefit.get("reason_code")
            or "unknown"
        ),
        interruption_seconds=end - start if end is not None else None,
        interruption_start=start,
        interruption_end=end,
        interruption_basis=basis,
        evaluation=latest,
        stages=stages,
        before_finish_at=None,
        after_finish_at=None,
    )
    # 'failed' alone is insufficient evidence that checkpoint/mutation started.
    return item, attempted, latest_at


def throughput_windows(records, unit):
    """Plot the measured interval and the prediction at its decision time."""
    windows = []
    for event in records:
        if event["event_type"] != "evaluated":
            continue
        result = evaluation(event)
        if result["work_unit"] != unit or unit == "unknown":
            continue
        training = obj(obj(obj(event.get("benefit")).get("evidence")).get("training"))
        start = positive_time(obj(training.get("start")).get("observed_at"))
        end = positive_time(obj(training.get("end")).get("observed_at"))
        rate = result["baseline_throughput"]
        if start is None or end is None or start >= end or rate is None or rate < 0:
            continue
        windows.append(dict(start=start, end=end, throughput=rate,
                            source=result["data_source"],
                            evaluated_at=event["occurred_at"],
                            candidate=result["candidate_throughput"]))
    return windows


class DashboardService:
    def __init__(self, store, prometheus=None, clock=time.time):
        self.store, self.prometheus, self.clock = store, prometheus, clock

    def jobs(self, **filters):
        now = self.clock()
        items = [
            dict(public_job(job), actual_seconds=durations(job, now)["actual_seconds"])
            for job in map(task_timing, self.store.jobs(**filters))
        ]
        logger.info("Dashboard jobs listed, cluster=%r, pool=%r, count=%d.",
                    filters.get("cluster"), filters.get("resource_pool"), len(items))
        return {"items": items}

    def jct_statistics(self, cluster=None, namespace=None, submitted_from=None, submitted_to=None, elasticity_enabled=None):
        if (submitted_from is None) != (submitted_to is None):
            raise ValidationError("Both submission bounds are required")
        if submitted_from is not None and not (
            finite(submitted_from) and finite(submitted_to)
            and 0 <= submitted_from < submitted_to
        ):
            raise ValidationError("Invalid submission range")
        jobs = [
            job
            for job in self.store.jobs()
            if (cluster is None or job["cluster"] == cluster)
            and (namespace is None or job["namespace"] == namespace)
        ]
        scoped = len(jobs)
        unknown_config = sum(j.get("elasticity_enabled") is None for j in jobs)
        if elasticity_enabled not in (None, "true", "false"):
            raise ValidationError("Invalid elasticity filter")
        if elasticity_enabled is not None:
            enabled = elasticity_enabled == "true"
            jobs = [j for j in jobs if j.get("elasticity_enabled") is not None
                    and bool(j["elasticity_enabled"]) == enabled]
        group_size = len(jobs)
        missing = sum(not finite(job.get("submitted_at")) for job in jobs)
        if submitted_from is not None:
            jobs = [job for job in jobs if finite(job.get("submitted_at"))
                    and submitted_from <= job["submitted_at"] < submitted_to]
        now = self.clock()
        result = dict(
            statistics(jobs, now),
            unassigned_jobs=missing,
            submitted_from=submitted_from, submitted_to=submitted_to,
            scope=dict(cluster=cluster, namespace=namespace),
            jobs=[dict(public_job(j), **durations(j, now)) for j in jobs],
        )

        logger.info(
            "JCT statistics, cluster=%r, namespace=%r, elasticity_enabled=%s, window=[%s,%s), "
            "scoped=%d, unknown_config=%d, matching_config=%d, total_jobs=%d, measured_jobs=%d, unassigned_jobs=%d.",
            cluster, namespace, elasticity_enabled, submitted_from, submitted_to, scoped, unknown_config, group_size,
            result["total_jobs"], result["measured_jobs"], missing,
        )
        return result

    def dashboard(self, uid):
        job, raw = self.store.read(uid)
        job = task_timing(job)
        now = self.clock()
        jct = durations(job, now)
        baseline = estimate_baseline(job, raw)
        points = []
        plans = [
            aggregate_plan(key, records)
            for key, records in group_events(raw).items()
        ]
        events = sorted(
            (p[0] for p in plans),
            key=lambda e: (e["occurred_at"], e["id"]),
            reverse=True,
        )
        evaluated = [p for p in plans if p[2] is not None]
        latest = (
            max(evaluated, key=lambda p: p[2])[0]["evaluation"]
            if evaluated
            else None
        )
        missing = [
            "事件记录为 best-effort，不能保证全生命周期完整",
        ]
        if baseline["baseline_seconds"] is None:
            missing.append("缺少排队时间" if baseline["baseline_basis"] else "JCT 不调整基线尚未冻结")
        if self.prometheus:
            try:
                end = positive_time(job.get("completed_at")) or now
                start = positive_time(job.get("submitted_at"))
                if start is None:
                    start = min(
                        (e["occurred_at"] for e in raw),
                        default=end - 86400,
                    )
                    missing.append(
                        "GPU 查询起点缺少提交时间，使用事件起点或最近一天"
                    )
                points = self.prometheus.gpu_history(job, start, min(end, now))
            except Exception as exc:
                logger.warning("Prometheus GPU history query failed, job_uid=%r, error=%s.", uid, failure_detail(exc))
                missing.append("Prometheus GPU 时序查询暂不可用")
        else:
            missing.append("未配置 DLROVER_PROMETHEUS_URL，GPU 时序不可用")
        if not any(p["gpus"] is not None for p in points):
            missing.append("暂无有效运行 Worker GPU 采样")
        if job["status"] == "unknown":
            missing.append("作业生命周期尚未接入；弹性计划完成不代表训练完成")
        if (
            job["status"] in ("completed", "running")
            and jct["measurement_status"] == "unavailable"
        ):
            missing.append("JCT 时间缺失或无效；需同步平台提交及完成时间")
        if self.prometheus and latest is None:
            try:
                latest = self.prometheus.latest(job)
            except Exception as exc:
                logger.warning("Prometheus benefit query failed, job_uid=%r, error=%s.", uid, failure_detail(exc))
                missing.append("Prometheus 收益查询暂不可用")
        evaluation_source = "events" if evaluated else "prometheus" if latest else "unavailable"
        if latest is None:
            missing.append("暂无收益评估")
        unit = latest["work_unit"] if latest else "unknown"
        windows = throughput_windows(raw, unit)
        if not windows:
            missing.append("暂无训练吞吐观测窗口")
        counts = dict(
            attempted=None, succeeded=None, failed=None, complete=False
        )
        # Observed counts are lower bounds; the UI explicitly labels them as such.
        if raw:
            counts.update(
                attempted=sum(p[1] for p in plans),
                succeeded=sum(
                    p[1] and p[0]["execution_status"] == "completed"
                    for p in plans
                ),
                failed=sum(
                    p[1] and p[0]["execution_status"] == "failed"
                    for p in plans
                ),
            )
        logger.info(
            "Dashboard aggregated, job_uid=%r, status=%s, records=%d, plans=%d, gpu_points=%d, "
            "throughput_windows=%d, jct=%s, baseline=%s, evaluation_source=%s.",
            uid, job["status"], len(raw), len(plans), len(points), len(windows),
            jct["measurement_status"], baseline["baseline_source"], evaluation_source,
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
