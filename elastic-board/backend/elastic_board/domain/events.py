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

"""Group elastic plans and calculate evaluations and throughput windows."""

from collections import defaultdict

from elastic_board.common.values import choice, finite, num, obj, positive_time


def _window_count(trial):
    windows = num(trial.get("windows"))
    if windows is None or windows < 0 or windows != int(windows):
        return None
    return int(windows)


def _gpu_seconds_saved(values, exploration):
    if exploration:
        return num(values.get("gpu_seconds_saved"))
    hours = num(values.get("gpu_hours_saved"))
    return num(hours * 3600) if hours is not None else None


def _gain_ratio(values, objective, exploration):
    ratio = num(values.get("gain_ratio"))
    if ratio is not None or exploration:
        return ratio
    if objective == "time":
        gain = num(values.get("time_gain_seconds"))
        baseline = num(values.get("baseline_seconds"))
    elif objective == "gpu_hours":
        gain = num(values.get("gpu_hours_saved"))
        baseline = num(values.get("baseline_gpu_hours"))
    else:
        return None
    if gain is None or baseline is None or baseline <= 0:
        return None
    return num(gain / baseline)


def _valid_evaluation(result, benefit):
    if result["stage"] == "exploration":
        windows = result["windows"]
        if windows is None or windows < 2:
            return False
        if result["state"] not in ("accepted", "retained", "inconclusive", "failed", "rolled_back"):
            return False
    elif benefit.get("mode") == "off" or benefit.get("evaluation_status") not in (
        "positive",
        "negative",
    ):
        return False
    return all(
        result[k] is not None
        for k in (
            "baseline_throughput",
            "candidate_throughput",
            "gain_ratio",
            "time_gain_seconds",
            "gpu_seconds_saved",
        )
    )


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
    state = str(trial.get("status", "unknown")).lower() if exploration else None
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
            trial.get("observed_at") if exploration else obj(training.get("end")).get("observed_at")
        ),
        max_age_seconds=(
            benefit["max_age_seconds"]
            if finite(benefit.get("max_age_seconds")) and benefit["max_age_seconds"] >= 0
            else None
        ),
        time_gain_seconds=num(values.get("time_gain_seconds")),
        gpu_seconds_saved=_gpu_seconds_saved(values, exploration),
        gain_ratio=_gain_ratio(values, objective, exploration),
        min_gain_ratio=num(benefit.get("min_gain_ratio")),
        baseline_throughput=num(
            values.get("baseline_throughput" if exploration else "current_throughput")
        ),
        candidate_throughput=num(values.get("candidate_throughput")),
        windows=_window_count(trial),
        state=state,
        reported=trial.get("reported") if isinstance(trial.get("reported"), bool) else None,
    )
    result["valid"] = _valid_evaluation(result, benefit)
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
        key = "plan:" + plan if plan else "request:" + (request or event["event_id"])
        grouped[key].append(event)
    return grouped


def execution_started(event):
    return (
        event["event_type"] == "phase_changed"
        and event.get("phase")
        in ("save_checkpoint", "replacing_workers", "tune_param", "rendezvous_ready", "resumed")
    ) or event["event_type"] in ("checkpoint_ready", "control_completed", "training_recovered")


def _latest_evaluation(records):
    latest = latest_at = None
    for event in records:
        if event["event_type"] == "evaluated":
            latest, latest_at = evaluation(event), event["occurred_at"]
        elif event["event_type"] in ("exploration_decided", "exploration_updated"):
            observed = evaluation(event, True)
            # A delayed delivery acknowledgement is not a new evaluation.
            if latest is None or dict(latest, reported=observed["reported"]) != observed:
                latest_at = event["occurred_at"]
            latest = observed
    return latest, latest_at


def _stage_label(event):
    kind = event["event_type"]
    if kind == "phase_changed":
        return PHASES.get(event.get("phase"))
    if kind == "evaluated":
        rejected = obj(event.get("benefit")).get("decision") == "reject"
        return "收益门禁拒绝" if rejected else "调整前收益评估"
    if kind == "finished":
        status = event.get("execution_status")
        if status == "failed":
            return "执行失败"
        if status == "completed":
            return "完成"
    return STAGES.get(kind)


def _plan_stages(records):
    stages = []
    seen = set()
    for event in records:
        # 执行阶段名称转换
        label = _stage_label(event)
        if not label or label in seen:
            continue
        if label in (STAGES["checkpoint_ready"], STAGES["control_completed"]):
            seen.add(label)
        if event["event_type"] == "checkpoint_ready":
            # Older Masters first reported readiness after starting replacement.
            replacement = next(
                (i for i, s in enumerate(stages) if s["name"] == PHASES["replacing_workers"]), None
            )
            if replacement is not None:
                stages.insert(
                    replacement,
                    {
                        "name": label,
                        "at": stages[replacement]["at"],
                        "reported_at": event["occurred_at"],
                        "time_upper_bound": True,
                    },
                )
                continue
        stage = {"name": label, "at": event["occurred_at"]}
        if not stages or stage != stages[-1]:
            stages.append(stage)
    return stages


def _plan_resources(context, records):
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
    return dict(
        type=kind,
        before_gpus=num(before.get("total_gpus")),
        target_gpus=num(target.get("total_gpus")),
        actual_gpus=num(actual.get("total_gpus")),
    )


def _prediction_passed(benefit):
    return (
        benefit.get("decision") == "allow"
        and benefit.get("evaluation_status") == "positive"
        and benefit.get("mode") != "off"
    )


def _plan_status(context, attempted):
    execution = choice(
        context.get("execution_status"),
        ("pending", "running", "completed", "failed", "skipped"),
    )
    if execution == "pending" and attempted:
        execution = "running"
    benefit = obj(context.get("benefit"))
    state = str(obj(context.get("exploration")).get("status", "")).lower()
    conclusion = choice(state, ("accepted", "retained", "inconclusive", "failed"))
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
    if not state and _prediction_passed(benefit):
        conclusion = "prediction_passed"
    return execution, conclusion


def _recovery(context, timestamps, execution):
    recovery = str(context.get("recovery_status") or "unknown")
    end = timestamps.get("training_recovered")
    if end is not None:
        return "recovered", end, "training_progress"

    end = timestamps.get("workers_restarted")
    if end is not None:
        if recovery != "verified_by_exploration":
            recovery = "workers_restarted"
        return recovery, end, "worker_processes"

    if execution != "completed":
        return recovery, None, None
    end = timestamps.get("control_completed")
    if recovery == "pending" and end is not None:
        observed = obj(context.get("resource_observation"))
        recovery = (
            "resources_restored" if observed.get("matches_target") is True else "awaiting_progress"
        )
    return recovery, end, "control_estimate"


def _interruption(context, records, timestamps, execution):
    start = next(
        (
            e["occurred_at"]
            for e in records
            if e["event_type"] == "phase_changed" and e.get("phase") == "save_checkpoint"
        ),
        None,
    )
    recovery, end, basis = _recovery(context, timestamps, execution)
    if start is None or end is None or end < start:
        start = end = basis = None
    return dict(
        recovery_status=recovery,
        interruption_seconds=end - start if end is not None else None,
        interruption_start=start,
        interruption_end=end,
        interruption_basis=basis,
    )


def aggregate_plan(key, records):
    context = {}
    timestamps = {}
    for event in records:
        context.update(event)
        timestamps.setdefault(event["event_type"], event["occurred_at"])

    # 获取最近收益评估
    latest, latest_at = _latest_evaluation(records)
    # A failure alone does not establish that checkpoint or mutation started.
    attempted = any(execution_started(event) for event in records)
    execution, conclusion = _plan_status(context, attempted)
    trigger = context.get("trigger_source")
    if trigger == "rpc" and context.get("action") == "manual":
        trigger = "manual"
    benefit = obj(context.get("benefit"))
    item = dict(
        id=key,
        plan_id=context.get("plan_id"),
        occurred_at=min(e["occurred_at"] for e in records),
        ended_at=timestamps.get("finished"),
        trigger=str(trigger or "unknown"),
        execution_status=execution,
        conclusion=conclusion,
        reason=str(context.get("reason_code") or benefit.get("reason_code") or "unknown"),
        evaluation=latest,
        stages=_plan_stages(records),
        before_finish_at=None,
        after_finish_at=None,
        **_plan_resources(context, records),
        **_interruption(context, records, timestamps, execution),
    )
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
        windows.append(
            dict(
                start=start,
                end=end,
                throughput=rate,
                source=result["data_source"],
                evaluated_at=event["occurred_at"],
                candidate=result["candidate_throughput"],
            )
        )
    return windows
