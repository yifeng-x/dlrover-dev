"""Freeze a server-computed snapshot after the operator reviews it."""
import hashlib
import json

from elastic_board.common.error_codes import AppErrorCode
from elastic_board.common.log import logger
from elastic_board.common.values import finite, text
from elastic_board.service.overview import period_metrics


def _baseline_period(form, now):
    start, end = form.get("start"), form.get("end")
    if not (finite(start) and finite(end) and 0 <= start < end <= now):
        raise ValueError("请选择已结束的有效基线周期")

    start, end = int(start), int(end)
    cutoff = form.get("preview_cutoff", now)
    if not finite(cutoff) or not end <= cutoff <= now:
        raise ValueError("统计截止时间无效，请重新预览")

    cutoff = int(cutoff)
    if start == end:
        raise ValueError("基线周期必须跨越至少一个整秒刻度")

    return start, end, cutoff


def preview(service, form):
    if not isinstance(form, dict):
        raise ValueError(AppErrorCode.INVALID_BASELINE.msg)

    cluster = text(form.get("cluster"), "cluster")
    pool = form.get("resource_pool") or ""
    if pool:
        text(pool, "resource_pool")

    name = text(form.get("name"), "name")
    kind = form.get("kind")
    if kind not in ("disabled", "enabled"):
        raise ValueError("请选择基线类型")

    strategy = text(form.get("strategy"), "策略版本") if kind == "enabled" else None
    if form.get("confirmed") is not True:
        raise ValueError("请确认周期内资源池的弹性场景")

    start, end, cutoff = _baseline_period(form, service.clock())
    period = period_metrics(service, cluster, pool, start, end, cutoff)
    if not period["jobs"]:
        raise ValueError("该周期没有完成任务")

    # A pool running an elastic strategy may also finish ordinary jobs.
    switches = {t["uid"]: (t["name"], t["elasticity_enabled"]) for t in period["jobs"]}
    for uid, activity in period["activity"].items():
        if kind == "disabled" and (activity["started"] or activity["adjusted"]):
            raise ValueError(f"任务「{activity['name']}」在该周期有调整执行记录，请核对基线周期")
        if activity["job_type"] == "ElasticJob":
            switches.setdefault(uid, (activity["name"], activity["elasticity_enabled"]))
    for task_name, enabled in switches.values():
        if enabled is None:
            raise ValueError(f"任务「{task_name}」弹性开关待确认，请同步任务配置后再创建基线")
        if kind == "disabled" and enabled:
            raise ValueError(f"任务「{task_name}」已开启弹性，请核对基线类型和周期")
    if kind == "enabled" and not any(enabled for _, enabled in switches.values()):
        raise ValueError("该周期未发现明确开启弹性的任务，请核对基线类型和周期")

    # Freeze event annotations with the samples so later runs cannot change them.
    markers = [
        dict(at=event["occurred_at"], kind=event["type"], job=activity["name"])
        for activity in period["activity"].values()
        for event in activity["scaling_records"]
    ]
    markers.sort(key=lambda marker: (marker["at"], marker["job"], marker["kind"]))
    snapshot = dict(cluster=cluster, resource_pool=pool, name=name, kind=kind,
                    strategy=strategy, source="manual", start=start, end=end,
                    metrics=dict(period["metrics"], gpu_markers=markers),
                    version=1
                )
    snapshot["cutoff"] = cutoff
    digest = hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
    return dict(snapshot, id=digest)


class BaselineConflict(Exception):
    """The reviewed snapshot no longer matches the recomputed baseline."""


def list_baselines(service, cluster, kind=None, resource_pool=None):
    return {"items": service.store.baselines(cluster, kind, resource_pool)}


def save(service, form):
    snapshot = preview(service, form)
    if form.get("preview_id") != snapshot["id"]:
        raise BaselineConflict(AppErrorCode.BASELINE_CHANGED.msg)
    saved = service.store.save_baseline(snapshot)
    logger.info("Dashboard baseline saved, id=%s, cluster=%r.", snapshot["id"], snapshot["cluster"])
    return saved
