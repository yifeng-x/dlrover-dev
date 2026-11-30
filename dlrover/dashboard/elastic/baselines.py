"""Freeze a server-computed snapshot after the operator reviews it."""
import hashlib
import json

from .overview import period_metrics
from .store import finite, text


def preview(service, form):
    if not isinstance(form, dict):
        raise ValueError("无效的基线设置")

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
    now = service.clock()
    start, end = form.get("start"), form.get("end")
    if not (finite(start) and finite(end) and 0 <= start < end <= now):
        raise ValueError("请选择已结束的有效基线周期")
    cutoff = form.get("preview_cutoff", now)
    if not finite(cutoff) or not end <= cutoff <= now:
        raise ValueError("统计截止时间无效，请重新预览")
    period = period_metrics(service, cluster, pool, start, end, cutoff)
    if not period["jobs"]:
        raise ValueError("该周期没有完成任务")
    if kind == "disabled" and (any(t["elasticity_enabled"] or t["schedule_type"] == "弹性调度" for t in period["jobs"])
                               or any(a["adjusted"] for a in period["activity"].values())):
        raise ValueError("该周期包含弹性调度或已完成的调整，请核对基线类型和周期")
    snapshot = dict(cluster=cluster, resource_pool=pool, name=name, kind=kind,
                    strategy=strategy, source="manual", start=start, end=end,
                    metrics=period["metrics"],
                    version=1)
    snapshot["cutoff"] = cutoff
    digest = hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
    return dict(snapshot, id=digest)
