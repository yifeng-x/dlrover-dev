"""Cluster GPU measurements from Prometheus, an HTTP endpoint or mock data."""

import hashlib
import json
import math
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

from elastic_board.common.config import Settings
from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import StoreUnavailable, ValidationError
from elastic_board.common.log import logger
from elastic_board.common.values import finite


class GPUUnavailable(StoreUnavailable):
    """GPU utilization provider unavailable."""


def mock_gpu_metrics(cluster, pool, start, end):
    # Stable for preview/save and for repeated requests of the same period.
    scope = hashlib.sha256((cluster + "\0" + pool).encode()).digest()[0]
    series = [
        round(65 + 12 * math.sin(scope + (start + (end - start) * i / 24) / 3600), 1)
        for i in range(24)
    ]
    return dict(
        gpu_source="mock",
        gpu_series=series,
        gpu_coverage=100,
        gpu_utilization=round(sum(series) / len(series), 2),
    )


def gpu_metrics(cluster, pool, start, end, prometheus=None):
    if prometheus is not None:
        try:
            return prometheus.cluster_gpu_utilization(start, end)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            logger.warning(
                "Prometheus utilization query failed, start=%s, end=%s, error=%s.",
                start,
                end,
                failure_detail(exc),
            )
            raise GPUUnavailable("Prometheus utilization query failed") from exc

    url = Settings.from_env().gpu_utilization_url
    if not url:
        return mock_gpu_metrics(cluster, pool, start, end)

    params = urlencode(dict(cluster=cluster, resource_pool=pool, start=start, end=end))
    try:
        return _parse_metrics(_fetch_metrics(url, params))
    except (OSError, ValueError) as exc:
        logger.warning(
            "GPU utilization query failed, cluster=%r, pool=%r, start=%s, end=%s, error=%s.",
            cluster,
            pool,
            start,
            end,
            failure_detail(exc),
        )
        raise GPUUnavailable("GPU utilization query failed") from exc


def _fetch_metrics(url, params):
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
    return payload


def _parse_metrics(payload):
    data = json.loads(payload)
    if not isinstance(data, dict):
        raise ValidationError("Invalid GPU response")
    series = data.get("gpu_series")
    if not isinstance(series, list) or "gpu_utilization" not in data:
        raise ValidationError("Missing GPU metrics")
    average = data["gpu_utilization"]
    coverage = data.get("gpu_coverage")
    if any(
        v is not None and not (finite(v) and 0 <= v <= 100) for v in [average, coverage, *series]
    ):
        raise ValidationError("Invalid GPU percentage")
    metrics = dict(
        gpu_source="mock" if data.get("gpu_source") == "mock" else "api",
        gpu_utilization=average,
        gpu_coverage=coverage,
        gpu_series=series,
    )
    resources = data.get("resource_series")
    if isinstance(resources, list) and len(resources) == len(series):
        fields = ("total_gpus", "allocated_gpus", "running_jobs", "queued_jobs")
        metrics["resource_series"] = [
            {k: row[k] for k in fields if type(row.get(k)) is int and row[k] >= 0}
            if isinstance(row, dict)
            else None
            for row in resources
        ]
    return metrics
