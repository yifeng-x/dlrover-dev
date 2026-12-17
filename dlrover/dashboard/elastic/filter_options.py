"""Read cluster and resource pool choices from the projected ConfigMap."""
import os
from pathlib import Path

import yaml

from dlrover.python.common.log import default_logger as logger


def filter_options():
    path = Path(os.getenv(
        "DLROVER_FILTER_OPTIONS_FILE", "/etc/dlrover/dashboard/filter-options.yaml"
    ))
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        logger.warning("Dashboard filter-options file missing, path=%s.", path)
        return []
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        location = f" line={mark.line + 1} column={mark.column + 1}" if mark else ""
        raise ValueError(f"Invalid YAML in filter-options: path={path}{location}") from exc
    except (OSError, UnicodeError) as exc:
        raise ValueError(f"Cannot read filter-options: path={path} error={exc}") from exc

    if not isinstance(data, dict):
        raise ValueError(f"Expected cluster to resource pool mapping: path={path}")
    if not data:
        logger.info("Dashboard filter-options mapping is empty, path=%s.", path)
        return []

    options = []
    for index, (cluster, pools) in enumerate(data.items(), start=1):
        if not isinstance(cluster, str) or not cluster.strip() or cluster != cluster.strip():
            raise ValueError(f"Invalid cluster name: path={path} entry={index}")
        if not isinstance(pools, list) or any(
            not isinstance(pool, str) or not pool.strip() or pool != pool.strip() for pool in pools
        ):
            raise ValueError(f"Invalid pool list: path={path} cluster={cluster!r}")
        options.append({"cluster": cluster, "resource_pools": list(dict.fromkeys(pools))})
    logger.info(
        "Dashboard filter-options loaded: path=%s, clusters=%d, resource_pools=%d.",
        path, len(options), sum(len(item["resource_pools"]) for item in options),
    )
    logger.info("Dashboard filter-options items=%r.", options)
    return options


def pool_filter(pool):
    """The dashboard sends default while resource pool selection is hidden."""
    return "" if pool == "default" else pool
