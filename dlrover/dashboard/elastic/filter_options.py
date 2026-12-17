"""Read cluster and resource pool choices from the projected ConfigMap."""
import os
import threading
from pathlib import Path

import yaml

from dlrover.python.common.log import default_logger as logger


_log_lock = threading.Lock()
_last_config = None


def filter_options():
    global _last_config
    path = Path(os.getenv(
        "DLROVER_FILTER_OPTIONS_FILE", "/etc/dlrover/dashboard/filter-options.yaml"
    ))
    # Serialize reads so concurrent requests report config changes in order.
    with _log_lock:
        try:
            mapping = _read_options(path)
        except ValueError:
            _last_config = None
            raise

        snapshot = (path, mapping)
        changed = snapshot != _last_config
        _last_config = snapshot
        if mapping is None:
            log = logger.warning if changed else logger.debug
            log("Dashboard filter-options file missing, path=%s.", path)
            return []

        options = [
            {"cluster": cluster, "resource_pools": list(pools)}
            for cluster, pools in mapping
        ]
        log = logger.info if changed else logger.debug
        if options:
            log(
                "Dashboard filter-options loaded: path=%s, clusters=%d, resource_pools=%d.",
                path, len(options), sum(len(pools) for _, pools in mapping),
            )
            logger.debug("Dashboard filter-options items=%r.", options)
        else:
            log("Dashboard filter-options mapping is empty, path=%s.", path)
        return options


def _read_options(path):
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        location = f" line={mark.line + 1} column={mark.column + 1}" if mark else ""
        raise ValueError(f"Invalid YAML in filter-options: path={path}{location}") from exc
    except (OSError, UnicodeError) as exc:
        raise ValueError(f"Cannot read filter-options: path={path} error={exc}") from exc

    if not isinstance(data, dict):
        raise ValueError(f"Expected cluster to resource pool mapping: path={path}")

    mapping = []
    for index, (cluster, pools) in enumerate(data.items(), start=1):
        if not isinstance(cluster, str) or not cluster.strip() or cluster != cluster.strip():
            raise ValueError(f"Invalid cluster name: path={path} entry={index}")
        if not isinstance(pools, list) or any(
            not isinstance(pool, str) or not pool.strip() or pool != pool.strip() for pool in pools
        ):
            raise ValueError(f"Invalid pool list: path={path} cluster={cluster!r}")
        mapping.append((cluster, tuple(dict.fromkeys(pools))))
    return tuple(mapping)


def pool_filter(pool):
    """The dashboard sends default while resource pool selection is hidden."""
    return "" if pool == "default" else pool
