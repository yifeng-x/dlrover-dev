"""Read cluster and resource pool choices from the projected ConfigMap."""
import os
from pathlib import Path

import yaml


def filter_options():
    path = Path(os.getenv("DLROVER_FILTER_OPTIONS_FILE", "/etc/dlrover/dashboard/filter-options.yaml"))
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return []
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise ValueError("Cannot read filter-options.yaml") from exc

    if not isinstance(data, dict):
        raise ValueError("Expected cluster to resource pool mapping")
    options = []
    for cluster, pools in data.items():
        if not isinstance(cluster, str) or not cluster.strip() or cluster != cluster.strip():
            raise ValueError("Invalid cluster name in filter-options.yaml")
        if not isinstance(pools, list) or any(
            not isinstance(pool, str) or not pool.strip() or pool != pool.strip() for pool in pools
        ):
            raise ValueError("Invalid pool list in filter-options.yaml")
        options.append({"cluster": cluster, "resource_pools": list(dict.fromkeys(pools))})
    return options
