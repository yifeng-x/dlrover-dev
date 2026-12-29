"""Assemble the dashboard runtime and release owned resources in reverse order."""

from contextlib import ExitStack, contextmanager

from elastic_board.common.config import Settings
from elastic_board.common.log import logger
from elastic_board.integrations.prometheus import PrometheusBenefits
from elastic_board.service.dashboard import DashboardService
from elastic_board.service.task_sync import TaskSync
from elastic_board.storage.mysql_store import MySQLEventStore


def _service(cleanup):
    store = MySQLEventStore.from_env()
    cleanup.callback(store.close)
    settings = Settings.from_env()
    url = settings.prometheus_url
    token = settings.prometheus_token
    metrics = PrometheusBenefits(url, token.get_secret_value() if token else None) if url else None
    logger.info(
        "Dashboard configured, storage=mysql, local_cluster=%r, prometheus_enabled=%s.",
        settings.cluster,
        metrics is not None,
    )
    return DashboardService(store, metrics)


@contextmanager
def runtime(service=None, task_sync=None):
    with ExitStack() as cleanup:
        active = service if service is not None else _service(cleanup)
        sync = task_sync if task_sync is not None else TaskSync(active.store)
        cleanup.callback(sync.close)
        yield active, sync
