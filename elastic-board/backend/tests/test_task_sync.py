import json
import threading
import time
from urllib.request import Request, urlopen

import pytest

from elastic_board.api.server import ElasticAPI
from elastic_board.common.errors import StoreUnavailable
from elastic_board.services.dashboard import DashboardService
from elastic_board.services.task_sync import TaskSync, synchronize
from elastic_board.storage.sqlite_store import EventStore


def test_http_sync_coalesces_requests_and_retains_last_success(tmp_path):
    store = EventStore(tmp_path / "jobs.db")
    entered, release = threading.Event(), threading.Event()
    calls = []
    clock = [1000]

    def sync(store, scope, previous, now):
        calls.append((scope, previous, now))
        entered.set()
        assert release.wait(3)
        if len(calls) == 2:
            raise StoreUnavailable("offline")

    with ElasticAPI(("127.0.0.1", 0), DashboardService(store)) as server:
        server.task_sync.close()
        server.task_sync = TaskSync(store, sync, lambda: clock[0])
        threading.Thread(target=server.serve_forever, daemon=True).start()
        endpoint = f"http://127.0.0.1:{server.server_port}/api/v1/elastic/task-sync"

        def post(force=False):
            body = json.dumps(dict(cluster="c", force=force)).encode()
            with urlopen(Request(endpoint, data=body), timeout=2) as response:
                return json.load(response)

        def finish():
            for _ in range(100):
                with urlopen(endpoint + "?cluster=c", timeout=2) as response:
                    data = json.load(response)
                if data["state"] != "running":
                    return data
                time.sleep(0.01)
            pytest.fail("sync did not finish")

        try:
            assert post()["state"] == "running"
            assert entered.wait(1)
            assert post(force=True)["state"] == "running"
            release.set()
            assert finish() == dict(state="done", last_success_at=1000)
            clock[0] += 10
            assert post()["cached"]
            assert len(calls) == 1
            post(force=True)
            assert finish() == dict(state="failed", last_success_at=1000)
            post()
            assert finish()["last_success_at"] == 1010
            clock[0] += 300
            post()
            assert finish()["last_success_at"] == 1310
            assert len(calls) == 4
        finally:
            release.set()
            server.shutdown()


def test_scoped_sync_historical_window_and_kubernetes_failures(tmp_path, monkeypatch):
    store = EventStore(tmp_path / "jobs.db")
    for uid, pool in (("a", "A"), ("b", "B")):
        store.register(dict(job_uid=uid, namespace="train", cluster="c", job_type="ElasticJob",
                            resource_pool=pool, status="running", lifecycle_observed_at=2))
    windows = []
    def fetch(cluster, pool, start, end):
        windows.append((cluster, pool, start, end))
        return []
    monkeypatch.setattr("elastic_board.services.task_sync.finished_tasks", fetch)
    monkeypatch.setenv("DLROVER_CLUSTER", "c")
    response = {"items": [], "metadata": {"continue": "more"}}
    monkeypatch.setattr("elastic_board.services.task_sync.cluster_elasticjobs", lambda ns: response)
    with pytest.raises(StoreUnavailable):
        synchronize(store, ("c", "A", 1), 800000, 900000)
    assert windows == [("c", "A", 799700, 900000), ("c", "A", 86400, 172800)]
    assert [j["status"] for j in store.jobs()] == ["running", "running"]
    response["metadata"] = {}
    synchronize(store, ("c", "A", ""), None, 900000)
    assert windows[-1] == ("c", "A", 813600, 900000)
    assert [j["status"] for j in store.jobs()] == ["cancelled", "running"]


def test_unscoped_sync_uses_only_configured_clusters(monkeypatch, tmp_path):
    from unittest.mock import Mock

    from elastic_board.services import task_sync

    path = tmp_path / "filter-options.yaml"
    monkeypatch.setenv("DLROVER_FILTER_OPTIONS_FILE", str(path))
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "local")
    monkeypatch.delenv("DLROVER_CLUSTER", raising=False)
    assert task_sync.local_cluster_name() == ""
    store = Mock()
    store.jobs.return_value = []
    fetch = Mock(return_value=[])
    monkeypatch.setattr(task_sync, "finished_tasks", fetch)
    task_sync.synchronize(store, ("", "", ""), None, 900000)
    store.jobs.assert_not_called()
    fetch.assert_not_called()
    path.write_text("east: []\nwest: []\n")
    task_sync.synchronize(store, ("", "", ""), None, 900000)
    assert [call.args[0] for call in fetch.call_args_list] == ["east", "west"]


@pytest.mark.parametrize("platform_offline", [False, True])
def test_kubernetes_completion_independent_of_platform(tmp_path, monkeypatch, platform_offline):
    from elastic_board.services import task_sync

    store = EventStore(tmp_path / "jobs.db")
    for uid in ("u", "missing"):
        store.register(dict(job_uid=uid, namespace="train", cluster="c", job_type="ElasticJob",
                            status="running", lifecycle_observed_at=2))
    monkeypatch.setenv("DLROVER_CLUSTER", "c")

    def fetch(*args):
        if platform_offline:
            raise StoreUnavailable("offline")
        return [dict(platform_task_id=uid, schedule_type="弹性调度",
                     submitted_at=1, completed_at=100, queue_seconds=0, resource_pool="A")
                for uid in ("u", "missing")]

    item = dict(metadata=dict(uid="u", name="job", creationTimestamp="1970-01-01T00:00:02Z"),
                status=dict(phase="Succeeded", status=dict(conditions=[
                    dict(type="Succeeded", status="True", lastTransitionTime="1970-01-01T00:01:30Z")
                ])))
    monkeypatch.setattr(task_sync, "finished_tasks", fetch)
    monkeypatch.setattr(task_sync, "cluster_elasticjobs", lambda ns: {"items": [item]})
    if platform_offline:
        with pytest.raises(StoreUnavailable):
            synchronize(store, ("c", "", ""), None, 900000)
    else:
        synchronize(store, ("c", "", ""), None, 900000)
    jobs = {job["uid"]: job for job in store.jobs()}
    assert jobs["missing"]["status"] == "running"
    job = jobs["u"]
    assert job["status"] == "completed"
    assert job["completed_at"] == 90
    assert job["platform_completed_at"] == (None if platform_offline else 100)
