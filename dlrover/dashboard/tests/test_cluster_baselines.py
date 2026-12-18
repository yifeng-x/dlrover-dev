import json
import sqlite3

import pytest

from dlrover.dashboard.elastic.aggregate import DashboardService
from dlrover.dashboard.elastic.baselines import preview
from dlrover.dashboard.elastic.store import EventStore


@pytest.fixture
def platform(monkeypatch):
    def fetch(cluster, pool, start, end):
        rows = [dict(platform_task_id=uid, platform_type="low_code", resource_pool=p,
                     cluster="c", submitted_at=10, completed_at=60, queue_seconds=17,
                     name=uid, schedule_type="普通调度", status="completed")
                for uid, p in [("one", "A"), ("two", "B")]]
        return [t for t in rows if t["cluster"] == cluster and (not pool or pool == t["resource_pool"])
                and start <= t["completed_at"] < end]

    monkeypatch.setattr("dlrover.dashboard.elastic.overview.finished_tasks", fetch)


def test_manual_snapshot_pool_cutoff_and_persistence(tmp_path, platform):
    path = tmp_path / "test.db"
    store = EventStore(path)
    service = DashboardService(store, clock=lambda: 100)
    for uid, pool in (("one", "A"), ("two", "B")):
        store.register(dict(job_uid=uid, cluster="c", resource_pool=pool,
                            submitted_at=10, completed_at=60, status="completed",
                            lifecycle_observed_at=61))
    form = dict(cluster="c", resource_pool="A", start=5, end=65,
                kind="disabled", name="test", confirmed=True)
    snap = preview(service, form)
    assert snap["metrics"]["total_jobs"] == 1
    assert snap["metrics"]["mean_seconds"] == 50
    assert store.baselines("c") == []
    store.save_baseline(snap)
    store.save_baseline(snap)
    assert EventStore(path).baselines("c") == [snap]
    assert store.baselines("c", "disabled", "A") == [snap]
    assert store.baselines("c", "enabled", "A") == []
    assert store.baselines("c", "disabled", "") == [snap]
    with store.connect() as db:
        row = db.execute("SELECT * FROM cluster_baselines").fetchone()
        assert (row["baseline_name"], row["baseline_type"], row["period_start"], row["period_end"]) == ("test", "disabled", 5, 65)
        assert row["created_at"] > 0
        assert json.loads(row["metrics_snapshot"]) == snap["metrics"]
    for change in (dict(confirmed=False), dict(end=101), dict(resource_pool="C")):
        with pytest.raises(ValueError):
            preview(service, dict(form, **change))


def test_snapshot_counts_adjustments_once_and_keeps_queue_evidence(tmp_path, platform):
    store = EventStore(tmp_path / "events.db")
    job = dict(job_uid="training", cluster="c", namespace="ns", name="training")
    store.register(dict(**job, job_type="ElasticJob", elasticity_enabled=True, resource_pool="A", status="completed", submitted_at=10,
                        completed_at=70, lifecycle_observed_at=71))
    for at, kind in ((30, "evaluated"), (40, "control_completed"),
                     (50, "exploration_decided"), (55, "exploration_updated")):
        record = dict(schema_version=1, event_id=str(at), job=job, plan_id="one",
                      occurred_at=at, event_type=kind, action="add_gpus")
        if kind == "evaluated":
            record["benefit"] = {"evidence": {"workers_started_at": 20}}
        else:
            record["execution_status"] = "completed"
        if kind.startswith("exploration"):
            record["exploration"] = {"status": "ACCEPTED"}
        store.append(record)
    form = dict(cluster="c", resource_pool="A", start=5, end=75, kind="enabled",
                strategy="v1", name="snapshot", confirmed=True)
    snapshot = preview(DashboardService(store, clock=lambda: 80), form)
    assert snapshot["metrics"]["effective_events"] == 1
    marker, = snapshot["metrics"]["gpu_markers"]
    assert marker["job"] == "training" and marker["kind"] == "expand"
    assert 5 <= marker["at"] < 75
    assert snapshot["metrics"]["queue_p50_seconds"] == 17
    assert store.save_baseline(snapshot)["metrics"] == snapshot["metrics"]


def test_finished_task_contract_and_aggregation(tmp_path, monkeypatch):
    import io
    import json
    from urllib.parse import parse_qs, urlsplit

    from dlrover.dashboard.elastic.low_code import timestamp
    from dlrover.dashboard.elastic.overview import period_metrics
    from dlrover.dashboard.elastic.store import StoreUnavailable

    rows = [dict(taskId="task-1", taskName="test01", createdTime="2026-11-25 16:30:00",
                 lastQueueTime="2026-11-25 16:30:05", finishTime="2026-11-25 16:53:01",
                 totalQueueTime=51, clusterName="cluster01", scheduleType="普通调度",
                 taskSource="low_code", resourcePool="共享资源池"),
            dict(taskId="task-2", taskName="test02", createdTime="2026-11-25 16:40:00",
                 lastQueueTime="2026-11-25 16:40:05", finishTime="2026-11-25 17:53:01",
                 totalQueueTime=45, clusterName="cluster01", scheduleType="弹性调度",
                 taskSource="low_code", resourcePool="潮汐资源池")]
    response = dict(returnCode="SUC0000", errorMsg=None, body=rows + [rows[0]])
    def get(request, timeout):
        assert request.get_method() == "GET"
        parts = urlsplit(request.full_url)
        if parts.path == "/api/metrics-manage/v1/queue-info-metrics":
            assert parse_qs(parts.query) == dict(
                clusterName=["cluster01"], startDate=["2026-11-25"], endDate=["2026-11-25"])
            row = dict(clusterName="cluster01", queueTaskCount=23,
                       commonQueueTotalDuration=13.83, elasticQueueTotalDuration=11.98,
                       commonQueueGpuCount=13, elasticQueueGpuCount=18)
            data = dict(returnCode="SUC0000", body=[dict(row, clusterName="other"), row])
            return io.BytesIO(json.dumps(data).encode())
        assert parts.path == "/api/metrics-manage/v1/finished-task-list"
        assert parse_qs(parts.query, keep_blank_values=True) == dict(
            clusterName=["cluster01"], startDate=["2026-11-25"], endDate=["2026-11-25"])
        return io.BytesIO(json.dumps(response).encode())

    monkeypatch.setenv("DLROVER_LOW_CODE_BASE_URL", "http://platform/")
    monkeypatch.setattr("dlrover.dashboard.elastic.low_code.urlopen", get)
    store = EventStore(tmp_path / "tasks.db")
    store.register(dict(job_uid="dl-2", cluster="cluster01", platform_type="low_code",
                        platform_task_id="task-2", elasticity_enabled=True, submitted_at=timestamp(rows[1]["createdTime"]),
                        resource_pool="潮汐资源池", status="running", lifecycle_observed_at=timestamp(rows[1]["finishTime"])))
    start, end = map(timestamp, ("2026-11-25 16:45:00", "2026-11-25 18:00:00"))
    service = DashboardService(store, clock=lambda: end)
    period = period_metrics(service, "cluster01", "", start, end, end)
    metrics = period["metrics"]
    assert metrics["mean_seconds"] == 2881
    assert metrics["queue_p50_seconds"] == 48
    assert metrics["queue"] == dict(jobs=23, waitMinutes=25.81, gpus=31)
    assert metrics["gpu_source"] == "mock"
    assert [j["job_type"] for j in period["jobs"]] == ["Common", "ElasticJob"]
    assert [j["dlrover_uid"] for j in period["jobs"]] == [None, "dl-2"]
    persisted = DashboardService(EventStore(tmp_path / "tasks.db"), clock=lambda: end)
    detail = persisted.dashboard("dl-2")
    assert detail["job"]["timing_source"] == "platform"
    assert detail["job"]["queue_seconds"] == 45
    assert detail["jct"]["actual_seconds"] == 4381
    assert [j["uid"] for j in persisted.jobs(cluster="cluster01", resource_pool="潮汐资源池",
                                              job_type="ElasticJob")["items"]] == ["dl-2"]
    assert persisted.jobs(cluster="other", job_type="ElasticJob")["items"] == []
    snapshot = preview(service, dict(name="v1", kind="enabled", cluster="cluster01",
                       confirmed=True, strategy="v1", start=start, end=end))
    assert snapshot["metrics"] == dict(metrics, gpu_markers=[])
    unlinked = period_metrics(DashboardService(EventStore(tmp_path / "empty.db")),
                              "cluster01", "", start, end, end)
    assert [(j["job_type"], j["dlrover_uid"]) for j in unlinked["jobs"]] == [
        ("Common", None), ("ElasticJob", None)]
    response["returnCode"] = "FAILED"
    with pytest.raises(StoreUnavailable):
        period_metrics(service, "cluster01", "", start, end, end)


def test_baseline_http_preview_save_and_reload(tmp_path, platform):
    import json
    import threading
    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    from dlrover.dashboard.elastic.server import ElasticAPI

    store = EventStore(tmp_path / "baseline.db")
    service = DashboardService(store, clock=lambda: 100)
    with ElasticAPI(("127.0.0.1", 0), service) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        endpoint = f"http://127.0.0.1:{server.server_port}/api/v1/elastic/baselines"

        def call(suffix, body=None):
            request = Request(endpoint + suffix, headers={"Content-Type": "application/json"},
                              data=json.dumps(body).encode() if body is not None else None)
            with urlopen(request, timeout=3) as response:
                return json.load(response)

        try:
            form = dict(cluster="c", resource_pool="A", start=5, end=65, kind="disabled",
                        name="中文基线", confirmed=True)
            query = "?cluster=c&resource_pool=A&kind=disabled"
            snapshot = call("/preview", form)
            assert call(query)["items"] == []
            save = dict(form, preview_id=snapshot["id"], preview_cutoff=snapshot["cutoff"])
            with pytest.raises(HTTPError) as changed:
                call("", dict(save, name="changed"))
            assert changed.value.code == 409
            assert call("", save) == call("", save) == snapshot
            assert call(query)["items"] == [snapshot]
            assert call("?cluster=c&resource_pool=B&kind=disabled")["items"] == []
        finally:
            server.shutdown()
            thread.join()
    assert EventStore(tmp_path / "baseline.db").baselines("c", "disabled", "A") == [snapshot]


@pytest.mark.parametrize("mock_mode", [False, True])
def test_real_api_with_mock_platform_and_master_records(tmp_path, monkeypatch, mock_mode):
    import json
    import threading
    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    from dlrover.dashboard.elastic import mock_low_code
    from dlrover.dashboard.elastic.low_code import timestamp
    from dlrover.dashboard.elastic.server import ElasticAPI

    anchor = timestamp("2026-11-25 09:00:00")
    store = EventStore(tmp_path / "mock-platform.db")
    service = DashboardService(store, clock=lambda: anchor + 15000)
    monkeypatch.setenv("DLROVER_CLUSTER", "test")
    monkeypatch.setenv("DLROVER_LOW_CODE_MOCK_POOL", "A")
    monkeypatch.delenv("DLROVER_LOW_CODE_MOCK_BASELINE_START", raising=False)
    monkeypatch.delenv("DLROVER_GPU_UTILIZATION_URL", raising=False)
    with ElasticAPI(("127.0.0.1", 0), service) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        endpoint = base + mock_low_code.PATH
        monkeypatch.setenv("DLROVER_LOW_CODE_MOCK", str(mock_mode).lower())
        monkeypatch.setenv("DLROVER_LOW_CODE_BASE_URL", "http://unused.invalid" if mock_mode else base)
        monkeypatch.setenv("DLROVER_LOW_CODE_MOCK_URL", base if mock_mode else "")
        monkeypatch.setenv("DLROVER_LOW_CODE_QUEUE_INFO_URL", "http://unused.invalid")

        def api(path, body=None):
            req = Request(base + "/api/v1/elastic/" + path,
                          data=None if body is None else json.dumps(body).encode())
            with urlopen(req, timeout=4) as response:
                return json.load(response)

        try:
            with pytest.raises(HTTPError) as unavailable:
                urlopen(base + mock_low_code.PATH, timeout=4)
            assert unavailable.value.code == 404
            monkeypatch.setenv("DLROVER_LOW_CODE_MOCK_BASELINE_START", "2026-11-25 09:00:00")
            form = dict(cluster="test", resource_pool="A", start=anchor, end=anchor+7200,
                        name="historical", confirmed=True, kind="disabled")
            snapshot = api("baselines/preview", form)
            assert snapshot["metrics"]["mean_seconds"] == 4200
            assert snapshot["metrics"]["queue"] == dict(jobs=1, waitMinutes=5, gpus=None)
            assert api("baselines", dict(form, preview_id=snapshot["id"],
                                         preview_cutoff=snapshot["cutoff"])) == snapshot
            assert api("baselines?cluster=test&resource_pool=A")["items"] == [snapshot]

            job = dict(job_uid="master-uid", job_name="training", job_type="ElasticJob",
                       platform_task_id="platform-123", platform_type="low_code", namespace="ns",
                       cluster="test", submitted_at=anchor+8000)
            api("job-snapshots", dict(job, status="running", lifecycle_observed_at=anchor+8010))
            overview = f"overview?cluster=test&start={anchor+7200}&end={anchor+14500}"
            assert api(overview)["jobs"] == []
            for kind, offset in (("control_completed", 9000), ("exploration_decided", 9010)):
                api("events", dict(schema_version=1, event_id=kind, job=job, plan_id="plan",
                                   occurred_at=anchor+offset, event_type=kind, action="add_gpus",
                                   execution_status="completed", exploration={"status": "ACCEPTED"}))
            api("job-snapshots", dict(job, status="completed", completed_at=anchor+14000,
                                      lifecycle_observed_at=anchor+14001))
            assert api(overview + "&resource_pool=B")["jobs"] == []
            assert api(overview + "&resource_pool=default")["jobs"] == api(overview)["jobs"]
            assert api("jobs?resource_pool=default") == api("jobs")
            result = api(overview + "&resource_pool=A")
            task, = result["jobs"]
            assert (task["platform_task_id"], task["dlrover_uid"]) == ("platform-123", "master-uid")
            record, = result["activity"]["master-uid"]["effective_records"]
            assert record["type"] == "expand"
            assert record["occurred_at"] == anchor + 9000
            assert result["metrics"]["effective_events"] == 1
            assert result["metrics"]["gpu_source"] == "mock"
            assert api("jobs/master-uid/dashboard")["jct"]["actual_seconds"] == 6000
        finally:
            server.shutdown()
            thread.join()


def test_preview_identifies_unavailable_dependency(tmp_path, monkeypatch):
    import json
    import threading
    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    from dlrover.dashboard.elastic.server import ElasticAPI
    from dlrover.dashboard.elastic.store import StoreUnavailable

    service = DashboardService(EventStore(tmp_path / "test.db"), clock=lambda: 100)
    form = dict(cluster="c", start=5, end=65, kind="disabled", name="test", confirmed=True)
    with ElasticAPI(("127.0.0.1", 0), service) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        endpoint = f"http://127.0.0.1:{server.server_port}"

        def check(code):
            with pytest.raises(HTTPError) as failed:
                urlopen(Request(endpoint + "/api/v1/elastic/baselines/preview",
                                data=json.dumps(form).encode()), timeout=3)
            assert failed.value.code == 503
            assert json.load(failed.value)["code"] == code

        try:
            monkeypatch.delenv("DLROVER_LOW_CODE_FINISHED_TASK_URL", raising=False)
            check("LOW_CODE_TASKS_UNAVAILABLE")
            monkeypatch.setattr("dlrover.dashboard.elastic.overview.finished_tasks", lambda *args: [])
            monkeypatch.setenv("DLROVER_GPU_UTILIZATION_URL", endpoint + "/unconfigured")
            check("GPU_UTILIZATION_UNAVAILABLE")

            def unavailable(**filters):
                raise StoreUnavailable("MySQL is unavailable")

            monkeypatch.setattr(service.store, "jobs", unavailable)
            check("BASELINE_STORAGE_UNAVAILABLE")
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("switch", [True, False, None])
def test_baseline_uses_switch_for_elastic_job_without_adjustment(tmp_path, monkeypatch, switch):
    row = dict(platform_task_id="p", name="training", cluster="c", resource_pool="A",
               schedule_type="弹性调度", submitted_at=10, completed_at=60, queue_seconds=0,
               status="completed")
    monkeypatch.setattr("dlrover.dashboard.elastic.overview.finished_tasks", lambda *args: [row.copy()])
    store = EventStore(tmp_path / "switch.db")
    job = dict(job_uid="job", job_name="training", cluster="c", namespace="ns")
    store.register(dict(**job, job_type="ElasticJob", platform_task_id="p",
                        elasticity_enabled=switch, status="completed", submitted_at=10,
                        completed_at=60, lifecycle_observed_at=61))
    service = DashboardService(store, clock=lambda: 100)
    form = dict(cluster="c", start=5, end=65, name="baseline", confirmed=True, strategy="v1")
    for kind in ("enabled", "disabled"):
        if switch is not None and (kind == "enabled") == switch:
            assert preview(service, dict(form, kind=kind))["metrics"]["effective_events"] == 0
        else:
            with pytest.raises(ValueError, match="开关待确认|开启弹性"):
                preview(service, dict(form, kind=kind))
    if switch is False:
        for at, fields in [(30, dict(event_type="phase_changed", phase="replacing_workers")),
                           (40, dict(event_type="finished", execution_status="failed"))]:
            store.append(dict(schema_version=1, event_id=str(at), plan_id="one", job=job,
                              occurred_at=at, **fields))
        with pytest.raises(ValueError, match="training.*调整执行记录"):
            preview(service, dict(form, kind="disabled"))

def test_upgrade_existing_baseline_columns(tmp_path):
    path = tmp_path / "legacy.db"
    snapshot = dict(id="legacy", cluster="c", kind="disabled", name="saved", start=10,
                    end=20, resource_pool="A", metrics={"measured_jobs": 1}, cutoff=30)
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE cluster_baselines(id TEXT PRIMARY KEY,cluster TEXT,payload TEXT)")
        db.execute("INSERT INTO cluster_baselines VALUES(?,?,?)", ("legacy", "c", json.dumps(snapshot)))
    store = EventStore(path)
    assert store.baselines("c", "disabled", "") == [snapshot]
    with store.connect() as db:
        row = db.execute("SELECT * FROM cluster_baselines").fetchone()
        assert row["period_start"] == 10 and row["period_end"] == 20
        assert row["baseline_type"] == "disabled" and row["baseline_name"] == "saved"
        assert json.loads(row["metrics_snapshot"]) == snapshot["metrics"]
        assert row["created_at"] is None


def test_overview_prometheus_utilization_window(tmp_path, monkeypatch, platform):
    from io import BytesIO
    from urllib.parse import parse_qs, urlsplit

    from dlrover.dashboard.elastic.overview import period_metrics
    from dlrover.dashboard.elastic.prometheus import PrometheusBenefits

    def query_range(request, timeout):
        url = urlsplit(request.full_url)
        assert url.path == "/api/v1/query_range"
        params = parse_qs(url.query)
        query, = params.pop("query")
        assert params == {
            "start": ["100"], "end": ["104"], "step": ["1.0"],
        }
        if query.startswith("label_replace"):
            for selector in ('{job="npu-exporter"}', '{job="npu-exporter",pod_name!=""}'):
                assert f"count(count by (instance, id) (npu_chip_info_hbm_utilization{selector}))" in query
            result = [
                dict(metric={"resource_stat": "total_gpus"}, values=[[100, "8"], [102, "8"]]),
                dict(metric={"resource_stat": "allocated_gpus"}, values=[[100, "3"]]),
            ]
        elif query == "job_counts":
            result = [
                dict(metric={"resource_stat": "running_jobs"}, values=[[100, "2"]]),
                dict(metric={"resource_stat": "total_gpus"}, values=[[100, "99"]]),
            ]
        else:
            assert query == "avg( avg by (instance, id) (npu_chip_info_hbm_utilization) )"
            samples = [[100, "55"], [102, "0"], [103, "NaN"], [104, "100"]]
            result = [dict(metric={}, values=samples)]
        body = dict(status="success", data=dict(resultType="matrix", result=result))
        return BytesIO(json.dumps(body).encode())

    monkeypatch.setenv("DLROVER_GPU_RESOURCE_QUERY", "job_counts")
    monkeypatch.setattr("dlrover.dashboard.elastic.prometheus.urlopen", query_range)
    service = DashboardService(EventStore(tmp_path / "events.db"),
                               PrometheusBenefits("http://prometheus"))
    metrics = period_metrics(service, "c", "", 100, 104, 104)["metrics"]
    assert metrics["gpu_source"] == "prometheus"
    assert metrics["resource_series"] == [
        {"total_gpus": 8, "allocated_gpus": 3, "running_jobs": 2}, {},
        {"total_gpus": 8, "allocated_gpus": 0}, {},
    ]
    assert metrics["gpu_series"] == [55, None, 0, None]
    assert metrics["gpu_utilization"] == 27.5
    assert metrics["gpu_coverage"] == 50


def test_gpu_resource_history_aligns_counts_and_preserves_missing():
    from dlrover.dashboard.elastic.prometheus import PrometheusBenefits

    series = [
        dict(metric={"resource_stat": "allocated_gpus"},
             values=[[100, "4"], [101, "0"], [102, "NaN"], [103, "9"]]),
        dict(metric={"resource_stat": "queued_jobs"},
             values=[[100.5, "2"], [101, "-1"], [102, "3"]]),
    ]
    body = dict(status="success", data=dict(resultType="matrix", result=series))
    assert PrometheusBenefits._resource_samples(body, 100000, 1000, 3, {"allocated_gpus", "queued_jobs"}) == [
        {"allocated_gpus": 4}, {"allocated_gpus": 0}, {"queued_jobs": 3},
    ]


def test_queue_calendar_dates_and_missing_data(monkeypatch):
    from dlrover.dashboard.elastic.low_code import queue_metrics, timestamp

    def fetch(url, params):
        assert url == "https://platform/queue-info-metrics"
        assert params == dict(startDate="2026-11-01", endDate="2026-11-30", clusterName="c")
        return [dict(clusterName="c", queueTaskCount=0, commonQueueGpuCount=0,
                     elasticQueueGpuCount=0, commonQueueTotalDuration=0)]

    monkeypatch.setenv("DLROVER_LOW_CODE_QUEUE_INFO_URL", "https://platform/queue-info-metrics")
    monkeypatch.setattr("dlrover.dashboard.elastic.low_code._platform_rows", fetch)
    start = timestamp("2026-11-01 00:00:00")
    end = timestamp("2026-12-01 00:00:00")
    assert queue_metrics("c", start, end) == dict(jobs=0, waitMinutes=None, gpus=0)


def test_finished_tasks_optional_cluster_and_local_filters(monkeypatch):
    from io import BytesIO
    from urllib.parse import parse_qs, urlsplit

    from dlrover.dashboard.elastic.low_code import finished_tasks, timestamp

    def fetch(request, timeout):
        assert request.get_method() == "GET"
        assert parse_qs(urlsplit(request.full_url).query, keep_blank_values=True) == {
            "tenant": ["test"], "startDate": ["2026-11-01"], "endDate": ["2026-11-30"],
        }
        row = dict(taskId="1", taskSource="low_code", resourcePool="A",
                   clusterName="c1", finishTime="2026-11-01 12:00:00")
        rows = [row, dict(row, clusterName="c2"), dict(row, taskId="2", resourcePool="B"),
                dict(row, taskId="3", finishTime="2026-11-01 11:59:59")]
        return BytesIO(json.dumps(dict(returnCode="SUC0000", body=rows)).encode())

    monkeypatch.setenv("DLROVER_LOW_CODE_MOCK", "false")
    monkeypatch.setenv("DLROVER_LOW_CODE_FINISHED_TASK_URL", "http://platform/finished-task-list?tenant=test")
    monkeypatch.setattr("dlrover.dashboard.elastic.low_code.urlopen", fetch)
    tasks = finished_tasks("", "A", timestamp("2026-11-01 12:00:00"), timestamp("2026-12-01 00:00:00"))
    assert [task["cluster"] for task in tasks] == ["c1", "c2"]
