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

import copy
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from dlrover.dashboard.elastic.__main__ import parse_args
from dlrover.dashboard.elastic.aggregate import DashboardService
from dlrover.dashboard.elastic.client import HTTPEventSink
from dlrover.dashboard.elastic.prometheus import PREFIX, PrometheusBenefits
from dlrover.dashboard.elastic.server import ElasticAPI
from dlrover.dashboard.elastic.store import EventStore, StoreUnavailable
from dlrover.python.master.monitor.vertical_events import VerticalElasticEvents

JOB = dict(job_uid="uid-1", job_name="train-001", cluster="c", namespace="ns")


def event(key, at, kind="phase_changed", **fields):
    return dict(
        schema_version=1,
        event_id=key,
        occurred_at=at,
        event_type=kind,
        job=JOB,
        plan_id="p1",
        request_id="r1",
        action="add_gpus",
        **fields,
    )


def benefit():
    return dict(
        mode="enforce",
        objective="time",
        evaluation_status="negative",
        decision="allow",
        min_gain_ratio=0.05,
        max_age_seconds=60,
        evidence={
            "training": {
                "unit": "steps",
                "data_source": "http",
                "end": {"observed_at": 100},
            }
        },
        estimates=dict(
            current_throughput=2,
            candidate_throughput=3,
            time_gain_seconds=-120,
            gpu_hours_saved=-0.5,
            gain_ratio=-0.1,
        ),
    )


@pytest.fixture
def store(tmp_path):
    return EventStore(tmp_path / "events.sqlite3")


def test_replay_conflict_restart_and_job_identity(store):
    value = event("e1", 100, phase="preparing")
    assert store.append(value)
    assert not store.append(copy.deepcopy(value))
    restored = EventStore(store.path)
    assert restored.read("uid-1")[1] == [value]
    with pytest.raises(ValueError, match="Conflicting"):
        store.append({**value, "occurred_at": 101})
    with pytest.raises(ValueError, match="collision"):
        store.append(
            {**value, "event_id": "e2", "job": {**JOB, "namespace": "other"}}
        )


def test_concurrent_identical_ingestion_is_idempotent(store):
    value = event("same", 100)
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(store.append, [value] * 8)) == 1
    assert len(store.read("uid-1")[1]) == 1


def test_out_of_order_negative_gain_and_actual_not_target(store):
    store.append(
        event(
            "finish",
            150,
            "finished",
            execution_status="failed",
            recovery_status="unknown",
            resources={
                "before": {"total_gpus": 2},
                "target": {"total_gpus": 4},
                "final": None,
            },
        )
    )
    store.append(event("eval", 110, "evaluated", benefit=benefit()))
    store.append(event("start", 105, phase="save_checkpoint"))
    body = DashboardService(store, clock=lambda: 200).dashboard("uid-1")
    item = body["events"][0]
    assert item["occurred_at"] == 105
    assert item["actual_gpus"] is None
    assert item["target_gpus"] == 4
    assert item["interruption_seconds"] is None
    assert item["evaluation"]["valid"]
    assert item["evaluation"]["gpu_seconds_saved"] == -1800
    assert body["summary"] == dict(
        attempted=1, succeeded=0, failed=1, complete=False
    )
    assert body["job"]["status"] == "unknown"
    assert body["jct"]["baseline_seconds"] is None
    assert body["series"]["points"] == []


def test_request_is_attached_once_and_rejection_is_not_execution(store):
    request = event("request", 100, "requested", request_result="accepted")
    request["plan_id"] = None
    store.append(request)
    rejected = benefit()
    rejected["decision"] = "reject"
    store.append(event("eval", 101, "evaluated", benefit=rejected))
    store.append(event("end", 102, "finished", execution_status="skipped"))
    body = DashboardService(store).dashboard("uid-1")
    assert len(body["events"]) == 1
    assert body["events"][0]["conclusion"] == "rejected"
    assert body["summary"]["attempted"] == 0


def test_unrelated_requests_remain_separate(store):
    for i in range(2):
        value = event(str(i), 100 + i, "requested", request_result="rejected")
        value.update(plan_id=None, request_id="r" + str(i))
        store.append(value)
    assert len(DashboardService(store).dashboard("uid-1")["events"]) == 2


def test_latest_invalid_result_replaces_valid_and_off_not_evaluated(store):
    store.append(event("eval", 100, "evaluated", benefit=benefit()))
    store.append(
        event(
            "trial",
            200,
            "exploration_decided",
            benefit=benefit(),
            exploration=dict(
                status="INCONCLUSIVE",
                estimates=None,
                windows=1,
                observed_at=None,
            ),
        )
    )
    body = DashboardService(store).dashboard("uid-1")
    assert not body["latest_evaluation"]["valid"]
    assert body["latest_evaluation"]["time_gain_seconds"] is None
    disabled = benefit()
    disabled["mode"] = "off"
    store.append(event("off", 300, "evaluated", benefit=disabled))
    assert (
        DashboardService(store).dashboard("uid-1")["latest_evaluation"][
            "gain_ratio"
        ]
        is None
    )


def test_exploration_ack_does_not_duplicate_adjustment(store):
    store.append(event("eval", 100, "evaluated", benefit=benefit()))
    store.append(
        event(
            "execute", 110, "control_completed", execution_status="completed"
        )
    )
    trial = dict(
        status="RETAINED",
        observed_at=180,
        windows=2,
        reported=False,
        estimates=dict(
            baseline_throughput=2,
            candidate_throughput=1,
            gain_ratio=-0.5,
            time_gain_seconds=-200,
            gpu_seconds_saved=-400,
            unit="steps",
            data_source="http",
        ),
    )
    store.append(
        event(
            "trial",
            200,
            "exploration_decided",
            exploration=trial,
            execution_status="completed",
        )
    )
    store.append(
        event(
            "ack",
            210,
            "exploration_updated",
            exploration={**trial, "reported": True},
        )
    )
    result = DashboardService(store).dashboard("uid-1")
    assert result["summary"]["attempted"] == 1
    assert result["events"][0]["execution_status"] == "completed"
    assert result["events"][0]["conclusion"] == "retained"
    assert result["latest_evaluation"]["reported"] is True
    assert result["latest_evaluation"]["observed_at"] == 180
    assert result["latest_evaluation"]["valid"]


def test_old_plan_ack_does_not_replace_new_plan_evaluation(store):
    trial = dict(
        status="ACCEPTED",
        observed_at=100,
        windows=2,
        reported=False,
        estimates=dict(
            baseline_throughput=2,
            candidate_throughput=3,
            gain_ratio=0.1,
            time_gain_seconds=20,
            gpu_seconds_saved=40,
            unit="steps",
        ),
    )
    store.append(
        event("old-trial", 110, "exploration_decided", exploration=trial)
    )
    newer = event("new-eval", 200, "evaluated", benefit=benefit())
    newer.update(plan_id="new-plan", request_id="new-request")
    store.append(newer)
    store.append(
        event(
            "late-ack",
            300,
            "exploration_updated",
            exploration={**trial, "reported": True},
        )
    )
    body = DashboardService(store).dashboard("uid-1")
    assert body["latest_evaluation"]["stage"] == "prediction"
    assert body["latest_evaluation"]["time_gain_seconds"] == -120


def test_lifecycle_only_from_platform_and_rejects_stale_updates(store):
    lifecycle = dict(
        JOB,
        status="completed",
        submitted_at=100,
        completed_at=200,
        lifecycle_observed_at=210,
    )
    assert store.register(lifecycle)
    assert not store.register(
        {
            **lifecycle,
            "lifecycle_observed_at": 150,
            "status": "running",
            "completed_at": None,
        }
    )
    assert not store.register(lifecycle)
    body = DashboardService(store).dashboard("uid-1")
    assert body["job"]["status"] == "completed"
    assert body["jct"]["completed_at"] == 200
    assert body["summary"]["attempted"] is None
    with pytest.raises(ValueError):
        store.register({**lifecycle, "status": "running"})


def test_real_emitter_persists_checkpoint_and_evaluation(
    tmp_path, monkeypatch
):
    path = tmp_path / "real.sqlite3"
    monkeypatch.setenv("DLROVER_ELASTIC_EVENT_DB", str(path))
    emitter = VerticalElasticEvents(job=JOB, clock=lambda: 123)
    emitter.start("plan-real", "add_gpus")
    value = benefit()
    gate = SimpleNamespace(
        mode="enforce",
        objective="time",
        min_gain=0.05,
        max_age=60,
        last_result=SimpleNamespace(
            status="negative",
            reason="insufficient_gain",
            estimates=value["estimates"],
        ),
        last_snapshot=value["evidence"],
        last_request={},
    )
    emitter.evaluated(gate, True, False)
    emitter.checkpoint(10, "private/checkpoint", {1})
    emitter.control_finished("completed", "ready")
    body = DashboardService(EventStore(path)).dashboard(JOB["job_uid"])
    assert body["latest_evaluation"]["valid"]
    assert any(
        s["name"] == "checkpoint 完成" for s in body["events"][0]["stages"]
    )
    assert "private/checkpoint" not in json.dumps(body)


def test_persistence_failure_keeps_log_and_never_breaks_execution(
    tmp_path, monkeypatch
):
    blocker = tmp_path / "file"
    blocker.write_text("not a directory")
    monkeypatch.setenv("DLROVER_ELASTIC_EVENT_DB", str(blocker / "db"))
    emitter = VerticalElasticEvents(job=JOB)
    seen = []
    emitter._log = seen.append
    emitter.start("p", "add_gpus")
    assert seen[0]["plan_id"] == "p"
    assert emitter.context["plan_id"] == "p"


def test_server_arguments_only_configure_listening_address():
    args = parse_args([])
    assert (args.host, args.port) == ("0.0.0.0", 8080)
    args = parse_args(["--host", "127.0.0.1", "--port", "8081"])
    assert (args.host, args.port) == ("127.0.0.1", 8081)


@pytest.mark.parametrize(
    "args",
    [
        ["init-db"],
        ["serve"],
        ["import-events", "events.jsonl"],
        ["import-job", "job.json"],
        ["export-events", "events.jsonl"],
        ["--storage", "sqlite"],
        ["--db", "local.db"],
        ["--prometheus-url", "http://prometheus"],
        ["--port", "0"],
        ["--port", "65536"],
    ],
)
def test_removed_or_invalid_server_arguments_are_rejected(args):
    with pytest.raises(SystemExit) as error:
        parse_args(args)
    assert error.value.code == 2


def test_prometheus_mapping_rejects_cross_job_and_nonfinite():
    labels = dict(
        cluster="c",
        namespace="ns",
        job_uid="uid-1",
        stage="prediction",
        objective="cluster_jct",
        work_unit="steps",
        data_source="http",
    )
    values = dict(
        valid=1,
        gain_ratio=0.2,
        time_gain_seconds=-20,
        gpu_seconds_saved=-300,
        baseline_throughput=2,
        candidate_throughput=1,
        observed_timestamp_seconds=90,
    )
    samples = [
        {"metric": dict(labels, __name__=PREFIX + k), "value": [100, str(v)]}
        for k, v in values.items()
    ]
    samples.append(
        {
            "metric": dict(
                labels, job_uid="other", __name__=PREFIX + "gain_ratio"
            ),
            "value": [100, "10"],
        }
    )
    expected = {k: labels[k] for k in ("cluster", "namespace", "job_uid")}
    body = dict(
        status="success", data=dict(resultType="vector", result=samples)
    )
    result = PrometheusBenefits.parse(body, expected)
    assert result["gain_ratio"] == 0.2
    assert result["time_gain_seconds"] == -20
    assert result["max_age_seconds"] is None
    samples[1]["value"][1] = "NaN"
    assert not PrometheusBenefits.parse(body, expected)["valid"]
    samples.append(samples[0])
    with pytest.raises(ValueError, match="Ambiguous"):
        PrometheusBenefits.parse(body, expected)


def test_http_end_to_end_internal_ingestion(store, monkeypatch):
    monkeypatch.setattr("dlrover.dashboard.elastic.overview.finished_tasks", lambda *_: [])
    server = ElasticAPI(("0.0.0.0", 0), DashboardService(store))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = "http://127.0.0.1:%d" % server.server_port

    def call(path, data=None):
        headers = {"Content-Type": "application/json"}
        request = Request(
            base + path,
            data=json.dumps(data).encode() if data is not None else None,
            headers=headers,
        )
        with urlopen(request, timeout=3) as response:
            return json.load(response)

    try:
        assert call("/healthz")["status"] == "alive"
        assert call("/readyz")["status"] == "ready"
        original = store.health
        store.health = lambda: (_ for _ in ()).throw(
            StoreUnavailable("offline")
        )
        with pytest.raises(HTTPError) as unavailable:
            call("/readyz")
        assert unavailable.value.code == 503
        assert call("/healthz")["status"] == "alive"
        store.health = original
        assert call("/api/v1/elastic/jobs")["items"] == []
        assert call("/api/v1/elastic/events", event("http", 100))["inserted"]
        assert not call("/api/v1/elastic/events", event("http", 100))[
            "inserted"
        ]
        HTTPEventSink(base + "/api/v1/elastic/events")(event("http-sink", 101))
        assert len(store.read("uid-1")[1]) == 2
        assert call("/api/v1/elastic/jobs")["items"][0]["uid"] == "uid-1"
        assert (
            call("/api/v1/elastic/jobs/uid-1/dashboard")["job"]["status"]
            == "unknown"
        )
        with pytest.raises(HTTPError) as error:
            call("/api/v1/elastic/jobs/missing/dashboard")
        assert error.value.code == 404
        with pytest.raises(HTTPError) as error:
            call("/api/v1/elastic/events", {})
        assert error.value.code == 422
        assert call(
            "/api/v1/elastic/job-snapshots",
            {
                **JOB,
                "status": "completed",
                "submitted_at": 50,
                "completed_at": 200,
                "lifecycle_observed_at": 201,
            },
        )["inserted"]
        dashboard = call("/api/v1/elastic/jobs/uid-1/dashboard")
        assert dashboard["job"]["status"] == "completed"
        assert dashboard["jct"]["actual_seconds"] == 150
        monkeypatch.setenv("DLROVER_GPU_UTILIZATION_URL", base + "/api/v1/elastic/mock/gpu-utilization")
        overview = call("/api/v1/elastic/overview?cluster=c&start=50&end=201")
        assert overview["metrics"]["mean_seconds"] is None
        assert overview["metrics"]["gpu_source"] == "mock"
        monkeypatch.setenv("DLROVER_GPU_UTILIZATION_URL", base + "/missing-gpu-provider")
        with pytest.raises(HTTPError) as unavailable:
            call("/api/v1/elastic/overview?cluster=c&start=50&end=201")
        assert unavailable.value.code == 503
        assert overview["activity"]["uid-1"]["effective"] == 0
        assert call("/api/v1/elastic/mock/gpu-utilization?cluster=c&start=50&end=201")["gpu_series"] == overview["metrics"]["gpu_series"]
        assert (
            call("/api/v1/elastic/jct-statistics?cluster=c&namespace=ns")[
                "mean_seconds"
            ]
            == 150
        )
        assert (
            call("/api/v1/elastic/jct-statistics?namespace=missing")[
                "measured_jobs"
            ]
            == 0
        )
        with pytest.raises(HTTPError) as error:
            call("/api/v1/elastic/jct-statistics?namespace=")
        assert error.value.code == 422
        assert call("/api/v1/elastic/jct-statistics?submitted_from=50&submitted_to=100")["mean_seconds"] == 150
        assert call("/api/v1/elastic/jct-statistics?submitted_from=0&submitted_to=50")["measured_jobs"] == 0
        for query in ("submitted_from=50", "submitted_from=nan&submitted_to=100",
                      "submitted_from=100&submitted_to=50", "submitted_from=x&submitted_to=100"):
            with pytest.raises(HTTPError) as error:
                call("/api/v1/elastic/jct-statistics?" + query)
            assert error.value.code == 422
        gpu = dict(
            event("gpu", 100),
            event_type="gpu_sample",
            gpu_sample=dict(
                basis="running_worker_allocations",
                complete=True,
                workers=2,
                gpus=8,
            ),
        )
        with pytest.raises(HTTPError) as error:
            call("/api/v1/elastic/events", gpu)
        assert error.value.code == 422

    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_manual_mock_evaluation_and_recovery_timing(store, monkeypatch):
    from dlrover.dashboard.elastic.overview import period_metrics

    gate = benefit()
    gate.update(evaluation_status="positive")
    gate["evidence"]["training"].update(data_source="mock", start={"observed_at": 90})
    for record in [
        event("eval", 110, "evaluated", benefit=gate, trigger_source="rpc"),
        event("ckpt", 111, phase="save_checkpoint"),
        event("done", 215, "control_completed", recovery_status="pending",
              execution_status="completed", resource_observation={"matches_target": True}),
    ]:
        store.append({**record, "action": "manual"})
    service = DashboardService(store)
    data = service.dashboard("uid-1")
    item = data["events"][0]
    assert item["trigger"] == "manual"
    assert item["conclusion"] == "prediction_passed"
    monkeypatch.setattr("dlrover.dashboard.elastic.overview.finished_tasks", lambda *args: [])
    monkeypatch.delenv("DLROVER_GPU_UTILIZATION_URL", raising=False)
    assert period_metrics(service, "c", "", 100, 216, 216)["metrics"]["effective_events"] == 1
    assert item["recovery_status"] == "resources_restored"
    assert item["interruption_seconds"] == 104
    assert item["interruption_basis"] == "control_estimate"
    assert data["series"]["windows"] == [dict(
        start=90, end=100, throughput=2, evaluated_at=110, candidate=3, source="mock",
    )]
    store.append(event("launch", 220, "workers_restarted"))
    item = service.dashboard("uid-1")["events"][0]
    assert (item["recovery_status"], item["interruption_seconds"]) == ("workers_restarted", 109)
    store.append(event("progress", 227, "training_recovered"))
    item = service.dashboard("uid-1")["events"][0]
    assert (item["recovery_status"], item["interruption_seconds"]) == ("recovered", 116)

def test_legacy_checkpoint_reports_follow_causal_order():
    from dlrover.dashboard.elastic.aggregate import aggregate_plan

    records = [dict(event_type=kind, phase=phase, occurred_at=i, execution_status="completed")
               for i, (kind, phase) in enumerate([
                   ("phase_changed", "save_checkpoint"), ("phase_changed", "replacing_workers"),
                   ("phase_changed", "tune_param"), ("checkpoint_ready", None),
                   ("phase_changed", "rendezvous_ready"), ("checkpoint_ready", None),
                   ("control_completed", None), ("workers_restarted", None), ("finished", None),
               ])]
    plan, _, _ = aggregate_plan("test", records)
    assert [stage["name"] for stage in plan["stages"]] == [
        "开始保存 checkpoint", "checkpoint 完成", "开始替换 Worker", "开始调整训练参数",
        "等待训练进程就绪", "控制执行完成", "替换训练进程已启动", "完成"]
    assert plan["stages"][1]["reported_at"] == 3
    assert plan["ended_at"] == 8


def test_lifecycle_seconds_allow_completion_in_same_second(tmp_path):
    store = EventStore(tmp_path / "jobs.db")
    job = dict(job_uid="short", submitted_at=9, status="running", lifecycle_observed_at=10.1)
    assert store.register(job)
    assert store.register(dict(job, status="completed", completed_at=10.7, lifecycle_observed_at=10.9))
    assert not store.register(job)
    row = store.jobs()[0]
    assert row["completed_at"] == row["lifecycle_observed_at"] == 10


def test_integer_second_storage_and_legacy_upgrade(tmp_path):
    import sqlite3

    path = tmp_path / "seconds.db"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE jobs(uid TEXT PRIMARY KEY, name TEXT NOT NULL, cluster TEXT NOT NULL,
                namespace TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'unknown',
                submitted_at REAL, completed_at REAL, lifecycle_observed_at REAL);
            CREATE TABLE events(seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE,
                job_uid TEXT NOT NULL REFERENCES jobs(uid), occurred_at REAL NOT NULL, payload TEXT NOT NULL);
            CREATE TABLE cluster_baselines(id TEXT PRIMARY KEY, cluster TEXT NOT NULL,
                period_start REAL, period_end REAL, payload TEXT NOT NULL);
            INSERT INTO jobs VALUES('legacy','old','c','ns','completed',10.9,20.99,21.5);
            INSERT INTO events(event_id,job_uid,occurred_at,payload) VALUES('old','legacy',11.8,'{"occurred_at":11.8}');
            INSERT INTO cluster_baselines VALUES('old','c',10.9,20.8,'{}');
        """)
    store = EventStore(path)
    store.register(dict(JOB, submitted_at=10.99, completed_at=20.9, lifecycle_observed_at=21.8, status="completed"))
    store.update_platform_tasks([(5.99, 20.99, 3.9, "pool", JOB["job_uid"])])
    late, early = event("late", 19.99), event("early", 19.01)
    for record in (late, early):
        assert store.append(record)
        assert not store.append(record)
    assert store.read(JOB["job_uid"])[1] == [early, late]
    with EventStore(path).connect() as db:
        rows = db.execute("SELECT submitted_at,completed_at,lifecycle_observed_at FROM jobs").fetchall()
        assert [tuple(r) for r in rows] == [(10, 20, 21)] * 2
        assert all(type(v) is int for r in rows for v in r)
        row = db.execute("SELECT platform_submitted_at,platform_completed_at,queue_seconds FROM jobs WHERE uid=?",
                         (JOB["job_uid"],)).fetchone()
        assert tuple(row) == (5, 20, 3)
        assert [r[0] for r in db.execute("SELECT occurred_at FROM events ORDER BY seq")] == [11, 19, 19]
        assert tuple(db.execute("SELECT period_start,period_end FROM cluster_baselines").fetchone()) == (10, 20)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
