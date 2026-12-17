"""Exercise the Master and dashboard log boundary without a live cluster."""

import io
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from dlrover.dashboard.elastic.aggregate import DashboardService
from dlrover.dashboard.elastic.client import HTTPEventSink
from dlrover.dashboard.elastic.filter_options import filter_options
from dlrover.dashboard.elastic.server import ElasticAPI
from dlrover.dashboard.elastic.store import EventStore, StoreUnavailable
from dlrover.python.common.log import default_logger
from dlrover.python.master.monitor.job_lifecycle import MasterLifecycle


def test_identity_conflict_reports_both_sides_and_terminal_failure(tmp_path):
    store = EventStore(tmp_path / "jobs.db")
    store.register(dict(job_uid="uid1", cluster="labst-m1", namespace="train",
                        status="running", lifecycle_observed_at=1))
    args = SimpleNamespace(job_uuid="uid1", cluster="default", namespace="train",
                           job_name="job", raw_job={"metadata": {
                               "uid": "uid1", "creationTimestamp": "1970-01-01T00:00:10Z"}})
    with ElasticAPI(("127.0.0.1", 0), DashboardService(store)) as api:
        thread = threading.Thread(target=api.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{api.server_port}/api/v1/elastic/job-snapshots"
            reporter = MasterLifecycle(args, url)
            with TestCase().assertLogs(default_logger, level="WARNING") as logs:
                reporter._thread.start()
                reporter.finish("completed")
                assert not reporter._thread.is_alive()
        finally:
            api.shutdown()
            thread.join(2)
    text = "\n".join(logs.output)
    assert "db_cluster='labst-m1'" in text
    assert "incoming_cluster='default'" in text
    assert "reason=Job UID collision across cluster/namespace" in text
    assert "job_uid='uid1', state='completed', error=ValidationError" in text
    assert "status=completed, attempt=2/2, error=HTTPError, http_status=422, response_code=INVALID_RECORD." in text
    assert all(record.getMessage().endswith(".") for record in logs.records)
    assert "terminal delivery exhausted" in text
    assert store.jobs()[0]["status"] == "running"


@pytest.mark.parametrize("body", [
    b'{"code":"INVALID_RECORD","message":"SECRET","token":"SECRET"}',
    b'{"code":"SECRET"}', b'<html>SECRET</html>', b'SECRET' * 2000,
])
def test_event_rejection_never_logs_raw_response_or_headers(monkeypatch, body):
    error = HTTPError("http://api/?token=SECRET", 422, "SECRET",
                      {"Authorization": "Bearer SECRET"}, io.BytesIO(body))
    monkeypatch.setattr("dlrover.dashboard.elastic.client.urlopen", Mock(side_effect=error))
    sink = HTTPEventSink("http://api/api/v1/elastic/events")
    with TestCase().assertLogs(default_logger) as logs, pytest.raises(RuntimeError):
        sink({"payload": "SECRET"})
    text = "\n".join(logs.output)
    assert "http_status=422" in text
    assert "SECRET" not in text
    if b"INVALID_RECORD" in body:
        assert "response_code=INVALID_RECORD" in text


@pytest.mark.parametrize("code, message, reason", [
    (1054, "Unknown column 'platform_completed_at' in 'field list'", "Unknown column 'platform_completed_at'"),
    (1146, "Table 'dashboard.jobs' doesn't exist", "Table 'dashboard.jobs' doesn't exist"),
    (1045, "Access denied for user 'SECRET'@'localhost'", "Access denied"),
    (1062, "Duplicate entry 'SECRET' for key 'PRIMARY'", "Duplicate entry"),
    (1205, "Lock wait timeout exceeded; try restarting transaction", "Lock wait timeout exceeded"),
    (9999, "SECRET", "OperationalError"),
])
def test_mysql_failure_excludes_statement_and_parameters(code, message, reason):
    from pymysql.err import OperationalError as DriverError
    from sqlalchemy.exc import OperationalError

    from dlrover.dashboard.elastic.mysql_store import MySQLEventStore

    db = Mock()
    db.get_db_session.side_effect = OperationalError(
        "SELECT SECRET", {"password": "SECRET"}, DriverError(code, message)
    )
    with TestCase().assertLogs(default_logger) as logs, pytest.raises(StoreUnavailable):
        MySQLEventStore(db).jobs()
    text = "\n".join(logs.output)
    assert logs.records[0].getMessage() == f"MySQL failure, reason={reason}."
    assert "SECRET" not in text


def test_sqlite_failure_only_logs_reason(tmp_path):
    import sqlite3

    store = EventStore(tmp_path / "jobs.db")
    with TestCase().assertLogs(default_logger) as logs, pytest.raises(sqlite3.OperationalError):
        with store.connect() as db:
            db.execute("SELECT missing_column FROM jobs")
    assert logs.records[0].getMessage() == "SQLite failure, reason=no such column: missing_column."


def test_config_logging_tracks_effective_options(tmp_path, monkeypatch):
    path = tmp_path / "options.yaml"
    monkeypatch.setenv("DLROVER_FILTER_OPTIONS_FILE", str(path))
    with TestCase().assertLogs(default_logger) as logs:
        assert filter_options() == filter_options() == []
        path.write_text("{}")
        assert filter_options() == filter_options() == []
        path.write_text("east: [a, a]")
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda _: filter_options(), range(8)))
        path.write_text("east: [a]")
        filter_options()
        path.write_text("east: [b]")
        assert filter_options()[0]["resource_pools"] == ["b"]
    assert [record.levelname for record in logs.records] == ["WARNING", "INFO", "INFO", "INFO"]
    assert "file missing" in logs.output[0]
    assert "mapping is empty" in logs.output[1]
    assert all("loaded" in line for line in logs.output[2:])


def test_polling_and_snapshot_log_levels(tmp_path, monkeypatch):
    path = tmp_path / "options.yaml"
    monkeypatch.setenv("DLROVER_FILTER_OPTIONS_FILE", str(path))
    path.write_text("east: [a]")
    with ElasticAPI(("127.0.0.1", 0), DashboardService(EventStore(tmp_path / "jobs.db"))) as api:
        thread = threading.Thread(target=api.serve_forever, daemon=True)
        thread.start()

        def request(route, body=None):
            url = f"http://127.0.0.1:{api.server_port}/api/v1/elastic/{route}"
            data = json.dumps(body).encode() if body else None
            with urlopen(url, data=data, timeout=2) as response:
                return json.load(response)

        try:
            with TestCase().assertLogs(default_logger, level="DEBUG") as logs:
                request("filter-options")
                request("filter-options")
                request("task-sync?cluster=east")
                job = dict(job_uid="j", cluster="east", namespace="train")
                for observed, status in enumerate(["running", "running", "completed"], 1):
                    request("job-snapshots", dict(job, status=status, lifecycle_observed_at=observed))
                path.write_text("east: [")
                with pytest.raises(HTTPError) as error:
                    request("filter-options")
                assert error.value.code == 503
                path.write_text("east: [a]")
                request("filter-options")
        finally:
            api.shutdown()
            thread.join(2)

    info = [r.getMessage() for r in logs.records if r.levelname == "INFO"]
    assert len(info) == 3
    assert "filter-options loaded" in info[0] and "filter-options loaded" in info[2]
    assert "state='completed'" in info[1]
    debug = "\n".join(r.getMessage() for r in logs.records if r.levelname == "DEBUG")
    assert "filter-options items=" in debug
    assert "operation=filter-options, status=200" in debug
    assert "operation=task-sync-status, status=200" in debug
    assert "state='running'" in debug
    assert any(r.levelname == "WARNING" and "status=503" in r.getMessage() for r in logs.records)
