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

"""Set DLROVER_TEST_MYSQL=1 and DLROVER_MYSQL_* for real MySQL integration."""

import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError, TimeoutError

from elastic_board.common.errors import StoreUnavailable
from elastic_board.storage.db import Database
from elastic_board.storage.models import (
    ClusterBaseline,
    ElasticEvent,
    ElasticJob,
)
from elastic_board.storage.mysql_store import MySQLEventStore


def config(**changes):
    return dict(
        DLROVER_MYSQL_HOST="db",
        DLROVER_MYSQL_DATABASE="elastic_test",
        DLROVER_MYSQL_USER="test",
        DLROVER_MYSQL_PASSWORD="test-only",
        **changes,
    )


def test_mysql_configuration_requires_credentials_and_verifies_tls(
    monkeypatch,
):
    create = MagicMock()
    monkeypatch.setattr("elastic_board.storage.db.create_engine", create)
    secret = "test@:/?#only"
    env = config(DLROVER_MYSQL_SSL_CA="/ca.crt")
    env["DLROVER_MYSQL_PASSWORD"] = secret
    database = Database.from_env(env)
    url = create.call_args.args[0]
    options = create.call_args.kwargs
    assert url.password == secret
    assert secret not in str(url)
    assert options["pool_size"] == 20
    assert options["max_overflow"] == 10
    assert options["pool_timeout"] == 3
    assert options["pool_recycle"] == 200
    assert options["pool_pre_ping"] is True
    assert options["hide_parameters"] is True
    assert options["connect_args"]["ssl_verify_identity"] is True
    assert options["connect_args"]["ssl_verify_cert"] is True
    assert options["connect_args"]["connect_timeout"] == 3
    assert database.session_factory.kw["autoflush"] is False
    with pytest.raises(ValueError, match="PASSWORD"):
        Database.from_env(
            {"DLROVER_MYSQL_HOST": "db", "DLROVER_MYSQL_USER": "u"}
        )
    with pytest.raises(ValueError, match="port"):
        Database.from_env(config(DLROVER_MYSQL_PORT="99999"))


def test_mysql_engine_is_lazy_and_does_not_connect_at_startup(monkeypatch):
    import pymysql

    connect = MagicMock(side_effect=AssertionError("Unexpected startup I/O"))
    monkeypatch.setattr(pymysql, "connect", connect)
    store = MySQLEventStore.from_env(config())
    try:
        assert store.database.engine.pool.checkedout() == 0
        connect.assert_not_called()
    finally:
        store.close()


@pytest.mark.parametrize(
    "failure",
    [
        OperationalError("private SQL", {}, Exception("private connection")),
        TimeoutError("pool exhausted"),
    ],
)
def test_mysql_unavailable_is_sanitized(monkeypatch, failure):
    database = Database.from_env(config())
    store = MySQLEventStore(database)
    monkeypatch.setattr(
        database.engine, "connect", MagicMock(side_effect=failure)
    )
    with pytest.raises(StoreUnavailable) as error:
        store.health()
    assert str(error.value) == "MySQL is unavailable"
    assert error.value.__suppress_context__
    store.close()


def test_transactions_rollback_and_return_connections_to_pool(store):
    database = store.database
    database.engine.dispose()
    opened = []
    event.listen(database.engine, "connect", lambda *args: opened.append(1))
    with store.connect() as session:
        session.execute(
            text("CREATE TABLE records (uid INTEGER PRIMARY KEY)")
        )
    with store.connect() as session:
        session.execute(text("INSERT INTO records VALUES (1)"))
    with pytest.raises(ValueError):
        with store.connect() as session:
            session.execute(text("INSERT INTO records VALUES (2)"))
            raise ValueError("Conflicting event_id")
    with store.connect() as session:
        assert session.execute(
            text("SELECT uid FROM records")
        ).scalars().all() == [1]
    assert len(opened) == 1
    assert database.engine.pool.checkedout() == 0


def test_rejects_non_mysql_connections():
    with pytest.raises(ValueError, match="requires MySQL"):
        Database("postgresql://localhost/test")


@pytest.fixture
def mysql_job():
    return dict(job_uid="test-" + uuid.uuid4().hex, job_name="中文训练", cluster="test", namespace="test")


def record(job, event_id):
    return dict(
        schema_version=1,
        event_id=event_id,
        occurred_at=100,
        event_type="phase_changed",
        plan_id="plan",
        job=job,
    )


def test_real_mysql_two_replicas_deduplicate_concurrently(store, second_store, mysql_job):
    value = record(mysql_job, "event-" + uuid.uuid4().hex)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(
            pool.map(
                lambda index: (store if index % 2 else second_store).append(value),
                range(16),
            )
        )
    assert sum(results) == 1
    assert second_store.read(mysql_job["job_uid"])[1] == [value]
    with pytest.raises(ValueError, match="Conflicting"):
        second_store.append({**value, "occurred_at": 101})


def test_real_mysql_lifecycle_is_monotonic_under_concurrency(store, mysql_job):
    def update(index):
        return store.register(
            dict(
                mysql_job,
                status="completed" if index == 15 else "running",
                submitted_at=100,
                completed_at=200 if index == 15 else None,
                lifecycle_observed_at=200 + index,
            )
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(update, range(16)))
    stored, _ = store.read(mysql_job["job_uid"])
    assert stored["status"] == "completed"
    assert stored["lifecycle_observed_at"] == 215


def test_real_mysql_duplicate_id_does_not_create_orphan_job(store, mysql_job):
    value = record(mysql_job, "event-" + uuid.uuid4().hex)
    store.append(value)
    other = dict(mysql_job, job_uid="uncommitted-" + uuid.uuid4().hex)
    with pytest.raises(ValueError, match="Conflicting"):
        store.append({**value, "job": other})
    with pytest.raises(KeyError):
        store.read(other["job_uid"])


def test_real_mysql_case_sensitive_ids_and_ordering(store, mysql_job):
    event_id = uuid.uuid4().hex
    store.append(record(mysql_job, event_id + "A"))
    store.append({**record(mysql_job, event_id + "a"), "occurred_at": 90})
    records = store.read(mysql_job["job_uid"])[1]
    assert [r["occurred_at"] for r in records] == [90, 100]
    with pytest.raises(ValueError, match="collision"):
        store.append(
            {**record(dict(mysql_job, namespace="other"), uuid.uuid4().hex)}
        )


def test_orm_models_compile_to_existing_mysql_schema():
    from sqlalchemy.dialects import mysql
    from sqlalchemy.schema import CreateTable

    dialect = mysql.dialect()
    job_ddl = str(CreateTable(ElasticJob.__table__).compile(dialect=dialect))
    event_ddl = str(
        CreateTable(ElasticEvent.__table__).compile(dialect=dialect)
    )
    baseline = ClusterBaseline.__table__
    baseline_ddl = str(CreateTable(baseline).compile(dialect=dialect))
    for name in ("submitted_at", "completed_at", "platform_submitted_at", "platform_completed_at",
                 "lifecycle_observed_at", "queue_seconds"):
        assert f"{name} BIGINT" in job_ddl
    assert "occurred_at BIGINT NOT NULL" in event_ddl
    for name in ("period_start", "period_end", "created_at"):
        assert f"{name} BIGINT" in baseline_ddl
    assert "payload LONGTEXT NOT NULL" in baseline_ddl
    assert "utf8mb4_bin" in baseline_ddl
    assert list(baseline.primary_key.columns.keys()) == ["id"]
    assert any(index.name == "ix_cluster_baselines_cluster" for index in baseline.indexes)
    assert "DEFAULT 'unknown'" in job_ddl
    assert "utf8mb4_bin" in job_ddl
    assert "BIGINT UNSIGNED NOT NULL AUTO_INCREMENT" in event_ddl
    assert "LONGTEXT NOT NULL" in event_ddl
    assert "uq_elastic_event_id" in event_ddl
    assert "fk_elastic_event_job" in event_ddl

    session = MagicMock()
    session.scalars.return_value.one.return_value = ElasticJob(
        uid="job",
        name="job",
        cluster="c",
        namespace="n",
    )
    MySQLEventStore._job(
        session, dict(job_uid="job", cluster="c", namespace="n")
    )
    upsert = str(session.execute.call_args.args[0].compile(dialect=dialect))
    query = str(session.scalars.call_args.args[0].compile(dialect=dialect))
    assert "ON DUPLICATE KEY UPDATE uid = jobs.uid" in upsert
    assert "FOR UPDATE" in query


def test_orm_round_trip_updates_ordering_and_rollback(store):
    store.health()
    job = dict(
        job_uid="job", job_name="中文训练", cluster="c", namespace="n"
    )
    first = record(job, "first")
    second = dict(record(job, "second"), occurred_at=90)
    assert store.append(first)
    assert store.append(second)
    assert store.read("job")[1] == [second, first]
    snapshot = dict(
        job,
        status="completed",
        submitted_at=10,
        completed_at=120,
        lifecycle_observed_at=121,
    )
    assert store.register(snapshot)
    assert not store.register(snapshot)
    assert not store.register(
        dict(
            snapshot,
            status="running",
            completed_at=None,
            lifecycle_observed_at=119,
        )
    )
    with pytest.raises(ValueError, match="Conflicting lifecycle"):
        store.register(
            dict(snapshot, job_name="should roll back", completed_at=119)
        )
    stored = store.jobs()[0]
    assert stored["name"] == "中文训练"
    assert stored["completed_at"] == 120
    with pytest.raises(ValueError, match="collision"):
        store.append(record(dict(job, namespace="other"), "rejected"))
    assert len(store.read("job")[1]) == 2
    with store.connect() as session:
        assert session.get(ElasticJob, "job").status == "completed"
    with pytest.raises(ValueError, match="Prometheus"):
        store.append(dict(record(job, "gpu"), event_type="gpu_sample"))
    assert len(store.read("job")[1]) == 2
    assert store.database.engine.pool.checkedout() == 0


def test_mysql_baseline_snapshot_round_trip(store):
    snapshot_id = uuid.uuid4().hex
    cluster = "test-" + snapshot_id
    snapshot = dict(id=snapshot_id, cluster=cluster, resource_pool="共享资源池",
                    kind="disabled", name="中文对比基线", metrics={"gpu_series": [50.5] * 14000})
    assert store.save_baseline(snapshot) == snapshot
    assert store.save_baseline(snapshot) == snapshot
    assert store.baselines(cluster, "disabled", "共享资源池") == [snapshot]
    assert store.baselines(cluster.upper(), "disabled", "共享资源池") == []
    assert store.baselines(cluster, "enabled", "共享资源池") == []
