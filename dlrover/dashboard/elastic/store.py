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

"""Local SQLite event ledger. Never share this database over NFS."""

import json
import math
import re
import time
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from dlrover.python.common.elastic_logging import ValidationError, database_reason
from dlrover.python.common.log import default_logger as logger


def finite(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def seconds(value):
    return None if value is None else math.floor(value)


def platform_times(submitted, completed, queued, pool, uid):
    return seconds(submitted), seconds(completed), seconds(queued), pool, uid


def text(value, name):
    if not isinstance(value, str) or not value.strip() or len(value) > 512:
        raise ValidationError("Invalid " + name)
    return value


class StoreUnavailable(RuntimeError):
    """Transient storage failure, safe to translate to an HTTP 503."""


def event_values(event):
    if not isinstance(event, dict) or event.get("schema_version") != 1:
        raise ValidationError("Invalid event schema")
    event_id = text(event.get("event_id"), "event_id")
    text(event.get("event_type"), "event_type")
    at = event.get("occurred_at")
    if not finite(at) or at < 0 or not isinstance(event.get("job"), dict):
        raise ValidationError("Invalid event timestamp/job")
    for key in (
        "plan_id",
        "request_id",
        "phase",
        "action",
        "trigger_source",
        "execution_status",
        "recovery_status",
        "reason_code",
    ):
        if event.get(key) is not None:
            text(event[key], key)
    if event["event_type"] == "gpu_sample":
        raise ValidationError("GPU samples are collected by Prometheus")
    payload = json.dumps(
        event, sort_keys=True, ensure_ascii=False, allow_nan=False
    )
    if len(payload.encode("utf-8")) > 1024 * 1024:
        raise ValidationError("Event exceeds 1 MiB")
    return event_id, seconds(at), payload


def ordered_events(payloads):
    # Retain source order within each stored second, even after delayed delivery.
    return sorted(
        (json.loads(payload) for payload in payloads),
        key=lambda event: event["occurred_at"],
    )


def lifecycle_values(job):
    if not isinstance(job, dict):
        raise ValidationError("Invalid job")
    status = job.get("status", "unknown")
    if status not in ("running", "completed", "failed", "cancelled", "unknown"):
        raise ValidationError("Invalid lifecycle status")
    submitted, completed, observed = (
        job.get(k)
        for k in ("submitted_at", "completed_at", "lifecycle_observed_at")
    )
    for field in ("submitted_at", "completed_at", "lifecycle_observed_at"):
        value = job.get(field)
        if value is not None and (not finite(value) or value < 0):
            raise ValidationError("Invalid lifecycle timestamp: " + field)
    if observed is None:
        raise ValidationError("lifecycle_observed_at is required")
    if completed is not None and (
        status != "completed"
        or submitted is not None
        and completed < submitted
    ):
        raise ValidationError("Invalid completed lifecycle")
    job_metadata(job)
    return status, seconds(submitted), seconds(completed), seconds(observed)


def advances_lifecycle(old_status, new_status):
    # Multiple snapshots can share the same persisted second.
    return (old_status == "unknown" and new_status != "unknown"
            or old_status == "running" and new_status in ("completed", "failed", "cancelled"))


def job_metadata(job):
    result = {}
    for key in ("resource_pool", "job_type", "platform_type", "platform_task_id"):
        if key in job:
            result[key] = text(job[key], key) if job[key] is not None else None
    if result.get("job_type") == "Job":
        result["job_type"] = "Common"
    if result.get("job_type") not in (None, "Common", "ElasticJob"):
        raise ValidationError("Invalid job_type")
    if "elasticity_enabled" in job:
        value = job["elasticity_enabled"]
        if value is not None and not isinstance(value, bool):
            raise ValidationError("elasticity_enabled must be boolean or null")
        result["elasticity_enabled"] = value
    return result


class EventStore:
    def __init__(self, path):
        self.path = str(Path(path).expanduser().absolute())
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS cluster_baselines (id VARCHAR(64) PRIMARY KEY, cluster VARCHAR(512) NOT NULL, payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS jobs (
                    uid TEXT PRIMARY KEY, name TEXT NOT NULL,
                    cluster TEXT NOT NULL, namespace TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'unknown',
                    submitted_at INTEGER, completed_at INTEGER,
                    lifecycle_observed_at INTEGER
                );
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL UNIQUE,
                    job_uid TEXT NOT NULL REFERENCES jobs(uid),
                    occurred_at INTEGER NOT NULL, payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS event_job_time
                    ON events(job_uid, occurred_at, seq);
            """)

            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("BEGIN IMMEDIATE")
            baseline_columns = {row[1] for row in db.execute("PRAGMA table_info(cluster_baselines)")}
            for column, definition, key in (
                ("baseline_name", "TEXT", 'name'),
                ("baseline_type", "TEXT", 'kind'),
                ("resource_pool", "TEXT", 'resource_pool'),
                ("period_start", "INTEGER", 'start'),
                ("period_end", "INTEGER", 'end'),
                ("metrics_snapshot", "TEXT", 'metrics'),
                ("created_at", "INTEGER", None),
            ):
                if column not in baseline_columns:
                    db.execute(f"ALTER TABLE cluster_baselines ADD COLUMN {column} {definition}")
                    if key:
                        value = "CAST(json_extract(payload, ?) AS INTEGER)" if definition == "INTEGER" else "json_extract(payload, ?)"
                        db.execute(f"UPDATE cluster_baselines SET {column}={value}", ("$."+key,))
            columns = {row[1] for row in db.execute("PRAGMA table_info(jobs)")}
            for key in ("platform_submitted_at", "platform_completed_at", "queue_seconds"):
                if key not in columns:
                    db.execute(f"ALTER TABLE jobs ADD COLUMN {key} INTEGER")
            for key in ("resource_pool", "job_type", "platform_type", "platform_task_id", "elasticity_enabled"):
                if key not in columns:
                    db.execute(f"ALTER TABLE jobs ADD COLUMN {key} " +
                               ("INTEGER" if key == "elasticity_enabled" else "TEXT"))

            self._upgrade_second_columns(db)

    @staticmethod
    def _upgrade_second_columns(db):
        # A REAL-affinity column converts even integer inserts back to floats.
        for table, times in {
            "jobs": ("submitted_at", "completed_at", "platform_submitted_at",
                     "platform_completed_at", "lifecycle_observed_at", "queue_seconds"),
            "events": ("occurred_at",),
            "cluster_baselines": ("period_start", "period_end", "created_at"),
        }.items():
            columns = db.execute(f"PRAGMA table_info({table})").fetchall()
            time_columns = [row for row in columns if row["name"] in times]
            if all(row["type"].upper() == "INTEGER" for row in time_columns):
                continue
            schema = db.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone()[0]
            definition = schema[schema.index("("):]
            for key in times:
                definition = re.sub(rf"\b{key}\s+REAL\b", key + " INTEGER", definition, flags=re.I)
            indexes = db.execute(
                "SELECT sql FROM sqlite_master WHERE tbl_name=? "
                "AND type IN ('index','trigger') AND sql IS NOT NULL", (table,)
            ).fetchall()
            fields = [row["name"] for row in columns]
            values = [f"CAST({key} AS INTEGER)" if key in times else key for key in fields]
            db.execute(f"CREATE TABLE {table}_seconds {definition}")
            db.execute(f"INSERT INTO {table}_seconds SELECT {','.join(values)} FROM {table}")
            db.execute(f"DROP TABLE {table}")
            db.execute(f"ALTER TABLE {table}_seconds RENAME TO {table}")
            for row in indexes:
                db.execute(row[0])

    @contextmanager
    def connect(self):
        try:
            with closing(sqlite3.connect(self.path, timeout=1)) as db:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA foreign_keys=ON")
                with db:
                    yield db
        except sqlite3.Error as exc:
            logger.error("SQLite failure, reason=%s.", database_reason(exc))
            raise

    @staticmethod
    def _job(db, job):
        uid = text(job.get("job_uid"), "job_uid")
        cluster = text(job.get("cluster") or "default", "cluster")
        namespace = text(job.get("namespace") or "default", "namespace")
        name = text(job.get("job_name") or uid, "job_name")
        old = db.execute("SELECT * FROM jobs WHERE uid=?", (uid,)).fetchone()
        if old and (old["cluster"], old["namespace"]) != (cluster, namespace):
            logger.warning(
                "Job identity conflict, job_uid=%r, db_cluster=%r, db_namespace=%r, "
                "incoming_cluster=%r, incoming_namespace=%r.",
                uid, old["cluster"], old["namespace"], cluster, namespace,
            )
            raise ValidationError("Job UID collision across cluster/namespace")
        db.execute(
            "INSERT OR IGNORE INTO jobs(uid,name,cluster,namespace) VALUES(?,?,?,?)",
            (uid, name, cluster, namespace),
        )
        if name != uid:
            db.execute("UPDATE jobs SET name=? WHERE uid=?", (name, uid))
        return uid

    def append(self, event):
        """An identical replay is a no-op; conflicting IDs fail, not overwrite."""
        event_id, at, payload = event_values(event)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT payload FROM events WHERE event_id=?", (event_id,)
            ).fetchone()
            if old:
                if old["payload"] != payload:
                    raise ValidationError("Conflicting event_id")
                return False
            uid = self._job(db, event["job"])
            db.execute(
                "INSERT INTO events(event_id,job_uid,occurred_at,payload) VALUES(?,?,?,?)",
                (event_id, uid, at, payload),
            )
        return True

    def register(self, job):
        """Import an explicit platform lifecycle snapshot, never infer from plans."""
        status, submitted, completed, observed = lifecycle_values(job)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            uid = self._job(db, job)
            old = db.execute(
                "SELECT * FROM jobs WHERE uid=?", (uid,)
            ).fetchone()
            if old["lifecycle_observed_at"] is not None:
                if observed < old["lifecycle_observed_at"]:
                    log = logger.debug if status == "running" else logger.warning
                    log("Stale lifecycle ignored, job_uid=%r, status=%s, observed=%s, previous=%s.",
                        uid, status, observed, old["lifecycle_observed_at"])
                    return False
                if old["status"] in ("completed", "failed", "cancelled") and status == "running":
                    return False
                if observed == old["lifecycle_observed_at"] and not advances_lifecycle(old["status"], status):
                    if (status, submitted, completed) != (
                        old["status"],
                        old["submitted_at"],
                        old["completed_at"],
                    ):
                        raise ValidationError("Conflicting lifecycle snapshot")
                    for key, value in job_metadata(job).items():
                        db.execute(f"UPDATE jobs SET {key}=? WHERE uid=?", (value, uid))
                    return False
            for key, value in job_metadata(job).items():
                db.execute(f"UPDATE jobs SET {key}=? WHERE uid=?", (value, uid))
            db.execute(
                "UPDATE jobs SET status=?,submitted_at=?,completed_at=?,"
                "lifecycle_observed_at=? WHERE uid=?",
                (status, submitted, completed, observed, uid),
            )
        return True

    def update_platform_tasks(self, updates):
        with self.connect() as db:
            db.executemany("""UPDATE jobs SET job_type='ElasticJob', platform_submitted_at=?, platform_completed_at=?,
                queue_seconds=?, resource_pool=COALESCE(?,resource_pool) WHERE uid=?""", (platform_times(*row) for row in updates))

    def jobs(self, **filters):
        if filters.keys() - {"cluster", "resource_pool", "job_type"}:
            raise ValidationError("Invalid job filter")
        where = " AND ".join(k + "=?" for k in filters)
        with self.connect() as db:
            return [
                dict(row)
                for row in db.execute("SELECT * FROM jobs" + (" WHERE " + where if where else "") + " ORDER BY name,uid", tuple(filters.values()))
            ]

    def read(self, uid):
        with self.connect() as db:
            job = db.execute(
                "SELECT * FROM jobs WHERE uid=?", (uid,)
            ).fetchone()
            if not job:
                raise KeyError(uid)
            rows = db.execute(
                "SELECT payload FROM events WHERE job_uid=? ORDER BY occurred_at,seq LIMIT 10001",
                (uid,),
            ).fetchall()
            if len(rows) > 10000:
                raise ValidationError(
                    "Job exceeds 10000 events; pagination is required"
                )
            return dict(job), ordered_events(row[0] for row in rows)

    def save_baseline(self, snapshot):
        with self.connect() as db:
            db.execute("""INSERT INTO cluster_baselines (id, cluster, payload, baseline_name, baseline_type, resource_pool,
                        period_start, period_end, metrics_snapshot, created_at) VALUES(?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(id) DO NOTHING""",
                       (snapshot["id"], snapshot["cluster"], json.dumps(snapshot), snapshot["name"], snapshot["kind"],
                        snapshot["resource_pool"], seconds(snapshot.get("start")), seconds(snapshot.get("end")),
                        json.dumps(snapshot["metrics"]), int(time.time())))
            return json.loads(db.execute("SELECT payload FROM cluster_baselines WHERE id=?",
                                         (snapshot["id"],)).fetchone()[0])

    def baselines(self, cluster, kind=None, resource_pool=None):
        sql = "SELECT payload FROM cluster_baselines WHERE cluster=?"
        params = [cluster]
        if kind is not None:
            sql += " AND baseline_type=?"
            params.append(kind)
        if resource_pool:
            sql += " AND resource_pool=?"
            params.append(resource_pool)
        with self.connect() as db:
            return [json.loads(row[0]) for row in db.execute(sql, params)]

    def health(self):
        with self.connect() as db:
            db.execute("SELECT uid FROM jobs LIMIT 1").fetchall()
            db.execute("SELECT seq FROM events LIMIT 1").fetchall()
            db.execute("SELECT id FROM cluster_baselines LIMIT 1").fetchall()


def create_store(storage="mysql", path=None, environ=None):
    if storage == "mysql":
        from .mysql_store import MySQLEventStore

        return MySQLEventStore.from_env(environ)
    if storage == "sqlite" and path:
        return EventStore(path)
    raise ValidationError("SQLite requires a path; storage must be mysql or sqlite")
