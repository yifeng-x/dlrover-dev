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

"""MySQL event ledger using a shared engine and isolated transactions."""

import json
import time
from contextlib import contextmanager

from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from elastic_board.common.diagnostics import database_reason
from elastic_board.common.errors import StoreUnavailable, ValidationError
from elastic_board.common.log import logger
from elastic_board.common.values import seconds, text
from elastic_board.storage.db import Database
from elastic_board.storage.models import Base, ClusterBaseline, ElasticEvent, ElasticJob
from elastic_board.storage.records import (
    advances_lifecycle,
    event_values,
    job_metadata,
    lifecycle_values,
    ordered_events,
    platform_times,
)


def identity(value, name):
    result = text(value, name)
    if result != result.strip():
        raise ValidationError("Whitespace is not allowed around " + name)
    return result


class MySQLEventStore:
    def __init__(self, database):
        self.database = database

    @classmethod
    def from_env(cls, environ=None):
        return cls(Database.from_env(environ))

    @contextmanager
    def connect(self):
        try:
            with self.database.get_db_session() as session:
                with session.begin():
                    yield session
        except (SQLAlchemyError, OSError) as exc:
            logger.error("MySQL failure, reason=%s.", database_reason(exc))
            # Session contexts roll back and return connections to the pool.
            raise StoreUnavailable("MySQL is unavailable") from None

    def close(self):
        self.database.close()

    def initialize(self):
        """Explicit test/setup helper; never called on service startup."""
        try:
            Base.metadata.create_all(self.database.engine)
        except (SQLAlchemyError, OSError) as exc:
            logger.error("MySQL failure, reason=%s.", database_reason(exc))
            raise StoreUnavailable("MySQL is unavailable") from None

    @staticmethod
    def _job(session, job):
        uid = identity(job.get("job_uid"), "job_uid")
        cluster = identity(job.get("cluster") or "default", "cluster")
        namespace = identity(job.get("namespace") or "default", "namespace")
        name = text(job.get("job_name") or uid, "job_name")
        # Atomic create-or-lock, including concurrent first events for a job.
        statement = insert(ElasticJob).values(
            uid=uid,
            name=name,
            cluster=cluster,
            namespace=namespace,
        )
        session.execute(statement.on_duplicate_key_update(uid=ElasticJob.uid))
        old = session.scalars(
            select(ElasticJob).where(ElasticJob.uid == uid).with_for_update()
        ).one()
        if (old.cluster, old.namespace) != (cluster, namespace):
            logger.warning(
                "Job identity conflict, job_uid=%r, db_cluster=%r, db_namespace=%r, "
                "incoming_cluster=%r, incoming_namespace=%r.",
                uid, old.cluster, old.namespace, cluster, namespace,
            )
            raise ValidationError("Job UID collision across cluster/namespace")
        if name != uid:
            old.name = name
        return uid, old

    def append(self, event):
        event_id, at, payload = event_values(event)
        identity(event_id, "event_id")
        with self.connect() as session:
            uid, _ = self._job(session, event["job"])
            try:
                # A duplicate rolls back only this insert; the job lock remains
                # held by the outer transaction while comparing the payload.
                with session.begin_nested():
                    session.add(
                        ElasticEvent(
                            event_id=event_id,
                            job_uid=uid,
                            occurred_at=at,
                            payload=payload,
                        )
                    )
                    # Force INSERT inside the savepoint so duplicates are
                    # handled here instead of during outer transaction commit.
                    session.flush()
            except IntegrityError as exc:
                if not exc.orig.args or exc.orig.args[0] != 1062:
                    raise
                old = session.scalars(
                    select(ElasticEvent)
                    .where(ElasticEvent.event_id == event_id)
                    .with_for_update()
                ).first()
                if old is None or old.payload != payload:
                    raise ValidationError("Conflicting event_id") from None
                return False
        return True

    def register(self, job):
        status, submitted, completed, observed = lifecycle_values(job)
        with self.connect() as session:
            uid, old = self._job(session, job)
            previous = old.lifecycle_observed_at
            if previous is not None:
                if observed < previous:
                    log = logger.debug if status == "running" else logger.warning
                    log("Stale lifecycle ignored, job_uid=%r, status=%s, observed=%s, previous=%s.",
                        uid, status, observed, previous)
                    return False
                if old.status in ("completed", "failed", "cancelled") and status == "running":
                    return False
                if observed == previous and not advances_lifecycle(old.status, status):
                    if (status, submitted, completed) != (
                        old.status,
                        old.submitted_at,
                        old.completed_at,
                    ):
                        raise ValidationError("Conflicting lifecycle snapshot")
                    for key, value in job_metadata(job).items():
                        setattr(old, key, value)
                    return False
            for key, value in job_metadata(job).items():
                setattr(old, key, value)
            old.status = status
            old.submitted_at = submitted
            old.completed_at = completed
            old.lifecycle_observed_at = observed
        return True

    def update_platform_tasks(self, updates):
        if updates:
            with self.connect() as session:
                session.connection().exec_driver_sql(
                    "UPDATE jobs SET job_type='ElasticJob', platform_submitted_at=%s, platform_completed_at=%s, "
                    "queue_seconds=%s, resource_pool=COALESCE(%s,resource_pool) WHERE uid=%s",
                    [platform_times(*row) for row in updates],
                )

    def jobs(self, **filters):
        with self.connect() as session:
            jobs = session.scalars(
                select(ElasticJob).filter_by(**filters).order_by(
                    ElasticJob.name,
                    ElasticJob.uid,
                )
            )
            return [job.to_dict() for job in jobs]

    def read(self, uid):
        with self.connect() as session:
            job = session.get(ElasticJob, uid)
            if job is None:
                raise KeyError(uid)
            payloads = session.scalars(
                select(ElasticEvent.payload)
                .where(ElasticEvent.job_uid == uid)
                .order_by(ElasticEvent.occurred_at, ElasticEvent.seq)
                .limit(10001)
            ).all()
            if len(payloads) > 10000:
                raise ValidationError(
                    "Job exceeds 10000 events; pagination is required"
                )
            return job.to_dict(), ordered_events(payloads)

    def save_baseline(self, snapshot):
        with self.connect() as session:
            statement = insert(ClusterBaseline).values(id=snapshot["id"], cluster=snapshot["cluster"],
                                                       baseline_name=snapshot["name"], baseline_type=snapshot["kind"],
                                                       resource_pool=snapshot["resource_pool"], period_start=seconds(snapshot.get("start")),
                                                       period_end=seconds(snapshot.get("end")), metrics_snapshot=snapshot["metrics"],
                                                       created_at=int(time.time()), payload=json.dumps(snapshot))
            session.execute(statement.on_duplicate_key_update(id=ClusterBaseline.id))
            return json.loads(session.get(ClusterBaseline, snapshot["id"]).payload)

    def baselines(self, cluster, kind=None, resource_pool=None):
        query = select(ClusterBaseline.payload).where(ClusterBaseline.cluster == cluster)
        if kind is not None:
            query = query.where(ClusterBaseline.baseline_type == kind)
        if resource_pool:
            query = query.where(ClusterBaseline.resource_pool == resource_pool)
        with self.connect() as session:
            return [json.loads(payload) for payload in session.scalars(query)]

    def health(self):
        try:
            with self.connect() as session:
                session.execute(select(ElasticJob.uid, ElasticJob.platform_submitted_at,
                                       ElasticJob.platform_completed_at, ElasticJob.queue_seconds).limit(1)).all()
                session.execute(select(ElasticEvent.seq).limit(1)).all()
                session.execute(select(ClusterBaseline.id).limit(1)).all()
        except SQLAlchemyError as exc:
            logger.error("MySQL health check failed: %s", exc)
