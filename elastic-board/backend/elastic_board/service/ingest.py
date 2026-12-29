"""Persist Master reports and log only their identifiers and outcome."""

from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import ValidationError
from elastic_board.common.log import logger
from elastic_board.schemas.ingest import Event, JobSnapshot


def _ingest(write, record, operation, uid, heartbeat=False):
    try:
        inserted = write(record.model_dump(exclude_unset=True))
    except (TypeError, ValueError) as exc:
        logger.warning("Dashboard rejected %s, error=%s.", operation, failure_detail(exc))
        raise ValidationError("Invalid record") from None
    log = logger.info if inserted and not heartbeat else logger.debug
    log("Dashboard ingest, operation=%s, job_uid=%.512r, changed=%s.", operation, uid, inserted)
    return {"recorded": True, "inserted": inserted}


def record_event(service, value: Event):
    return _ingest(service.store.append, value, "events", value.job.job_uid)


def record_snapshot(service, value: JobSnapshot):
    return _ingest(
        service.store.register, value, "job-snapshots", value.job_uid, value.status == "running"
    )
