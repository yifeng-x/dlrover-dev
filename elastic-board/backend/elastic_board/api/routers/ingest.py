from fastapi import APIRouter

from elastic_board.api.body import JSONRoute
from elastic_board.api.dependencies import Service
from elastic_board.schemas.ingest import Event, JobSnapshot, Receipt
from elastic_board.service.ingest import record_event, record_snapshot

router = APIRouter(tags=["ingest"], route_class=JSONRoute)


@router.post("/events", response_model=Receipt)
def events(service: Service, value: Event):
    return record_event(service, value)


@router.post("/job-snapshots", response_model=Receipt)
def job_snapshots(service: Service, value: JobSnapshot):
    return record_snapshot(service, value)
