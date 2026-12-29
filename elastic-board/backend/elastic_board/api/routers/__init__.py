"""Mount feature routers without changing public paths."""

from fastapi import APIRouter

from . import cluster, health, ingest, jobs, mock, sync

router = APIRouter()
router.include_router(health.router)
router.include_router(mock.platform)
api = APIRouter(prefix="/api/v1/elastic")
for feature in (cluster, ingest, jobs, mock, sync):
    api.include_router(feature.router)
router.include_router(api)
