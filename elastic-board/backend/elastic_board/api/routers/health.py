from fastapi import APIRouter
from fastapi.responses import JSONResponse

from elastic_board.api.dependencies import Service
from elastic_board.common.diagnostics import failure_detail
from elastic_board.common.errors import StoreUnavailable
from elastic_board.common.log import logger
from elastic_board.schemas.health import Health

router = APIRouter(tags=["health"])


@router.get("/healthz", response_model=Health)
async def healthz():
    return {"status": "alive"}


@router.get("/readyz", response_model=Health)
def readyz(service: Service):
    try:
        service.check_readiness()
    except StoreUnavailable as exc:
        logger.warning("Dashboard readiness failed, error=%s.", failure_detail(exc))
        return JSONResponse({"status": "not_ready"}, status_code=503)
    return {"status": "ready"}
