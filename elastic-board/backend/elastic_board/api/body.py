"""Bound the body before FastAPI decodes and validates the JSON model."""

import asyncio

from fastapi import HTTPException, Request
from fastapi.routing import APIRoute

from elastic_board.common.config import BODY_TIMEOUT_SECONDS, MAX_BODY_BYTES
from elastic_board.common.error_codes import AppErrorCode


class JSONRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()
        if not self.body_field:
            return handler

        async def bounded(request: Request):
            if request.headers.get("transfer-encoding"):
                raise HTTPException(400, AppErrorCode.CONTENT_LENGTH_REQUIRED.code)
            length = int(request.headers.get("content-length", "0"))
            if not 0 < length <= MAX_BODY_BYTES:
                raise HTTPException(413, AppErrorCode.INVALID_BODY_SIZE.code)
            # Legacy collectors send JSON with a missing or form content type.
            headers = [(k, v) for k, v in request.headers.raw if k != b"content-type"]
            headers.append((b"content-type", b"application/json"))
            request = Request(dict(request.scope, headers=headers), request.receive)
            try:
                raw = await asyncio.wait_for(request.body(), timeout=BODY_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                raise HTTPException(408, AppErrorCode.INVALID_RECORD.code) from None
            if len(raw) != length:
                raise HTTPException(422, AppErrorCode.INVALID_RECORD.code)
            return await handler(request)

        return bounded
