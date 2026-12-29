from pydantic import BaseModel


class PlatformResponse(BaseModel):
    returnCode: str
    errorMsg: str | None
    body: list[dict]
