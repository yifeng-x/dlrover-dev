from typing import Literal

from pydantic import BaseModel


class Health(BaseModel):
    status: Literal["alive", "ready", "not_ready"]
