"""Typed deployment settings. Only read explicitly declared environment variables."""

import os
from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8080
MAX_BODY_BYTES = 1024 * 1024
BODY_TIMEOUT_SECONDS = 5


class EnvironmentSettings(BaseModel):
    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)
    prefix: ClassVar[str] = "DLROVER_"

    @classmethod
    def from_env(cls, environ=None):
        env = os.environ if environ is None else environ
        values = {}
        for field in cls.model_fields:
            key = cls.prefix + field.upper()
            if key in env:
                values[field] = env[key]
        return cls.model_validate(values)


class MySQLSettings(EnvironmentSettings):
    prefix = "DLROVER_MYSQL_"
    host: str = Field(min_length=1)
    user: str = Field(min_length=1)
    password: SecretStr = Field(min_length=1)
    database: str = Field(min_length=1)
    port: int = Field(default=3306, ge=1, le=65535)
    ssl_ca: str | None = None


class Settings(EnvironmentSettings):
    cluster: str = ""
    filter_options_file: Path = Path("/etc/dlrover/dashboard/filter-options.yaml")
    prometheus_url: str = ""
    prometheus_token: SecretStr | None = None
    gpu_resource_query: str = ""
    gpu_utilization_url: str = ""
    low_code_base_url: str = ""
    low_code_finished_task_url: str = ""
    low_code_queue_info_url: str = ""
    low_code_mock: bool = False
    low_code_mock_url: str = ""
    low_code_mock_pool: str = "default"
    low_code_mock_baseline_start: str = ""

    @field_validator("low_code_mock", mode="before")
    @classmethod
    def explicit_mock_flag(cls, value):
        return value.strip().lower() == "true" if isinstance(value, str) else value

    @field_validator(
        "cluster",
        "gpu_resource_query",
        "gpu_utilization_url",
        "low_code_base_url",
        "low_code_finished_task_url",
        "low_code_queue_info_url",
        "low_code_mock_url",
    )
    @classmethod
    def trim(cls, value):
        return value.strip()
