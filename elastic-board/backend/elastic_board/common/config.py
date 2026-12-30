"""Typed deployment settings. Only read explicitly declared environment variables."""

from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8080
MAX_BODY_BYTES = 1024 * 1024
BODY_TIMEOUT_SECONDS = 5


class EnvironmentSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="DLROVER_",
        env_file=".env",
        env_file_encoding="utf-8",
        dotenv_filtering="only_existing",
        extra="ignore",
        frozen=True,
        hide_input_in_errors=True,
    )

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None):
        if environ is None:
            return cls()

        # An explicit mapping replaces all deployment sources, even for missing keys.
        class IsolatedSettings(cls):
            @classmethod
            def settings_customise_sources(cls, settings_cls, init_settings, **kwargs):
                return (init_settings,)

        prefix = cls.model_config["env_prefix"]
        values = {
            field: environ[key]
            for field in cls.model_fields
            if (key := prefix + field.upper()) in environ
        }
        return IsolatedSettings(_env_file=None, **values)


class MySQLSettings(EnvironmentSettings):
    model_config = SettingsConfigDict(env_prefix="DLROVER_MYSQL_")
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


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Share one platform configuration per process. ConfigMap contents stay dynamic."""
    return Settings()
