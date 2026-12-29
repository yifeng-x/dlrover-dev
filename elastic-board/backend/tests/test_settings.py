"""Deployment settings may be read without opening a MySQL connection."""

import pytest
from pydantic import ValidationError

from elastic_board.common.config import MySQLSettings, Settings


def test_settings_are_scoped_and_redacted():
    env = {
        "DLROVER_CLUSTER": "  c1 ",
        "DLROVER_LOW_CODE_MOCK": " TrUe ",
        "DLROVER_PROMETHEUS_TOKEN": "token-secret",
        "DLROVER_MYSQL_HOST": "db",
        "DLROVER_MYSQL_USER": "board",
        "DLROVER_MYSQL_PASSWORD": "db-secret",
        "DLROVER_MYSQL_DATABASE": "metrics",
    }
    settings = Settings.from_env(env)
    mysql = MySQLSettings.from_env(env)
    assert settings.cluster == "c1" and settings.low_code_mock
    assert mysql.port == 3306
    assert mysql.password.get_secret_value() == "db-secret"
    assert "db-secret" not in repr(mysql)
    assert "token-secret" not in settings.model_dump_json()
    assert not Settings.from_env({"DLROVER_LOW_CODE_MOCK": "1"}).low_code_mock
    with pytest.raises(ValidationError) as error:
        MySQLSettings.from_env(dict(env, DLROVER_MYSQL_PORT="65536"))
    assert "db-secret" not in str(error.value)
