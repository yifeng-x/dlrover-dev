"""Run storage tests against disposable MySQL databases only."""

import os
import uuid
from contextlib import closing

import pytest
from sqlalchemy.schema import CreateSchema, DropSchema

from elastic_board.storage.db import Database
from elastic_board.storage.mysql_store import MySQLEventStore


@pytest.fixture
def store(monkeypatch):
    if os.getenv("DLROVER_TEST_MYSQL") != "1":
        pytest.skip("Set DLROVER_TEST_MYSQL=1 and DLROVER_MYSQL_* for MySQL tests")

    name = "elastic_board_test_" + uuid.uuid4().hex
    with closing(Database.from_env()) as admin:
        with admin.engine.begin() as conn:
            conn.execute(CreateSchema(name))
        try:
            monkeypatch.setenv("DLROVER_MYSQL_DATABASE", name)
            with closing(MySQLEventStore.from_env()) as instance:
                instance.initialize()
                yield instance
        finally:
            with admin.engine.begin() as conn:
                conn.execute(DropSchema(name))


@pytest.fixture
def second_store(store):
    """Use a separate connection pool against the same disposable database."""
    with closing(MySQLEventStore.from_env()) as instance:
        yield instance
