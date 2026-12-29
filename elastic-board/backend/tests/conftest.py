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


@pytest.fixture
def serve():
    """Run the ASGI app on a real socket for collectors and loopback platform calls."""
    import socket
    import threading
    import time
    from contextlib import contextmanager

    import uvicorn

    from elastic_board.api.server import create_app

    @contextmanager
    def start(service, task_sync=None):
        config = uvicorn.Config(
            create_app(service, task_sync=task_sync),
            log_config=None,
            access_log=False,
            ws="none",
            lifespan="on",
        )
        server = uvicorn.Server(config)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
            thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
            thread.start()
            try:
                deadline = time.monotonic() + 5
                while not server.started:
                    if not thread.is_alive() or time.monotonic() >= deadline:
                        pytest.fail("Uvicorn failed to start")
                    time.sleep(0.01)
                yield f"http://127.0.0.1:{port}"
            finally:
                server.should_exit = True
                thread.join(timeout=10)
                assert not thread.is_alive()

    return start
