from elastic_board.common.errors import ValidationError


def create_store(storage="mysql", path=None, environ=None):
    if storage == "mysql":
        from .mysql_store import MySQLEventStore

        return MySQLEventStore.from_env(environ)
    if storage == "sqlite" and path:
        from .sqlite_store import EventStore

        return EventStore(path)
    raise ValidationError("SQLite requires a path; storage must be mysql or sqlite")
