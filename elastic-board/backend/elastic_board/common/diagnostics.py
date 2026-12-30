"""Safe diagnostics shared by Master and the elastic dashboard."""

import json
import re
from urllib.error import HTTPError

from elastic_board.common.error_codes import AppErrorCode
from elastic_board.common.errors import ValidationError

# Only these machine codes may cross the HTTP trust boundary into logs.
_RESPONSE_CODES = {
    AppErrorCode.INVALID_RECORD.code,
    AppErrorCode.STORE_UNAVAILABLE.code,
    AppErrorCode.INVALID_BODY_SIZE.code,
    AppErrorCode.CONTENT_LENGTH_REQUIRED.code,
    AppErrorCode.NOT_FOUND.code,
    AppErrorCode.INVALID_JOB_UID.code,
    AppErrorCode.INVALID_FILTER.code,
    AppErrorCode.DATA_UNAVAILABLE.code,
    AppErrorCode.UNAUTHORIZED.code,
    AppErrorCode.FORBIDDEN.code,
}


def response_code(raw):
    """Only expose known codes from small JSON responses."""
    if not isinstance(raw, bytes) or len(raw) > 4096:
        return "redacted"
    if not raw:
        return "empty"
    try:
        body = json.loads(raw)
    except (ValueError, RecursionError):
        return "unreadable"
    value = body.get("code") if isinstance(body, dict) else None
    return value if isinstance(value, str) and value in _RESPONSE_CODES else "redacted"


def http_failure(error):
    """Consume a bounded error response. Never log headers, URL or free text."""
    try:
        with error:
            code = response_code(error.read(4097))
    except Exception:
        # Logging an incomplete response must not prevent retry.
        code = "unreadable"
    return f"http_status={error.code}, response_code={code}"


def failure_detail(error):
    """Give the failure site without formatting arbitrary exceptions or SQL."""
    trace = error.__traceback__
    while trace and trace.tb_next:
        trace = trace.tb_next
    detail = type(error).__name__
    if trace:
        frame = trace.tb_frame
        module = frame.f_globals.get("__name__", "").rsplit(".", 1)[-1]
        detail += f", at={module}.{frame.f_code.co_name}:{trace.tb_lineno}"
    if isinstance(error, ValidationError):
        detail += f", reason={error}"
    elif isinstance(error, json.JSONDecodeError):
        detail += f", invalid_json_offset={error.pos}"
    elif isinstance(error, HTTPError):
        detail += f", http_status={error.code}"
    elif isinstance(error, OSError):
        detail += f", errno={error.errno}"
    return detail


def database_reason(error):
    """Keep safe driver diagnostics, never SQL, connection strings or row values."""
    driver = getattr(error, "orig", None) or error
    args = driver.args
    if not args:
        return type(driver).__name__
    message = args[1] if len(args) > 1 and isinstance(args[0], int) else args[0]
    # Preserve schema identifiers, but omit values from duplicate-key and auth errors.
    if isinstance(message, str):
        match = re.match(
            r"Unknown column '[\w.]+'|Table '[\w.]+' doesn't exist|Column '[\w.]+' cannot be null|"
            r"Data too long for column '[\w.]+'|(?:no such table|no such column): [\w.]+|"
            r"Access denied|Duplicate entry|Lock wait timeout exceeded|Deadlock found|"
            r"Too many connections|Lost connection to MySQL server|MySQL server has gone away|"
            r"Can't connect to MySQL server|database is locked|unable to open database file|"
            r"UNIQUE constraint failed|FOREIGN KEY constraint failed|NOT NULL constraint failed",
            message,
        )
        if match:
            return match.group()
    return type(driver).__name__
