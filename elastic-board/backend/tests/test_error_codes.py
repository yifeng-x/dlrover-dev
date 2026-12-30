from elastic_board.common.diagnostics import response_code
from elastic_board.common.error_codes import AppErrorCode


def test_error_code_contract():
    assert AppErrorCode.SUCCESS.code == "SUC0000"
    assert AppErrorCode.SUCCESS.msg == "成功"
    entries = list(AppErrorCode.__members__.values())
    assert len({entry.code for entry in entries}) == len(entries)
    for entry in entries:
        assert entry.value == (entry.code, entry.msg)
        assert entry.code.strip() and entry.msg.strip()


def test_log_allowlist_does_not_expose_every_app_code():
    assert response_code(b'{"code":"INVALID_FILTER"}') == "INVALID_FILTER"
    assert response_code(b'{"code":"INTERNAL_ERROR"}') == "redacted"
