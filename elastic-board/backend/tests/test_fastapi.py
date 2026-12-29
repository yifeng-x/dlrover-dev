"""HTTP compatibility checks for the ASGI entrypoint."""

import json
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from elastic_board.common.errors import StoreUnavailable
from elastic_board.services.dashboard import DashboardService


def call(url, body=None):
    try:
        response = urlopen(Request(url, data=body), timeout=3)
    except HTTPError as exc:
        response = exc
    with response:
        assert response.headers["Cache-Control"] == "no-store"
        assert response.headers["X-Content-Type-Options"] == "nosniff"
        return response.status, json.load(response)


def test_probes_and_storage_errors(serve):
    store = Mock()
    with serve(DashboardService(store)) as base:
        assert call(base + "/healthz") == (200, {"status": "alive"})
        store.health.assert_not_called()
        assert call(base + "/readyz") == (200, {"status": "ready"})
        store.health.side_effect = StoreUnavailable("offline")
        assert call(base + "/readyz") == (503, {"status": "not_ready"})
        store.jobs.side_effect = StoreUnavailable("offline")
        assert call(base + "/api/v1/elastic/jobs") == (503, {"code": "DATA_UNAVAILABLE"})
        assert call(base + "/unknown") == (404, {"code": "NOT_FOUND"})
    store.close.assert_not_called()


def test_filters_and_encoded_uid(serve):
    service = Mock()
    service.dashboard.side_effect = KeyError("missing")
    with serve(service) as base:
        api = base + "/api/v1/elastic/"
        for path in (
            "overview?cluster=c&start=1",
            "overview?cluster=c&start=2&end=1",
            "overview?cluster=c&start=nan&end=1",
            "jobs?cluster=a&cluster=b",
            "jobs?invalid=true",
            "jct-statistics?submitted_from=bad",
        ):
            assert call(api + path) == (422, {"code": "INVALID_FILTER"})
        assert call(api + "jobs/a%2Fb/dashboard") == (404, {"code": "JOB_NOT_FOUND"})
        service.dashboard.assert_called_once_with("a/b")


def test_ingestion_contract_and_limits(serve):
    store = Mock()
    store.append.side_effect = [True, False, StoreUnavailable("offline")]
    store.register.return_value = True
    with serve(DashboardService(store)) as base:
        api = base + "/api/v1/elastic/"
        url = api + "events"
        assert call(url, b"") == (413, {"code": "INVALID_BODY_SIZE"})
        assert call(url, b"{") == (422, {"code": "INVALID_RECORD"})
        assert call(url, b"[]") == (422, {"code": "INVALID_RECORD"})
        store.append.assert_not_called()
        for changed in [True, False]:
            assert call(url, b'{"event_id":"e"}') == (200, {"recorded": True, "inserted": changed})
        assert call(url, b'{"event_id":"e"}') == (503, {"code": "STORE_UNAVAILABLE"})
        assert call(api + "job-snapshots", b'{"status":"running"}') == (
            200,
            {"recorded": True, "inserted": True},
        )
        assert call(api + "task-sync", b'{"force":1}') == (422, {"code": "INVALID_FILTER"})
        assert call(api + "baselines/preview", b'{"cluster":"c"}')[1]["code"] == "INVALID_BASELINE"
