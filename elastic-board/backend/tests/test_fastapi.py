"""HTTP compatibility checks for the ASGI entrypoint."""

import json
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from elastic_board.common.errors import StoreUnavailable
from elastic_board.service.dashboard import DashboardService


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
        assert call(url, b'{"event_id":"e"}') == (422, {"code": "INVALID_RECORD"})
        store.append.assert_not_called()
        payload = {
            "event_id": "e",
            "schema_version": 1,
            "event_type": "scale",
            "occurred_at": 1,
            "job": {"job_uid": "u", "extension": None},
            "details": {"workers": 3},
        }
        event = json.dumps(payload).encode()
        for changed in [True, False]:
            assert call(url, event) == (200, {"recorded": True, "inserted": changed})
        store.append.assert_called_with(payload)
        assert call(url, event) == (503, {"code": "STORE_UNAVAILABLE"})
        assert call(
            api + "job-snapshots", b'{"status":"running","job_uid":"u","lifecycle_observed_at":1}'
        ) == (
            200,
            {"recorded": True, "inserted": True},
        )
        assert call(api + "task-sync", b'{"force":1}') == (422, {"code": "INVALID_FILTER"})
        assert call(api + "baselines/preview", b'{"cluster":"c"}')[1]["code"] == "INVALID_BASELINE"


def test_contract_models():
    from elastic_board.api.server import create_app

    app = create_app()
    assert app.openapi_url is None
    paths = app.openapi()["paths"]
    api = "/api/v1/elastic/"
    for path, model in {
        "events": "Event",
        "job-snapshots": "JobSnapshot",
        "task-sync": "SyncRequest",
        "baselines/preview": "BaselineForm",
        "baselines": "BaselineForm",
    }.items():
        body = paths[api + path]["post"]["requestBody"]
        assert body["content"]["application/json"]["schema"]["$ref"].endswith("/" + model)
    filters = paths[api + "jobs"]["get"]["parameters"]
    assert {param["name"] for param in filters} == {"cluster", "job_type", "resource_pool"}


def test_invalid_payloads_do_not_reach_store(serve):
    store = Mock()
    with serve(DashboardService(store)) as base:
        api = base + "/api/v1/elastic/"
        event = {
            "schema_version": 1,
            "event_id": "id",
            "event_type": "scale",
            "occurred_at": 1,
            "job": {"job_uid": "uid"},
        }
        for change in (
            {"schema_version": True},
            {"occurred_at": "1"},
            {"job": {}},
            {"occurred_at": float("nan")},
        ):
            assert call(api + "events", json.dumps(event | change).encode()) == (
                422,
                {"code": "INVALID_RECORD"},
            )
        assert call(api + "job-snapshots", b'{"job_uid":"uid","status":"running"}') == (
            422,
            {"code": "INVALID_RECORD"},
        )
        assert call(api + "baselines", b"{") == (422, {"code": "INVALID_RECORD"})
        store.register.assert_not_called()
        store.append.assert_not_called()
