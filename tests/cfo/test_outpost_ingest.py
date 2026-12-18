"""Offline tests for OutpostIngestClient and POST /api/v1/ingest/events."""

from __future__ import annotations

import httpx
import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.catalog import EventRecord
from MDWFutils.cfo.exceptions import IRIAuthError, IRIRequestError
from MDWFutils.cfo.outpost_api import create_workbench_app
from MDWFutils.cfo.outpost_ingest import OutpostIngestClient
from MDWFutils.cfo.site import SiteRegistry
from tests.cfo.fakes import FakeCatalogRepository


def test_outpost_ingest_client_and_workbench_bearer_auth_and_dedup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    app = create_workbench_app(repo, registry)
    api_client = TestClient(app)

    secret = "ingest-bearer-secret-001"
    monkeypatch.setenv("CFO_INGEST_TOKEN", secret)

    ingest_client = OutpostIngestClient(
        "http://workbench.local",
        token_env="CFO_INGEST_TOKEN",
        client=api_client,
        retry_backoff_seconds=0.0,
    )

    ev1 = EventRecord(
        event_id="spool-evt-1",
        source="spool",
        event_type="benchmark_metrics",
        site_id="nersc-perlmutter",
        operation_id="op-1",
        payload={"throughput_gflops": 1820.0},
    )
    ev2 = EventRecord(
        event_id="spool-evt-2",
        source="spool",
        event_type="benchmark_metrics",
        site_id="olcf-frontier-sim",
        operation_id="op-2",
        payload={"throughput_gflops": 2110.0},
    )

    first = ingest_client.push_events([ev1, ev2])
    assert first == {"ingested": 2, "duplicates": 0}

    replay = ingest_client.push_events([ev1, ev2])
    assert replay == {"ingested": 0, "duplicates": 2}
    assert len(repo.list_events(source="spool")) == 2

    # Missing or invalid bearer token returns HTTP 401
    unauth_resp = api_client.post(
        "/api/v1/ingest/events",
        json={"events": [ev1.model_dump(mode="json")]},
    )
    assert unauth_resp.status_code == 401

    bad_resp = api_client.post(
        "/api/v1/ingest/events",
        headers={"Authorization": "Bearer wrong-token"},
        json={"events": [ev1.model_dump(mode="json")]},
    )
    assert bad_resp.status_code == 401

    # Client raises IRIAuthError when env var is missing
    monkeypatch.delenv("CFO_INGEST_TOKEN", raising=False)
    with pytest.raises(IRIAuthError):
        ingest_client.push_events([ev1])


def test_outpost_ingest_client_retries_503_and_scrubs_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "ingest-retry-secret-999"
    monkeypatch.setenv("CFO_INGEST_TOKEN", secret)

    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(503, json={"detail": "busy"})
        return httpx.Response(200, json={"ingested": 1, "duplicates": 0})

    client = OutpostIngestClient(
        "https://workbench.example.invalid",
        transport=httpx.MockTransport(handler),
        max_retries=3,
        retry_backoff_seconds=0.0,
    )
    ev = EventRecord(event_id="ev-retry-1", source="spool", event_type="heartbeat")
    assert client.push_events([ev]) == {"ingested": 1, "duplicates": 0}
    assert attempts == 3

    def always_401(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            text=f"bad Authorization: Bearer {secret} internal=/secret/path echoed=payload-leak",
        )

    fail_client = OutpostIngestClient(
        "https://workbench.example.invalid",
        transport=httpx.MockTransport(always_401),
        max_retries=3,
        retry_backoff_seconds=0.0,
    )
    with pytest.raises(IRIAuthError) as exc_401:
        fail_client.push_events([ev])
    assert secret not in str(exc_401.value)
    assert "payload-leak" not in str(exc_401.value)
    assert "/secret/path" not in str(exc_401.value)
    assert secret not in repr(fail_client)

    def always_500(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="stacktrace secondary_token=abc-secret-2")

    err_client = OutpostIngestClient(
        "https://workbench.example.invalid",
        transport=httpx.MockTransport(always_500),
        max_retries=1,
        retry_backoff_seconds=0.0,
    )
    with pytest.raises(IRIRequestError) as exc_500:
        err_client.push_events([ev])
    assert "abc-secret-2" not in str(exc_500.value)
    assert "stacktrace" not in str(exc_500.value)


def test_ingest_api_requires_explicit_non_blank_event_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    api = TestClient(create_workbench_app(repo, registry))
    monkeypatch.setenv("CFO_INGEST_TOKEN", "test-ingest-token")
    headers = {"Authorization": "Bearer test-ingest-token"}

    missing_id = api.post(
        "/api/v1/ingest/events",
        headers=headers,
        json={"events": [{"source": "spool", "event_type": "heartbeat"}]},
    )
    assert missing_id.status_code == 422

    blank_id = api.post(
        "/api/v1/ingest/events",
        headers=headers,
        json={"events": [{"event_id": "   ", "source": "spool", "event_type": "heartbeat"}]},
    )
    assert blank_id.status_code == 422
