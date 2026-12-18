"""End-to-end offline Slice 0 Walking Skeleton tests (API, MCP, CLI, optional Mongo)."""

from __future__ import annotations

import asyncio
import io
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.catalog import EventRecord
from MDWFutils.cfo.cli import run_cli
from MDWFutils.cfo.mcp_server import create_mcp_server
from MDWFutils.cfo.mock_iri import create_mock_iri_app
from MDWFutils.cfo.outpost_api import create_workbench_app
from MDWFutils.cfo.site import IRISiteClient, SiteProfile, SiteRegistry
from tests.cfo.fakes import FakeCatalogRepository


def _extract_mcp_json(result: Any) -> dict[str, Any]:
    structured = getattr(result, "structured_content", None)
    if isinstance(structured, dict):
        return structured
    content = getattr(result, "content", result)
    if isinstance(content, tuple) and len(content) == 2 and isinstance(content[1], dict):
        return content[1]
    if isinstance(content, list) and content:
        first = content[0]
        text = getattr(first, "text", None)
        if isinstance(text, str):
            return json.loads(text)
    raise AssertionError(f"Unable to extract JSON payload from MCP result: {result!r}")


def test_workbench_api_health_sites_and_openapi() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    app = create_workbench_app(repo, registry)
    client = TestClient(app)

    health = client.get("/api/v1/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "backend": "fake", "site_count": 2}

    sites_resp = client.get("/api/v1/sites")
    assert sites_resp.status_code == 200
    sites_body = sites_resp.json()
    assert [s["profile"]["site_id"] for s in sites_body["sites"]] == [
        "nersc-perlmutter",
        "olcf-frontier-sim",
    ]
    assert sites_body["sites"][0]["status"]["state"] == "up"
    assert sites_body["sites"][1]["status"]["state"] == "up"
    assert sites_body["sites"][0]["allocations"][0]["project_id"] == "m2986"
    assert sites_body["sites"][1]["allocations"][0]["project_id"] == "lgt104"

    openapi = client.get("/openapi.json")
    assert openapi.status_code == 200
    paths = openapi.json()["paths"]
    assert "/api/v1/health" in paths
    assert "/api/v1/sites" in paths


def test_workbench_sites_isolates_unreachable_site() -> None:
    repo = FakeCatalogRepository()
    perlmutter = SiteProfile(
        site_id="nersc-perlmutter",
        facility_name="NERSC Perlmutter",
        iri_base_url="http://perlmutter-mock.local",
        default_resource_id="perlmutter",
        auth_provider="none",
    )
    broken = SiteProfile(
        site_id="olcf-frontier-sim",
        facility_name="OLCF Frontier",
        iri_base_url="http://broken-frontier.local",
        default_resource_id="frontier",
        auth_provider="none",
    )

    def broken_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("simulated network partition", request=request)

    registry = SiteRegistry(
        [perlmutter, broken],
        clients={
            "nersc-perlmutter": IRISiteClient(
                perlmutter,
                client=TestClient(create_mock_iri_app("nersc-perlmutter", "perlmutter", require_auth=False)),
                retry_backoff_seconds=0.0,
            ),
            "olcf-frontier-sim": IRISiteClient(
                broken,
                transport=httpx.MockTransport(broken_handler),
                max_retries=1,
                retry_backoff_seconds=0.0,
            ),
        },
    )
    app = create_workbench_app(repo, registry)
    client = TestClient(app)

    resp = client.get("/api/v1/sites")
    assert resp.status_code == 200
    sites = {item["profile"]["site_id"]: item for item in resp.json()["sites"]}
    assert sites["nersc-perlmutter"]["status"]["state"] == "up"
    assert sites["nersc-perlmutter"]["error"] is None
    assert sites["olcf-frontier-sim"]["status"]["state"] == "unknown"
    assert sites["olcf-frontier-sim"]["error"] is not None


def test_mcp_cfo_list_sites_persists_event_and_returns_snake_case() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    server = create_mcp_server(repo, registry)

    raw_result = asyncio.run(server.call_tool("cfo_list_sites", {"include_status": True}))
    payload = _extract_mcp_json(raw_result)
    assert [s["profile"]["site_id"] for s in payload["sites"]] == [
        "nersc-perlmutter",
        "olcf-frontier-sim",
    ]

    events = repo.list_events(source="mcp")
    assert len(events) == 1
    assert events[0].event_type == "tool_call"
    assert events[0].payload["tool"] == "cfo_list_sites"
    assert events[0].payload["site_count"] == 2


def test_cli_sites_and_doctor_offline_and_secret_scrubbing(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()

    sites_out = io.StringIO()
    rc_sites = run_cli(["sites", "--json", "--offline-mock"], registry=registry, stdout=sites_out)
    assert rc_sites == 0
    parsed_sites = json.loads(sites_out.getvalue())
    assert len(parsed_sites["sites"]) == 2

    doctor_out = io.StringIO()
    rc_doc = run_cli(
        ["doctor", "--site", "nersc-perlmutter", "--dump-redacted-schema", "--offline-mock"],
        registry=registry,
        repo=repo,
        stdout=doctor_out,
    )
    assert rc_doc == 0
    doctor_text = doctor_out.getvalue()
    assert "[PASS] site_config:" in doctor_text
    assert "[PASS] iri_status:" in doctor_text
    assert "[PASS] iri_account:" in doctor_text
    assert "[PASS] catalog_ping:" in doctor_text
    assert '"redacted_schema"' in doctor_text
    assert '"account_allocations"' in doctor_text
    assert "cosmon-service" not in doctor_text
    assert "m2986" not in doctor_text

    # Doctor returns non-zero when required auth token env var is unset (100% offline via mock ASGI client)
    from MDWFutils.cfo.mock_iri import create_mock_iri_app
    from MDWFutils.cfo.site import IRISiteClient

    auth_profile = SiteProfile(
        site_id="nersc-perlmutter",
        facility_name="NERSC Perlmutter",
        iri_base_url="https://api.iri.example.invalid",
        default_resource_id="perlmutter",
        auth_provider="globus_env",
        auth_token_env="MISSING_CFO_TOKEN",
    )
    auth_app = create_mock_iri_app("nersc-perlmutter", "perlmutter", require_auth=True)
    auth_registry = SiteRegistry(
        [auth_profile],
        clients={
            "nersc-perlmutter": IRISiteClient(
                auth_profile,
                client=TestClient(auth_app),
                retry_backoff_seconds=0.0,
            )
        },
    )
    monkeypatch.delenv("MISSING_CFO_TOKEN", raising=False)
    monkeypatch.delenv("CFO_MONGO_URL", raising=False)
    fail_out = io.StringIO()
    rc_fail = run_cli(
        ["doctor", "--site", "nersc-perlmutter"],
        registry=auth_registry,
        stdout=fail_out,
    )
    assert rc_fail == 1
    assert "[FAIL] auth_env:" in fail_out.getvalue()
    assert "[PASS] iri_status:" in fail_out.getvalue()
    assert "[FAIL] iri_account:" in fail_out.getvalue()

    # Malformed site YAML renders a clean doctor checklist instead of crashing with ValidationError
    bad_cfg = tmp_path / "bad_sites.yaml"
    bad_cfg.write_text("sites:\n  - site_id: incomplete-only\n", encoding="utf-8")
    bad_out = io.StringIO()
    rc_bad = run_cli(
        ["doctor", "--site", "incomplete-only", "--site-config", str(bad_cfg)],
        stdout=bad_out,
    )
    assert rc_bad == 1
    assert "[FAIL] site_config:" in bad_out.getvalue()

    # Doctor resolves MongoDB with ensure_indexes=False so it never mutates indexes before ping()
    init_calls: list[dict[str, object]] = []

    class _StubMongoRepo:
        backend_name = "mongodb"

        def __init__(self, url: str, *, ensure_indexes: bool = True) -> None:
            init_calls.append({"url": url, "ensure_indexes": ensure_indexes})

        def ping(self) -> bool:
            return True

    import MDWFutils.backends.mongo_catalog as mongo_mod

    monkeypatch.setattr(mongo_mod, "MongoCatalogRepository", _StubMongoRepo)
    monkeypatch.setenv("CFO_MONGO_URL", "mongodb://example.invalid/cfo")
    mongo_out = io.StringIO()
    rc_mongo = run_cli(
        ["doctor", "--site", "nersc-perlmutter", "--offline-mock"],
        registry=registry,
        stdout=mongo_out,
    )
    assert rc_mongo == 0
    assert init_calls == [{"url": "mongodb://example.invalid/cfo", "ensure_indexes": False}]
    assert "[PASS] catalog_ping: backend=mongodb" in mongo_out.getvalue()


def test_default_static_dir_honors_cfo_static_dir_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from MDWFutils.cfo.cli import _default_static_dir

    custom_dist = tmp_path / "spin-dist"
    custom_dist.mkdir()
    monkeypatch.setenv("CFO_STATIC_DIR", str(custom_dist))
    assert _default_static_dir() == custom_dist


def test_mongo_catalog_stores_native_utc_datetime_and_sorts_chronologically(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import MDWFutils.backends.mongo_catalog as mongo_mod

    inserted_docs: list[dict[str, Any]] = []

    class _FakeCursor:
        def __init__(self, docs: list[dict[str, Any]]) -> None:
            self._docs = list(docs)

        def sort(self, keys: list[tuple[str, int]]) -> _FakeCursor:
            for field, direction in reversed(keys):
                self._docs.sort(key=lambda d: d[field], reverse=(direction < 0))
            return self

        def limit(self, n: int) -> _FakeCursor:
            self._docs = self._docs[:n]
            return self

        def __iter__(self):
            return iter(self._docs)

    class _FakeCollection:
        def create_index(self, *args: Any, **kwargs: Any) -> str:
            return "idx"

        def insert_one(self, doc: dict[str, Any]) -> None:
            # Simulate MongoDB BSON millisecond truncation on created_at while preserving int64 created_at_us.
            stored = dict(doc)
            dt = stored["created_at"]
            stored["created_at"] = dt.replace(microsecond=(dt.microsecond // 1000) * 1000)
            inserted_docs.append(stored)

        def find(self, query: dict[str, Any], projection: dict[str, Any]) -> _FakeCursor:
            matched = [d for d in inserted_docs if all(d.get(k) == v for k, v in query.items())]
            return _FakeCursor(matched)

    class _FakeDb:
        cfo_events = _FakeCollection()

    class _FakeClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def get_database(self) -> _FakeDb:
            return _FakeDb()

        def close(self) -> None:
            return None

    created_clients: list[_FakeClient] = []

    def _factory(*args: Any, **kwargs: Any) -> _FakeClient:
        client = _FakeClient(*args, **kwargs)
        created_clients.append(client)
        return client

    monkeypatch.setattr(mongo_mod, "MongoClient", _factory)
    repo = mongo_mod.MongoCatalogRepository("mongodb://example.invalid/cfo", ensure_indexes=False)
    assert created_clients[0].kwargs.get("tz_aware") is True

    # Two events within the SAME millisecond where the older event has a lexicographically larger event_id
    ev_older = EventRecord(
        event_id="zzz-older",
        source="mcp",
        event_type="ping",
        created_at=datetime(2026, 12, 18, 12, 0, 0, 100100, tzinfo=timezone.utc),
    )
    ev_newer = EventRecord(
        event_id="aaa-newer",
        source="mcp",
        event_type="ping",
        created_at=datetime(2026, 12, 18, 12, 0, 0, 100900, tzinfo=timezone.utc),
    )
    assert repo.ingest_events([ev_older, ev_newer]) == 2
    assert isinstance(inserted_docs[0]["created_at"], datetime)
    assert inserted_docs[0]["created_at"].tzinfo == timezone.utc

    listed = repo.list_events(source="mcp", limit=2)
    assert [ev.event_id for ev in listed] == ["aaa-newer", "zzz-older"]
    assert listed[0].created_at == ev_newer.created_at
    assert listed[1].created_at == ev_older.created_at


@pytest.mark.integration
def test_mongo_catalog_repository_contract() -> None:
    mongo_url = os.getenv("CFO_TEST_MONGO_URL", "").strip()
    if not mongo_url:
        pytest.skip("Set CFO_TEST_MONGO_URL to run live MongoCatalogRepository integration tests.")

    from MDWFutils.backends.mongo_catalog import MongoCatalogRepository

    db_name = f"cfo_test_{uuid.uuid4().hex[:8]}"
    repo = MongoCatalogRepository(mongo_url, database_name=db_name)
    try:
        assert repo.ping() is True
        ev_old = EventRecord(
            event_id=f"int-old-{uuid.uuid4().hex}",
            source="mcp",
            event_type="integration_ping",
            created_at=datetime(2026, 12, 18, 12, 0, 0, 0, tzinfo=timezone.utc),
        )
        ev_new = EventRecord(
            event_id=f"int-new-{uuid.uuid4().hex}",
            source="mcp",
            event_type="integration_ping",
            created_at=datetime(2026, 12, 18, 12, 0, 0, 100000, tzinfo=timezone.utc),
        )
        assert repo.ingest_events([ev_old, ev_new]) == 2
        assert repo.ingest_events([ev_old]) == 0
        listed = repo.list_events(source="mcp", limit=5)
        assert [item.event_id for item in listed[:2]] == [ev_new.event_id, ev_old.event_id]
    finally:
        repo.client.drop_database(db_name)
        repo.close()
