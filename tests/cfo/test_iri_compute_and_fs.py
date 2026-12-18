"""Offline tests for IRI v2 compute, filesystem, and task operations."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.exceptions import IRIAuthError, IRIRequestError, IdempotencyConflictError
from MDWFutils.cfo.iri_mapping import (
    build_iri_job_payload,
    normalize_job_state,
    parse_job_handle,
    parse_job_status,
    route_for,
)
from MDWFutils.cfo.jobs import CanonicalJobSpec, JobHandle, JobState, ResourceRequest
from MDWFutils.cfo.mock_iri import create_mock_iri_app
from MDWFutils.cfo.site import IRISiteClient, SiteProfile


def _make_profile(*, auth_provider: str = "globus_env", auth_token_env: str | None = "TEST_IRI_TOKEN") -> SiteProfile:
    return SiteProfile(
        site_id="nersc-perlmutter",
        facility_name="NERSC Perlmutter",
        iri_base_url="https://api.iri.example.invalid",
        default_resource_id="perlmutter",
        auth_provider=auth_provider,  # type: ignore[arg-type]
        auth_token_env=auth_token_env,
        storage_roots={"scratch": "/pscratch/sd/cosmon"},
        capabilities=frozenset({"status", "account", "compute", "filesystem", "task"}),
    )


def _make_spec(*, arguments: list[str] | None = None) -> CanonicalJobSpec:
    return CanonicalJobSpec(
        job_kind="benchmark",
        pack_name="usqcd-benchmark",
        site_id="nersc-perlmutter",
        resource_id="perlmutter",
        executable="/bin/bash",
        arguments=arguments or ["/pscratch/sd/cosmon/run/run_benchmark.sh"],
        working_dir="/pscratch/sd/cosmon/run",
        environment={"CFO_SPOOL_DIR": "/pscratch/sd/cosmon/run/.cfo_spool"},
        resources=ResourceRequest(
            nodes=2,
            gpus_per_node=4,
            cpus_per_task=4,
            walltime_minutes=30,
            queue_or_qos="regular",
            account="m2986",
            constraint="gpu",
        ),
        stdout_path="/pscratch/sd/cosmon/run/stdout.log",
        stderr_path="/pscratch/sd/cosmon/run/stderr.log",
        spool_dir="/pscratch/sd/cosmon/run/.cfo_spool",
        metadata={"operation_id": "op-test-01"},
    )


def test_iri_v2_compute_fs_task_routes_and_hal_links() -> None:
    assert route_for("compute_submit", resource_id="perlmutter") == (
        "POST",
        "/api/v2/compute/job/perlmutter",
    )
    assert route_for("compute_status", resource_id="perlmutter", job_id="123") == (
        "GET",
        "/api/v2/compute/status/perlmutter/123",
    )
    assert route_for("compute_status_batch", resource_id="perlmutter") == (
        "POST",
        "/api/v2/compute/status/perlmutter",
    )
    assert route_for("compute_cancel", resource_id="perlmutter", job_id="123") == (
        "DELETE",
        "/api/v2/compute/cancel/perlmutter/123",
    )
    assert route_for("filesystem_upload", resource_id="perlmutter") == (
        "POST",
        "/api/v2/filesystem/upload/perlmutter",
    )
    assert route_for("filesystem_tail", resource_id="perlmutter") == (
        "POST",
        "/api/v2/filesystem/tail/perlmutter",
    )
    assert route_for("filesystem_ls", resource_id="perlmutter") == (
        "POST",
        "/api/v2/filesystem/ls/perlmutter",
    )
    assert route_for("filesystem_stat", resource_id="perlmutter") == (
        "POST",
        "/api/v2/filesystem/stat/perlmutter",
    )
    assert route_for("filesystem_download", resource_id="perlmutter") == (
        "POST",
        "/api/v2/filesystem/download/perlmutter",
    )
    assert route_for("task_status", task_id="task-99") == ("GET", "/api/v2/task/task-99")

    hal = {"_links": {"iri:submit-job": {"href": "/api/v2/custom/{resource_id}/submit"}}}
    assert route_for("compute_submit", links=hal, resource_id="frontier") == (
        "POST",
        "/api/v2/custom/frontier/submit",
    )


def test_iri_mapping_pure_job_translators() -> None:
    spec = _make_spec()
    payload = build_iri_job_payload(spec)
    assert payload["executable"] == "/bin/bash"
    assert payload["directory"] == "/pscratch/sd/cosmon/run"
    assert payload["attributes"]["node_count"] == 2
    assert payload["attributes"]["duration"] == 1800
    assert payload["metadata"]["spool_dir"] == "/pscratch/sd/cosmon/run/.cfo_spool"

    assert normalize_job_state("PD") == JobState.PENDING
    assert normalize_job_state("QUEUED") == JobState.QUEUED
    assert normalize_job_state("R") == JobState.RUNNING
    assert normalize_job_state("CG") == JobState.COMPLETING
    assert normalize_job_state("CD") == JobState.COMPLETED
    assert normalize_job_state("NODE_FAIL") == JobState.FAILED
    assert normalize_job_state("CANCELED") == JobState.CANCELLED
    assert normalize_job_state("TO") == JobState.TIMEOUT
    assert normalize_job_state("mystery") == JobState.UNKNOWN

    handle = parse_job_handle(
        "nersc-perlmutter",
        "perlmutter",
        "op-test-01",
        "idem-abc",
        {"id": "pm-001", "submitted_at": "2026-12-18T12:00:00Z"},
    )
    assert handle.facility_job_id == "pm-001"
    assert handle.submitted_at == datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)

    snapshot = parse_job_status(
        handle,
        {
            "status": {
                "state": "SUCCEEDED",
                "exit_code": 0,
                "started_at": "2026-12-18T12:01:00Z",
                "ended_at": "2026-12-18T12:02:00Z",
            }
        },
    )
    assert snapshot.state == JobState.COMPLETED
    assert snapshot.exit_code == 0
    assert snapshot.native_state == "SUCCEEDED"
    assert snapshot.ended_at == datetime(2026, 12, 18, 12, 2, 0, tzinfo=timezone.utc)


def test_iri_client_compute_idempotency_and_cancel_against_mock_app(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    secret = "iri-compute-secret-token-xyz"
    monkeypatch.setenv("TEST_IRI_TOKEN", secret)

    app = create_mock_iri_app(
        "nersc-perlmutter",
        "perlmutter",
        require_auth=True,
        expected_token=secret,
        root_dir=tmp_path,
        auto_complete_after_polls=2,
    )
    client = IRISiteClient(_make_profile(), client=TestClient(app), retry_backoff_seconds=0.0)

    spec = _make_spec()
    idem_key = "idem-compute-001"
    handle1 = client.submit_job(spec, idem_key)
    handle2 = client.submit_job(spec, idem_key)
    assert handle1.facility_job_id == handle2.facility_job_id

    # Reusing same Idempotency-Key with different payload triggers HTTP 422 -> IdempotencyConflictError
    changed_spec = _make_spec(arguments=["/pscratch/sd/cosmon/run/different.sh"])
    with pytest.raises(IdempotencyConflictError) as conflict_exc:
        client.submit_job(changed_spec, idem_key)
    assert conflict_exc.value.status_code == 422
    assert secret not in str(conflict_exc.value)

    # First poll moves QUEUED -> RUNNING, second poll moves RUNNING -> COMPLETED + emits spool
    snap1 = client.get_job_status(handle1)
    assert snap1.state == JobState.RUNNING
    snap2 = client.get_job_status(handle1)
    assert snap2.state == JobState.COMPLETED
    assert snap2.exit_code == 0

    batch = client.get_batch_job_statuses(job_ids=[handle1.facility_job_id])
    assert len(batch) == 1
    assert batch[0]["status"]["state"] == "COMPLETED"

    # Submit a second job and cancel it before completion
    handle_cancel = client.submit_job(changed_spec, "idem-compute-002")
    cancelled = client.cancel_job(handle_cancel)
    assert cancelled.state == JobState.CANCELLED

    # Missing token raises IRIAuthError
    monkeypatch.delenv("TEST_IRI_TOKEN", raising=False)
    with pytest.raises(IRIAuthError):
        client.get_job_status(handle1)


def test_iri_client_filesystem_and_async_task_polling(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    secret = "iri-fs-secret-token-abc"
    monkeypatch.setenv("TEST_IRI_TOKEN", secret)

    app = create_mock_iri_app(
        "nersc-perlmutter",
        "perlmutter",
        require_auth=True,
        expected_token=secret,
        root_dir=tmp_path,
    )
    client = IRISiteClient(_make_profile(), client=TestClient(app), retry_backoff_seconds=0.0)

    staged = client.stage_file(
        "/pscratch/sd/cosmon/run/benchmark_input.json",
        json.dumps({"code_name": "grid"}).encode("utf-8"),
        mode="0644",
    )
    assert staged == "/pscratch/sd/cosmon/run/benchmark_input.json"

    entries = client.list_dir("/pscratch/sd/cosmon/run")
    assert [e["name"] for e in entries] == ["benchmark_input.json"]

    tail = client.read_file_tail("/pscratch/sd/cosmon/run/benchmark_input.json", max_bytes=1024)
    assert json.loads(tail) == {"code_name": "grid"}

    stat_info = client.stat_file("/pscratch/sd/cosmon/run/benchmark_input.json")
    assert stat_info["exists"] is True

    downloaded = client.download_file("/pscratch/sd/cosmon/run/benchmark_input.json")
    assert json.loads(downloaded.decode("utf-8")) == {"code_name": "grid"}

    # Missing file tail task fails cleanly with IRIRequestError
    with pytest.raises(IRIRequestError):
        client.read_file_tail("/pscratch/sd/cosmon/run/missing.log")


def test_iri_client_poll_task_waits_for_completion_via_mock_transport() -> None:
    polls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal polls
        if request.url.path == "/api/v2/task/task-42":
            polls += 1
            if polls < 3:
                return httpx.Response(200, json={"task_id": "task-42", "status": "running"})
            return httpx.Response(
                200,
                json={"task_id": "task-42", "status": "completed", "result": {"ok": True}},
            )
        return httpx.Response(404, json={"detail": "not found"})

    client = IRISiteClient(
        _make_profile(auth_provider="none", auth_token_env=None),
        transport=httpx.MockTransport(handler),
        retry_backoff_seconds=0.0,
    )
    result = client.poll_task("task-42", max_polls=5, poll_interval_seconds=0.0)
    assert polls == 3
    assert result["status"] == "completed"
    assert result["result"] == {"ok": True}

    handle = JobHandle(
        operation_id="op-x",
        site_id="nersc-perlmutter",
        resource_id="perlmutter",
        facility_job_id="123",
        idempotency_key="k",
        submitted_at=datetime.now(timezone.utc),
    )
    assert handle.facility_job_id == "123"


def test_failed_filesystem_task_does_not_leak_upstream_tokens_or_detail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    leaked_secret = "opaque-access-token-value-98765"
    monkeypatch.setenv("TEST_IRI_TOKEN", leaked_secret)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/api/v2/filesystem/upload/"):
            return httpx.Response(
                200,
                json={
                    "task_id": "task-leak-1",
                    "status": "failed",
                    "error": {"access_token": leaked_secret, "detail": "/internal/facility/path"},
                },
            )
        if request.url.path == "/api/v2/task/task-leak-2":
            return httpx.Response(
                200,
                json={
                    "task_id": "task-leak-2",
                    "status": "failed",
                    "detail": f"upstream crash token={leaked_secret} path=/var/secret",
                },
            )
        return httpx.Response(404)

    client = IRISiteClient(
        _make_profile(),
        transport=httpx.MockTransport(handler),
        retry_backoff_seconds=0.0,
    )

    with pytest.raises(IRIRequestError) as exc_immediate:
        client.stage_file("/pscratch/sd/cosmon/run/a.json", b"{}")
    assert leaked_secret not in str(exc_immediate.value)
    assert "/internal/facility/path" not in str(exc_immediate.value)

    with pytest.raises(IRIRequestError) as exc_polled:
        client.poll_task("task-leak-2", max_polls=2, poll_interval_seconds=0.0)
    assert leaked_secret not in str(exc_polled.value)
    assert "/var/secret" not in str(exc_polled.value)


def test_mock_iri_concurrent_idempotency_key_is_atomic() -> None:
    app = create_mock_iri_app("nersc-perlmutter", "perlmutter", require_auth=False)
    api = TestClient(app)
    body = {"executable": "/bin/bash", "arguments": ["run.sh"], "directory": "/pscratch/sd/cosmon/r1"}

    def _submit(_: int) -> tuple[int, str]:
        resp = api.post(
            "/api/v2/compute/job/perlmutter",
            json=body,
            headers={"Idempotency-Key": "concurrent-key-001"},
        )
        return resp.status_code, resp.json().get("job_id", "")

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_submit, range(12)))

    assert all(status == 200 for status, _ in results)
    job_ids = {jid for _, jid in results}
    assert len(job_ids) == 1
    assert len(app.state.mock_jobs) == 1
