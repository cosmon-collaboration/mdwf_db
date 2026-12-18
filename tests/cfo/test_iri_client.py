"""Offline tests for IRISiteClient using TestClient and httpx.MockTransport."""

from __future__ import annotations

import httpx
import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.exceptions import IRIAuthError, IRIRequestError, IdempotencyConflictError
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
    )


def test_iri_client_against_mock_iri_asgi_app(monkeypatch: pytest.MonkeyPatch) -> None:
    secret_token = "super-secret-globus-token-999"
    mock_app = create_mock_iri_app(
        "nersc-perlmutter",
        "perlmutter",
        require_auth=True,
        expected_token=secret_token,
    )
    profile = _make_profile()
    client = IRISiteClient(
        profile,
        client=TestClient(mock_app),
        retry_backoff_seconds=0.0,
    )

    # Public status route works without token
    monkeypatch.delenv("TEST_IRI_TOKEN", raising=False)
    status = client.get_resource_status()
    assert status.site_id == "nersc-perlmutter"
    assert status.resource_id == "perlmutter"
    assert status.state == "up"

    # Missing token raises IRIAuthError on account endpoint
    with pytest.raises(IRIAuthError) as missing_exc:
        client.get_allocations()
    assert "TEST_IRI_TOKEN" in str(missing_exc.value)

    # Invalid token raises IRIAuthError and never leaks token value
    bad_secret = "wrong-secret-token-leak-check"
    monkeypatch.setenv("TEST_IRI_TOKEN", bad_secret)
    with pytest.raises(IRIAuthError) as auth_exc:
        client.get_allocations()
    assert bad_secret not in str(auth_exc.value)
    assert bad_secret not in repr(auth_exc.value)
    assert bad_secret not in repr(client)

    # Valid token succeeds
    monkeypatch.setenv("TEST_IRI_TOKEN", secret_token)
    allocs = client.get_allocations()
    assert len(allocs) == 1
    assert allocs[0].project_id == "m2986"
    assert allocs[0].allocated_hours == 120000.0
    assert allocs[0].balance_hours == 76750.0


def test_iri_client_retries_503_and_does_not_retry_401_or_422(monkeypatch: pytest.MonkeyPatch) -> None:
    secret_token = "retry-secret-token-456"
    monkeypatch.setenv("TEST_IRI_TOKEN", secret_token)

    attempts = 0

    def flaky_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(503, json={"detail": "temporarily unavailable"})
        return httpx.Response(
            200,
            json={
                "id": "perlmutter",
                "state": "up",
                "incidents": [],
            },
        )

    flaky_client = IRISiteClient(
        _make_profile(auth_provider="none", auth_token_env=None),
        transport=httpx.MockTransport(flaky_handler),
        max_retries=3,
        retry_backoff_seconds=0.0,
    )
    status = flaky_client.get_resource_status()
    assert status.state == "up"
    assert attempts == 3

    # Always-503 exhausts max_retries and raises IRIRequestError
    fail_attempts = 0

    def always_503(request: httpx.Request) -> httpx.Response:
        nonlocal fail_attempts
        fail_attempts += 1
        return httpx.Response(503, json={"detail": "down"})

    exhaust_client = IRISiteClient(
        _make_profile(auth_provider="none", auth_token_env=None),
        transport=httpx.MockTransport(always_503),
        max_retries=3,
        retry_backoff_seconds=0.0,
    )
    with pytest.raises(IRIRequestError) as exc_503:
        exhaust_client.get_resource_status()
    assert exc_503.value.status_code == 503
    assert fail_attempts == 3

    # 401 fails immediately without retry and scrubs secret token
    auth_attempts = 0

    def fail_401(request: httpx.Request) -> httpx.Response:
        nonlocal auth_attempts
        auth_attempts += 1
        return httpx.Response(
            401,
            text=f"Rejected Authorization: Bearer {secret_token}",
        )

    auth_client = IRISiteClient(
        _make_profile(),
        transport=httpx.MockTransport(fail_401),
        max_retries=3,
        retry_backoff_seconds=0.0,
    )
    with pytest.raises(IRIAuthError) as exc_401:
        auth_client.get_allocations()
    assert auth_attempts == 1
    assert exc_401.value.status_code == 401
    assert secret_token not in str(exc_401.value)
    assert secret_token not in repr(exc_401.value)

    # 422 fails immediately without retry
    conflict_attempts = 0

    def fail_422(request: httpx.Request) -> httpx.Response:
        nonlocal conflict_attempts
        conflict_attempts += 1
        return httpx.Response(422, json={"detail": "idempotency mismatch"})

    conflict_client = IRISiteClient(
        _make_profile(),
        transport=httpx.MockTransport(fail_422),
        max_retries=3,
        retry_backoff_seconds=0.0,
    )
    with pytest.raises(IdempotencyConflictError) as exc_422:
        conflict_client.request_json("POST", "/api/v2/compute/job/perlmutter", require_auth=True)
    assert conflict_attempts == 1
    assert exc_422.value.status_code == 422


def test_iri_client_blocks_cross_origin_and_downgraded_hal_links(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret_token = "hal-origin-secret-token-777"
    monkeypatch.setenv("TEST_IRI_TOKEN", secret_token)
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if request.url.path.startswith("/api/v2/status/resources/"):
            return httpx.Response(
                200,
                json={
                    "id": "perlmutter",
                    "state": "up",
                    "_links": {
                        "iri:projects": {"href": "http://evil.example.invalid/steal"},
                    },
                },
            )
        return httpx.Response(200, json=[])

    client = IRISiteClient(
        _make_profile(),
        transport=httpx.MockTransport(handler),
        retry_backoff_seconds=0.0,
    )
    assert client.get_resource_status().state == "up"
    with pytest.raises(IRIAuthError):
        client.get_allocations()
    assert len(seen_urls) == 1
    assert all("evil.example.invalid" not in u for u in seen_urls)


def test_iri_client_scrubs_split_truncated_token_and_transport_tracebacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import traceback

    secret_token = "tok-split-boundary-supersecret-9876543210"
    monkeypatch.setenv("TEST_IRI_TOKEN", secret_token)

    def echo_at_boundary(request: httpx.Request) -> httpx.Response:
        body = ("x" * 290) + secret_token + " trailing"
        return httpx.Response(401, text=body)

    client_401 = IRISiteClient(
        _make_profile(),
        transport=httpx.MockTransport(echo_at_boundary),
        retry_backoff_seconds=0.0,
    )
    with pytest.raises(IRIAuthError) as exc_401:
        client_401.get_allocations()
    assert "tok-split-boundary" not in str(exc_401.value)
    assert "[REDACTED]" in str(exc_401.value)

    def raising_transport(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"failed with Authorization: Bearer {secret_token}", request=request)

    client_err = IRISiteClient(
        _make_profile(),
        transport=httpx.MockTransport(raising_transport),
        max_retries=1,
        retry_backoff_seconds=0.0,
    )
    try:
        client_err.get_allocations()
    except IRIRequestError as exc:
        formatted = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        assert secret_token not in str(exc)
        assert secret_token not in formatted
        assert exc.__cause__ is None
    else:
        pytest.fail("Expected IRIRequestError")
