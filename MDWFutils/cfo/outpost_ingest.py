"""Vendor-neutral Outpost HTTPS client for pushing .cfo_spool/ events."""

from __future__ import annotations

import os
import time
from collections.abc import Sequence
from typing import Any, Optional

import httpx

from .catalog import EventRecord
from .exceptions import IRIAuthError, IRIRequestError, scrub_secrets

_RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})


class OutpostIngestClient:
    """Pushes EventRecord batches to POST /api/v1/ingest/events over authenticated HTTPS."""

    def __init__(
        self,
        workbench_base_url: str,
        *,
        token_env: str = "CFO_INGEST_TOKEN",
        client: Optional[httpx.Client] = None,
        transport: Optional[httpx.BaseTransport] = None,
        timeout_seconds: float = 10.0,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.2,
    ) -> None:
        self.workbench_base_url = workbench_base_url.rstrip("/")
        self.token_env = token_env
        self.max_retries = max(1, max_retries)
        self.retry_backoff_seconds = max(0.0, retry_backoff_seconds)
        if client is not None:
            self._client = client
            self._owns_client = False
        else:
            self._client = httpx.Client(
                base_url=self.workbench_base_url,
                transport=transport,
                timeout=timeout_seconds,
            )
            self._owns_client = True

    def __repr__(self) -> str:
        return (
            f"OutpostIngestClient(workbench_base_url={self.workbench_base_url!r}, "
            f"token_env={self.token_env!r})"
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> OutpostIngestClient:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def push_events(self, events: Sequence[EventRecord]) -> dict[str, int]:
        """Push EventRecords to the Workbench ingest API with bounded retries."""
        token = os.getenv(self.token_env, "").strip()
        if not token:
            raise IRIAuthError(
                f"Missing Outpost ingest bearer token in environment variable {self.token_env!r}.",
                url="/api/v1/ingest/events",
            )
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {token}",
        }
        payload = {"events": [event.model_dump(mode="json") for event in events]}
        secrets = (token,)

        for attempt in range(self.max_retries):
            try:
                response = self._client.post(
                    "/api/v1/ingest/events",
                    headers=headers,
                    json=payload,
                )
            except httpx.TransportError as exc:
                if attempt + 1 < self.max_retries:
                    if self.retry_backoff_seconds > 0:
                        time.sleep(self.retry_backoff_seconds * (2**attempt))
                    continue
                raise IRIRequestError(
                    f"Transport error pushing ingest events: {scrub_secrets(str(exc), secrets)}",
                    url="/api/v1/ingest/events",
                    secrets=secrets,
                ) from None

            status = response.status_code
            if status in _RETRYABLE_STATUS_CODES and attempt + 1 < self.max_retries:
                if self.retry_backoff_seconds > 0:
                    time.sleep(self.retry_backoff_seconds * (2**attempt))
                continue

            redacted_body = scrub_secrets(response.text, secrets)[:300]
            if status in (401, 403):
                raise IRIAuthError(
                    f"Outpost ingest authentication failed (HTTP {status}): {redacted_body}",
                    status_code=status,
                    url=str(response.url),
                    secrets=secrets,
                )
            if status >= 400:
                raise IRIRequestError(
                    f"Outpost ingest request failed (HTTP {status}): {redacted_body}",
                    status_code=status,
                    url=str(response.url),
                    secrets=secrets,
                )

            data = response.json()
            return {
                "ingested": int(data.get("ingested", 0)),
                "duplicates": int(data.get("duplicates", 0)),
            }

        raise IRIRequestError(
            "Outpost ingest exhausted retries.",
            url="/api/v1/ingest/events",
            secrets=secrets,
        )
