"""Typed exception hierarchy and secret-scrubbing helpers for CFO."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Optional

_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE)
_AUTH_HEADER_RE = re.compile(
    r"(Authorization['\"]?\s*[:=]\s*['\"]?)(?:Bearer\s+)?[^\s,'\"\}]+",
    re.IGNORECASE,
)


def scrub_secrets(text: str, secrets: Iterable[Optional[str]] = ()) -> str:
    """Return text with bearer tokens, Authorization values, and explicit secrets redacted."""
    redacted = _BEARER_RE.sub(r"\1[REDACTED]", text)
    redacted = _AUTH_HEADER_RE.sub(r"\1[REDACTED]", redacted)
    for secret in secrets:
        if secret and len(secret) >= 4:
            redacted = redacted.replace(secret, "[REDACTED]")
    return redacted


class CFOError(Exception):
    """Base exception for all Cross-Facility Orchestrator errors."""


class IRIRequestError(CFOError):
    """Raised when an IRI Facility API v2 HTTP request fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: Optional[int] = None,
        url: str = "",
        secrets: Iterable[Optional[str]] = (),
    ) -> None:
        safe_message = scrub_secrets(message, secrets)
        safe_url = scrub_secrets(url, secrets)
        super().__init__(safe_message)
        self.status_code = status_code
        self.url = safe_url

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}({str(self)!r}, "
            f"status_code={self.status_code!r}, url={self.url!r})"
        )


class IRIAuthError(IRIRequestError):
    """Raised when bearer authentication fails or credentials are missing."""


class IdempotencyConflictError(IRIRequestError):
    """Raised when an Idempotency-Key collides with a different request payload."""


class StagingLimitError(CFOError):
    """Raised when a staged payload exceeds the IRI small-file limit."""


class PathTraversalError(CFOError):
    """Raised when a remote path attempts to escape a configured storage root."""


class CompatibilityMismatchError(CFOError):
    """Raised when a dataset, build, and workflow pack are incompatible."""


class SubmitGuardrailError(CFOError):
    """Raised when job submission is attempted without explicit guardrails."""


class CatalogConflictError(CFOError):
    """Raised when a catalog state transition or uniqueness invariant fails."""
