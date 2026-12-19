"""Storage tier, staging plan, and path-containment services for CFO."""

from __future__ import annotations

import base64
import binascii
import hashlib
import posixpath
from collections.abc import Sequence
from datetime import datetime, timezone
from enum import Enum
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from .amsc_publish import (
    build_amsc_publish_preview as _build_amsc_publish_preview,
    collect_dataset_publish_context,
    collect_registry_storage_roots,
    export_amsc_bundle as _export_amsc_bundle,
)
from .exceptions import CFOError, PathTraversalError, StagingLimitError

if TYPE_CHECKING:
    from .catalog import BenchmarkRecord, BuildRecord, DatasetRecord, OperationRecord
    from .site import SiteClient, SiteProfile

__all__ = [
    "MAX_IRI_STAGE_BYTES",
    "StageItem",
    "StagingPlan",
    "StorageLocation",
    "StorageStagingService",
    "StorageTier",
    "collect_dataset_publish_context",
    "collect_registry_storage_roots",
    "ensure_utc_datetime",
    "resolve_remote_path",
]

MAX_IRI_STAGE_BYTES = 4 * 1024 * 1024


def ensure_utc_datetime(value: datetime) -> datetime:
    """Enforce timezone-aware timestamps and normalize non-UTC offsets to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware (UTC); naive datetimes are not allowed.")
    return value.astimezone(timezone.utc)


class StorageTier(str, Enum):
    """Canonical cross-facility storage tiers."""

    SCRATCH = "SCRATCH"
    PROJECT = "PROJECT"
    ARCHIVE = "ARCHIVE"
    OBJECT = "OBJECT"
    AMSC_PUBLIC = "AMSC_PUBLIC"


class StorageLocation(BaseModel):
    """Facility-scoped storage location referencing a configured site storage root."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    site_id: str = Field(..., min_length=1)
    tier: StorageTier
    uri: str = Field(..., min_length=1)
    root_relative_path: str = ""
    access_mode: Literal["rw", "ro"] = "rw"
    is_primary: bool = False


class StageItem(BaseModel):
    """Small file payload staged over IRI v2 filesystem APIs."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    relative_path: str = Field(..., min_length=1)
    content_base64: str
    sha256: str = Field(..., min_length=1)
    byte_size: int = Field(..., ge=0)
    mode: str = Field(default="0644", min_length=1)
    kind: Literal["input", "script", "manifest", "source"] = "input"

    @classmethod
    def from_bytes(
        cls,
        relative_path: str,
        data: bytes,
        mode: str = "0644",
        kind: Literal["input", "script", "manifest", "source"] = "input",
    ) -> StageItem:
        """Construct a StageItem from raw bytes, computing SHA-256 and byte_size."""
        return cls(
            relative_path=relative_path,
            content_base64=base64.b64encode(data).decode("ascii"),
            sha256=hashlib.sha256(data).hexdigest(),
            byte_size=len(data),
            mode=mode,
            kind=kind,
        )

    def decode_bytes(self) -> bytes:
        """Decode base64 payload bytes and verify integrity."""
        try:
            raw = base64.b64decode(self.content_base64.encode("ascii"), validate=True)
        except (binascii.Error, UnicodeEncodeError) as exc:
            raise CFOError(f"Invalid base64 payload for StageItem {self.relative_path!r}") from exc
        if len(raw) != self.byte_size:
            raise CFOError(
                f"StageItem byte_size mismatch for {self.relative_path!r}: "
                f"expected {self.byte_size}, got {len(raw)}"
            )
        actual_sha = hashlib.sha256(raw).hexdigest()
        if actual_sha != self.sha256:
            raise CFOError(f"StageItem sha256 mismatch for {self.relative_path!r}")
        return raw


class StagingPlan(BaseModel):
    """Collection of small files to stage into a target StorageLocation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    site_id: str = Field(..., min_length=1)
    target_location: StorageLocation
    small_files: list[StageItem] = Field(default_factory=list)


def _validate_relative_segment(raw_path: str, *, allow_empty: bool = False) -> str:
    if "\x00" in raw_path or "\\" in raw_path:
        raise PathTraversalError(f"Invalid path characters in remote path: {raw_path!r}")
    stripped = raw_path.strip()
    if not stripped:
        if allow_empty:
            return ""
        raise PathTraversalError("Remote relative_path must not be empty.")
    posix = PurePosixPath(stripped)
    if posix.is_absolute() or stripped.startswith("/"):
        raise PathTraversalError(f"Absolute paths are not allowed for staging: {raw_path!r}")
    if ".." in posix.parts:
        raise PathTraversalError(f"Parent traversal '..' is not allowed: {raw_path!r}")
    cleaned = posixpath.normpath(stripped)
    if cleaned in ("", "."):
        if allow_empty:
            return ""
        raise PathTraversalError(f"Invalid relative_path {raw_path!r}")
    if cleaned == ".." or cleaned.startswith("../"):
        raise PathTraversalError(f"Parent traversal '..' is not allowed: {raw_path!r}")
    return cleaned


def resolve_remote_path(
    site: SiteProfile,
    location: StorageLocation,
    relative_path: str,
) -> str:
    """Resolve a remote file path within a site's configured storage root without escaping."""
    if location.site_id != site.site_id:
        raise PathTraversalError(
            f"StorageLocation site_id {location.site_id!r} does not match site {site.site_id!r}."
        )
    tier_key = location.tier.value.lower()
    raw_root = site.storage_roots.get(tier_key)
    if not raw_root:
        raise PathTraversalError(
            f"Site {site.site_id!r} has no configured storage root for tier {tier_key!r}."
        )

    norm_root = posixpath.normpath(raw_root.strip())
    if not norm_root.startswith("/"):
        raise PathTraversalError(
            f"Configured storage root for {site.site_id!r}/{tier_key!r} must be absolute: {raw_root!r}"
        )

    loc_rel = _validate_relative_segment(location.root_relative_path, allow_empty=True)
    file_rel = _validate_relative_segment(relative_path, allow_empty=False)

    combined = posixpath.join(norm_root, loc_rel, file_rel) if loc_rel else posixpath.join(norm_root, file_rel)
    resolved = posixpath.normpath(combined)

    root_prefix = "/" if norm_root == "/" else norm_root.rstrip("/") + "/"
    if not resolved.startswith(root_prefix):
        raise PathTraversalError(
            f"Resolved path {resolved!r} escapes storage root {norm_root!r}."
        )
    return resolved


class StorageStagingService:
    """Validates small-file staging limits and path containment before IRI v2 upload."""

    MAX_IRI_STAGE_BYTES = MAX_IRI_STAGE_BYTES

    @staticmethod
    def resolve_remote_path(
        site: SiteProfile,
        location: StorageLocation,
        relative_path: str,
    ) -> str:
        """Resolve a remote path under the configured site storage root."""
        return resolve_remote_path(site, location, relative_path)

    def validate_item(self, item: StageItem) -> bytes:
        """Decode and validate StageItem size <= MAX_IRI_STAGE_BYTES."""
        if item.byte_size > self.MAX_IRI_STAGE_BYTES:
            raise StagingLimitError(
                f"StageItem {item.relative_path!r} is {item.byte_size} bytes, "
                f"exceeding MAX_IRI_STAGE_BYTES ({self.MAX_IRI_STAGE_BYTES})."
            )
        raw = item.decode_bytes()
        if len(raw) > self.MAX_IRI_STAGE_BYTES:
            raise StagingLimitError(
                f"StageItem {item.relative_path!r} decoded to {len(raw)} bytes, "
                f"exceeding MAX_IRI_STAGE_BYTES ({self.MAX_IRI_STAGE_BYTES})."
            )
        return raw

    def execute_small_stage(self, client: SiteClient, plan: StagingPlan) -> list[str]:
        """Validate all items and upload them via SiteClient.stage_file."""
        site = client.get_profile()
        if plan.site_id != site.site_id:
            raise CFOError(
                f"StagingPlan site_id {plan.site_id!r} does not match client site {site.site_id!r}."
            )
        if plan.target_location.access_mode != "rw":
            raise CFOError(
                f"Cannot stage files into read-only StorageLocation {plan.target_location.uri!r}."
            )

        prepared: list[tuple[str, bytes, str]] = []
        for item in plan.small_files:
            remote_path = self.resolve_remote_path(site, plan.target_location, item.relative_path)
            raw = self.validate_item(item)
            prepared.append((remote_path, raw, item.mode))

        staged_paths: list[str] = []
        for remote_path, raw, mode in prepared:
            staged_paths.append(client.stage_file(remote_path, raw, mode=mode))
        return staged_paths

    def export_amsc_bundle(
        self,
        dataset: DatasetRecord,
        operations: Sequence[OperationRecord],
        benchmarks: Sequence[BenchmarkRecord],
        *,
        builds: Optional[Sequence[BuildRecord]] = None,
        storage_roots: Optional[Sequence[str]] = None,
    ) -> dict[str, Any]:
        """Export a redacted AmSC / ILDG 2.0 public bundle via amsc_publish."""
        return _export_amsc_bundle(
            dataset,
            operations,
            benchmarks,
            builds=builds,
            storage_roots=storage_roots,
        )

    def build_amsc_publish_preview(
        self,
        dataset: DatasetRecord,
        operations: Sequence[OperationRecord],
        benchmarks: Sequence[BenchmarkRecord],
        *,
        builds: Optional[Sequence[BuildRecord]] = None,
        storage_roots: Optional[Sequence[str]] = None,
    ) -> dict[str, Any]:
        """Return side-by-side private summary and redacted AmSC public bundle."""
        return _build_amsc_publish_preview(
            dataset,
            operations,
            benchmarks,
            builds=builds,
            storage_roots=storage_roots,
        )
