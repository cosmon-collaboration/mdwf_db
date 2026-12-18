"""Storage tier, staging plan, and path-containment services for CFO."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import posixpath
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from enum import Enum
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from .exceptions import CFOError, PathTraversalError, StagingLimitError, scrub_secrets

if TYPE_CHECKING:
    from ..backends.base import DatabaseBackend
    from .catalog import BenchmarkRecord, BuildRecord, CatalogRepository, DatasetRecord, OperationRecord
    from .site import SiteClient, SiteProfile, SiteRegistry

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
        """Export a redacted AmSC / ILDG 2.0 public bundle with pre-flight leak checks."""
        raw_redacted_fields: set[str] = set()
        extra_roots = _normalize_extra_roots(storage_roots)
        dataset_ops = _filter_dataset_operations(dataset, operations)
        ops_by_id = {op.operation_id: op for op in dataset_ops}
        validated_ops = [
            op for op in dataset_ops if _is_valid_publication_evidence(op, dataset)
        ]
        validated_op_ids = {op.operation_id for op in validated_ops}

        accounts, usernames, _, secret_values = _collect_sensitive_context(
            dataset,
            operations,
            dataset_ops,
            benchmarks,
            extra_roots=extra_roots,
        )

        for idx, op in enumerate(dataset_ops):
            if op.plan is not None and op.plan.spec.resources.account:
                raw_redacted_fields.add(f"operations[{idx}].resources.account")

        sanitized_metadata = _sanitize_metadata_value(
            dataset.domain_metadata,
            prefix="domain_metadata",
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
            redacted_fields=raw_redacted_fields,
        )
        if not isinstance(sanitized_metadata, dict):
            sanitized_metadata = {}

        public_locations: list[dict[str, Any]] = []
        for idx, loc in enumerate(dataset.locations):
            is_public_loc = dataset.visibility == "public" or loc.tier == StorageTier.AMSC_PUBLIC
            has_sensitive_uri = _contains_sensitive_text(
                loc.uri,
                accounts=accounts,
                usernames=usernames,
                secret_values=secret_values,
                extra_roots=extra_roots,
            ) or _contains_sensitive_text(
                loc.root_relative_path,
                accounts=accounts,
                usernames=usernames,
                secret_values=secret_values,
                extra_roots=extra_roots,
            )
            if is_public_loc and loc.tier.value not in _NON_PUBLIC_TIERS and not has_sensitive_uri:
                public_locations.append(loc.model_dump(mode="json"))
            else:
                raw_redacted_fields.add(f"locations[{idx}].uri")

        validated_benchmarks: list[dict[str, Any]] = []
        for bm in benchmarks:
            if bm.operation_id not in validated_op_ids:
                continue
            op = ops_by_id[bm.operation_id]
            assert op.validation is not None
            bm_idx = len(validated_benchmarks)
            sanitized_params: dict[str, Any] = {}
            for key, raw_val in bm.params_used.items():
                if key in _BENCHMARK_DROP_KEYS or _is_private_key(key):
                    raw_redacted_fields.add(f"benchmarks[{bm_idx}].params_used.{key}")
                    continue
                if isinstance(raw_val, str) and _contains_sensitive_text(
                    raw_val,
                    accounts=accounts,
                    usernames=usernames,
                    secret_values=secret_values,
                    extra_roots=extra_roots,
                ):
                    raw_redacted_fields.add(f"benchmarks[{bm_idx}].params_used.{key}")
                    continue
                sanitized_val = _sanitize_metadata_value(
                    raw_val,
                    prefix=f"benchmarks[{bm_idx}].params_used.{key}",
                    accounts=accounts,
                    usernames=usernames,
                    secret_values=secret_values,
                    extra_roots=extra_roots,
                    redacted_fields=raw_redacted_fields,
                )
                sanitized_params[key] = sanitized_val

            validated_benchmarks.append(
                {
                    "benchmark_id": _sanitize_top_level_string(
                        bm.benchmark_id,
                        field_path=f"validated_benchmarks[{bm_idx}].benchmark_id",
                        accounts=accounts,
                        usernames=usernames,
                        secret_values=secret_values,
                        extra_roots=extra_roots,
                        redacted_fields=raw_redacted_fields,
                    ),
                    "code_name": _sanitize_top_level_string(
                        bm.code_name,
                        field_path=f"validated_benchmarks[{bm_idx}].code_name",
                        accounts=accounts,
                        usernames=usernames,
                        secret_values=secret_values,
                        extra_roots=extra_roots,
                        redacted_fields=raw_redacted_fields,
                    ),
                    "problem_size": _sanitize_top_level_string(
                        bm.problem_size,
                        field_path=f"validated_benchmarks[{bm_idx}].problem_size",
                        accounts=accounts,
                        usernames=usernames,
                        secret_values=secret_values,
                        extra_roots=extra_roots,
                        redacted_fields=raw_redacted_fields,
                    ),
                    "node_count": bm.node_count,
                    "gpu_count": bm.gpu_count,
                    "throughput_gflops": bm.throughput_gflops,
                    "time_to_solution_s": bm.time_to_solution_s,
                    "memory_hwm_gb": bm.memory_hwm_gb,
                    "solver_iterations": bm.solver_iterations,
                    "sanitized_params": sanitized_params,
                    "validation_id": op.validation.validation_id,
                }
            )

        builds_list = list(builds or [])
        software_versions = sorted(
            {
                f"{b.software_name}@{b.git_commit}"
                for b in builds_list
                if not _contains_sensitive_text(
                    f"{b.software_name}@{b.git_commit}",
                    accounts=accounts,
                    usernames=usernames,
                    secret_values=secret_values,
                    extra_roots=extra_roots,
                )
            }
        )
        build_fingerprints = sorted(
            {
                b.compatibility_fingerprint
                for b in builds_list
                if not _contains_sensitive_text(
                    b.compatibility_fingerprint,
                    accounts=accounts,
                    usernames=usernames,
                    secret_values=secret_values,
                    extra_roots=extra_roots,
                )
            }
        )
        provenance_summary = {
            "software_versions": software_versions,
            "build_fingerprints": build_fingerprints,
            "validated_operation_ids": sorted(validated_op_ids),
        }

        safe_dataset_id = _sanitize_top_level_string(
            dataset.dataset_id,
            field_path="dataset_id",
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
            redacted_fields=raw_redacted_fields,
        )
        safe_name = _sanitize_top_level_string(
            dataset.name,
            field_path="name",
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
            redacted_fields=raw_redacted_fields,
        )
        safe_domain_scheme = _sanitize_top_level_string(
            dataset.domain_scheme,
            field_path="domain_scheme",
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
            redacted_fields=raw_redacted_fields,
        )
        safe_pack_schema = _sanitize_top_level_string(
            dataset.pack_schema,
            field_path="pack_schema",
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
            redacted_fields=raw_redacted_fields,
        )
        safe_fingerprint = _sanitize_top_level_string(
            dataset.compatibility_fingerprint,
            field_path="compatibility_fingerprint",
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
            redacted_fields=raw_redacted_fields,
        )

        sanitized_redacted_fields = sorted(
            {
                _sanitize_audit_field_path(
                    entry,
                    accounts=accounts,
                    usernames=usernames,
                    secret_values=secret_values,
                    extra_roots=extra_roots,
                )
                for entry in raw_redacted_fields
            }
        )

        candidate_bundle: dict[str, Any] = {
            "schema_standard": "amsc-ildg-2.0-preview",
            "dataset_id": safe_dataset_id,
            "name": safe_name,
            "domain_scheme": safe_domain_scheme,
            "pack_schema": safe_pack_schema,
            "compatibility_fingerprint": safe_fingerprint,
            "domain_metadata": sanitized_metadata,
            "public_locations": public_locations,
            "validated_benchmarks": validated_benchmarks,
            "provenance_summary": provenance_summary,
            "redacted_fields": sanitized_redacted_fields,
        }

        leaks = _scan_bundle_for_leaks(
            candidate_bundle,
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
        )
        non_public_tiers_present = any(
            loc.get("tier") in _NON_PUBLIC_TIERS for loc in public_locations
        )
        pre_flight_checks = [
            {
                "name": "passing_validation_report",
                "passed": len(validated_ops) > 0,
                "message": (
                    "At least one operation linked to this dataset has a passing ValidationReport."
                    if validated_ops
                    else "No operation linked to this dataset has a passing ValidationReport."
                ),
            },
            {
                "name": "internal_paths_stripped",
                "passed": len(leaks) == 0,
                "message": (
                    "Zero internal facility paths, credentials, account IDs, or usernames found in public bundle."
                    if not leaks
                    else f"Sensitive data leaked into public bundle ({len(leaks)} finding(s))."
                ),
            },
            {
                "name": "non_public_locations_removed",
                "passed": not non_public_tiers_present,
                "message": (
                    "All SCRATCH, PROJECT, and ARCHIVE storage locations stripped."
                    if not non_public_tiers_present
                    else "Non-public storage location remained in public_locations."
                ),
            },
        ]

        return {
            **candidate_bundle,
            "pre_flight_checks": pre_flight_checks,
        }

    def build_amsc_publish_preview(
        self,
        dataset: DatasetRecord,
        operations: Sequence[OperationRecord],
        benchmarks: Sequence[BenchmarkRecord],
        *,
        builds: Optional[Sequence[BuildRecord]] = None,
        storage_roots: Optional[Sequence[str]] = None,
    ) -> dict[str, Any]:
        """Return side-by-side private collaboration summary and redacted AmSC public bundle."""
        extra_roots = _normalize_extra_roots(storage_roots)
        dataset_ops = _filter_dataset_operations(dataset, operations)
        validated_ops = [
            op for op in dataset_ops if _is_valid_publication_evidence(op, dataset)
        ]
        accounts, usernames, internal_paths, secret_values = _collect_sensitive_context(
            dataset,
            operations,
            dataset_ops,
            benchmarks,
            extra_roots=extra_roots,
        )
        public_bundle = self.export_amsc_bundle(
            dataset,
            operations,
            benchmarks,
            builds=builds,
            storage_roots=extra_roots,
        )
        scrubbed_locations = [
            {
                **loc.model_dump(mode="json"),
                "uri": _scrub_credential_text(loc.uri, secret_values=secret_values),
            }
            for loc in dataset.locations
        ]
        return {
            "private_summary": {
                "dataset_id": dataset.dataset_id,
                "name": dataset.name,
                "workspace": dataset.workspace,
                "visibility": dataset.visibility,
                "domain_scheme": dataset.domain_scheme,
                "pack_schema": dataset.pack_schema,
                "compatibility_fingerprint": dataset.compatibility_fingerprint,
                "internal_paths": sorted(internal_paths),
                "accounts": sorted(accounts),
                "usernames": sorted(usernames),
                "locations": scrubbed_locations,
                "domain_metadata": _scrub_tokens_only(
                    dataset.domain_metadata,
                    secret_values=secret_values,
                ),
                "operation_count": len(dataset_ops),
                "validated_operation_count": len(validated_ops),
            },
            "public_bundle": public_bundle,
            "redacted_fields": public_bundle["redacted_fields"],
            "ready_to_publish": all(check["passed"] for check in public_bundle["pre_flight_checks"]),
        }


_INTERNAL_PATH_PREFIXES = (
    "/global/",
    "/pscratch",
    "/lustre",
    "/home/",
    "/u/",
    "/ccs/",
    "/proj/",
    "/scratch/",
    "/hpss",
    "/gpfs/",
    "/oasis/",
    "/work/",
    "hpss://",
    "iri://",
)
_PRIVATE_EXACT_KEYS = frozenset(
    {
        "owner",
        "username",
        "user",
        "submitter",
        "email",
        "account",
        "allocation",
        "project_id",
        "notes",
    }
)
_CREDENTIAL_KEY_SUBSTRINGS = (
    "password",
    "passwd",
    "passphrase",
    "secret",
    "token",
    "api_key",
    "apikey",
    "access_key",
    "private_key",
    "auth_key",
    "credential",
    "bearer",
)
_PRIVATE_KEY_PREFIXES = ("private", "internal", "secret", "token")
_PRIVATE_KEY_CONTAINS = ("path", "dir", *_CREDENTIAL_KEY_SUBSTRINGS)
_ACCOUNT_KEYS = frozenset({"account", "allocation", "project_id"})
_USER_KEYS = frozenset({"owner", "username", "user", "submitter", "email"})
_BENCHMARK_DROP_KEYS = frozenset({"account", "queue_or_qos", "working_dir", "inject_failure"})
_NON_PUBLIC_TIERS = frozenset(
    {StorageTier.SCRATCH.value, StorageTier.PROJECT.value, StorageTier.ARCHIVE.value}
)
_BEARER_LEAK_RE = re.compile(r"Bearer\s+[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE)
_URL_SCHEME_RE = re.compile(r"https?://[^\s\"'<>]+", re.IGNORECASE)
_URL_USERINFO_RE = re.compile(r"([a-z][a-z0-9+.-]*://)([^/\s@]+)@", re.IGNORECASE)
_URL_QUERY_SECRET_RE = re.compile(
    r"([?&](?:access_token|api_key|apikey|token|password|passwd|secret|key)=)([^&\s\"'<>]+)",
    re.IGNORECASE,
)
_GENERIC_ABS_POSIX_PATH_RE = re.compile(
    r"""(?:^|[\s=:,(\[{"'])/(?:[A-Za-z0-9._-]+/){1,}[A-Za-z0-9._-]+""",
)


def _normalize_extra_roots(storage_roots: Optional[Sequence[str]]) -> tuple[str, ...]:
    if not storage_roots:
        return ()
    roots: set[str] = set()
    for raw in storage_roots:
        cleaned = posixpath.normpath(str(raw).strip()).lower()
        if cleaned and cleaned != "/":
            roots.add(cleaned)
    return tuple(sorted(roots))


def _is_credential_key(key: str) -> bool:
    lowered = key.strip().lower()
    return any(substr in lowered for substr in _CREDENTIAL_KEY_SUBSTRINGS)


def _is_private_key(key: str) -> bool:
    lowered = key.strip().lower()
    if lowered in _PRIVATE_EXACT_KEYS:
        return True
    if any(lowered.startswith(prefix) for prefix in _PRIVATE_KEY_PREFIXES):
        return True
    return any(substr in lowered for substr in _PRIVATE_KEY_CONTAINS)


def _contains_url_credentials(text: str) -> bool:
    return bool(_URL_USERINFO_RE.search(text) or _URL_QUERY_SECRET_RE.search(text))


def _scrub_credential_text(
    text: str,
    *,
    secret_values: Optional[set[str]] = None,
) -> str:
    secrets_tuple = tuple(sorted(secret_values)) if secret_values else ()
    scrubbed = _URL_USERINFO_RE.sub(r"\1[REDACTED]@", text)
    scrubbed = _URL_QUERY_SECRET_RE.sub(r"\1[REDACTED]", scrubbed)
    scrubbed = scrub_secrets(scrubbed, secrets_tuple)
    return scrubbed


def _contains_internal_path(
    text: str,
    *,
    extra_roots: tuple[str, ...] = (),
) -> bool:
    lowered = text.lower()
    if any(prefix in lowered for prefix in _INTERNAL_PATH_PREFIXES):
        return True
    if any(root in lowered for root in extra_roots):
        return True
    without_http_urls = _URL_SCHEME_RE.sub(" ", text)
    return bool(_GENERIC_ABS_POSIX_PATH_RE.search(without_http_urls))


def _contains_sensitive_text(
    text: str,
    *,
    accounts: set[str],
    usernames: set[str],
    secret_values: Optional[set[str]] = None,
    extra_roots: tuple[str, ...] = (),
) -> bool:
    secrets_set = secret_values or set()
    if _contains_internal_path(text, extra_roots=extra_roots):
        return True
    if _contains_url_credentials(text):
        return True
    if scrub_secrets(text, tuple(sorted(secrets_set))) != text:
        return True
    if any(sec in text for sec in secrets_set if len(sec) >= 2):
        return True
    if any(acct in text for acct in accounts if len(acct) >= 2):
        return True
    return any(user in text for user in usernames if len(user) >= 2)


def _sanitize_top_level_string(
    value: str,
    *,
    field_path: str,
    accounts: set[str],
    usernames: set[str],
    secret_values: set[str],
    extra_roots: tuple[str, ...],
    redacted_fields: set[str],
) -> str:
    if _contains_sensitive_text(
        value,
        accounts=accounts,
        usernames=usernames,
        secret_values=secret_values,
        extra_roots=extra_roots,
    ):
        redacted_fields.add(field_path)
        return "[REDACTED]"
    return value


def _sanitize_audit_field_path(
    field_path: str,
    *,
    accounts: set[str],
    usernames: set[str],
    secret_values: set[str],
    extra_roots: tuple[str, ...],
) -> str:
    parts = field_path.split(".")
    safe_parts: list[str] = []
    for part in parts:
        if _contains_sensitive_text(
            part,
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
        ):
            safe_parts.append("<redacted_key>")
        else:
            safe_parts.append(part)
    return ".".join(safe_parts)


def _is_valid_publication_evidence(op: OperationRecord, dataset: DatasetRecord) -> bool:
    from .jobs import JobState

    if op.state != JobState.COMPLETED:
        return False
    if op.dataset_id != dataset.dataset_id:
        return False
    val = op.validation
    if val is None or val.passed is not True:
        return False
    if val.operation_id != op.operation_id:
        return False
    if val.dataset_id is not None and val.dataset_id != dataset.dataset_id:
        return False
    return True


def _filter_dataset_operations(
    dataset: DatasetRecord,
    operations: Sequence[OperationRecord],
) -> list[OperationRecord]:
    return [op for op in operations if op.dataset_id == dataset.dataset_id]


def _walk_metadata_for_context(
    value: Any,
    *,
    current_key: str,
    accounts: set[str],
    usernames: set[str],
    internal_paths: set[str],
    secret_values: set[str],
    extra_roots: tuple[str, ...],
) -> None:
    if isinstance(value, Mapping):
        for k, v in value.items():
            _walk_metadata_for_context(
                v,
                current_key=str(k),
                accounts=accounts,
                usernames=usernames,
                internal_paths=internal_paths,
                secret_values=secret_values,
                extra_roots=extra_roots,
            )
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        for item in value:
            _walk_metadata_for_context(
                item,
                current_key=current_key,
                accounts=accounts,
                usernames=usernames,
                internal_paths=internal_paths,
                secret_values=secret_values,
                extra_roots=extra_roots,
            )
    elif isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            return
        lowered_key = current_key.strip().lower()
        if _is_credential_key(lowered_key):
            secret_values.add(cleaned)
            return
        if lowered_key in _ACCOUNT_KEYS:
            accounts.add(cleaned)
        if lowered_key in _USER_KEYS:
            usernames.add(cleaned)
            if lowered_key == "email" and "@" in cleaned:
                local_part = cleaned.split("@", 1)[0].strip()
                if len(local_part) >= 3:
                    usernames.add(local_part)
        if _contains_internal_path(cleaned, extra_roots=extra_roots):
            internal_paths.add(_scrub_credential_text(cleaned, secret_values=secret_values))


def _collect_sensitive_context(
    dataset: DatasetRecord,
    all_operations: Sequence[OperationRecord],
    dataset_operations: Sequence[OperationRecord],
    benchmarks: Sequence[BenchmarkRecord],
    *,
    extra_roots: tuple[str, ...] = (),
) -> tuple[set[str], set[str], set[str], set[str]]:
    accounts: set[str] = set()
    usernames: set[str] = set()
    internal_paths: set[str] = set()
    secret_values: set[str] = set()

    _walk_metadata_for_context(
        dataset.domain_metadata,
        current_key="",
        accounts=accounts,
        usernames=usernames,
        internal_paths=internal_paths,
        secret_values=secret_values,
        extra_roots=extra_roots,
    )
    for loc in dataset.locations:
        if _contains_internal_path(loc.uri, extra_roots=extra_roots):
            internal_paths.add(_scrub_credential_text(loc.uri, secret_values=secret_values))
        if _contains_internal_path(loc.root_relative_path, extra_roots=extra_roots):
            internal_paths.add(
                _scrub_credential_text(loc.root_relative_path, secret_values=secret_values)
            )

    for op in all_operations:
        if op.plan is not None and op.plan.spec.resources.account.strip():
            accounts.add(op.plan.spec.resources.account.strip())

    for op in dataset_operations:
        if op.plan is not None:
            spec = op.plan.spec
            for candidate_path in (
                spec.working_dir,
                spec.stdout_path,
                spec.stderr_path,
                spec.spool_dir,
            ):
                if candidate_path and _contains_internal_path(candidate_path, extra_roots=extra_roots):
                    internal_paths.add(
                        _scrub_credential_text(candidate_path, secret_values=secret_values)
                    )

    for bm in benchmarks:
        for k, val in bm.params_used.items():
            if isinstance(val, str) and val.strip() and _is_credential_key(str(k)):
                secret_values.add(val.strip())
        for acct_key in _ACCOUNT_KEYS:
            val = bm.params_used.get(acct_key)
            if isinstance(val, str) and val.strip():
                accounts.add(val.strip())
        for user_key in _USER_KEYS:
            val = bm.params_used.get(user_key)
            if isinstance(val, str) and val.strip():
                usernames.add(val.strip())
        wdir = bm.params_used.get("working_dir")
        if isinstance(wdir, str) and _contains_internal_path(wdir, extra_roots=extra_roots):
            internal_paths.add(_scrub_credential_text(wdir, secret_values=secret_values))

    return accounts, usernames, internal_paths, secret_values


def _sanitize_metadata_value(
    value: Any,
    *,
    prefix: str,
    accounts: set[str],
    usernames: set[str],
    secret_values: set[str],
    extra_roots: tuple[str, ...],
    redacted_fields: set[str],
) -> Any:
    if isinstance(value, Mapping):
        cleaned: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            field_path = f"{prefix}.{key_str}"
            if _is_private_key(key_str) or _contains_sensitive_text(
                key_str,
                accounts=accounts,
                usernames=usernames,
                secret_values=secret_values,
                extra_roots=extra_roots,
            ):
                redacted_fields.add(field_path)
                continue
            cleaned[key_str] = _sanitize_metadata_value(
                v,
                prefix=field_path,
                accounts=accounts,
                usernames=usernames,
                secret_values=secret_values,
                extra_roots=extra_roots,
                redacted_fields=redacted_fields,
            )
        return cleaned
    if isinstance(value, list):
        cleaned_list: list[Any] = []
        for idx, item in enumerate(value):
            cleaned_list.append(
                _sanitize_metadata_value(
                    item,
                    prefix=f"{prefix}[{idx}]",
                    accounts=accounts,
                    usernames=usernames,
                    secret_values=secret_values,
                    extra_roots=extra_roots,
                    redacted_fields=redacted_fields,
                )
            )
        return cleaned_list
    if isinstance(value, str):
        if _contains_sensitive_text(
            value,
            accounts=accounts,
            usernames=usernames,
            secret_values=secret_values,
            extra_roots=extra_roots,
        ):
            redacted_fields.add(prefix)
            return "[REDACTED]"
        return value
    return value


def _scrub_tokens_only(
    value: Any,
    *,
    key_name: str = "",
    secret_values: Optional[set[str]] = None,
) -> Any:
    if isinstance(value, Mapping):
        return {
            str(k): _scrub_tokens_only(v, key_name=str(k), secret_values=secret_values)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_scrub_tokens_only(item, key_name=key_name, secret_values=secret_values) for item in value]
    if isinstance(value, str):
        if _is_credential_key(key_name):
            return "[REDACTED]"
        return _scrub_credential_text(value, secret_values=secret_values)
    return value


def _scan_bundle_for_leaks(
    bundle: Mapping[str, Any],
    *,
    accounts: set[str],
    usernames: set[str],
    secret_values: Optional[set[str]] = None,
    extra_roots: tuple[str, ...] = (),
) -> list[str]:
    secrets_set = secret_values or set()
    serialized = json.dumps(bundle, sort_keys=True)
    lowered = serialized.lower()
    findings: list[str] = []
    for prefix in _INTERNAL_PATH_PREFIXES:
        if prefix in lowered:
            findings.append(f"path_prefix:{prefix}")
    for root in extra_roots:
        if root in lowered:
            findings.append(f"storage_root:{root}")
    without_http_urls = _URL_SCHEME_RE.sub(" ", serialized)
    if _GENERIC_ABS_POSIX_PATH_RE.search(without_http_urls):
        findings.append("generic_abs_posix_path")
    if _contains_url_credentials(serialized):
        findings.append("url_credentials")
    for sec in sorted(secrets_set):
        if len(sec) >= 2 and sec in serialized:
            findings.append("credential_value")
            break
    for acct in sorted(accounts):
        if len(acct) >= 2 and acct in serialized:
            findings.append(f"account:{acct}")
    for user in sorted(usernames):
        if len(user) >= 2 and user in serialized:
            findings.append(f"username:{user}")
    if _BEARER_LEAK_RE.search(serialized):
        findings.append("bearer_token")
    return findings


def collect_registry_storage_roots(registry: Optional[SiteRegistry]) -> list[str]:
    """Collect all configured storage roots across sites in a SiteRegistry."""
    if registry is None:
        return []
    roots: set[str] = set()
    for profile in registry.list_profiles():
        for raw_root in profile.storage_roots.values():
            if raw_root and str(raw_root).strip():
                roots.add(str(raw_root).strip())
    return sorted(roots)


def collect_dataset_publish_context(
    repo: CatalogRepository,
    registry: Optional[SiteRegistry],
    dataset_id: str,
    *,
    cosmon_backend: Optional[DatabaseBackend] = None,
) -> Optional[tuple[DatasetRecord, list[OperationRecord], list[BenchmarkRecord], list[BuildRecord]]]:
    """Resolve dataset and its linked operations, benchmarks, and compatible builds."""
    dataset = repo.get_dataset(dataset_id)
    if dataset is None and cosmon_backend is not None:
        from .cosmon_bridge import project_cosmon_ensembles

        for projected in project_cosmon_ensembles(cosmon_backend):
            if projected.dataset_id == dataset_id:
                dataset = projected
                break
    if dataset is None:
        return None

    operations = repo.list_operations(dataset_id=dataset_id, limit=500)
    op_ids = {op.operation_id for op in operations}
    benchmarks = [bm for bm in repo.list_benchmarks(limit=500) if bm.operation_id in op_ids]

    builds_by_id: dict[str, BuildRecord] = {}
    for op in operations:
        if op.build_id:
            build = repo.get_build(op.build_id)
            if build is not None:
                builds_by_id[build.build_id] = build

    site_ids = {loc.site_id for loc in dataset.locations} | {op.site_id for op in operations}
    if registry is not None:
        site_ids |= {profile.site_id for profile in registry.list_profiles()}
    for site_id in sorted(site_ids):
        for build in repo.find_compatible_builds(
            site_id,
            compatibility_fingerprint=dataset.compatibility_fingerprint,
        ):
            builds_by_id.setdefault(build.build_id, build)

    return dataset, operations, benchmarks, list(builds_by_id.values())
