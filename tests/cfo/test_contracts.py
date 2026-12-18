"""Contract tests for CFO Pydantic models, YAML site config, IRI mapping, and catalog fake."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from MDWFutils.cfo.catalog import EventRecord
from MDWFutils.cfo.iri_mapping import (
    parse_allocations,
    parse_resource_status,
    route_for,
    scrub_schema_skeleton,
)
from MDWFutils.cfo.site import AllocationSnapshot, ResourceStatus, SiteProfile, SiteRegistry, SiteSummary
from tests.cfo.fakes import FakeCatalogRepository

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_models_are_frozen_forbid_extra_and_roundtrip_snake_case() -> None:
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    profile = SiteProfile(
        site_id="nersc-perlmutter",
        facility_name="NERSC Perlmutter",
        iri_base_url="https://api.iri.nersc.gov",
        default_resource_id="perlmutter",
        auth_provider="globus_env",
        auth_token_env="CFO_GLOBUS_TOKEN_NERSC",
        storage_roots={"project": "/global/cfs/cdirs/m2986"},
        toolchain_defaults={"gpu_arch": "sm_80"},
        capabilities=frozenset({"status", "account"}),
    )
    status = ResourceStatus(
        site_id="nersc-perlmutter",
        resource_id="perlmutter",
        state="up",
        incidents=[],
        observed_at=now,
    )
    alloc = AllocationSnapshot(
        site_id="nersc-perlmutter",
        project_id="m2986",
        balance_hours=75000.0,
        allocated_hours=100000.0,
        used_hours=25000.0,
        observed_at=now,
    )
    summary = SiteSummary(profile=profile, status=status, allocations=[alloc], active_operations=0)

    with pytest.raises(ValidationError):
        profile.site_id = "other"  # type: ignore[misc]

    with pytest.raises(ValidationError):
        SiteProfile(
            site_id="bad",
            facility_name="Bad",
            iri_base_url="https://example.invalid",
            default_resource_id="res",
            unexpected_field="boom",  # type: ignore[call-arg]
        )

    with pytest.raises(ValidationError):
        SiteProfile(
            site_id="bad-cap",
            facility_name="Bad Cap",
            iri_base_url="https://example.invalid",
            default_resource_id="res",
            capabilities=frozenset({"status", "invalid_cap"}),
        )

    dumped = summary.model_dump(mode="json")
    assert set(dumped.keys()) == {"profile", "status", "allocations", "active_operations", "error"}
    assert dumped["status"]["observed_at"].endswith("Z") or "+00:00" in dumped["status"]["observed_at"]
    rehydrated = SiteSummary.model_validate(dumped)
    assert rehydrated == summary


def test_event_record_validation_and_fake_catalog_dedup() -> None:
    repo = FakeCatalogRepository()
    assert repo.ping() is True

    ev1 = EventRecord(
        event_id="evt-1",
        source="mcp",
        event_type="tool_call",
        payload={"tool": "cfo_list_sites"},
        created_at=datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc),
    )
    ev2 = EventRecord(
        event_id="evt-2",
        source="spool",
        event_type="job_heartbeat",
        site_id="nersc-perlmutter",
        operation_id="op-42",
        created_at=datetime(2026, 12, 18, 12, 1, 0, tzinfo=timezone.utc),
    )

    assert repo.ingest_events([ev1, ev2]) == 2
    assert repo.ingest_events([ev1]) == 0

    all_events = repo.list_events()
    assert [ev.event_id for ev in all_events] == ["evt-2", "evt-1"]
    assert [ev.event_id for ev in repo.list_events(source="mcp")] == ["evt-1"]
    assert [ev.event_id for ev in repo.list_events(operation_id="op-42")] == ["evt-2"]


def test_example_sites_yaml_loads_cleanly() -> None:
    example_path = REPO_ROOT / "config" / "cfo-sites.example.yaml"
    registry = SiteRegistry.from_yaml(example_path)
    profiles = registry.list_profiles()
    assert [p.site_id for p in profiles] == ["nersc-perlmutter", "olcf-frontier-sim"]
    assert profiles[0].auth_token_env == "CFO_GLOBUS_TOKEN_NERSC"
    assert profiles[1].auth_provider == "none"


def test_iri_mapping_routes_and_hal_links_override() -> None:
    assert route_for("status_resources") == ("GET", "/api/v2/status/resources")
    assert route_for("status_resource", resource_id="perlmutter") == (
        "GET",
        "/api/v2/status/resources/perlmutter",
    )
    assert route_for("account_whoami") == ("GET", "/api/v2/account/whoami")
    assert route_for("account_projects") == ("GET", "/api/v2/account/projects")
    assert route_for("account_allocations", project_id="m2986") == (
        "GET",
        "/api/v2/account/projects/m2986/project_allocations",
    )

    links = {
        "_links": {
            "iri:project-allocations": {"href": "/api/v2/custom/{project_id}/allocs{?detailed}"},
            "https://iri.science/rels/projects": {"href": "/api/v2/hal/projects"},
        }
    }
    assert route_for("account_allocations", links=links, project_id="lgt104") == (
        "GET",
        "/api/v2/custom/lgt104/allocs",
    )
    assert route_for("account_projects", links=links) == ("GET", "/api/v2/hal/projects")

    with pytest.raises(ValueError):
        route_for("unknown_operation")


def test_parse_resource_status_and_allocations() -> None:
    status = parse_resource_status(
        "nersc-perlmutter",
        "perlmutter",
        {
            "id": "perlmutter",
            "status": "maintenance",
            "incidents": [{"title": "Scheduled cooling check"}],
            "updated_at": "2026-12-18T10:30:00Z",
        },
    )
    assert status.state == "degraded"
    assert status.incidents == ["Scheduled cooling check"]
    assert status.observed_at.tzinfo == timezone.utc

    allocs = parse_allocations(
        "olcf-frontier-sim",
        {
            "project_allocations": [
                {
                    "project": "lgt104",
                    "allocated_hours": 1000.0,
                    "used_hours": 250.0,
                    "unit": "node_hours",
                }
            ]
        },
    )
    assert len(allocs) == 1
    assert allocs[0].project_id == "lgt104"
    assert allocs[0].balance_hours == 750.0
    assert allocs[0].unit == "node_hours"


def test_scrub_schema_skeleton_strips_sensitive_leaves() -> None:
    raw = {
        "username": "alice_nersc",
        "email": "alice@lbl.gov",
        "project_id": "m2986",
        "scratch_path": "/pscratch/sd/a/alice_nersc/secret_run",
        "projects": [
            {"id": "m2986", "hours": 120000.5, "active": True, "notes": None},
        ],
    }
    skeleton = scrub_schema_skeleton(raw)
    serialized = str(skeleton)
    for sensitive in ("alice_nersc", "alice@lbl.gov", "m2986", "/pscratch", "120000.5"):
        assert sensitive not in serialized
    assert skeleton == {
        "username": "str",
        "email": "str",
        "project_id": "str",
        "scratch_path": "str",
        "projects": [{"id": "str", "hours": "float", "active": "bool", "notes": "null"}],
    }


def test_models_reject_naive_datetimes_and_normalize_offsets_to_utc() -> None:
    from datetime import timedelta

    from MDWFutils.cfo.exceptions import CFOError
    from MDWFutils.cfo.iri_mapping import extract_project_entries
    from MDWFutils.cfo.site import collect_site_summaries

    naive = datetime(2026, 12, 18, 12, 0, 0)
    with pytest.raises(ValidationError):
        EventRecord(source="mcp", event_type="naive_test", created_at=naive)
    with pytest.raises(ValidationError):
        ResourceStatus(site_id="s1", resource_id="r1", state="up", observed_at=naive)
    with pytest.raises(ValidationError):
        AllocationSnapshot(site_id="s1", project_id="p1", observed_at=naive)

    plus_two = datetime(2026, 12, 18, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    ev = EventRecord(source="mcp", event_type="tz_norm", created_at=plus_two)
    assert ev.created_at.tzinfo == timezone.utc
    assert ev.created_at.hour == 12

    # Project extraction lives in iri_mapping.py
    entries = extract_project_entries(
        {"projects": [{"id": "m2986", "_links": {"iri:project-allocations": {"href": "/x"}}}]}
    )
    assert entries == [("m2986", {"iri:project-allocations": {"href": "/x"}})]

    # Chronological microsecond ordering (12:00:00.100000Z is newer than 12:00:00Z)
    repo = FakeCatalogRepository()
    older = EventRecord(
        event_id="ev-older",
        source="mcp",
        event_type="t",
        created_at=datetime(2026, 12, 18, 12, 0, 0, 0, tzinfo=timezone.utc),
    )
    newer = EventRecord(
        event_id="ev-newer",
        source="mcp",
        event_type="t",
        created_at=datetime(2026, 12, 18, 12, 0, 0, 100000, tzinfo=timezone.utc),
    )
    repo.ingest_events([older, newer])
    assert [e.event_id for e in repo.list_events()] == ["ev-newer", "ev-older"]

    # Client init errors (e.g. invalid URL port) are contained per site without aborting sibling sites
    bad_profile = SiteProfile(
        site_id="broken-site",
        facility_name="Broken",
        iri_base_url="http://127.0.0.1:notaport",
        default_resource_id="res",
        auth_provider="none",
    )
    reg = SiteRegistry([bad_profile])
    summaries = collect_site_summaries(reg, include_status=True)
    assert len(summaries) == 1
    assert summaries[0].status.state == "unknown"
    assert summaries[0].error

    # Malformed YAML profile raises CFOError rather than raw pydantic ValidationError
    with pytest.raises(CFOError):
        SiteRegistry.from_yaml(REPO_ROOT / "config" / "does-not-exist.yaml")
