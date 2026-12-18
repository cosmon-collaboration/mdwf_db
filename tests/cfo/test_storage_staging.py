"""Offline unit tests for CFO StorageStagingService limits and path containment."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.exceptions import CFOError, PathTraversalError, StagingLimitError
from MDWFutils.cfo.mock_iri import create_mock_iri_app
from MDWFutils.cfo.site import IRISiteClient, SiteProfile
from MDWFutils.cfo.storage import (
    MAX_IRI_STAGE_BYTES,
    StageItem,
    StagingPlan,
    StorageLocation,
    StorageStagingService,
    StorageTier,
    resolve_remote_path,
)


def _perlmutter_site() -> SiteProfile:
    return SiteProfile(
        site_id="nersc-perlmutter",
        facility_name="NERSC Perlmutter",
        iri_base_url="http://perlmutter-mock.local",
        default_resource_id="perlmutter",
        auth_provider="none",
        storage_roots={
            "project": "/global/cfs/cdirs/m2986",
            "scratch": "/pscratch/sd/cosmon",
        },
        capabilities=frozenset({"status", "account", "compute", "filesystem", "task"}),
    )


def test_stage_item_limit_allows_4mib_and_rejects_4mib_plus_1_byte() -> None:
    site = _perlmutter_site()
    client = IRISiteClient(
        site,
        client=TestClient(create_mock_iri_app("nersc-perlmutter", "perlmutter", require_auth=False)),
        retry_backoff_seconds=0.0,
    )
    service = StorageStagingService()
    location = StorageLocation(
        site_id="nersc-perlmutter",
        tier=StorageTier.SCRATCH,
        uri="iri://nersc-perlmutter/scratch/runs/bench1",
        root_relative_path="runs/bench1",
    )

    exact_limit = b"A" * MAX_IRI_STAGE_BYTES
    ok_item = StageItem.from_bytes("exact_4mib.bin", exact_limit, mode="0644", kind="input")
    assert ok_item.byte_size == 4 * 1024 * 1024

    staged_paths = service.execute_small_stage(
        client,
        StagingPlan(site_id="nersc-perlmutter", target_location=location, small_files=[ok_item]),
    )
    assert staged_paths == ["/pscratch/sd/cosmon/runs/bench1/exact_4mib.bin"]

    too_big = StageItem.from_bytes("too_big.bin", exact_limit + b"B", mode="0644", kind="input")
    with pytest.raises(StagingLimitError):
        service.execute_small_stage(
            client,
            StagingPlan(site_id="nersc-perlmutter", target_location=location, small_files=[too_big]),
        )


@pytest.mark.parametrize(
    "bad_path",
    [
        "../etc/passwd",
        "subdir/../../etc/passwd",
        "/etc/passwd",
        "/pscratch/sd/cosmon/runs/abs.txt",
        "bad\\slash.txt",
        "null\x00byte.txt",
        "",
        ".",
    ],
)
def test_resolve_remote_path_rejects_traversal_and_absolute_paths(bad_path: str) -> None:
    site = _perlmutter_site()
    location = StorageLocation(
        site_id="nersc-perlmutter",
        tier=StorageTier.SCRATCH,
        uri="iri://nersc-perlmutter/scratch/runs/bench1",
        root_relative_path="runs/bench1",
    )
    with pytest.raises(PathTraversalError):
        resolve_remote_path(site, location, bad_path)


def test_resolve_remote_path_validates_location_root_and_access_mode() -> None:
    site = _perlmutter_site()
    escaped_loc = StorageLocation(
        site_id="nersc-perlmutter",
        tier=StorageTier.SCRATCH,
        uri="iri://nersc-perlmutter/scratch/escape",
        root_relative_path="../../etc",
    )
    with pytest.raises(PathTraversalError):
        resolve_remote_path(site, escaped_loc, "passwd")

    unconfigured_tier = StorageLocation(
        site_id="nersc-perlmutter",
        tier=StorageTier.ARCHIVE,
        uri="iri://nersc-perlmutter/archive/run",
        root_relative_path="run",
    )
    with pytest.raises(PathTraversalError):
        resolve_remote_path(site, unconfigured_tier, "file.tar")

    ro_location = StorageLocation(
        site_id="nersc-perlmutter",
        tier=StorageTier.PROJECT,
        uri="iri://nersc-perlmutter/project/ensembles/1",
        root_relative_path="ensembles/1",
        access_mode="ro",
    )
    client = IRISiteClient(
        site,
        client=TestClient(create_mock_iri_app("nersc-perlmutter", "perlmutter", require_auth=False)),
        retry_backoff_seconds=0.0,
    )
    service = StorageStagingService()
    with pytest.raises(CFOError):
        service.execute_small_stage(
            client,
            StagingPlan(
                site_id="nersc-perlmutter",
                target_location=ro_location,
                small_files=[StageItem.from_bytes("a.txt", b"hello")],
            ),
        )
