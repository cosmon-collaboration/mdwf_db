"""Offline read-only tests for the CoSMoN v1 ensemble bridge."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path

from fastapi.testclient import TestClient

from MDWFutils.cfo.catalog import DatasetRecord
from MDWFutils.cfo.cosmon_bridge import project_cosmon_ensembles
from MDWFutils.cfo.outpost_api import create_workbench_app
from MDWFutils.cfo.site import SiteRegistry
from MDWFutils.cfo.storage import StorageTier
from tests.cfo.fakes import FakeCatalogRepository
from tests.conftest import FakeBackend, make_ensemble


def test_project_cosmon_ensembles_is_strictly_read_only(tmp_path: Path) -> None:
    ens1 = make_ensemble(tmp_path / "ens_24c64", ensemble_id=1, nickname="ens_24c64", status="PRODUCTION")
    ens2 = make_ensemble(
        tmp_path / "ens_32c64",
        ensemble_id=2,
        nickname="ens_32c64",
        status="TUNING",
        physics={"beta": 4.15, "L": 32, "T": 64, "Ls": 12},
    )
    backend = FakeBackend(ensembles={1: ens1, 2: ens2})
    snapshot_before = deepcopy(backend.ensembles)

    projected = project_cosmon_ensembles(backend)
    assert len(projected) == 2

    # FakeBackend state is completely untouched
    assert backend.ensembles == snapshot_before
    assert backend.operations == []
    assert backend.measurements == {}

    first = projected[0]
    assert first.dataset_id == "cosmon-ens-1"
    assert first.name == "ens_24c64"
    assert first.workspace == "cosmon"
    assert first.domain_scheme == "lattice.qcd"
    assert first.pack_schema == "cosmon.mobius_dwf"
    assert first.legacy_ensemble_id == 1
    assert first.locations[0].site_id == "nersc-perlmutter"
    assert first.locations[0].tier == StorageTier.PROJECT
    assert first.locations[0].access_mode == "ro"
    assert first.domain_metadata["physics"]["beta"] == 4.0


def test_workbench_datasets_endpoint_merges_cosmon_bridge(tmp_path: Path) -> None:
    ens = make_ensemble(tmp_path / "ens_cosmon", ensemble_id=7, nickname="cosmon_7")
    backend = FakeBackend(ensembles={7: ens})
    repo = FakeCatalogRepository()
    repo.upsert_dataset(
        DatasetRecord(
            dataset_id="cfo-native-1",
            name="native-bench-ds",
            workspace="usqcd",
            pack_schema="usqcd.benchmark",
            compatibility_fingerprint="fp-native",
        )
    )
    app = create_workbench_app(repo, SiteRegistry.offline_mock(), cosmon_backend=backend)
    client = TestClient(app)

    all_ds = client.get("/api/v1/datasets").json()["datasets"]
    assert {d["dataset_id"] for d in all_ds} == {"cfo-native-1", "cosmon-ens-7"}

    only_cosmon = client.get("/api/v1/datasets", params={"workspace": "cosmon"}).json()["datasets"]
    assert [d["dataset_id"] for d in only_cosmon] == ["cosmon-ens-7"]

    no_cosmon = client.get("/api/v1/datasets", params={"include_cosmon": False}).json()["datasets"]
    assert [d["dataset_id"] for d in no_cosmon] == ["cfo-native-1"]
