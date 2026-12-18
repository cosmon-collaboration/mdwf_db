"""In-memory fake CatalogRepository and offline fixtures for CFO tests."""

from __future__ import annotations

from MDWFutils.cfo.catalog import InMemoryCatalogRepository


class FakeCatalogRepository(InMemoryCatalogRepository):
    """Deterministic offline CatalogRepository matching MongoCatalogRepository semantics."""

    backend_name = "fake"

    def __init__(self) -> None:
        super().__init__(backend_name="fake")
