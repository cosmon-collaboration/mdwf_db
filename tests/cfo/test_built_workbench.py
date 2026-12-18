"""Built-bundle serving verification for the FastAPI CFO Workbench shell."""

from __future__ import annotations

import re
from pathlib import Path

from fastapi.testclient import TestClient

from MDWFutils.cfo.outpost_api import create_workbench_app
from MDWFutils.cfo.site import SiteRegistry
from tests.cfo.fakes import FakeCatalogRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
_ASSET_ATTR_RE = re.compile(r"""(?:src|href)=["'](/assets/[^"']+)["']""")


def _assert_serves_built_spa(static_dir: Path) -> None:
    app = create_workbench_app(
        FakeCatalogRepository(),
        SiteRegistry.offline_mock(),
        static_dir=static_dir,
    )
    client = TestClient(app)

    root_resp = client.get("/")
    assert root_resp.status_code == 200
    assert "text/html" in root_resp.headers.get("content-type", "")
    html = root_resp.text
    assert '<div id="root">' in html

    asset_paths = sorted(set(_ASSET_ATTR_RE.findall(html)))
    assert asset_paths, "Expected at least one /assets/* reference in built index.html"

    for asset_path in asset_paths:
        asset_resp = client.get(asset_path)
        assert asset_resp.status_code == 200, f"Asset {asset_path} returned {asset_resp.status_code}"
        assert len(asset_resp.content) > 0
        ctype = asset_resp.headers.get("content-type", "")
        if asset_path.endswith(".js"):
            assert "javascript" in ctype
        elif asset_path.endswith(".css"):
            assert "css" in ctype

    # SPA client route fallback returns index.html
    overview_resp = client.get("/overview")
    assert overview_resp.status_code == 200
    assert "text/html" in overview_resp.headers.get("content-type", "")
    assert '<div id="root">' in overview_resp.text

    # Unknown API routes still return HTTP 404 JSON (never swallowed by SPA fallback)
    missing_api = client.get("/api/v1/nonexistent")
    assert missing_api.status_code == 404
    assert missing_api.headers.get("content-type", "").startswith("application/json")
    assert missing_api.json()["detail"] == "Not Found"


def test_workbench_serves_tmp_built_spa_fixture(tmp_path: Path) -> None:
    dist_dir = tmp_path / "dist"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True)

    (assets_dir / "index-abc123.js").write_text("console.log('cfo workbench');\n", encoding="utf-8")
    (assets_dir / "index-abc123.css").write_text("body { margin: 0; }\n", encoding="utf-8")
    (dist_dir / "index.html").write_text(
        """<!doctype html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <title>CFO Workbench</title>
    <script type="module" crossorigin src="/assets/index-abc123.js"></script>
    <link rel="stylesheet" crossorigin href="/assets/index-abc123.css">
  </head>
  <body>
    <div id="root"></div>
  </body>
</html>
""",
        encoding="utf-8",
    )

    _assert_serves_built_spa(dist_dir)


def test_workbench_serves_repo_web_dist_when_built() -> None:
    web_dist = REPO_ROOT / "web" / "dist"
    assert (web_dist / "index.html").is_file(), (
        "Built web workbench missing at web/dist/index.html; run 'npm --prefix web run build' first."
    )
    _assert_serves_built_spa(web_dist)
