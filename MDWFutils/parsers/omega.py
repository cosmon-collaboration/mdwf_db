"""Parser for Omega baryon measurement files."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Optional

from .base import BaseParser


class OmegaParser(BaseParser):
    """Parser for WIT Strange_Baryons Omega correlator files.

    Uses the external Creader binary to extract the real part (column 3) of
    CORR lines for indices ``0,0,0,0,0`` by default.
    """

    NERSC_CREADER = (
        "/global/cfs/cdirs/m2986/cosmon/mdwf/software/build/wit_cpu/devel/extractor/Creader"
    )
    DEFAULT_INDICES = "0,0,0,0,0"

    def __init__(
        self,
        creader_path: Optional[str] = None,
        indices: str = DEFAULT_INDICES,
        ensemble_physics: Optional[Dict[str, float]] = None,
    ):
        self.creader_path = creader_path or os.getenv("MDWF_CREADER_PATH")
        if not self.creader_path and Path(self.NERSC_CREADER).exists():
            self.creader_path = self.NERSC_CREADER
        if not self.creader_path:
            raise ValueError(
                "creader path not specified. Set MDWF_CREADER_PATH environment variable."
            )
        self.indices = indices
        self.ensemble_physics = ensemble_physics or {}

    def parse(self, file_path: Path, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Parse an Omega binary file and record provenance in metadata."""
        target = Path(metadata.get("files", {}).get("omega", file_path))
        omega_corr = self._parse_creader_output(target, self.indices)

        doc_meta = metadata.setdefault("metadata", {})
        doc_meta["source_files"] = [target.name]
        doc_meta["creader_indices"] = self.indices
        masses = {
            k: float(self.ensemble_physics[k])
            for k in ("ml", "ms")
            if self.ensemble_physics.get(k) is not None
        }
        if masses:
            doc_meta["masses"] = masses

        return {"omega": omega_corr}

    def _parse_creader_output(self, file_path: Path, indices: str) -> List[float]:
        """Run Creader and extract the real correlator value (3rd token) from CORR lines."""
        cmd = [self.creader_path, str(file_path), indices]
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                check=True,
            )
        except (subprocess.CalledProcessError, FileNotFoundError) as exc:
            raise ValueError(f"Failed to run creader on {file_path}: {exc}") from exc

        correlators: List[float] = []
        for line in result.stdout.splitlines():
            stripped = line.lstrip()
            if not stripped.startswith("CORR"):
                continue
            parts = stripped.split()
            if len(parts) < 3:
                continue
            try:
                correlators.append(float(parts[2]))
            except ValueError:
                continue

        if not correlators:
            raise ValueError(
                f"No CORR lines returned by creader for {file_path} (indices={indices})"
            )
        return correlators
