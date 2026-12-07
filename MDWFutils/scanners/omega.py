"""Scanner for Omega baryon measurement files."""

from __future__ import annotations

import re
from pathlib import Path
from typing import List

from .base import BaseScanner, ScanResult


class OmegaScanner(BaseScanner):
    """Scanner for WIT Strange_Baryons Omega correlator files.

    Finds files matching: omega/DATA/Omega_{run_name}n{cfg}.bin
    (default run_name='coul', ignoring backup files such as *.og.bin).
    """

    def __init__(self, run_name: str = "coul"):
        self.run_name = run_name
        self._pattern = re.compile(rf"^Omega_{re.escape(run_name)}n(\d+)\.bin$")

    def scan(self, ensemble_path: Path) -> List[ScanResult]:
        """Find Omega binary files under omega/DATA/ sorted by config number."""
        data_dir = ensemble_path / "omega" / "DATA"
        if not data_dir.exists():
            return []

        results: List[ScanResult] = []
        for file_path in data_dir.iterdir():
            if not file_path.is_file():
                continue
            match = self._pattern.match(file_path.name)
            if not match:
                continue
            cfg_num = int(match.group(1))
            results.append(
                ScanResult(
                    file_path=file_path,
                    config_number=cfg_num,
                    metadata={"files": {"omega": str(file_path)}},
                )
            )

        return sorted(results, key=lambda r: r.config_number)
