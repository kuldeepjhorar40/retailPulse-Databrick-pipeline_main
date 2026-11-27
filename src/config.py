"""Central configuration. Every path/option can be overridden by CLI flags or environment variables,
so the same code runs in VS Code and in Databricks (point paths at /Volumes/... or /Workspace/...)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

TABLES = ["customers", "products", "orders", "payments", "deliveries", "website_events"]


@dataclass
class Settings:
    data_dir: Path = PROJECT_ROOT / "datasets"
    output_dir: Path = PROJECT_ROOT / "output"
    storage_format: str = "auto"          # auto | delta | parquet  (auto = Delta if usable, else Parquet)
    as_of_date: str = "2025-06-30"        # last date covered by the dataset; later order dates are invalid
    shuffle_partitions: int = 4 
    write_partitions: int = 1          # small data -> few partitions (default 200 is wasteful locally)

    @classmethod
    def from_env(cls, **overrides) -> "Settings":
        s = cls(
            data_dir=Path(os.environ.get("RETAILPULSE_DATA_DIR", cls.data_dir)),
            output_dir=Path(os.environ.get("RETAILPULSE_OUTPUT_DIR", cls.output_dir)),
            storage_format=os.environ.get("RETAILPULSE_FORMAT", cls.storage_format),
            as_of_date=os.environ.get("RETAILPULSE_AS_OF_DATE", cls.as_of_date),
        )
        for k, v in overrides.items():
            if v is not None:
                setattr(s, k, Path(v) if k.endswith("_dir") else v)
        return s

    @property
    def lakehouse_dir(self) -> Path:
        return self.output_dir / "lakehouse"

    @property
    def reports_dir(self) -> Path:
        return self.output_dir / "reports"

    @property
    def quality_dir(self) -> Path:
        return self.output_dir / "quality"

    @property
    def logs_dir(self) -> Path:
        return self.output_dir / "logs"
