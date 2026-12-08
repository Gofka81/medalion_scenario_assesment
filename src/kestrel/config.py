"""Run configuration: environment, catalog and table locations."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    landing_dir: Path
    lakehouse_dir: Path
    env: str = "dev"

    def __post_init__(self) -> None:
        if self.env not in {"dev", "prod"}:
            raise ValueError(f"unknown env {self.env!r}; expected 'dev' or 'prod'")
        # Absolute paths: Delta table builders and delta.`path` SQL reject relative ones.
        object.__setattr__(self, "landing_dir", Path(self.landing_dir).resolve())
        object.__setattr__(self, "lakehouse_dir", Path(self.lakehouse_dir).resolve())

    @property
    def catalog(self) -> str:
        return f"kl_{self.env}"

    def table_name(self, layer: str, name: str) -> str:
        """Unity Catalog style name, used in logs and docs."""
        return f"{self.catalog}.{layer}.{name}"

    def table_path(self, layer: str, name: str) -> str:
        """Local Delta location standing in for the UC table."""
        return str(self.lakehouse_dir / self.catalog / layer / name)

    def checkpoint_path(self, layer: str, name: str) -> str:
        """Streaming checkpoint: remembers which source versions a table has already processed."""
        return str(self.lakehouse_dir / "_checkpoints" / self.catalog / layer / name)
