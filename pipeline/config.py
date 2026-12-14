"""Runtime configuration, read once from environment variables.

Everything that differs between a laptop, CI, and the scheduled production run
lives here, so the rest of the code never touches os.environ directly.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = REPO_ROOT / "transform"


@dataclass(frozen=True)
class Settings:
    source: str                 # "polygon" (live API) or "fixture" (offline, synthetic)
    api_key: str | None
    api_base_url: str
    min_seconds_between_calls: float  # free tier allows 5 calls/minute
    warehouse_path: str         # "md:<db>" for MotherDuck, or a local .duckdb file
    lookback_days: int          # how far back daily runs look for missed sessions
    ticker_refresh_days: int    # reference data changes slowly; refresh weekly

    @property
    def is_motherduck(self) -> bool:
        return self.warehouse_path.startswith("md:")


def load_settings(source_override: str | None = None) -> Settings:
    return Settings(
        source=source_override or os.getenv("PIPELINE_SOURCE", "polygon"),
        api_key=os.getenv("POLYGON_API_KEY"),
        api_base_url=os.getenv("POLYGON_BASE_URL", "https://api.polygon.io").rstrip("/"),
        min_seconds_between_calls=float(os.getenv("POLYGON_MIN_SECONDS_BETWEEN_CALLS", "12.5")),
        warehouse_path=os.getenv("WAREHOUSE_PATH", str(REPO_ROOT / "data" / "warehouse.duckdb")),
        lookback_days=int(os.getenv("LOOKBACK_DAYS", "30")),
        ticker_refresh_days=int(os.getenv("TICKER_REFRESH_DAYS", "7")),
    )
