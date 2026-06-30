"""Central, env-driven configuration.

Every tunable lives here and is read from the environment with a sensible
default, so the same code runs locally (MinIO/Postgres in Docker) and on AWS
(S3/RDS) by changing environment variables only -- no code edits.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import List, Optional, Tuple


def _env(key: str, default: str = "") -> str:
    return os.environ.get(key, default)


def _parse_competitions(raw: str) -> List[Tuple[int, int]]:
    """Parse "43:3,11:90" -> [(43, 3), (11, 90)]."""
    pairs: List[Tuple[int, int]] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        comp, _, season = token.partition(":")
        pairs.append((int(comp), int(season)))
    return pairs


@dataclass(frozen=True)
class S3Config:
    # Empty endpoint => boto3 talks to real AWS S3. Set to MinIO locally.
    endpoint_url: Optional[str] = field(
        default_factory=lambda: _env("S3_ENDPOINT_URL", "http://minio:9000") or None
    )
    access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "minioadmin"))
    secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "minioadmin"))
    region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))
    raw_bucket: str = field(default_factory=lambda: _env("RAW_BUCKET", "football-raw"))


@dataclass(frozen=True)
class WarehouseConfig:
    host: str = field(default_factory=lambda: _env("WAREHOUSE_HOST", "postgres"))
    port: int = field(default_factory=lambda: int(_env("WAREHOUSE_PORT", "5432")))
    database: str = field(default_factory=lambda: _env("WAREHOUSE_DB", "football"))
    user: str = field(default_factory=lambda: _env("WAREHOUSE_USER", "football"))
    password: str = field(default_factory=lambda: _env("WAREHOUSE_PASSWORD", "football"))

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"


@dataclass(frozen=True)
class SourceConfig:
    base_url: str = field(
        default_factory=lambda: _env(
            "STATSBOMB_BASE_URL",
            "https://raw.githubusercontent.com/statsbomb/open-data/master/data",
        )
    )
    competitions: List[Tuple[int, int]] = field(
        default_factory=lambda: _parse_competitions(_env("COMPETITIONS", "43:3"))
    )
    # Optional cap on matches per competition (fast dev/test runs). 0 = no cap.
    max_matches: int = field(
        default_factory=lambda: int(_env("MAX_MATCHES", "0") or "0")
    )


@dataclass(frozen=True)
class SparkConfig:
    driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "3g"))
    cores: int = field(default_factory=lambda: int(_env("SPARK_CORES", "4")))
    shuffle_partitions: int = field(
        default_factory=lambda: int(_env("SPARK_SHUFFLE_PARTITIONS", "16")))


# Module-level singletons (cheap dataclasses; re-read env if you re-import).
S3 = S3Config()
WAREHOUSE = WarehouseConfig()
SOURCE = SourceConfig()
SPARK = SparkConfig()

# ---- Storage key layout (raw layer) --------------------------------------
# Raw layer = untouched JSON, partitioned for cheap selective reads.
RAW_PREFIX = "raw"


def key_competitions() -> str:
    return f"{RAW_PREFIX}/competitions/competitions.json"


def key_matches(competition_id: int, season_id: int) -> str:
    return (
        f"{RAW_PREFIX}/matches/competition_id={competition_id}/"
        f"season_id={season_id}/matches.json"
    )


def key_events(competition_id: int, season_id: int, match_id: int) -> str:
    return (
        f"{RAW_PREFIX}/events/competition_id={competition_id}/"
        f"season_id={season_id}/match_id={match_id}.json"
    )


def key_lineups(competition_id: int, season_id: int, match_id: int) -> str:
    return (
        f"{RAW_PREFIX}/lineups/competition_id={competition_id}/"
        f"season_id={season_id}/match_id={match_id}.json"
    )


def events_glob(competition_id: int, season_id: int) -> str:
    """Spark-readable prefix for all event files in a competition-season."""
    return (
        f"{RAW_PREFIX}/events/competition_id={competition_id}/"
        f"season_id={season_id}/"
    )
