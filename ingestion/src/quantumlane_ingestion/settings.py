"""
Configuration loaded from environment variables.

Why pydantic-settings:
    Type-checked config at boot time. A typo in a required env var fails fast
    with a clear error rather than silently None'ing through the system.

Env var conventions:
    All vars are prefixed QL_ to namespace cleanly. See .env.example for the full list.
"""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from quantumlane_ingestion import __version__

# Sent on every outbound request. The TTC's gtfsrt.ttc.ca WAF returns 403 to generic
# Python User-Agents (python-requests/*, Python-urllib/*), so this must stay a
# product-identifying string. Derived from the package version so it never goes stale.
DEFAULT_USER_AGENT = f"quantumlane-ingestion/{__version__} (+https://quantumlane.io)"


class Settings(BaseSettings):
    """Top-level config. Reads from environment and from .env in development."""

    model_config = SettingsConfigDict(
        env_prefix="QL_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- Database ---
    postgres_dsn: str = Field(
        default="postgresql://quantumlane:quantumlane@postgres:5432/quantumlane",
        description="PostgreSQL DSN. Example: postgresql://user:pass@host:5432/db",
    )
    postgres_pool_size: int = Field(default=5, ge=1, le=50)

    # --- TTC GTFS-RT feeds ---
    # The TTC retired bustime.ttc.ca in 2026; gtfsrt.ttc.ca is the replacement.
    # `?format=binary` selects protobuf (the host also serves JSON). Configurable for testing.
    ttc_vehicle_positions_url: str = Field(
        default="https://gtfsrt.ttc.ca/vehicles/position?format=binary",
        description="TTC VehiclePositions feed URL.",
    )
    ttc_trip_updates_url: str = Field(
        default="https://gtfsrt.ttc.ca/trips/update?format=binary",
        description="TTC TripUpdates feed URL.",
    )
    ttc_service_alerts_url: str = Field(
        default="https://gtfsrt.ttc.ca/alerts/all?format=binary",
        description="TTC ServiceAlerts feed URL.",
    )
    ttc_static_gtfs_url: str = Field(
        default="https://ckan0.cf.opendata.inter.prod-toronto.ca/dataset/7795b45e-e65a-4465-81fc-c36b9dfff169/resource/cfb6b2b8-6191-41e3-bda1-b175c51148cb/download/TTC%20Routes%20and%20Schedules%20Data.zip",
        description="TTC static GTFS zip URL.",
    )

    ttc_hot_days: int = Field(
        default=2,
        description=(
            "Completed UTC days of TTC kept in Postgres besides today, once archived to S3 "
            "(~10 GB each). An unarchived day stays for the full 3. Clamped to 0-3 where used."
        ),
    )

    # --- MiWay (Mississauga) ---
    # Open feeds, no key. Listed on https://www.mississauga.ca/miway-transit/developer-download/
    miway_enabled: bool = Field(
        default=False,
        description="Poll, store and archive MiWay (QL_MIWAY_ENABLED).",
    )
    miway_hot_days: int = Field(
        default=1,
        description=(
            "Completed UTC days of MiWay kept in Postgres besides today, once archived to "
            "S3. Each weekday is ~3-5 GB. Clamped to 0-3 where used, not rejected here: a "
            "bad value would stop the whole code location, TTC included."
        ),
    )
    miway_vehicle_positions_url: str = Field(
        default="https://www.miapp.ca/gtfs_rt/Vehicle/VehiclePositions.pb",
        description="MiWay VehiclePositions feed URL.",
    )
    miway_trip_updates_url: str = Field(
        default="https://www.miapp.ca/gtfs_rt/TripUpdate/TripUpdates.pb",
        description="MiWay TripUpdates feed URL.",
    )
    miway_service_alerts_url: str = Field(
        default="https://www.miapp.ca/gtfs_rt/Alerts/Alerts.pb",
        description="MiWay ServiceAlerts feed URL.",
    )
    miway_static_gtfs_url: str = Field(
        default="https://www.miapp.ca/GTFS/google_transit.zip",
        description="MiWay static GTFS zip URL.",
    )

    # --- HTTP ---
    http_timeout_seconds: float = Field(default=15.0, ge=1.0, le=120.0)
    http_user_agent: str = Field(
        default=DEFAULT_USER_AGENT,
        description=(
            "UA string sent with every outbound request. Must identify the product: "
            "the TTC WAF rejects generic Python User-Agents with 403."
        ),
    )

    # --- S3 / object storage (cold tier) ---
    # AWS S3 replaced Cloudflare R2 in the v0.3 lakehouse arc (S3-native EMR/Iceberg).
    # Credentials are the quantumlane-spark IAM user's keys; bucket is the cold-tier bucket.
    # NOTE: env_prefix is "QL_", so these read QL_S3_ACCESS_KEY_ID, QL_S3_SECRET_ACCESS_KEY,
    # QL_S3_BUCKET, QL_S3_REGION. If your .env currently uses QL_AWS_ACCESS_KEY_ID /
    # QL_AWS_SECRET_ACCESS_KEY (from the V0.3.0 setup), either rename them to the QL_S3_*
    # form or add validation_alias entries — see the comment on each field below.
    s3_access_key_id: str | None = Field(
        default=None,
        description="AWS access key id for the cold-tier bucket (QL_S3_ACCESS_KEY_ID).",
    )
    s3_secret_access_key: str | None = Field(
        default=None,
        description="AWS secret access key for the cold-tier bucket (QL_S3_SECRET_ACCESS_KEY).",
    )
    s3_bucket: str = Field(
        default="",
        description="Cold-tier S3 bucket name (QL_S3_BUCKET).",
    )
    s3_region: str = Field(
        default="us-east-1",
        description="AWS region of the cold-tier bucket (QL_S3_REGION).",
    )

    # --- Operational ---
    environment: str = Field(default="development", pattern="^(development|staging|production)$")
    log_level: str = Field(default="INFO", pattern="^(DEBUG|INFO|WARNING|ERROR)$")


_settings: Settings | None = None


def get_settings() -> Settings:
    """Cached singleton accessor. Use this rather than constructing Settings() directly."""
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings
