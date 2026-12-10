"""
Dagster Definitions — the entry point that wires assets, resources, and schedules together.

This is what `dagster dev` and the dagster-webserver/daemon containers load.
The module path is referenced in pyproject.toml under [tool.dagster].
"""

from __future__ import annotations

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    build_schedule_from_partitioned_job,
    define_asset_job,
    load_assets_from_modules,
)

from quantumlane_ingestion.assets import go as go_assets
from quantumlane_ingestion.assets import ops as ops_assets
from quantumlane_ingestion.assets import ttc as ttc_assets
from quantumlane_ingestion.resources import GTFSRTResource, PostgresResource, S3Resource
from quantumlane_ingestion.settings import get_settings

settings = get_settings()

# Resources are constructed once per code-server lifetime.
# Pulling all values from settings (env-driven) keeps the wiring honest:
# the same Definitions module works locally and in production.
resources = {
    "postgres": PostgresResource(
        dsn=settings.postgres_dsn,
        pool_max_size=settings.postgres_pool_size,
    ),
    "gtfs_rt": GTFSRTResource(
        timeout_seconds=settings.http_timeout_seconds,
        user_agent=settings.http_user_agent,
    ),
    "s3": S3Resource(
        access_key_id=settings.s3_access_key_id,
        secret_access_key=settings.s3_secret_access_key,
        bucket=settings.s3_bucket,
        region=settings.s3_region,
    ),
}

all_assets = [
    *load_assets_from_modules([ttc_assets]),
    *load_assets_from_modules([go_assets]),
    *load_assets_from_modules([ops_assets]),
]

# Jobs grouped by cadence. Each job materializes a specific selection of assets.
# GO realtime rides in the SAME every-minute run as TTC rather than getting its own
# schedule. Each Dagster run is a separate process (~200 MB) and dagster.yaml caps
# max_concurrent_runs at 3; a third every-minute job would keep the queue at the cap
# (see INCIDENTS.md, Sep 2026 queue pile-up). The assets have no dependencies on each
# other, so a GO failure doesn't block TTC rows — it only marks the run failed.
# GO is included only when a Metrolinx key is configured, so a keyless dev box
# doesn't fail this run every minute. The job keeps its historical name.
_go_realtime_assets = (
    ("go_vehicle_positions", "go_trip_updates", "go_service_alerts")
    if settings.go_secret_params() is not None
    else ()
)

ttc_realtime_30s_job = define_asset_job(
    name="ttc_realtime_30s_job",
    selection=AssetSelection.assets(
        "ttc_vehicle_positions", "ttc_trip_updates", *_go_realtime_assets
    ),
    description=(
        "High-frequency realtime feeds: TTC vehicle positions + trip updates, and all "
        "three GO Transit feeds when QL_GO_API_KEY is set."
    ),
)

ttc_alerts_5m_job = define_asset_job(
    name="ttc_alerts_5m_job",
    selection=AssetSelection.assets("ttc_service_alerts"),
    description="Service alerts; lower cadence is sufficient.",
)

freshness_1m_job = define_asset_job(
    name="freshness_1m_job",
    selection=AssetSelection.assets("freshness_check"),
    description="Per-feed freshness snapshot. Drives the public /freshness page.",
)

partition_maintenance_daily_job = define_asset_job(
    name="partition_maintenance_daily_job",
    selection=AssetSelection.assets("daily_partition_maintenance"),
)

parquet_export_daily_job = define_asset_job(
    name="parquet_export_daily_job",
    selection=AssetSelection.assets("daily_parquet_export"),
)

static_gtfs_daily_job = define_asset_job(
    name="static_gtfs_daily_job",
    selection=AssetSelection.assets("ttc_static_gtfs"),
)

# Manual/backfill handle for GO realtime alone (no schedule: see ttc_realtime_30s_job).
go_realtime_1m_job = define_asset_job(
    name="go_realtime_1m_job",
    selection=AssetSelection.assets("go_vehicle_positions", "go_trip_updates", "go_service_alerts"),
    description="GO Transit realtime feeds, for manual runs. Scheduled via ttc_realtime_30s_job.",
)

go_static_gtfs_daily_job = define_asset_job(
    name="go_static_gtfs_daily_job",
    selection=AssetSelection.assets("go_static_gtfs"),
)

# Schedules. All times in America/Toronto for the daily jobs; cron for sub-minute uses minutes only.
# Note: Dagster cron supports "*/N" syntax. For 30-second cadence we use a sensor in v0.2;
# in v0.1 we settle for every-minute scheduling and accept slightly less frequent polling
# than the design ideal. This is a deliberate v0.1 simplification — see ADR-011.
schedules = [
    ScheduleDefinition(
        name="ttc_realtime_every_minute",
        job=ttc_realtime_30s_job,
        cron_schedule="* * * * *",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
    ScheduleDefinition(
        name="ttc_alerts_every_5_minutes",
        job=ttc_alerts_5m_job,
        cron_schedule="*/5 * * * *",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
    ScheduleDefinition(
        name="freshness_every_minute",
        job=freshness_1m_job,
        cron_schedule="* * * * *",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
    ScheduleDefinition(
        name="partition_maintenance_daily",
        job=partition_maintenance_daily_job,
        cron_schedule="0 2 * * *",
        execution_timezone="America/Toronto",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
    build_schedule_from_partitioned_job(
        parquet_export_daily_job,
        hour_of_day=3,
        minute_of_hour=0,
        default_status=DefaultScheduleStatus.RUNNING,
    ),
    ScheduleDefinition(
        name="static_gtfs_daily",
        job=static_gtfs_daily_job,
        cron_schedule="0 4 * * *",
        execution_timezone="America/Toronto",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
    # 04:30 Toronto: after TTC's 04:00 load (one big load at a time on the small box),
    # and well before the evening "tomorrow's trains" read.
    ScheduleDefinition(
        name="go_static_gtfs_daily",
        job=go_static_gtfs_daily_job,
        cron_schedule="30 4 * * *",
        execution_timezone="America/Toronto",
        default_status=DefaultScheduleStatus.RUNNING,
    ),
]

defs = Definitions(
    assets=all_assets,
    resources=resources,
    jobs=[
        ttc_realtime_30s_job,
        ttc_alerts_5m_job,
        freshness_1m_job,
        partition_maintenance_daily_job,
        parquet_export_daily_job,
        static_gtfs_daily_job,
        go_realtime_1m_job,
        go_static_gtfs_daily_job,
    ],
    schedules=schedules,
)
