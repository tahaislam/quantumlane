"""
TTC GTFS ingestion assets — realtime feeds and the static schedule loader.

The asset bodies live in the agency-agnostic modules:
    - _realtime.py   fetch → parse → insert → signature → failure record
    - static_gtfs.py full-replace of this feed's static_gtfs.* partitions

This module only declares the TTC assets (names, groups, cadence descriptions) and
binds them to TTC's URLs and agency_id. See miway.py for the second agency.

Failure handling (realtime):
    Any uncaught exception is recorded in ops.ingestion_failures with a sample
    of the payload (first 4KB) before being re-raised so Dagster marks the run failed.
    Tenacity-level retries happen inside the GTFSRTResource for transient HTTP errors;
    by the time we reach this layer, retries have been exhausted.
"""

from __future__ import annotations

from dagster import Backoff, Jitter, RetryPolicy, asset

# NOTE: Asset `context` parameters are deliberately left unannotated.
# Under `from __future__ import annotations` (used throughout this codebase for modern
# type syntax), annotations become string literals at runtime. Dagster's context-type
# validator compares the annotation against its expected classes and rejects the string.
# The simplest robust fix is to omit the annotation on `context` specifically.
# Resources passed as keyword args (gtfs_rt, postgres) are annotated normally because
# Dagster resolves those via resource_defs keys, not via type hints.
from quantumlane_ingestion.assets._realtime import (
    run_service_alerts,
    run_trip_updates,
    run_vehicle_positions,
)
from quantumlane_ingestion.assets.static_gtfs import load_static_gtfs
from quantumlane_ingestion.resources import GTFSRTResource, PostgresResource
from quantumlane_ingestion.settings import get_settings

AGENCY_ID = "ttc"

# Retry policy for the asset itself (separate from the in-resource HTTP retries).
# We keep this conservative: most failures should already have been handled at the HTTP layer.
ASSET_RETRY = RetryPolicy(max_retries=2, delay=5, backoff=Backoff.EXPONENTIAL, jitter=Jitter.FULL)


@asset(
    name="ttc_vehicle_positions",
    group_name="ttc_realtime",
    compute_kind="python",
    retry_policy=ASSET_RETRY,
    description="TTC GTFS-RT VehiclePositions feed. Polled every 30 seconds.",
)
def ttc_vehicle_positions(
    context,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
) -> None:
    run_vehicle_positions(
        context,
        gtfs_rt,
        postgres,
        agency_id=AGENCY_ID,
        url=get_settings().ttc_vehicle_positions_url,
    )


@asset(
    name="ttc_trip_updates",
    group_name="ttc_realtime",
    compute_kind="python",
    retry_policy=ASSET_RETRY,
    description="TTC GTFS-RT TripUpdates feed. Polled every 30 seconds.",
)
def ttc_trip_updates(
    context,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
) -> None:
    run_trip_updates(
        context,
        gtfs_rt,
        postgres,
        agency_id=AGENCY_ID,
        url=get_settings().ttc_trip_updates_url,
    )


@asset(
    name="ttc_service_alerts",
    group_name="ttc_realtime",
    compute_kind="python",
    retry_policy=ASSET_RETRY,
    description="TTC GTFS-RT ServiceAlerts feed. Polled every 5 minutes.",
)
def ttc_service_alerts(
    context,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
) -> None:
    run_service_alerts(
        context,
        gtfs_rt,
        postgres,
        agency_id=AGENCY_ID,
        url=get_settings().ttc_service_alerts_url,
    )


@asset(
    name="ttc_static_gtfs",
    group_name="ttc_static",
    compute_kind="python",
    description="Daily full-replace load of TTC's static GTFS into static_gtfs.* (atomic snapshot).",
)
def ttc_static_gtfs(
    context,
    postgres: PostgresResource,
) -> None:
    """Full-replace the TTC partitions of static_gtfs.* — see static_gtfs.py."""
    settings = get_settings()
    load_static_gtfs(
        context,
        postgres,
        feed_id=AGENCY_ID,
        url=settings.ttc_static_gtfs_url,
        default_agency_id="ttc",
        user_agent=settings.http_user_agent,
        timeout=settings.http_timeout_seconds,
    )
