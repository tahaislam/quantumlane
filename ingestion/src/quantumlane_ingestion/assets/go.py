"""
GO Transit (Metrolinx) ingestion assets — realtime feeds and the static schedule.

Same shape as ttc.py: assets are thin bindings over the agency-agnostic bodies in
_realtime.py and static_gtfs.py. Rows land in the shared realtime.* tables with
agency_id = 'go', and in the 'go' partitions of static_gtfs.*.

Differences from TTC worth knowing:
    - Realtime needs a Metrolinx Open Data API key (QL_GO_API_KEY), sent as a query
      parameter. It is passed as secret_params so it never appears in logged URLs,
      ops.ingestion_failures, or Dagster tracebacks. Without a key the assets fail
      fast with a clear message, and definitions.py leaves their schedules stopped.
    - Alerts are polled every minute, not every 5: the downstream consumer (a Home
      Assistant commute alert) cares about minutes. One small protobuf per minute.
    - GO publishes train lines and buses in one feed; nothing is filtered at ingest.
      Line selection (Milton 'MI', Lakeshore West 'LW', ...) happens at query time.

Not public: GO data is not surfaced on the website or the public /v1 endpoints
(those are scoped to agency_id = 'ttc'); it is read through the token-gated
/v1/private/go/* API routes.
"""

from __future__ import annotations

from dagster import asset

# `context` parameters are deliberately unannotated — see ttc.py.
from quantumlane_ingestion.assets._realtime import (
    run_service_alerts,
    run_trip_updates,
    run_vehicle_positions,
)
from quantumlane_ingestion.assets.static_gtfs import load_static_gtfs
from quantumlane_ingestion.assets.ttc import ASSET_RETRY
from quantumlane_ingestion.resources import GTFSRTResource, PostgresResource
from quantumlane_ingestion.settings import get_settings

AGENCY_ID = "go"


def _require_key() -> dict[str, str]:
    params = get_settings().go_secret_params()
    if params is None:
        raise RuntimeError(
            "QL_GO_API_KEY is not set. GO realtime feeds need a Metrolinx Open Data API key; "
            "add it to .env (never commit it) and recreate dagster-code."
        )
    return params


@asset(
    name="go_vehicle_positions",
    group_name="go_realtime",
    compute_kind="python",
    retry_policy=ASSET_RETRY,
    description="GO Transit GTFS-RT VehiclePositions feed. Polled every minute.",
)
def go_vehicle_positions(
    context,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
) -> None:
    run_vehicle_positions(
        context,
        gtfs_rt,
        postgres,
        agency_id=AGENCY_ID,
        url=get_settings().go_vehicle_positions_url,
        secret_params=_require_key(),
    )


@asset(
    name="go_trip_updates",
    group_name="go_realtime",
    compute_kind="python",
    retry_policy=ASSET_RETRY,
    description="GO Transit GTFS-RT TripUpdates feed (delays, cancellations). Polled every minute.",
)
def go_trip_updates(
    context,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
) -> None:
    run_trip_updates(
        context,
        gtfs_rt,
        postgres,
        agency_id=AGENCY_ID,
        url=get_settings().go_trip_updates_url,
        secret_params=_require_key(),
    )


@asset(
    name="go_service_alerts",
    group_name="go_realtime",
    compute_kind="python",
    retry_policy=ASSET_RETRY,
    description="GO Transit GTFS-RT ServiceAlerts feed. Polled every minute.",
)
def go_service_alerts(
    context,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
) -> None:
    run_service_alerts(
        context,
        gtfs_rt,
        postgres,
        agency_id=AGENCY_ID,
        url=get_settings().go_service_alerts_url,
        secret_params=_require_key(),
    )


@asset(
    name="go_static_gtfs",
    group_name="go_static",
    compute_kind="python",
    description="Daily full-replace load of GO Transit's static GTFS into the 'go' partitions.",
)
def go_static_gtfs(
    context,
    postgres: PostgresResource,
) -> None:
    settings = get_settings()
    load_static_gtfs(
        context,
        postgres,
        feed_id=AGENCY_ID,
        url=settings.go_static_gtfs_url,
        default_agency_id="GO",
        user_agent=settings.http_user_agent,
        timeout=settings.http_timeout_seconds,
    )
