"""
MiWay (Mississauga) ingestion assets: realtime feeds and the static schedule.

Thin bindings over _realtime.py and static_gtfs.py, like ttc.py. Rows land in the shared
realtime.* tables with agency_id = 'miway' and in the 'miway' static_gtfs partitions.

Differences from TTC worth knowing:
    - Off unless QL_MIWAY_ROUTES is set. It names the routes whose trip updates are
      stored: all routes on a weekday is 12-18M rows, ~3-5 GB/day at ~284 bytes per row
      with indexes, against a hot tier that has filled the disk twice. Vehicle positions
      and alerts are small and kept for every route.
    - One asset for all three feeds. Each Dagster step is its own ~200 MB process, and
      this one shares TTC's every-minute run.
    - One quick attempt per feed and no asset retry. The next minute is the retry; a
      slow MiWay server must not hold a run slot and starve TTC.
    - Its server labels the feeds application/protocol-buffer and answers 406 to our
      default Accept: application/x-protobuf, so these requests accept anything (HTML
      error pages are still rejected).
    - The feed gives predicted times without a delay field; delay is predicted minus
      static schedule, computed at query time.
    - route_id equals the public route number ('10'), which overlaps TTC's numbering.
      Always filter by agency_id / feed_id.

Not public: public API surfaces are TTC-only. MiWay is read through the token-gated
/v1/private/miway/* routes.
"""

from __future__ import annotations

from typing import Any

from dagster import asset

# `context` parameters are deliberately unannotated; see ttc.py.
from quantumlane_ingestion.assets._realtime import (
    run_service_alerts,
    run_trip_updates,
    run_vehicle_positions,
)
from quantumlane_ingestion.assets.static_gtfs import load_static_gtfs
from quantumlane_ingestion.resources import GTFSRTResource, PostgresResource
from quantumlane_ingestion.settings import get_settings

AGENCY_ID = "miway"

# The feeds normally regenerate every ~15-30 s; past this they are frozen, not slow.
MAX_FEED_AGE_S = 300


class _FeedContext:
    """Lets the shared run_* functions report metadata under a per-feed prefix."""

    def __init__(self, context: Any, prefix: str, sink: dict[str, Any]) -> None:
        self.log = context.log
        self._prefix = prefix
        self._sink = sink

    def add_output_metadata(self, metadata: dict[str, Any]) -> None:
        self._sink.update({f"{self._prefix}/{k}": v for k, v in metadata.items()})


@asset(
    name="miway_realtime",
    group_name="miway",
    compute_kind="python",
    description="MiWay GTFS-RT trip updates, alerts and vehicle positions. Polled every minute.",
)
def miway_realtime(
    context,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
) -> None:
    settings = get_settings()
    if not settings.miway_enabled:
        raise RuntimeError("QL_MIWAY_ROUTES is empty: MiWay is off. Set it in .env.")

    common: dict[str, Any] = {
        "agency_id": AGENCY_ID,
        "fetch_options": {"quick": True, "accept": "*/*"},
        "max_feed_age_s": MAX_FEED_AGE_S,
    }
    metadata: dict[str, Any] = {}
    failed: list[str] = []

    def attempt(name: str, run: Any, url: str, **extra: Any) -> None:
        # Independent feeds: one failing must not cost the other two. The failure is
        # already in ops.ingestion_failures by the time it reaches here.
        try:
            run(
                _FeedContext(context, name, metadata), gtfs_rt, postgres, url=url, **common, **extra
            )
        except Exception as exc:
            context.log.error(f"{name} failed: {type(exc).__name__}: {exc}")
            failed.append(name)

    attempt(
        "trip_updates",
        run_trip_updates,
        settings.miway_trip_updates_url,
        route_ids=settings.miway_route_ids,
        keep_stopless_cancellations=True,
    )
    attempt("service_alerts", run_service_alerts, settings.miway_service_alerts_url)
    attempt("vehicle_positions", run_vehicle_positions, settings.miway_vehicle_positions_url)

    context.add_output_metadata(metadata)
    if failed:
        raise RuntimeError(f"MiWay feeds failed: {', '.join(failed)}")


@asset(
    name="miway_static_gtfs",
    group_name="miway",
    compute_kind="python",
    description="Daily full-replace load of MiWay's static GTFS into the 'miway' partitions.",
)
def miway_static_gtfs(
    context,
    postgres: PostgresResource,
) -> None:
    """Full-replace the MiWay partitions of static_gtfs.*; see static_gtfs.py."""
    settings = get_settings()
    load_static_gtfs(
        context,
        postgres,
        feed_id=AGENCY_ID,
        url=settings.miway_static_gtfs_url,
        default_agency_id="miway",
        user_agent=settings.http_user_agent,
        timeout=settings.http_timeout_seconds,
    )
