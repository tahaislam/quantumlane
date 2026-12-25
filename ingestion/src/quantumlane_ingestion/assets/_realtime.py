"""
Shared GTFS-RT ingestion steps, used by every agency's realtime assets.

Each agency module (ttc.py, go.py) declares its own Dagster assets — names, groups,
descriptions, cadence — and delegates the body to the run_* functions here, so the
fetch → parse → insert → signature → failure-record sequence and its SQL exist
exactly once. Adding an agency must not mean copying this file.

Each run_* function:
    1. Fetches the protobuf payload (in-resource retries for transient HTTP errors)
    2. Parses it into row dicts via the pure-functions parser
    3. Bulk-inserts / upserts into the shared realtime.* table, tagged with agency_id
    4. Records a field signature for schema-drift detection
On any exception it records the failure in ops.ingestion_failures (first 4KB of the
payload) and re-raises so Dagster marks the run failed.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import psycopg
import structlog
from dagster import MetadataValue

from quantumlane_ingestion.parser import (
    field_signature,
    parse_feed,
    service_alert_rows,
    trip_update_rows,
    vehicle_position_rows,
)
from quantumlane_ingestion.resources import GTFSRTResource, PostgresResource

log = structlog.get_logger(__name__)


def _is_frozen(context: Any, feed: Any, feed_key: str, max_age_s: int | None) -> bool:
    """
    True when the upstream keeps serving an old snapshot (header timestamp too old).

    A frozen feed answers 200 with valid protobuf, so polls "succeed" while the data is
    dead. Callers that pass max_feed_age_s skip such a poll without recording a field
    signature, which is what downstream liveness checks read. Not an exception: failing
    and retrying every minute would not thaw the feed.
    """
    if max_age_s is None or not feed.header.HasField("timestamp"):
        return False
    age = int(datetime.now(UTC).timestamp()) - feed.header.timestamp
    if age <= max_age_s:
        return False
    context.log.warning(f"{feed_key}: upstream feed is frozen ({age}s old); poll ignored.")
    context.add_output_metadata({"skipped": "frozen_feed", "feed_age_s": age})
    return True


def record_failure(
    pg: PostgresResource,
    feed_key: str,
    exc: BaseException,
    sample: bytes | None,
) -> None:
    """Persist a failure to ops.ingestion_failures. Never raises — failure to record is logged only."""
    try:
        truncated = sample is not None and len(sample) > 4096
        sample_bytes = sample[:4096] if sample else None
        pg.execute(
            """
            INSERT INTO ops.ingestion_failures
                (feed_key, error_class, error_message, sample_payload, sample_payload_truncated)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (feed_key, type(exc).__name__, str(exc)[:2000], sample_bytes, truncated),
        )
    except Exception:
        log.exception("failed_to_record_failure", feed_key=feed_key)


def record_field_signature(
    pg: PostgresResource,
    feed_key: str,
    sig_hash: str,
    fields: list[str],
) -> None:
    """Upsert a field signature observation. New signatures appear as new rows."""
    pg.execute(
        """
        INSERT INTO ops.feed_field_signatures (feed_key, signature_hash, populated_fields)
        VALUES (%s, %s, %s)
        ON CONFLICT (feed_key, signature_hash) DO UPDATE
            SET last_seen_at = NOW(),
                sample_count = ops.feed_field_signatures.sample_count + 1
        """,
        (feed_key, sig_hash, fields),
    )


# -----------------------------------------------------------------------------
# Vehicle Positions
# -----------------------------------------------------------------------------


def run_vehicle_positions(
    context: Any,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
    *,
    agency_id: str,
    url: str,
    secret_params: dict[str, str] | None = None,
    fetch_options: dict[str, Any] | None = None,
    max_feed_age_s: int | None = None,
) -> None:
    feed_key = f"{agency_id}.vehicle_positions"
    payload: bytes | None = None
    try:
        payload = gtfs_rt.fetch_protobuf(url, secret_params=secret_params, **(fetch_options or {}))
        feed = parse_feed(payload)
        if _is_frozen(context, feed, feed_key, max_feed_age_s):
            return
        received_at = datetime.now(UTC)
        rows = vehicle_position_rows(feed, agency_id=agency_id, received_at=received_at)

        if not rows:
            context.log.warning("Feed parsed successfully but contained zero vehicle positions.")
            context.add_output_metadata({"rows_inserted": 0, "feed_entities": len(feed.entity)})
            return

        with postgres.connection() as conn:
            _bulk_insert_vehicle_positions(conn, rows)
            conn.commit()

        sig_hash, sig_fields = field_signature(feed)
        record_field_signature(postgres, feed_key, sig_hash, sig_fields)

        context.add_output_metadata(
            {
                "rows_inserted": len(rows),
                "feed_entities": len(feed.entity),
                "feed_timestamp": MetadataValue.text(
                    datetime.fromtimestamp(feed.header.timestamp, tz=UTC).isoformat()
                    if feed.header.HasField("timestamp")
                    else "n/a"
                ),
                "field_signature": MetadataValue.text(sig_hash[:12]),
            }
        )
    except Exception as exc:
        record_failure(postgres, feed_key, exc, payload)
        raise


def _bulk_insert_vehicle_positions(conn: psycopg.Connection, rows: list[dict[str, Any]]) -> None:
    """
    Bulk insert with ON CONFLICT DO NOTHING.
    The composite PK (received_at, agency_id, vehicle_id, feed_timestamp) means
    re-running a poll within the same second is idempotent at the row level.
    """
    sql = """
        INSERT INTO realtime.vehicle_positions (
            received_at, feed_timestamp, agency_id, vehicle_id, trip_id, route_id,
            direction_id, location, bearing, speed_mps, odometer_m,
            current_status, current_stop_sequence, stop_id, congestion_level,
            occupancy_status, raw_payload_hash
        ) VALUES (
            %(received_at)s, %(feed_timestamp)s, %(agency_id)s, %(vehicle_id)s,
            %(trip_id)s, %(route_id)s, %(direction_id)s,
            ST_SetSRID(ST_MakePoint(%(longitude)s, %(latitude)s), 4326)::geography,
            %(bearing)s, %(speed_mps)s, %(odometer_m)s,
            %(current_status)s, %(current_stop_sequence)s, %(stop_id)s,
            %(congestion_level)s, %(occupancy_status)s, %(raw_payload_hash)s
        )
        ON CONFLICT DO NOTHING
    """
    with conn.cursor() as cur:
        cur.executemany(sql, rows)


# -----------------------------------------------------------------------------
# Trip Updates
# -----------------------------------------------------------------------------


def run_trip_updates(
    context: Any,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
    *,
    agency_id: str,
    url: str,
    secret_params: dict[str, str] | None = None,
    fetch_options: dict[str, Any] | None = None,
    max_feed_age_s: int | None = None,
    route_ids: frozenset[str] | None = None,
    keep_stopless_cancellations: bool = False,
) -> None:
    """
    route_ids: store only these routes' rows (None = all). Trip updates are by far the
    largest table, so a feed that is only needed for a few routes should say so. A poll
    with entities but none on those routes is still a successful poll.
    """
    feed_key = f"{agency_id}.trip_updates"
    payload: bytes | None = None
    try:
        payload = gtfs_rt.fetch_protobuf(url, secret_params=secret_params, **(fetch_options or {}))
        feed = parse_feed(payload)
        if _is_frozen(context, feed, feed_key, max_feed_age_s):
            return
        received_at = datetime.now(UTC)
        rows = trip_update_rows(
            feed,
            agency_id=agency_id,
            received_at=received_at,
            keep_stopless_cancellations=keep_stopless_cancellations,
        )
        if route_ids is not None:
            rows = [r for r in rows if r["route_id"] in route_ids]

        if not rows and (route_ids is None or not feed.entity):
            context.log.warning("Feed parsed successfully but contained zero trip updates.")
            context.add_output_metadata({"rows_inserted": 0, "feed_entities": len(feed.entity)})
            return

        if rows:
            with postgres.connection() as conn:
                _bulk_insert_trip_updates(conn, rows)
                conn.commit()

        sig_hash, sig_fields = field_signature(feed)
        record_field_signature(postgres, feed_key, sig_hash, sig_fields)

        context.add_output_metadata(
            {
                "rows_inserted": len(rows),
                "feed_entities": len(feed.entity),
                "field_signature": MetadataValue.text(sig_hash[:12]),
            }
        )
    except Exception as exc:
        record_failure(postgres, feed_key, exc, payload)
        raise


def _bulk_insert_trip_updates(conn: psycopg.Connection, rows: list[dict[str, Any]]) -> None:
    sql = """
        INSERT INTO realtime.trip_updates (
            received_at, feed_timestamp, agency_id, trip_id, route_id, direction_id,
            start_date, schedule_relationship, stop_sequence, stop_id,
            arrival_time, arrival_delay_s, departure_time, departure_delay_s,
            stop_schedule_relationship, raw_payload_hash
        ) VALUES (
            %(received_at)s, %(feed_timestamp)s, %(agency_id)s, %(trip_id)s,
            %(route_id)s, %(direction_id)s, %(start_date)s, %(schedule_relationship)s,
            %(stop_sequence)s, %(stop_id)s, %(arrival_time)s, %(arrival_delay_s)s,
            %(departure_time)s, %(departure_delay_s)s,
            %(stop_schedule_relationship)s, %(raw_payload_hash)s
        )
        ON CONFLICT DO NOTHING
    """
    with conn.cursor() as cur:
        cur.executemany(sql, rows)


# -----------------------------------------------------------------------------
# Service Alerts (upsert pattern, not append)
# -----------------------------------------------------------------------------


def run_service_alerts(
    context: Any,
    gtfs_rt: GTFSRTResource,
    postgres: PostgresResource,
    *,
    agency_id: str,
    url: str,
    secret_params: dict[str, str] | None = None,
    fetch_options: dict[str, Any] | None = None,
    max_feed_age_s: int | None = None,
) -> None:
    feed_key = f"{agency_id}.service_alerts"
    payload: bytes | None = None
    try:
        payload = gtfs_rt.fetch_protobuf(url, secret_params=secret_params, **(fetch_options or {}))
        feed = parse_feed(payload)
        if _is_frozen(context, feed, feed_key, max_feed_age_s):
            return
        received_at = datetime.now(UTC)
        rows = service_alert_rows(feed, agency_id=agency_id, received_at=received_at)

        with postgres.connection() as conn:
            if rows:
                _upsert_service_alerts(conn, rows)
            conn.commit()

        sig_hash, sig_fields = field_signature(feed)
        record_field_signature(postgres, feed_key, sig_hash, sig_fields)

        context.add_output_metadata(
            {
                "rows_upserted": len(rows),
                "feed_entities": len(feed.entity),
                "field_signature": MetadataValue.text(sig_hash[:12]),
            }
        )
    except Exception as exc:
        record_failure(postgres, feed_key, exc, payload)
        raise


def _upsert_service_alerts(conn: psycopg.Connection, rows: list[dict[str, Any]]) -> None:
    sql = """
        INSERT INTO realtime.service_alerts (
            alert_id, agency_id, first_seen_at, last_seen_at, feed_timestamp,
            cause, effect, severity_level, header_text, description_text,
            affected_routes, affected_stops, affected_trips,
            active_period_start, active_period_end, raw_payload_hash
        ) VALUES (
            %(alert_id)s, %(agency_id)s, %(first_seen_at)s, %(last_seen_at)s, %(feed_timestamp)s,
            %(cause)s, %(effect)s, %(severity_level)s, %(header_text)s, %(description_text)s,
            %(affected_routes)s, %(affected_stops)s, %(affected_trips)s,
            %(active_period_start)s, %(active_period_end)s, %(raw_payload_hash)s
        )
        ON CONFLICT (agency_id, alert_id) DO UPDATE SET
            last_seen_at = EXCLUDED.last_seen_at,
            feed_timestamp = EXCLUDED.feed_timestamp,
            cause = EXCLUDED.cause,
            effect = EXCLUDED.effect,
            severity_level = EXCLUDED.severity_level,
            header_text = EXCLUDED.header_text,
            description_text = EXCLUDED.description_text,
            affected_routes = EXCLUDED.affected_routes,
            affected_stops = EXCLUDED.affected_stops,
            affected_trips = EXCLUDED.affected_trips,
            active_period_start = EXCLUDED.active_period_start,
            active_period_end = EXCLUDED.active_period_end,
            raw_payload_hash = EXCLUDED.raw_payload_hash
    """
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
