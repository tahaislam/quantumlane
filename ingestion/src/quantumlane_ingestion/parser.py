"""
Pure functions that convert GTFS-RT protobuf messages into row dicts
ready for insertion. Kept separate from Dagster so they're trivially unit-testable.

Design notes:
    - These functions take bytes in, return list[dict] out. No I/O, no logging side effects.
    - Field-population signatures are computed here too (used for schema-drift detection).
    - GTFS-RT optional fields are *frequently* not populated; defensive .HasField checks throughout.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any

from google.transit import gtfs_realtime_pb2  # type: ignore[import-untyped]


def parse_feed(payload: bytes) -> gtfs_realtime_pb2.FeedMessage:
    """Parse raw protobuf bytes into a FeedMessage. Raises on invalid protobuf."""
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(payload)
    return feed


def _utc(epoch: int) -> datetime | None:
    """
    POSIX seconds -> UTC datetime; None if unset (0), negative, or not a real date.

    A single garbage value (milliseconds, 2^63) must cost one field, not the whole poll.
    """
    try:
        return datetime.fromtimestamp(epoch, tz=UTC) if epoch > 0 else None
    except (ValueError, OverflowError, OSError):
        return None


def feed_timestamp(feed: gtfs_realtime_pb2.FeedMessage) -> datetime:
    """Extract the feed's header timestamp as a UTC datetime."""
    if not feed.header.HasField("timestamp"):
        # Some agencies don't populate header timestamp. Fall back to now.
        return datetime.now(UTC)
    return _utc(feed.header.timestamp) or datetime.now(UTC)


def payload_hash(payload: bytes) -> str:
    """sha256 of the full protobuf payload. Used for dedupe and audit."""
    return hashlib.sha256(payload).hexdigest()


def _event_time(stu: Any, field: str) -> datetime | None:
    """
    Pull `arrival`/`departure`.time off a StopTimeUpdate as a UTC datetime, or None.

    None when the StopTimeEvent is absent (NO_DATA updates carry neither block), when
    it carries only a delay, or when time is 0 — proto2 defaults an unset int64 to 0,
    and 1970-01-01 is never a real prediction. Never write epoch zero.
    """
    if not stu.HasField(field):
        return None
    event = getattr(stu, field)
    return _utc(event.time) if event.HasField("time") else None


def _event_delay(stu: Any, field: str, derive: bool = False) -> int | None:
    """
    `arrival`/`departure`.delay in seconds, or None when the block or field is absent.

    derive: when the feed gives the scheduled time instead of a delay (MiWay), return
    predicted minus scheduled. Stored at ingest because the static schedule is replaced
    daily: archived rows could not be compared with the right schedule later (ADR-017).
    """
    if not stu.HasField(field):
        return None
    event = getattr(stu, field)
    if event.HasField("delay"):
        return event.delay
    if derive and event.time > 0 and event.scheduled_time > 0:
        return event.time - event.scheduled_time
    return None


def vehicle_position_rows(
    feed: gtfs_realtime_pb2.FeedMessage,
    *,
    agency_id: str,
    received_at: datetime,
) -> list[dict[str, Any]]:
    """
    Convert VehiclePosition entities to row dicts matching realtime.vehicle_positions schema.

    Notes on GTFS-RT semantics that matter here:
        - vehicle.timestamp is per-vehicle and may differ from the feed header timestamp.
          We persist feed_timestamp (header) for ingestion lag analysis, and use vehicle.timestamp
          where available for the actual position observation time (not modeled in v0.1; deferred).
        - position.bearing is degrees clockwise from north, [0, 360).
        - position.speed is meters/second per the spec, but some agencies emit km/h. We trust the spec.
    """
    fts = feed_timestamp(feed)
    rows: list[dict[str, Any]] = []
    payload_hash_str = payload_hash(feed.SerializeToString())

    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        v = entity.vehicle
        if not v.HasField("position"):
            continue  # without a position, the row is meaningless

        pos = v.position
        # gtfsrt.ttc.ca omits the trip block entirely for vehicles not on a trip
        # (deadheading, laying over, out of service) — roughly 40% of entities at
        # any moment. Keep the position; trip_id/route_id/direction_id are NULL.
        trip = v.trip if v.HasField("trip") else None
        vehicle = v.vehicle if v.HasField("vehicle") else None

        rows.append(
            {
                "received_at": received_at,
                "feed_timestamp": fts,
                "agency_id": agency_id,
                "vehicle_id": vehicle.id if vehicle and vehicle.HasField("id") else None,
                "trip_id": trip.trip_id if trip and trip.HasField("trip_id") else None,
                "route_id": trip.route_id if trip and trip.HasField("route_id") else None,
                "direction_id": trip.direction_id
                if trip and trip.HasField("direction_id")
                else None,
                "longitude": pos.longitude,
                "latitude": pos.latitude,
                "bearing": pos.bearing if pos.HasField("bearing") else None,
                "speed_mps": pos.speed if pos.HasField("speed") else None,
                "odometer_m": pos.odometer if pos.HasField("odometer") else None,
                "current_status": v.current_status if v.HasField("current_status") else None,
                "current_stop_sequence": (
                    v.current_stop_sequence if v.HasField("current_stop_sequence") else None
                ),
                "stop_id": v.stop_id if v.HasField("stop_id") else None,
                "congestion_level": v.congestion_level if v.HasField("congestion_level") else None,
                "occupancy_status": v.occupancy_status if v.HasField("occupancy_status") else None,
                "raw_payload_hash": payload_hash_str,
            }
        )
    return rows


# Trip-level relationships that mean "this trip is not running".
_NOT_RUNNING = (
    gtfs_realtime_pb2.TripDescriptor.CANCELED,
    gtfs_realtime_pb2.TripDescriptor.DELETED,
)

# stop_sequence for a whole-trip cancellation that lists no stops. GTFS sequences are
# non-negative, so it can't collide; the column is part of the PK and can't be NULL.
WHOLE_TRIP_SEQUENCE = -1


def trip_update_rows(
    feed: gtfs_realtime_pb2.FeedMessage,
    *,
    agency_id: str,
    received_at: datetime,
    extended: bool = False,
) -> list[dict[str, Any]]:
    """
    Convert TripUpdate entities to row dicts. One row per StopTimeUpdate
    (so a single TripUpdate with 30 stops becomes 30 rows).

    Shapes gtfsrt.ttc.ca emits that the retired bustime feed did not — all pass
    through as-observed, none are dropped:
        - Trips with schedule_relationship NEW (8) or DELETED (7) carrying a
          synthetic *negative* trip_id (e.g. "-1044218284") that is not in the
          static catalog. trip_id is TEXT and schedule_relationship is stored as the
          raw enum int, so both land unchanged; consumers filter on the latter.
        - StopTimeUpdates with schedule_relationship NO_DATA and no arrival/departure
          block at all. Times and delays are NULL for those rows — never epoch zero.
    Unknown enum values (a future addition to the spec) are left unset by protobuf
    and therefore stored as NULL rather than failing the poll.

    extended=True adds what MiWay's feed needs. Off by default so TTC rows are unchanged:
        - A cancelled trip normally carries no StopTimeUpdates at all, so one-row-per-stop
          silently drops it. It gets a single row with stop_sequence = WHOLE_TRIP_SEQUENCE.
        - vehicle_id is stored. MiWay lists trips with no bus assigned, their predictions
          copied from the schedule: NULL is the only sign that they are not "on time".
        - Delays are derived from scheduled_time, but only when a vehicle is assigned.
        - MiWay sometimes publishes a trip twice, with and without its vehicle. The copy
          with the vehicle wins, whatever the order.
    """
    fts = feed_timestamp(feed)
    rows: list[dict[str, Any]] = []
    payload_hash_str = payload_hash(feed.SerializeToString())

    updates = [e.trip_update for e in feed.entity if e.HasField("trip_update")]
    if extended:
        updates = _one_per_trip(updates)

    for tu in updates:
        trip = tu.trip
        vehicle_id = tu.vehicle.id or None if extended else None
        if (
            extended
            and not tu.stop_time_update
            and trip.schedule_relationship in _NOT_RUNNING
            and trip.trip_id
        ):
            rows.append(
                {
                    "received_at": received_at,
                    "feed_timestamp": fts,
                    "agency_id": agency_id,
                    "trip_id": trip.trip_id,
                    "route_id": trip.route_id if trip.HasField("route_id") else None,
                    "direction_id": trip.direction_id if trip.HasField("direction_id") else None,
                    "start_date": _parse_yyyymmdd(trip.start_date)
                    if trip.HasField("start_date")
                    else None,
                    "schedule_relationship": trip.schedule_relationship,
                    "stop_sequence": WHOLE_TRIP_SEQUENCE,
                    "stop_id": None,
                    "arrival_time": None,
                    "arrival_delay_s": None,
                    "departure_time": None,
                    "departure_delay_s": None,
                    "stop_schedule_relationship": None,
                    "vehicle_id": vehicle_id,
                    "raw_payload_hash": payload_hash_str,
                }
            )
            continue
        for stu in tu.stop_time_update:
            rows.append(
                {
                    "received_at": received_at,
                    "feed_timestamp": fts,
                    "agency_id": agency_id,
                    "trip_id": trip.trip_id if trip.HasField("trip_id") else None,
                    "route_id": trip.route_id if trip.HasField("route_id") else None,
                    "direction_id": trip.direction_id if trip.HasField("direction_id") else None,
                    "start_date": _parse_yyyymmdd(trip.start_date)
                    if trip.HasField("start_date")
                    else None,
                    "schedule_relationship": (
                        trip.schedule_relationship
                        if trip.HasField("schedule_relationship")
                        else None
                    ),
                    "stop_sequence": stu.stop_sequence if stu.HasField("stop_sequence") else None,
                    "stop_id": stu.stop_id if stu.HasField("stop_id") else None,
                    "arrival_time": _event_time(stu, "arrival"),
                    "arrival_delay_s": _event_delay(stu, "arrival", vehicle_id is not None),
                    "departure_time": _event_time(stu, "departure"),
                    "departure_delay_s": _event_delay(stu, "departure", vehicle_id is not None),
                    "stop_schedule_relationship": (
                        stu.schedule_relationship if stu.HasField("schedule_relationship") else None
                    ),
                    "vehicle_id": vehicle_id,
                    "raw_payload_hash": payload_hash_str,
                }
            )
    return rows


def _one_per_trip(updates: list[Any]) -> list[Any]:
    """Keep one TripUpdate per (trip_id, start_date), preferring one with a vehicle."""
    best: dict[tuple[str, str], Any] = {}
    for tu in updates:
        key = (tu.trip.trip_id, tu.trip.start_date)
        if key not in best or (tu.vehicle.id and not best[key].vehicle.id):
            best[key] = tu
    return list(best.values())


def service_alert_rows(
    feed: gtfs_realtime_pb2.FeedMessage,
    *,
    agency_id: str,
    received_at: datetime,
) -> list[dict[str, Any]]:
    """
    Convert Alert entities to row dicts. Alerts are upserted on (agency_id, alert_id)
    with last_seen_at refreshed each cycle.
    """
    fts = feed_timestamp(feed)
    rows: list[dict[str, Any]] = []
    payload_hash_str = payload_hash(feed.SerializeToString())

    for entity in feed.entity:
        if not entity.HasField("alert"):
            continue
        a = entity.alert

        affected_routes = sorted({s.route_id for s in a.informed_entity if s.HasField("route_id")})
        affected_stops = sorted({s.stop_id for s in a.informed_entity if s.HasField("stop_id")})
        affected_trips = sorted(
            {
                s.trip.trip_id
                for s in a.informed_entity
                if s.HasField("trip") and s.trip.HasField("trip_id")
            }
        )

        # active_period is repeated; v0.1 takes the first window. v0.2 may model multi-window alerts.
        active_start = active_end = None
        if a.active_period:
            ap = a.active_period[0]
            if ap.HasField("start"):
                active_start = _utc(ap.start)
            if ap.HasField("end"):
                active_end = _utc(ap.end)

        rows.append(
            {
                "alert_id": entity.id,
                "agency_id": agency_id,
                "first_seen_at": received_at,
                "last_seen_at": received_at,
                "feed_timestamp": fts,
                "cause": a.cause if a.HasField("cause") else None,
                "effect": a.effect if a.HasField("effect") else None,
                "severity_level": a.severity_level if a.HasField("severity_level") else None,
                "header_text": _translated_text(a.header_text),
                "description_text": _translated_text(a.description_text),
                "affected_routes": affected_routes,
                "affected_stops": affected_stops,
                "affected_trips": affected_trips,
                "active_period_start": active_start,
                "active_period_end": active_end,
                "raw_payload_hash": payload_hash_str,
            }
        )
    return rows


def field_signature(feed: gtfs_realtime_pb2.FeedMessage) -> tuple[str, list[str]]:
    """
    Compute a stable signature of which optional fields are populated across all entities.
    Used for schema-drift detection: if the upstream starts populating a new field
    (or stops populating one), the signature hash changes and ops can investigate.

    Returns (sha256_hex, sorted_field_paths).
    """
    paths: set[str] = set()
    for entity in feed.entity:
        _collect_populated_paths(entity, "", paths)
    sorted_paths = sorted(paths)
    sig = hashlib.sha256("\n".join(sorted_paths).encode()).hexdigest()
    return sig, sorted_paths


def _collect_populated_paths(message: Any, prefix: str, out: set[str]) -> None:
    """
    Walk a protobuf message and collect dotted paths of populated fields.

    Uses the modern protobuf 5.x FieldDescriptor API (is_repeated, type attrs).
    The older `label == LABEL_REPEATED` pattern doesn't work under the upb-backed
    C++ implementation shipped with protobuf >= 5.
    """
    from google.protobuf.descriptor import FieldDescriptor

    for field, value in message.ListFields():
        path = f"{prefix}.{field.name}" if prefix else field.name
        out.add(path)
        if field.type == FieldDescriptor.TYPE_MESSAGE:
            if field.is_repeated:
                for item in value:
                    _collect_populated_paths(item, path, out)
            else:
                _collect_populated_paths(value, path, out)


def _translated_text(translated: Any) -> str | None:
    """Pull a single string out of a TranslatedString. Prefers English, falls back to first available."""
    if not translated.translation:
        return None
    for t in translated.translation:
        if t.language and t.language.lower().startswith("en"):
            return _clean(t.text)
    return _clean(translated.translation[0].text)


def _parse_yyyymmdd(s: str) -> Any:
    """Parse a GTFS-RT YYYYMMDD date string into a date. Returns None on parse failure."""
    from datetime import date

    try:
        return date(int(s[0:4]), int(s[4:6]), int(s[6:8]))
    except (ValueError, IndexError):
        return None


def _clean(text: str) -> str:
    """Postgres TEXT can't hold NUL; one in an alert would fail the whole insert."""
    return text.replace("\x00", "")
