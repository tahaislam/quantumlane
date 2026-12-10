"""
GO Transit commute data access: disruptions on chosen lines, and the planned schedule.

This is the single data-access path for these questions. The private HTTP routes
(private.py) call it; any later surface (an MCP tool, a CLI) must import it rather
than re-implement the SQL, so the answers cannot drift apart.

Vocabulary:
    line   GO's public line code, which is GTFS route_short_name: 'MI' (Milton),
           'LW' (Lakeshore West), 'LE', 'KI', 'BR', 'RH', 'ST'. Metrolinx prefixes
           route_id with a schedule-version date ('01260426-MI'), which changes with
           each static GTFS release, so lines are resolved at query time and never
           stored. A realtime route_id that doesn't match the current static release
           is still matched by its '-MI' suffix.
    stop   a stop_id ('UN', 'MD') or a case-insensitive name fragment ('Meadowvale').

Times: everything in the database is TIMESTAMPTZ (UTC). GTFS schedule times are
offsets from the service day's local midnight in America/Toronto (correct except
on the two DST-change days, where GTFS strictly means "noon minus 12h"; the
error is ≤1h for trips between midnight and 3am on those two nights).
Responses carry ISO-8601 with offset plus a local 'HH:MM' for display.

Freshness is part of the answer: "no disruptions" from a dead feed is a lie, so
every disruptions payload says whether the GO feeds are currently healthy.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

TORONTO = ZoneInfo("America/Toronto")
FEED = "go"

# GTFS-RT TripDescriptor.ScheduleRelationship.CANCELED
CANCELED = 3

# A trip's delay re-notifies when it crosses into a higher band, so "12 min late"
# becoming "25 min late" is a new item for Home Assistant, but 12 -> 14 is not.
DELAY_BANDS_MIN = (5, 10, 15, 20, 30, 45, 60, 90, 120)

# An alert row counts as live while the minute poller keeps seeing it.
ALERT_LIVE_WINDOW = "5 minutes"
# Use trip updates only from a recent poll; older means the feed is stale (reported).
TU_LOOKBACK = "10 minutes"

# GTFS-RT Alert.Effect enum -> label.
EFFECTS = {
    1: "NO_SERVICE",
    2: "REDUCED_SERVICE",
    3: "SIGNIFICANT_DELAYS",
    4: "DETOUR",
    5: "ADDITIONAL_SERVICE",
    6: "MODIFIED_SERVICE",
    7: "OTHER_EFFECT",
    8: "UNKNOWN_EFFECT",
    9: "STOP_MOVED",
    10: "NO_EFFECT",
    11: "ACCESSIBILITY_ISSUE",
}

FetchAll = Callable[[str, dict[str, Any]], list[dict[str, Any]]]

GO_FEEDS = ("go.vehicle_positions", "go.trip_updates", "go.service_alerts")
# Feeds whose health decides whether "nothing reported" can be trusted.
CRITICAL_FEEDS = ("go.trip_updates", "go.service_alerts")


# -----------------------------------------------------------------------------
# Pure helpers (unit-tested without a database)
# -----------------------------------------------------------------------------


def parse_codes(raw: str | Sequence[str] | None) -> list[str]:
    """'MI, lw' -> ['MI', 'LW']; de-duplicated, order kept."""
    if raw is None:
        return []
    parts = raw.split(",") if isinstance(raw, str) else list(raw)
    out: list[str] = []
    for p in parts:
        code = p.strip().upper()
        if code and code not in out:
            out.append(code)
    return out


def delay_band(delay_s: int) -> int:
    """Largest band (minutes) the delay has reached; 0 below the first band."""
    minutes = delay_s / 60
    band = 0
    for b in DELAY_BANDS_MIN:
        if minutes >= b:
            band = b
    return band


def fingerprint(ids: Sequence[str]) -> str:
    """Short, order-independent digest of the active item ids (an HA-friendly state)."""
    if not ids:
        return "clear"
    return hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest()[:12]


def local_hhmm(ts: datetime | None) -> str | None:
    return ts.astimezone(TORONTO).strftime("%H:%M") if ts else None


def item_text(it: dict[str, Any]) -> str:
    """One human line for a disruption item (the notification body)."""
    if it["kind"] == "cancellation":
        return f"{it['line']} {it['departure_local'] or '?'} to {it['headsign'] or '?'}: CANCELLED"
    if it["kind"] == "delay":
        return (
            f"{it['line']} {it['departure_local'] or '?'} to {it['headsign'] or '?'}: "
            f"{it['delay_minutes']} min late"
        )
    return f"{'/'.join(it['lines']) or 'GO'}: {it['header'] or it['effect']}"


STALE_TEXT = "GO data feed is stale: no news is NOT good news right now."


def summarize(items: list[dict[str, Any]], feed_ok: bool) -> str:
    """All item lines, prefixed by a stale-feed warning when silence can't be trusted."""
    lines = ([] if feed_ok else [STALE_TEXT]) + [item_text(it) for it in items]
    return "\n".join(lines) if lines else "No disruptions reported."


# -----------------------------------------------------------------------------
# SQL building blocks
# -----------------------------------------------------------------------------

# Route ids for the requested lines: current static release by short name, plus
# realtime-only ids matched by their '-<LINE>' suffix or bare code.
_LINE_ROUTES_CTE = """
line_routes AS (
    SELECT route_id, route_short_name AS line
    FROM static_gtfs.routes
    WHERE feed_id = 'go' AND upper(route_short_name) = ANY(%(lines)s)
),
line_match AS (
    SELECT DISTINCT r AS route_id, l AS line
    FROM unnest(%(lines)s::text[]) AS l,
         LATERAL (
             SELECT route_id AS r FROM line_routes WHERE line_routes.line = l
             UNION SELECT l
         ) x
)
"""


def _route_line_sql(col: str) -> str:
    """SQL expression mapping a route_id column to a requested line code, or NULL."""
    return f"""(
        SELECT lm.line FROM line_match lm
        WHERE {col} = lm.route_id
           OR upper({col}) = lm.line
           OR upper({col}) LIKE '%%-' || lm.line
        LIMIT 1
    )"""


def resolve_stop_ids(fetch_all: FetchAll, stops: Sequence[str]) -> list[str]:
    """Stop codes/names -> GO stop_ids, expanded to children of matched stations."""
    if not stops:
        return []
    rows = fetch_all(
        """
        WITH m AS (
            SELECT stop_id FROM static_gtfs.stops
            WHERE feed_id = 'go'
              AND (upper(stop_id) = ANY(%(codes)s)
                   OR EXISTS (SELECT 1 FROM unnest(%(names)s::text[]) n
                              WHERE stop_name ILIKE '%%' || n || '%%'))
        )
        SELECT stop_id FROM m
        UNION
        SELECT s.stop_id FROM static_gtfs.stops s
        JOIN m ON s.parent_station = m.stop_id
        WHERE s.feed_id = 'go'
        """,
        {"codes": [s.upper() for s in stops], "names": list(stops)},
    )
    return sorted({r["stop_id"] for r in rows})


# -----------------------------------------------------------------------------
# Feed health
# -----------------------------------------------------------------------------


def feed_health(fetch_all: FetchAll) -> dict[str, dict[str, Any]]:
    rows = fetch_all(
        """
        SELECT DISTINCT ON (feed_key) feed_key, status, lag_seconds, last_record_at, snapshot_at
        FROM ops.freshness_snapshot
        WHERE feed_key = ANY(%(feeds)s) AND snapshot_at > NOW() - INTERVAL '1 day'
        ORDER BY feed_key, snapshot_at DESC
        """,
        {"feeds": list(GO_FEEDS)},
    )
    out = {f: {"status": "unknown", "lag_seconds": None} for f in GO_FEEDS}
    for r in rows:
        out[r["feed_key"]] = {"status": r["status"], "lag_seconds": r["lag_seconds"]}
    return out


def feeds_ok(health: dict[str, dict[str, Any]]) -> bool:
    return all(health[f]["status"] in ("healthy", "lagging") for f in CRITICAL_FEEDS)


# -----------------------------------------------------------------------------
# Disruptions
# -----------------------------------------------------------------------------


@dataclass(frozen=True)
class DisruptionQuery:
    lines: list[str]
    stops: list[str]  # resolved stop_ids; empty = whole line
    min_delay_minutes: int = 10
    horizon_hours: int = 36
    include_network_alerts: bool = True
    max_items: int = 25


def alerts(fetch_all: FetchAll, q: DisruptionQuery) -> list[dict[str, Any]]:
    """
    Live GO alerts that touch the requested lines: by route, by a trip on those
    routes, or (when stops are given) by one of those stops. Alerts naming no
    entity at all are network-wide and included unless disabled.
    """
    rows = fetch_all(
        f"""
        WITH {_LINE_ROUTES_CTE},
        a AS (
            SELECT * FROM realtime.service_alerts
            WHERE agency_id = 'go'
              AND last_seen_at > NOW() - INTERVAL '{ALERT_LIVE_WINDOW}'
              AND (active_period_end IS NULL OR active_period_end > NOW())
              AND (active_period_start IS NULL
                   OR active_period_start < NOW() + make_interval(hours => %(horizon)s))
        )
        SELECT a.alert_id, a.effect, a.cause, a.severity_level, a.header_text,
               a.description_text, a.active_period_start, a.active_period_end,
               a.first_seen_at, a.last_seen_at,
               ARRAY(
                   SELECT DISTINCT {_route_line_sql("ar")}
                   FROM unnest(a.affected_routes) ar
                   WHERE {_route_line_sql("ar")} IS NOT NULL
                   UNION
                   SELECT DISTINCT {_route_line_sql("t.route_id")}
                   FROM static_gtfs.trips t
                   WHERE t.feed_id = 'go' AND t.trip_id = ANY(a.affected_trips)
                     AND {_route_line_sql("t.route_id")} IS NOT NULL
               ) AS lines,
               (cardinality(a.affected_routes) = 0 AND cardinality(a.affected_stops) = 0
                AND cardinality(a.affected_trips) = 0) AS network_wide,
               (a.affected_stops && %(stops)s::text[]) AS at_my_stop
        FROM a
        ORDER BY a.first_seen_at DESC
        """,
        {"lines": q.lines, "stops": q.stops, "horizon": q.horizon_hours},
    )
    out = []
    for r in rows:
        if not (r["lines"] or r["at_my_stop"] or (r["network_wide"] and q.include_network_alerts)):
            continue
        out.append(
            {
                "kind": "alert",
                "id": f"alert:{r['alert_id']}",
                "lines": sorted(r["lines"]),
                "scope": "network" if r["network_wide"] else "line",
                "effect": EFFECTS.get(r["effect"] or 0, "UNKNOWN_EFFECT"),
                "header": r["header_text"],
                "description": r["description_text"],
                "active_from": _iso(r["active_period_start"]),
                "active_until": _iso(r["active_period_end"]),
                "first_seen_at": _iso(r["first_seen_at"]),
            }
        )
    return out


def trip_disruptions(fetch_all: FetchAll, q: DisruptionQuery) -> list[dict[str, Any]]:
    """
    Cancelled and late trips on the requested lines, from the latest GO TripUpdates
    poll. A trip's delay is read at its next not-yet-passed stop: the explicit delay
    field when the feed sends one, else predicted time minus scheduled time. With
    stops given, only trips still due at one of those stops are kept.
    """
    rows = fetch_all(
        f"""
        WITH {_LINE_ROUTES_CTE},
        latest AS (
            SELECT MAX(received_at) AS ts FROM realtime.trip_updates
            WHERE agency_id = 'go' AND received_at > NOW() - INTERVAL '{TU_LOOKBACK}'
        ),
        tu AS (
            SELECT u.*,
                   COALESCE({_route_line_sql("u.route_id")},
                            {_route_line_sql("st.route_id")}) AS line,
                   st.trip_headsign
            FROM realtime.trip_updates u
            JOIN latest ON u.received_at = latest.ts
            LEFT JOIN static_gtfs.trips st ON st.feed_id = 'go' AND st.trip_id = u.trip_id
            WHERE u.agency_id = 'go'
        ),
        mine AS (
            SELECT * FROM tu WHERE line IS NOT NULL
        ),
        -- Service day (local) for schedule arithmetic: the feed's start_date, else today.
        sched AS (
            SELECT m.*,
                   COALESCE(m.start_date, (NOW() AT TIME ZONE 'America/Toronto')::date) AS svc_day
            FROM mine m
        ),
        per_stop AS (
            SELECT s.trip_id, s.line, s.trip_headsign, s.schedule_relationship, s.stop_id,
                   s.stop_sequence, s.svc_day,
                   COALESCE(s.arrival_time, s.departure_time) AS predicted,
                   COALESCE(s.arrival_delay_s, s.departure_delay_s,
                            EXTRACT(EPOCH FROM COALESCE(s.arrival_time, s.departure_time)
                                - ((s.svc_day::timestamp
                                    + COALESCE(stt.arrival_time, stt.departure_time))
                                   AT TIME ZONE 'America/Toronto'))::int
                   ) AS delay_s
            FROM sched s
            LEFT JOIN static_gtfs.stop_times stt
                   ON stt.feed_id = 'go' AND stt.trip_id = s.trip_id
                  AND (stt.stop_sequence = s.stop_sequence OR
                       (s.stop_sequence IS NULL AND stt.stop_id = s.stop_id))
        ),
        trip AS (
            SELECT trip_id, line, trip_headsign, svc_day,
                   bool_or(schedule_relationship = {CANCELED}) AS cancelled,
                   -- delay at the next stop not yet passed
                   (array_agg(delay_s ORDER BY stop_sequence)
                       FILTER (WHERE predicted >= NOW() AND delay_s IS NOT NULL))[1] AS delay_s,
                   bool_or(predicted >= NOW()) OR bool_or(predicted IS NULL) AS still_running
            FROM per_stop
            GROUP BY trip_id, line, trip_headsign, svc_day
        ),
        origin AS (
            SELECT stt.trip_id,
                   (array_agg(stt.stop_id ORDER BY stt.stop_sequence))[1] AS origin_stop,
                   (array_agg(stt.departure_time ORDER BY stt.stop_sequence))[1] AS origin_dep,
                   max(COALESCE(stt.arrival_time, stt.departure_time)) AS last_arr
            FROM static_gtfs.stop_times stt
            WHERE stt.feed_id = 'go' AND stt.trip_id IN (SELECT trip_id FROM trip)
            GROUP BY stt.trip_id
        )
        SELECT t.trip_id, t.line, t.trip_headsign, t.cancelled, t.delay_s,
               o.origin_stop,
               CASE WHEN o.origin_dep IS NULL THEN NULL
                    ELSE (t.svc_day::timestamp + o.origin_dep) AT TIME ZONE 'America/Toronto'
               END AS departure,
               CASE WHEN o.last_arr IS NULL THEN NULL
                    ELSE (t.svc_day::timestamp + o.last_arr) AT TIME ZONE 'America/Toronto'
               END AS scheduled_end,
               (
                 SELECT (t.svc_day::timestamp + x.departure_time) AT TIME ZONE 'America/Toronto'
                 FROM static_gtfs.stop_times x
                 WHERE x.feed_id = 'go' AND x.trip_id = t.trip_id
                   AND x.stop_id = ANY(%(stops)s::text[])
                 ORDER BY x.stop_sequence LIMIT 1
               ) AS my_stop_departure
        FROM trip t
        LEFT JOIN origin o ON o.trip_id = t.trip_id
        WHERE (t.cancelled OR t.delay_s >= %(min_delay_s)s)
          AND (t.cancelled OR t.still_running)
        ORDER BY departure NULLS LAST, t.trip_id
        """,
        {"lines": q.lines, "stops": q.stops, "min_delay_s": q.min_delay_minutes * 60},
    )
    now = datetime.now(UTC)
    out: list[dict[str, Any]] = []
    for r in rows:
        # A cancelled trip stops mattering once its scheduled run is over, even if the
        # feed keeps listing it for the rest of the service day.
        end = r["scheduled_end"]
        if r["cancelled"] and end is not None and end.timestamp() < now.timestamp() - 300:
            continue
        if q.stops:
            mine = r["my_stop_departure"]
            # Keep only trips that serve my stop and haven't left it yet (+ slack for delay).
            slack = max(r["delay_s"] or 0, 0)
            if mine is None or mine.timestamp() + slack < now.timestamp() - 60:
                continue
        base = {
            "line": r["line"],
            "trip_id": r["trip_id"],
            "headsign": r["trip_headsign"],
            "departure": _iso(r["departure"]),
            "departure_local": local_hhmm(r["departure"]),
            "my_stop_departure_local": local_hhmm(r["my_stop_departure"]),
        }
        if r["cancelled"]:
            out.append({"kind": "cancellation", "id": f"cancel:{r['trip_id']}", **base})
        else:
            band = delay_band(r["delay_s"])
            out.append(
                {
                    "kind": "delay",
                    "id": f"delay:{r['trip_id']}:{band}",
                    "delay_minutes": round(r["delay_s"] / 60),
                    **base,
                }
            )
    return out


def disruptions(fetch_all: FetchAll, q: DisruptionQuery) -> dict[str, Any]:
    """Everything Home Assistant needs for one poll, including whether to trust it."""
    health = feed_health(fetch_all)
    ok = feeds_ok(health)
    trips = trip_disruptions(fetch_all, q)
    alert_items = alerts(fetch_all, q)
    items = (trips + alert_items)[: q.max_items]
    for it in items:
        it["text"] = item_text(it)
    ids = [i["id"] for i in items]
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "lines": q.lines,
        "stops": q.stops,
        "feed_ok": ok,
        "feeds": health,
        "count": len(items),
        "ids": ids,
        "fingerprint": fingerprint(ids),
        "summary": summarize(items, ok),
        "items": items,
    }


# -----------------------------------------------------------------------------
# Planned schedule
# -----------------------------------------------------------------------------


def schedule(
    fetch_all: FetchAll,
    *,
    line: str,
    from_stops: list[str],
    to_stops: list[str],
    service_date: date,
    after: time | None = None,
    before: time | None = None,
    limit: int = 30,
) -> list[dict[str, Any]]:
    """
    Planned trips on `line` that call at a from-stop and later at a to-stop on
    `service_date`. Service activity follows GTFS: calendar (weekday + date range)
    with calendar_dates additions (1) and removals (2); GO feeds often use
    calendar_dates alone, which this handles.
    """
    rows = fetch_all(
        f"""
        WITH {_LINE_ROUTES_CTE},
        active AS (
            SELECT service_id FROM static_gtfs.calendar c
            WHERE c.feed_id = 'go' AND %(d)s BETWEEN c.start_date AND c.end_date
              AND CASE extract(isodow FROM %(d)s::date)
                    WHEN 1 THEN monday WHEN 2 THEN tuesday WHEN 3 THEN wednesday
                    WHEN 4 THEN thursday WHEN 5 THEN friday WHEN 6 THEN saturday
                    ELSE sunday END
            UNION
            SELECT service_id FROM static_gtfs.calendar_dates
            WHERE feed_id = 'go' AND exception_date = %(d)s AND exception_type = 1
            EXCEPT
            SELECT service_id FROM static_gtfs.calendar_dates
            WHERE feed_id = 'go' AND exception_date = %(d)s AND exception_type = 2
        )
        SELECT t.trip_id, t.trip_headsign, lm.line,
               a.stop_id AS from_stop, b.stop_id AS to_stop,
               (%(d)s::timestamp + a.departure_time) AT TIME ZONE 'America/Toronto' AS departs,
               (%(d)s::timestamp + b.arrival_time) AT TIME ZONE 'America/Toronto' AS arrives
        FROM static_gtfs.trips t
        JOIN line_match lm ON lm.route_id = t.route_id
        JOIN active ON active.service_id = t.service_id
        JOIN static_gtfs.stop_times a
             ON a.feed_id = 'go' AND a.trip_id = t.trip_id AND a.stop_id = ANY(%(from)s)
        JOIN static_gtfs.stop_times b
             ON b.feed_id = 'go' AND b.trip_id = t.trip_id AND b.stop_id = ANY(%(to)s)
            AND b.stop_sequence > a.stop_sequence
        WHERE t.feed_id = 'go'
          AND (%(after)s::interval IS NULL OR a.departure_time >= %(after)s::interval)
          AND (%(before)s::interval IS NULL OR a.departure_time <= %(before)s::interval)
        ORDER BY departs
        LIMIT %(limit)s
        """,
        {
            "lines": [line],
            "d": service_date,
            "from": from_stops,
            "to": to_stops,
            "after": after.isoformat() if after else None,
            "before": before.isoformat() if before else None,
            "limit": limit,
        },
    )
    return [
        {
            "trip_id": r["trip_id"],
            "line": r["line"],
            "headsign": r["trip_headsign"],
            "from_stop": r["from_stop"],
            "to_stop": r["to_stop"],
            "departs": _iso(r["departs"]),
            "arrives": _iso(r["arrives"]),
            "departs_local": local_hhmm(r["departs"]),
            "arrives_local": local_hhmm(r["arrives"]),
            "minutes": round((r["arrives"] - r["departs"]).total_seconds() / 60),
        }
        for r in rows
    ]


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts else None
