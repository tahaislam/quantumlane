"""
MiWay trip data access: what is happening to the next buses at one or more stops, and
the planned schedule.

The single data-access path for these questions. The private HTTP routes (private.py)
call it; any later surface must import it rather than re-implement the SQL.

Everything is anchored on the STATIC SCHEDULE at the boarding stop, then compared with
the latest realtime poll. That direction matters: starting from the realtime feed can
only describe buses that are in it, and MiWay buses that don't run may simply be absent.

Item kinds:
    cancelled     the feed marks the trip cancelled
    skipped       the bus is running but will not serve this stop (detour, closed stop)
    delay         predicted at least min_delay_minutes late at this stop
    early         predicted at least EARLY_MIN minutes early: easier to miss than a late bus
    not_tracking  should have left its first stop 5+ minutes ago but has not been in the
                  feed for 5 minutes. It may not be running, or it may only have lost
                  tracking; the text says so.
    alert         a published service alert for the route (and stop, if it names stops)

Trust: `feed_ok` is computed from the last SUCCESSFUL poll of each feed, directly, not
from another job's snapshot, so nothing in between can report a stale "healthy".

Times: TIMESTAMPTZ (UTC) in the database. GTFS times are offsets from the service day's
local midnight and may exceed 24h, so yesterday's service day is always considered too.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

TORONTO = ZoneInfo("America/Toronto")

FetchAll = Callable[[str, dict[str, Any]], list[dict[str, Any]]]

FEEDS = ("miway.trip_updates", "miway.service_alerts")
# Polled every minute; three missed polls means don't trust silence.
FEED_MAX_AGE_S = 200

# A delay is a new item only when it reaches a higher band, so 12 -> 14 min stays quiet.
DELAY_BANDS_MIN = (5, 10, 15, 20, 30, 45, 60, 90, 120)
# Once reported, a delay stays listed until it drops this far below the threshold, so a
# prediction hovering around the threshold doesn't notify over and over.
DELAY_HYSTERESIS_MIN = 2

EARLY_MIN = 3

MAX_ALERT_TEXT = 220


def parse_codes(raw: str | None) -> list[str]:
    """'10, 42a,10' -> ['10', '42A']; order kept, duplicates dropped."""
    return list(dict.fromkeys(c.strip().upper() for c in (raw or "").split(",") if c.strip()))


def delay_band(minutes: float) -> int:
    """Largest band the delay has reached; 0 below the first band."""
    return max((b for b in DELAY_BANDS_MIN if minutes >= b), default=0)


def fingerprint(ids: Sequence[str]) -> str:
    """Short, order-independent digest of the active item ids."""
    return hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest()[:12] if ids else "clear"


def local_hhmm(ts: datetime | None) -> str | None:
    return ts.astimezone(TORONTO).strftime("%H:%M") if ts else None


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts else None


# Service ids running on each day of a `days(d)` CTE. calendar plus calendar_dates
# additions (1) minus removals (2); MiWay publishes calendar_dates only.
_ACTIVE_CTE = """
active AS (
    SELECT days.d, c.service_id
    FROM days JOIN static_gtfs.calendar c
      ON c.feed_id = 'miway' AND days.d BETWEEN c.start_date AND c.end_date
     AND (ARRAY[c.monday, c.tuesday, c.wednesday, c.thursday, c.friday, c.saturday,
                c.sunday])[extract(isodow FROM days.d)::int]
    UNION
    SELECT days.d, x.service_id
    FROM days JOIN static_gtfs.calendar_dates x
      ON x.feed_id = 'miway' AND x.exception_date = days.d AND x.exception_type = 1
    EXCEPT
    SELECT days.d, x.service_id
    FROM days JOIN static_gtfs.calendar_dates x
      ON x.feed_id = 'miway' AND x.exception_date = days.d AND x.exception_type = 2
)
"""


def unknown_codes(
    fetch_all: FetchAll, routes: Sequence[str], stops: Sequence[str]
) -> tuple[list[str], list[str]]:
    """
    Requested routes / stops that are not in the loaded schedule. A typo must be an
    error: "no disruptions" for a stop that doesn't exist is the worst possible answer.
    """
    rows = fetch_all(
        """
        SELECT 'route' AS kind, upper(route_id) AS code FROM static_gtfs.routes
        WHERE feed_id = 'miway' AND upper(route_id) = ANY(%(routes)s)
        UNION ALL
        SELECT 'stop', upper(stop_id) FROM static_gtfs.stops
        WHERE feed_id = 'miway' AND upper(stop_id) = ANY(%(stops)s)
        """,
        {"routes": list(routes), "stops": list(stops)},
    )
    known = {(r["kind"], r["code"]) for r in rows}
    return (
        [r for r in routes if ("route", r) not in known],
        [s for s in stops if ("stop", s) not in known],
    )


def feed_health(fetch_all: FetchAll) -> dict[str, dict[str, Any]]:
    """Age of the last successful, non-frozen poll per feed."""
    rows = fetch_all(
        """
        SELECT feed_key, EXTRACT(EPOCH FROM NOW() - MAX(last_seen_at))::int AS age_s
        FROM ops.feed_field_signatures
        WHERE feed_key = ANY(%(feeds)s)
        GROUP BY feed_key
        """,
        {"feeds": list(FEEDS)},
    )
    ages = {r["feed_key"]: r["age_s"] for r in rows}
    return {
        f: {
            "age_seconds": ages.get(f),
            "ok": ages.get(f) is not None and ages[f] <= FEED_MAX_AGE_S,
        }
        for f in FEEDS
    }


@dataclass(frozen=True)
class TripQuery:
    routes: list[str]
    stops: list[str]  # boarding stops
    min_delay_minutes: int = 10
    lookahead_minutes: int = 90
    alert_horizon_hours: int = 48


def departures(fetch_all: FetchAll, q: TripQuery) -> list[dict[str, Any]]:
    """
    Buses still to come at the boarding stops within the lookahead, each with its
    schedule and realtime state. A late bus stays until its predicted time passes.
    """
    rows = fetch_all(
        f"""
        WITH days AS (
            SELECT (NOW() AT TIME ZONE 'America/Toronto')::date - k AS d
            FROM generate_series(0, 1) k
        ),
        {_ACTIVE_CTE},
        due AS (
            SELECT active.d, t.trip_id, t.trip_headsign, t.route_id,
                   st.stop_id, st.stop_sequence,
                   (active.d::timestamp + st.departure_time)
                       AT TIME ZONE 'America/Toronto' AS scheduled
            FROM static_gtfs.trips t
            JOIN active ON active.service_id = t.service_id
            JOIN static_gtfs.stop_times st
              ON st.feed_id = 'miway' AND st.trip_id = t.trip_id
             AND st.stop_id = ANY(%(stops)s)
            WHERE t.feed_id = 'miway' AND t.route_id = ANY(%(routes)s)
        ),
        near AS (
            SELECT due.*,
                   (due.d::timestamp + (
                       SELECT MIN(o.departure_time) FROM static_gtfs.stop_times o
                       WHERE o.feed_id = 'miway' AND o.trip_id = due.trip_id
                   )) AT TIME ZONE 'America/Toronto' AS trip_starts
            FROM due
            WHERE due.scheduled BETWEEN NOW() - INTERVAL '2 hours'
                                    AND NOW() + make_interval(mins => %(lookahead)s)
        ),
        latest AS (
            SELECT MAX(received_at) AS ts FROM realtime.trip_updates
            WHERE agency_id = 'miway' AND received_at > NOW() - INTERVAL '4 minutes'
        )
        SELECT n.route_id, n.trip_id, n.d AS service_date, n.trip_headsign, n.stop_id,
               n.scheduled, n.trip_starts, here.predicted,
               here.skipped IS TRUE AS skipped,
               trip.cancelled IS TRUE AS cancelled,
               trip.in_latest IS TRUE AS in_latest,
               trip.seen_recently IS TRUE AS seen_recently,
               peak.delay_s AS peak_delay_s
        FROM near n
        CROSS JOIN latest
        LEFT JOIN LATERAL (
            SELECT bool_or(u.received_at = latest.ts) AS in_latest,
                   bool_or(u.received_at = latest.ts
                           AND u.schedule_relationship IN (3, 7)) AS cancelled,
                   TRUE AS seen_recently
            FROM realtime.trip_updates u
            WHERE u.agency_id = 'miway' AND u.trip_id = n.trip_id
              AND u.received_at > NOW() - INTERVAL '5 minutes'
              AND (u.start_date IS NULL OR u.start_date = n.d)
            HAVING COUNT(*) > 0
        ) trip ON TRUE
        LEFT JOIN LATERAL (
            SELECT COALESCE(u.departure_time, u.arrival_time) AS predicted,
                   u.stop_schedule_relationship = 1 AS skipped
            FROM realtime.trip_updates u
            WHERE u.agency_id = 'miway' AND u.trip_id = n.trip_id
              AND u.received_at = latest.ts AND u.stop_sequence = n.stop_sequence
              AND (u.start_date IS NULL OR u.start_date = n.d)
            LIMIT 1
        ) here ON TRUE
        LEFT JOIN LATERAL (
            SELECT MAX(EXTRACT(EPOCH FROM
                       COALESCE(u.departure_time, u.arrival_time) - n.scheduled)) AS delay_s
            FROM realtime.trip_updates u
            WHERE here.predicted > n.scheduled + INTERVAL '3 minutes'
              AND u.agency_id = 'miway' AND u.trip_id = n.trip_id
              AND u.received_at > NOW() - INTERVAL '3 hours'
              AND u.stop_sequence = n.stop_sequence
              AND (u.start_date IS NULL OR u.start_date = n.d)
        ) peak ON TRUE
        ORDER BY COALESCE(here.predicted, n.scheduled), n.trip_id
        """,
        {"routes": q.routes, "stops": q.stops, "lookahead": q.lookahead_minutes},
    )
    now = datetime.now(UTC)
    return [d for r in rows if (d := classify(r, now, q.min_delay_minutes))]


def classify(r: dict[str, Any], now: datetime, min_delay: int) -> dict[str, Any] | None:
    """One scheduled bus + its realtime state -> a departure, or None if it's gone."""
    scheduled, predicted = r["scheduled"], r["predicted"]
    if (predicted or scheduled).timestamp() < now.timestamp() - 60:
        return None

    delay = (predicted - scheduled).total_seconds() / 60 if predicted else None
    band = 0
    if r["cancelled"]:
        status = "cancelled"
    elif r["skipped"]:
        status = "skipped"
    elif delay is not None:
        peak = max(float(r["peak_delay_s"] or 0) / 60, delay)
        late = peak >= min_delay and delay >= min_delay - DELAY_HYSTERESIS_MIN
        status = "delay" if late else "early" if delay <= -EARLY_MIN else "live"
        band = delay_band(peak) if late else 0
    elif r["in_latest"]:
        # The bus is in the feed but this stop is no longer ahead of it: it left early.
        return None
    elif not r["seen_recently"] and (now - r["trip_starts"]).total_seconds() > 300:
        status = "not_tracking"
    else:
        status = "scheduled"  # not under way yet, so nothing to expect in the feed

    return {
        "route": r["route_id"],
        "headsign": r["trip_headsign"],
        "stop": r["stop_id"],
        "trip_id": r["trip_id"],
        "service_date": r["service_date"].isoformat(),
        "scheduled": _iso(scheduled),
        "scheduled_local": local_hhmm(scheduled),
        "predicted": _iso(predicted),
        "predicted_local": local_hhmm(predicted),
        "delay_minutes": round(delay) if delay is not None else None,
        "band": band,
        "status": status,
    }


def departure_item(d: dict[str, Any]) -> dict[str, Any] | None:
    """The notification item for a departure, or None when nothing is wrong with it."""
    kind = d["status"]
    if kind not in ("cancelled", "skipped", "delay", "early", "not_tracking"):
        return None
    # trip_ids repeat every service day, so the date is part of the identity.
    item_id = f"{kind}:{d['service_date']}:{d['trip_id']}:{d['stop']}"
    if kind == "skipped":
        # A closed stop is skipped by every bus, for weeks. Once a day per stop is enough.
        item_id = f"{kind}:{d['service_date']}:{d['route']}:{d['stop']}"
    bus = f"{d['scheduled_local']} bus {d['headsign'] or d['route']}"
    text = {
        "cancelled": f"{bus}: CANCELLED",
        "skipped": f"{bus}: will NOT stop at {d['stop']}",
        "delay": f"{bus}: {d['delay_minutes']} min late, now {d['predicted_local']}",
        "early": f"{bus}: {-(d['delay_minutes'] or 0)} min EARLY, now {d['predicted_local']}",
        "not_tracking": f"{bus}: not showing in live tracking, may not be running",
    }[kind]
    if kind == "delay":
        item_id += f":{d['band']}"
    return {"id": item_id, "kind": kind, "text": text}


def alerts(fetch_all: FetchAll, q: TripQuery) -> list[dict[str, Any]]:
    """
    Alerts still in the feed that concern these buses. An alert that names routes must
    name one of ours, and one that names stops must name one of ours: MiWay publishes
    dozens of long-running "stop X moved" notices per route that are noise elsewhere.
    An alert naming neither is network-wide and kept.
    """
    rows = fetch_all(
        """
        SELECT alert_id, header_text, description_text, active_period_start, first_seen_at
        FROM realtime.service_alerts
        WHERE agency_id = 'miway'
          AND last_seen_at > NOW() - INTERVAL '5 minutes'
          AND (active_period_end IS NULL OR active_period_end > NOW())
          AND (active_period_start IS NULL
               OR active_period_start < NOW() + make_interval(hours => %(horizon)s))
          AND (cardinality(affected_routes) = 0 OR affected_routes && %(routes)s::text[])
          AND (cardinality(affected_stops) = 0 OR affected_stops && %(stops)s::text[])
        ORDER BY first_seen_at DESC, alert_id
        """,
        {"routes": q.routes, "stops": q.stops, "horizon": q.alert_horizon_hours},
    )
    return [
        {
            "id": f"alert:{r['alert_id']}",
            "kind": "alert",
            "text": alert_text(r["header_text"], r["description_text"]),
            "first_seen_at": _iso(r["first_seen_at"]),
        }
        for r in rows
    ]


def alert_text(header: str | None, description: str | None) -> str:
    """MiWay headers are just the route name ('10 Bristol'); the description is the news."""
    text = " ".join((description or header or "Service alert").split())
    return text if len(text) <= MAX_ALERT_TEXT else text[: MAX_ALERT_TEXT - 1].rstrip() + "…"


def status(fetch_all: FetchAll, q: TripQuery) -> dict[str, Any]:
    """Everything Home Assistant needs for one poll, including whether to trust it."""
    health = feed_health(fetch_all)
    ok = all(h["ok"] for h in health.values())
    # With a dead trip feed every bus would look untracked; feed_ok already says so.
    buses = departures(fetch_all, q)
    if not health["miway.trip_updates"]["ok"]:
        buses = [
            {**b, "status": "scheduled"} if b["status"] == "not_tracking" else b for b in buses
        ]
    found = [i for b in buses if (i := departure_item(b))] + alerts(fetch_all, q)
    items = list({i["id"]: i for i in reversed(found)}.values())[::-1]  # first of each id
    ids = [i["id"] for i in items]
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "feed_ok": ok,
        "feeds": health,
        "count": len(items),
        "ids": ids,
        "fingerprint": fingerprint(ids),
        "items": items,
        "departures": buses[:8],
    }


def schedule(
    fetch_all: FetchAll,
    *,
    routes: list[str],
    stops: list[str],
    service_date: date,
    after: time | None = None,
    before: time | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """
    Planned buses at the boarding stops on a date. `schedule_loaded` is False when the
    published schedule has no service at all that day, so "no buses" and "MiWay hasn't
    published that date yet" don't look the same.
    """
    params = {
        "d": service_date,
        "routes": routes,
        "stops": stops,
        "after": after.isoformat() if after else None,
        "before": before.isoformat() if before else None,
        "limit": limit,
    }
    rows = fetch_all(
        f"""
        WITH days AS (SELECT %(d)s::date AS d),
        {_ACTIVE_CTE}
        SELECT t.route_id, t.trip_headsign, st.stop_id,
               (active.d::timestamp + st.departure_time)
                   AT TIME ZONE 'America/Toronto' AS departs
        FROM static_gtfs.trips t
        JOIN active ON active.service_id = t.service_id
        JOIN static_gtfs.stop_times st
          ON st.feed_id = 'miway' AND st.trip_id = t.trip_id AND st.stop_id = ANY(%(stops)s)
        WHERE t.feed_id = 'miway' AND t.route_id = ANY(%(routes)s)
          AND (%(after)s::interval IS NULL OR st.departure_time >= %(after)s::interval)
          AND (%(before)s::interval IS NULL OR st.departure_time <= %(before)s::interval)
        ORDER BY departs, t.trip_id
        LIMIT %(limit)s
        """,
        params,
    )
    loaded = bool(rows) or bool(
        fetch_all(
            f"WITH days AS (SELECT %(d)s::date AS d), {_ACTIVE_CTE} SELECT 1 AS one FROM active LIMIT 1",
            {"d": service_date},
        )
    )
    return {
        "date": service_date.isoformat(),
        "weekday": service_date.strftime("%A"),
        "schedule_loaded": loaded,
        "count": len(rows),
        "departures": [
            {
                "route": r["route_id"],
                "headsign": r["trip_headsign"],
                "stop": r["stop_id"],
                "departs": _iso(r["departs"]),
                "departs_local": local_hhmm(r["departs"]),
            }
            for r in rows
        ],
    }
