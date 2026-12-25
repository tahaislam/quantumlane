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
    early         predicted at least min_early_minutes early and due within EARLY_WITHIN:
                  easier to miss than a late bus
    not_tracking  should have started its trip, but no bus has been assigned to it in live
                  tracking for 5 minutes. It may not be running, or it may only have lost
                  tracking; the text says so.
    alert         a published service alert for the route (and stop, if it names stops)
    no_service    nothing at all is scheduled at these stops today

Only rows with a vehicle_id are live. MiWay also lists trips that have no bus yet, with
predictions copied from the schedule; reading those as "on time" would be a false all-clear.

Trust: `feed_ok` is computed from the last SUCCESSFUL poll of each feed, directly, not
from another job's snapshot, so nothing in between can report a stale "healthy".

Times: TIMESTAMPTZ (UTC) in the database. GTFS times are offsets from the service day's
local midnight and may exceed 24h, so yesterday's service day is always considered too.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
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

# MiWay's predictions exaggerate earliness far ahead: a bus shown 7 minutes early half an
# hour out usually holds at a timing point. Measured on ~2,000 stop visits (holiday
# service), waiting until it is this close still caught ~94% of buses 3+ minutes early.
EARLY_WITHIN = timedelta(minutes=10)

# Every trip observed live had its bus assigned before it started; allow some slack.
NOT_TRACKING_GRACE = timedelta(minutes=3)
# A bus that is cancelled, skipping or untracked stays listed this long after it was last
# expected. Someone may be standing at the stop waiting for exactly that bus.
PROBLEM_LINGER = timedelta(minutes=10)
# How long a bus may be missing from the feed before that is worth saying.
NOT_TRACKING_AFTER = timedelta(minutes=5)

MAX_ALERT_TEXT = 220


def parse_codes(raw: str | None) -> list[str]:
    """'10, 42a,10' -> ['10', '42A']; order kept, duplicates dropped. ValueError if odd."""
    codes = list(dict.fromkeys(c.strip().upper() for c in (raw or "").split(",") if c.strip()))
    if bad := [c for c in codes if not re.fullmatch(r"[A-Z0-9_-]{1,20}", c)]:
        raise ValueError(f"not a route or stop number: {bad!r}")
    return codes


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


def unserved_codes(
    fetch_all: FetchAll, routes: Sequence[str], stops: Sequence[str]
) -> tuple[list[str], list[str]]:
    """
    Requested routes that call at none of the stops, and stops served by none of the
    routes, from today on. That must be an error. A typo that happens to be a real stop, a
    discontinued route, or an expired or empty schedule would otherwise report "nothing
    wrong" forever.
    """
    rows = fetch_all(
        """
        WITH today AS (SELECT (NOW() AT TIME ZONE 'America/Toronto')::date AS d),
        upcoming AS (
            SELECT service_id FROM static_gtfs.calendar, today
            WHERE feed_id = 'miway' AND end_date >= today.d
            UNION
            SELECT service_id FROM static_gtfs.calendar_dates, today
            WHERE feed_id = 'miway' AND exception_type = 1 AND exception_date >= today.d
        )
        SELECT DISTINCT t.route_id, st.stop_id
        FROM static_gtfs.stop_times st
        JOIN static_gtfs.trips t ON t.feed_id = 'miway' AND t.trip_id = st.trip_id
        JOIN upcoming ON upcoming.service_id = t.service_id
        WHERE st.feed_id = 'miway' AND st.stop_id = ANY(%(stops)s)
          AND t.route_id = ANY(%(routes)s) AND COALESCE(st.pickup_type, 0) <> 1
        """,
        {"routes": list(routes), "stops": list(stops)},
    )
    served_routes = {r["route_id"] for r in rows}
    served_stops = {r["stop_id"] for r in rows}
    return (
        [r for r in routes if r not in served_routes],
        [s for s in stops if s not in served_stops],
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
    min_early_minutes: int = 3  # 0 = never report early buses
    lookahead_minutes: int = 60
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
             AND COALESCE(st.pickup_type, 0) <> 1  -- drop-off only: nobody can board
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
               n.scheduled, n.trip_starts,
               now_.cancelled IS TRUE AS cancelled,
               now_.skipped IS TRUE AS skipped,
               live.at AS live_at,
               live.at = latest.ts AS in_latest,
               here.predicted,
               peak.delay_s AS peak_delay_s
        FROM near n
        CROSS JOIN latest
        -- What the latest poll says about the trip and this stop, bus or no bus.
        LEFT JOIN LATERAL (
            SELECT bool_or(u.schedule_relationship IN (3, 7)) AS cancelled,
                   bool_or(u.stop_sequence = n.stop_sequence
                           AND u.stop_schedule_relationship = 1) AS skipped
            FROM realtime.trip_updates u
            WHERE u.agency_id = 'miway' AND u.trip_id = n.trip_id
              AND u.received_at = latest.ts
              AND (u.start_date IS NULL OR u.start_date = n.d)
        ) now_ ON TRUE
        -- The last poll in which the trip had a bus, and its prediction for this stop then.
        LEFT JOIN LATERAL (
            SELECT MAX(u.received_at) AS at
            FROM realtime.trip_updates u
            WHERE u.agency_id = 'miway' AND u.trip_id = n.trip_id
              AND u.vehicle_id IS NOT NULL
              AND u.received_at > NOW() - INTERVAL '3 hours'
              AND (u.start_date IS NULL OR u.start_date = n.d)
        ) live ON TRUE
        LEFT JOIN LATERAL (
            SELECT COALESCE(u.departure_time, u.arrival_time) AS predicted
            FROM realtime.trip_updates u
            WHERE u.agency_id = 'miway' AND u.trip_id = n.trip_id
              AND u.received_at = live.at AND u.stop_sequence = n.stop_sequence
              AND (u.start_date IS NULL OR u.start_date = n.d)
            LIMIT 1
        ) here ON TRUE
        -- Worst delay so far, so an easing or hovering delay isn't news again.
        LEFT JOIN LATERAL (
            SELECT MAX(EXTRACT(EPOCH FROM
                       COALESCE(u.departure_time, u.arrival_time) - n.scheduled)) AS delay_s
            FROM realtime.trip_updates u
            WHERE here.predicted > n.scheduled + INTERVAL '3 minutes'
              AND u.agency_id = 'miway' AND u.trip_id = n.trip_id
              AND u.vehicle_id IS NOT NULL
              AND u.received_at > NOW() - INTERVAL '3 hours'
              AND u.stop_sequence = n.stop_sequence
              AND (u.start_date IS NULL OR u.start_date = n.d)
        ) peak ON TRUE
        ORDER BY COALESCE(here.predicted, n.scheduled), n.trip_id
        """,
        {"routes": q.routes, "stops": q.stops, "lookahead": q.lookahead_minutes},
    )
    now = datetime.now(UTC)
    return [d for r in rows if (d := classify(r, now, q.min_delay_minutes, q.min_early_minutes))]


def classify(
    r: dict[str, Any], now: datetime, min_delay: int, min_early: int = 3
) -> dict[str, Any] | None:
    """
    One scheduled bus + its realtime state -> a departure, or None once it's gone.

    live_at / predicted describe the last poll in which the trip had a bus, which may be
    older than the latest one. A bus that was late and then vanished, was cancelled or
    started skipping the stop is judged by when it was last EXPECTED, not by its schedule:
    by the schedule it is already gone, and the alert would never be raised.
    """
    scheduled, predicted, live_at = r["scheduled"], r["predicted"], r["live_at"]
    passed = live_at and (predicted is None or predicted <= live_at + timedelta(seconds=60))
    if passed and not r["skipped"]:  # a skipped stop carries no time either
        return None
    expected = max(scheduled, predicted) if predicted else scheduled

    delay = None
    band = 0
    if r["cancelled"] or r["skipped"]:
        status = "cancelled" if r["cancelled"] else "skipped"
        predicted = None
    elif r["in_latest"] and predicted:
        if predicted < now - timedelta(seconds=60):
            return None
        delay = (predicted - scheduled).total_seconds() / 60
        peak = max(float(r["peak_delay_s"] or 0) / 60, delay)
        late = peak >= min_delay and delay >= min_delay - DELAY_HYSTERESIS_MIN
        early = 0 < min_early <= -delay and predicted - now <= EARLY_WITHIN
        status = "delay" if late else "early" if early else "live"
        band = delay_band(peak) if late else 0
    else:
        predicted = None
        lost = live_at is None or now - live_at > NOT_TRACKING_AFTER
        overdue = now - r["trip_starts"] > NOT_TRACKING_GRACE
        # "scheduled": not under way yet, or missing for only a poll or two.
        status = "not_tracking" if lost and overdue else "scheduled"
    if predicted is None and now > expected + PROBLEM_LINGER:
        return None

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
    if kind == "delay":
        item_id += f":{d['band']}"
    bus = f"{d['scheduled_local']} bus {d['headsign'] or d['route']}"
    text = {
        "cancelled": f"{bus}: CANCELLED",
        "skipped": f"{bus}: will NOT stop at {d['stop']}",
        "delay": f"{bus}: {d['delay_minutes']} min late, now {d['predicted_local']}",
        "early": f"{bus}: {-(d['delay_minutes'] or 0)} min EARLY, now {d['predicted_local']}",
        "not_tracking": f"{bus}: no bus assigned in live tracking, may not be running",
    }[kind]
    return {"id": item_id, "kind": kind, "text": text}


def departure_items(buses: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Items for all departures. Skips are per bus, unless every upcoming bus of a route skips
    the stop (a closed stop, often for weeks): then one item a day says exactly that.
    """
    by_stop: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for d in buses:
        by_stop.setdefault((d["route"], d["stop"]), []).append(d)
    closed = {
        key
        for key, group in by_stop.items()
        if len(group) > 1 and all(d["status"] == "skipped" for d in group)
    }
    items: dict[str, dict[str, Any]] = {}
    for d in buses:
        if (d["route"], d["stop"]) in closed:
            item = {
                "id": f"closed:{d['service_date']}:{d['route']}:{d['stop']}",
                "kind": "skipped",
                "text": f"No route {d['route']} buses are stopping at {d['stop']} right now",
            }
        else:
            item = departure_item(d)
        if item:
            items.setdefault(item["id"], item)
    return list(items.values())


def alerts(fetch_all: FetchAll, q: TripQuery) -> list[dict[str, Any]]:
    """
    Alerts still in the feed that concern these buses. An alert that names routes must
    name one of ours. One that also names stops must name one of ours too: MiWay publishes
    dozens of long-running "stop X moved" notices per route that are noise elsewhere. That
    stop filter only applies to single-route alerts: with several routes the stored lists
    no longer say which stop belongs to which route, so the alert is shown. An alert naming
    neither is network-wide and kept.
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
          AND (cardinality(affected_stops) = 0 OR affected_stops && %(stops)s::text[]
               OR cardinality(affected_routes) > 1)
        ORDER BY first_seen_at DESC, alert_id
        """,
        {"routes": q.routes, "stops": q.stops, "horizon": q.alert_horizon_hours},
    )
    out = []
    for r in rows:
        text = alert_text(r["header_text"], r["description_text"])
        # The wording is part of the id: MiWay edits alerts in place, and "minor detour"
        # becoming "no service" has to be news.
        version = hashlib.sha256(text.encode()).hexdigest()[:8]
        out.append(
            {
                "id": f"alert:{r['alert_id']}:{version}",
                "kind": "alert",
                "text": text,
                "first_seen_at": _iso(r["first_seen_at"]),
            }
        )
    return out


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
    items = departure_items(buses) + alerts(fetch_all, q)
    if not buses and (item := no_service_item(fetch_all, q)):
        items.insert(0, item)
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


def no_service_item(fetch_all: FetchAll, q: TripQuery) -> dict[str, Any] | None:
    """An item when nothing is scheduled at these stops today: an empty list isn't "fine"."""
    today = datetime.now(TORONTO).date()
    if schedule(fetch_all, routes=q.routes, stops=q.stops, service_date=today, limit=1)["count"]:
        return None
    return {
        "id": f"no_service:{today}:{'+'.join(q.routes)}:{'+'.join(q.stops)}",
        "kind": "no_service",
        "text": f"No route {', '.join(q.routes)} buses are scheduled at {', '.join(q.stops)} today",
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
         AND COALESCE(st.pickup_type, 0) <> 1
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
