"""
Static GTFS loader shared by every agency (TTC, GO Transit, ...).

Each agency module declares its own daily Dagster asset and calls
load_static_gtfs(feed_id=...). The loader full-replaces ONE feed's slice of
static_gtfs.* inside one transaction (atomic snapshot per feed).

Multi-feed layout (migration 0007): every static_gtfs table is LIST-partitioned on
feed_id, one partition per feed (routes_ttc, routes_go, ...). A feed's reload
TRUNCATEs only its own partitions — a metadata operation, no DELETE bloat — so the
TTC reload never touches GO's schedule and vice versa.

Non-partitioned in Dagster terms: agencies publish only the *current* schedule, so
there's nothing to backfill by date. snapshot_date is just a "loaded-on" stamp.

FK load order is kept (agency -> routes -> stops -> trips -> stop_times) even though
the cross-table FKs were dropped in 0007 (FKs between partitioned tables would force
TRUNCATE of every feed at once). Their integrity check lives in _check_orphans(),
run inside the load transaction: an orphan raises, and the whole reload rolls back
— the same outcome the FK violation used to produce.

MEMORY: stop_times.txt is ~200 MB for TTC. It is NEVER parsed into a Python list
or an in-memory CSV buffer — it's streamed row-by-row from the open zip straight
into COPY (see _copy_stop_times), so only ~one row is resident at a time. The
whole DB load runs inside the open-zip context because the stop_times stream reads
from the live zip handle.
"""

from __future__ import annotations

import csv
import io
import zipfile
from datetime import UTC, date, datetime
from typing import Any

import httpx
import structlog
from dagster import MetadataValue

from quantumlane_ingestion.resources import PostgresResource

log = structlog.get_logger(__name__)

LOAD_SHAPES = False

# Feeds that have partitions (created by migrations). feed_id is interpolated into
# partition names below, so it must come from this allow-list, never from input.
# Adding a feed = a migration creating its partitions + an entry here.
KNOWN_FEEDS = frozenset({"ttc", "go", "miway"})

STATIC_TABLES = [
    "stop_times",
    "trips",
    "stops",
    "routes",
    "agency",
    "calendar",
    "calendar_dates",
    "shapes",
]

# GTFS zip magic bytes — guards against a moved/redirected URL returning HTML.
_ZIP_MAGIC = b"PK\x03\x04"


def _b(val: str | None) -> bool:
    """GTFS 0/1 -> bool."""
    return str(val).strip() == "1"


def _i(val: str | None) -> int | None:
    """Parse int; empty string -> None."""
    if val is None or val.strip() == "":
        return None
    return int(val)


def _f(val: str | None) -> float | None:
    """Parse float; empty string -> None."""
    if val is None or val.strip() == "":
        return None
    return float(val)


def _t(val: str | None) -> str | None:
    """Trim text; empty string -> None so optional columns are NULL, not ''."""
    if val is None:
        return None
    v = val.strip()
    return v or None


def _interval(val: str | None) -> str | None:
    """
    GTFS time string ('HH:MM:SS', possibly >24h like '25:30:00') -> the same string.
    Postgres parses it directly as an INTERVAL on input. Empty -> None.
    """
    if val is None or val.strip() == "":
        return None
    return val.strip()


def _gtfs_date(val: str | None) -> date | None:
    """GTFS date 'YYYYMMDD' -> date. Empty -> None."""
    if val is None or val.strip() == "":
        return None
    s = val.strip()
    return date(int(s[0:4]), int(s[4:6]), int(s[6:8]))


def _csv_null(val: Any) -> str:
    r"""Render None as the COPY NULL token (\N); everything else as its string."""
    return r"\N" if val is None else str(val)


def _read_csv(zf: zipfile.ZipFile, name: str) -> list[dict[str, str]]:
    """Read one (small) GTFS .txt from the zip into dict rows.

    For small tables only — do NOT use on stop_times (~200 MB), which is streamed.
    Returns [] if the file isn't present. utf-8-sig strips a BOM so the first header
    key isn't mangled.
    """
    try:
        raw = zf.read(name)
    except KeyError:
        log.warning("gtfs_file_absent", file=name)
        return []
    text = io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8-sig")
    return list(csv.DictReader(text))


def download_zip(url: str, *, user_agent: str, timeout: float) -> bytes:
    """Download a static GTFS zip; fail early and clearly if it isn't one."""
    with httpx.Client(
        timeout=timeout,
        headers={"User-Agent": user_agent},
        follow_redirects=True,
    ) as client:
        resp = client.get(url)
        resp.raise_for_status()
    zip_bytes = resp.content
    # A moved/redirected URL often returns an HTML page (200 OK), which would fail
    # later with a cryptic BadZipFile.
    if not zip_bytes.startswith(_ZIP_MAGIC):
        raise ValueError(
            f"Downloaded content from {url} is not a zip (first bytes: {zip_bytes[:16]!r}). "
            "The URL may have moved or returned an error page."
        )
    return zip_bytes


def load_static_gtfs(
    context: Any,
    postgres: PostgresResource,
    *,
    feed_id: str,
    url: str,
    default_agency_id: str,
    user_agent: str,
    timeout: float,
) -> None:
    """
    Download a feed's static GTFS zip, parse the CSVs, and full-replace that feed's
    partitions of static_gtfs.* inside one transaction.

    default_agency_id fills agency_id when the feed omits it (it's optional in GTFS
    for single-agency feeds).
    """
    if feed_id not in KNOWN_FEEDS:
        raise ValueError(f"Unknown static feed {feed_id!r}; add a partition migration first.")

    snapshot_date = datetime.now(UTC).date()
    context.log.info(f"[{feed_id}] Downloading static GTFS from {url}")
    zip_bytes = download_zip(url, user_agent=user_agent, timeout=timeout)
    context.log.info(f"[{feed_id}] Downloaded {len(zip_bytes) / 1e6:.1f} MB")

    counts: dict[str, int] = {}
    fid = feed_id
    aid = default_agency_id

    # Parse small tables, then truncate + load — ALL inside the open-zip context,
    # because stop_times streams directly from the zip handle into COPY.
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        agency_rows = _read_csv(zf, "agency.txt")
        routes_rows = _read_csv(zf, "routes.txt")
        stops_rows = _read_csv(zf, "stops.txt")
        trips_rows = _read_csv(zf, "trips.txt")
        calendar_rows = _read_csv(zf, "calendar.txt")
        calendar_dates_rows = _read_csv(zf, "calendar_dates.txt")
        # stop_times is NOT read here — streamed below to avoid OOM.
        shapes_rows = _read_csv(zf, "shapes.txt") if LOAD_SHAPES else []

        with postgres.connection() as conn:
            with conn.cursor() as cur:
                # Only this feed's partitions. Names come from KNOWN_FEEDS (checked above).
                cur.execute(
                    "TRUNCATE " + ", ".join(f"static_gtfs.{t}_{fid}" for t in STATIC_TABLES)
                )

                # --- agency ---
                agency_data = [
                    (
                        fid,
                        _t(r.get("agency_id")) or aid,
                        _t(r.get("agency_name")),
                        _t(r.get("agency_url")),
                        _t(r.get("agency_timezone")),
                        _t(r.get("agency_lang")),
                        snapshot_date,
                    )
                    for r in agency_rows
                ]
                cur.executemany(
                    "INSERT INTO static_gtfs.agency "
                    "(feed_id, agency_id, agency_name, agency_url, agency_timezone, agency_lang, "
                    " snapshot_date) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    agency_data,
                )
                counts["agency"] = len(agency_data)

                # --- routes ---
                routes_data = [
                    (
                        fid,
                        _t(r.get("route_id")),
                        _t(r.get("agency_id")) or aid,
                        _t(r.get("route_short_name")),
                        _t(r.get("route_long_name")),
                        _i(r.get("route_type")),
                        _t(r.get("route_color")),
                        _t(r.get("route_text_color")),
                        snapshot_date,
                    )
                    for r in routes_rows
                ]
                cur.executemany(
                    "INSERT INTO static_gtfs.routes "
                    "(feed_id, route_id, agency_id, route_short_name, route_long_name, route_type, "
                    " route_color, route_text_color, snapshot_date) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    routes_data,
                )
                counts["routes"] = len(routes_data)

                # --- stops --- (lon FIRST in ST_MakePoint)
                stops_data = [
                    (
                        fid,
                        _t(r.get("stop_id")),
                        _t(r.get("stop_code")),
                        _t(r.get("stop_name")),
                        _t(r.get("stop_desc")),
                        _f(r.get("stop_lon")),
                        _f(r.get("stop_lat")),
                        _t(r.get("zone_id")),
                        _i(r.get("location_type")),
                        _t(r.get("parent_station")),
                        snapshot_date,
                    )
                    for r in stops_rows
                ]
                cur.executemany(
                    "INSERT INTO static_gtfs.stops "
                    "(feed_id, stop_id, stop_code, stop_name, stop_desc, location, zone_id, "
                    " location_type, parent_station, snapshot_date) "
                    "VALUES (%s, %s, %s, %s, %s, "
                    "        ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography, "
                    "        %s, %s, %s, %s)",
                    stops_data,
                )
                counts["stops"] = len(stops_data)

                # --- trips ---
                trips_data = [
                    (
                        fid,
                        _t(r.get("trip_id")),
                        _t(r.get("route_id")),
                        _t(r.get("service_id")),
                        _t(r.get("trip_headsign")),
                        _i(r.get("direction_id")),
                        _t(r.get("block_id")),
                        _t(r.get("shape_id")),
                        snapshot_date,
                    )
                    for r in trips_rows
                ]
                cur.executemany(
                    "INSERT INTO static_gtfs.trips "
                    "(feed_id, trip_id, route_id, service_id, trip_headsign, direction_id, "
                    " block_id, shape_id, snapshot_date) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    trips_data,
                )
                counts["trips"] = len(trips_data)

                # --- stop_times --- (~200 MB for TTC: streamed from the zip into COPY)
                counts["stop_times"] = _copy_stop_times(cur, zf, fid, snapshot_date)

                # --- calendar --- (0/1 -> bool, YYYYMMDD -> date)
                calendar_data = [
                    (
                        fid,
                        _t(r.get("service_id")),
                        _b(r.get("monday")),
                        _b(r.get("tuesday")),
                        _b(r.get("wednesday")),
                        _b(r.get("thursday")),
                        _b(r.get("friday")),
                        _b(r.get("saturday")),
                        _b(r.get("sunday")),
                        _gtfs_date(r.get("start_date")),
                        _gtfs_date(r.get("end_date")),
                        snapshot_date,
                    )
                    for r in calendar_rows
                ]
                cur.executemany(
                    "INSERT INTO static_gtfs.calendar "
                    "(feed_id, service_id, monday, tuesday, wednesday, thursday, friday, "
                    " saturday, sunday, start_date, end_date, snapshot_date) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    calendar_data,
                )
                counts["calendar"] = len(calendar_data)

                # --- calendar_dates ---
                cal_dates_data = [
                    (
                        fid,
                        _t(r.get("service_id")),
                        _gtfs_date(r.get("date")),
                        _i(r.get("exception_type")),
                        snapshot_date,
                    )
                    for r in calendar_dates_rows
                ]
                cur.executemany(
                    "INSERT INTO static_gtfs.calendar_dates "
                    "(feed_id, service_id, exception_date, exception_type, snapshot_date) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    cal_dates_data,
                )
                counts["calendar_dates"] = len(cal_dates_data)

                # --- shapes --- (skipped by default; map-only)
                if LOAD_SHAPES and shapes_rows:
                    shapes_data = [
                        (
                            fid,
                            _t(r.get("shape_id")),
                            _i(r.get("shape_pt_sequence")),
                            _f(r.get("shape_pt_lon")),
                            _f(r.get("shape_pt_lat")),
                            _f(r.get("shape_dist_traveled")),
                            snapshot_date,
                        )
                        for r in shapes_rows
                    ]
                    cur.executemany(
                        "INSERT INTO static_gtfs.shapes "
                        "(feed_id, shape_id, shape_pt_sequence, shape_pt_location, "
                        " shape_dist_traveled, snapshot_date) "
                        "VALUES (%s, %s, %s, "
                        "        ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography, %s, %s)",
                        shapes_data,
                    )
                    counts["shapes"] = len(shapes_data)

                _check_orphans(cur, fid)

            conn.commit()  # single atomic commit — this feed's snapshot flips here

    context.log.info(f"[{feed_id}] Static GTFS loaded for {snapshot_date}: {counts}")
    context.add_output_metadata(
        {
            "feed_id": MetadataValue.text(feed_id),
            "snapshot_date": MetadataValue.text(str(snapshot_date)),
            **{f"{k}_rows": MetadataValue.int(v) for k, v in counts.items()},
            "shapes_loaded": MetadataValue.bool(LOAD_SHAPES),
        }
    )


# The two referential checks the dropped FKs used to enforce (see module docstring).
_ORPHAN_CHECKS = {
    "trips.route_id -> routes": """
        SELECT COUNT(*) FROM static_gtfs.trips t
        WHERE t.feed_id = %(f)s AND NOT EXISTS (
            SELECT 1 FROM static_gtfs.routes r
            WHERE r.feed_id = %(f)s AND r.route_id = t.route_id)
    """,
    "stop_times.stop_id -> stops": """
        SELECT COUNT(*) FROM static_gtfs.stop_times st
        WHERE st.feed_id = %(f)s AND NOT EXISTS (
            SELECT 1 FROM static_gtfs.stops s
            WHERE s.feed_id = %(f)s AND s.stop_id = st.stop_id)
    """,
}


def _check_orphans(cur: Any, feed_id: str) -> None:
    """Raise (rolling the reload back) if the feed references ids it doesn't define."""
    problems = []
    for name, sql in _ORPHAN_CHECKS.items():
        cur.execute(sql, {"f": feed_id})
        n = cur.fetchone()[0]
        if n:
            problems.append(f"{n} orphan rows for {name}")
    if problems:
        raise ValueError(
            f"[{feed_id}] static GTFS failed referential checks: {'; '.join(problems)}. "
            "Reload rolled back; the previous snapshot is still live."
        )


def _copy_stop_times(cur: Any, zf: zipfile.ZipFile, feed_id: str, snapshot_date: date) -> int:
    """
    Stream stop_times.txt from the open zip straight into COPY, one row at a time.

    stop_times is ~200 MB for TTC — never materialize it as a Python list or an
    in-memory CSV buffer (either would OOM the small box). We read a row from the
    zip, format a single CSV line, write it to the COPY stream, and move on, holding
    ~one row at a time.

    arrival_time/departure_time are GTFS strings (possibly >24h) parsed by Postgres
    as INTERVAL on input. Empty optional fields -> the COPY NULL token (\\N).
    """
    n = 0
    line_buf = io.StringIO()
    line_writer = csv.writer(line_buf)
    with zf.open("stop_times.txt") as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig")
        reader = csv.DictReader(text)
        with cur.copy(
            "COPY static_gtfs.stop_times "
            "(feed_id, trip_id, stop_sequence, stop_id, arrival_time, departure_time, "
            " pickup_type, drop_off_type, shape_dist_traveled, snapshot_date) "
            "FROM STDIN WITH (FORMAT csv, NULL '\\N')"
        ) as copy:
            for r in reader:
                line_buf.seek(0)
                line_buf.truncate(0)
                line_writer.writerow(
                    [
                        feed_id,
                        (r.get("trip_id") or "").strip(),
                        _i(r.get("stop_sequence")),
                        (r.get("stop_id") or "").strip(),
                        _csv_null(_interval(r.get("arrival_time"))),
                        _csv_null(_interval(r.get("departure_time"))),
                        _csv_null(_i(r.get("pickup_type"))),
                        _csv_null(_i(r.get("drop_off_type"))),
                        _csv_null(_f(r.get("shape_dist_traveled"))),
                        snapshot_date.isoformat(),
                    ]
                )
                copy.write(line_buf.getvalue())
                n += 1
    return n
