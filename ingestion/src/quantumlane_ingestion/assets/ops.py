"""
Operational assets: freshness checks, partition maintenance, parquet exports.

These are the immune system of the platform. They run on schedules independent of
the ingestion assets and write to the ops.* schema.
"""

from __future__ import annotations

import os
import tempfile
import time
from datetime import UTC, date, datetime, timedelta
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from dagster import DailyPartitionsDefinition, MetadataValue, asset

from quantumlane_ingestion.resources import PostgresResource, S3Resource
from quantumlane_ingestion.settings import get_settings

# NOTE: Asset `context` parameters are deliberately unannotated. See assets/ttc.py for rationale.

log = structlog.get_logger(__name__)

# Feed health thresholds. These define what "healthy" means and are deliberately conservative.
# Tweak with care — looser thresholds hide real outages; tighter ones cry wolf.
FRESHNESS_THRESHOLDS = {
    # feed_key: (healthy_max_lag_s, lagging_max_lag_s, stale_max_lag_s)
    # 1 min healthy, 3 min lagging, 10 min stale, then down
    "ttc.vehicle_positions": (60, 180, 600),
    "ttc.trip_updates": (60, 180, 600),
    # alerts can legitimately go an hour without changes
    "ttc.service_alerts": (600, 1800, 3600),
}

# Hard cap on every agency's hot data, in completed UTC days besides today.
HOT_DAYS_MAX = 3
ARCHIVED_AGENCIES = ("ttc", "miway")
REALTIME_PARENTS = ("realtime.vehicle_positions", "realtime.trip_updates")

TRIM_ATTEMPTS = 5
TRIM_RETRY_SECONDS = 30

# Cold-tier export config: which realtime tables get archived, and the timestamp
# column each is range-partitioned / ordered on.
EXPORT_FEEDS = {
    "trip_updates": "received_at",
    "vehicle_positions": "received_at",
}
EXPORT_CHUNK_ROWS = 200_000  # one Parquet row group
EXPORT_FETCH_ROWS = 20_000  # per round trip; each fetch is held in memory in full


@asset(
    name="freshness_check",
    group_name="ops",
    compute_kind="python",
    description="Computes and persists a per-feed freshness snapshot. The /freshness page reads this.",
)
def freshness_check(
    context,
    postgres: PostgresResource,
) -> None:
    """
    For each tracked feed, compute:
      - last_record_at: max(received_at), falling back to ops.feed_watermark when the
        hot tier has no rows at all (outage longer than the 3-day retention window)
      - last_record_source: 'hot' or 'watermark', so the page can say which it is
      - record_count_5min: rows in the last 5 minutes
      - record_count_1h: rows in the last hour
      - lag_seconds: now - last_record_at
      - status: derived from lag against thresholds

    The watermark only ever moves forward. Without it, a long outage reads as
    "never ingested" once retention rotates the last real rows out — freshness
    metadata has to outlive the data's retention window.

    A row is written for every feed every minute. Old snapshots are not deleted here;
    a separate retention job in v0.2 will trim ops.freshness_snapshot to 30 days.
    """
    queries = {
        "ttc.vehicle_positions": (
            "SELECT MAX(received_at), "
            "       COUNT(*) FILTER (WHERE received_at > NOW() - INTERVAL '5 minutes'), "
            "       COUNT(*) FILTER (WHERE received_at > NOW() - INTERVAL '1 hour') "
            "FROM realtime.vehicle_positions WHERE agency_id = 'ttc'"
        ),
        "ttc.trip_updates": (
            "SELECT MAX(received_at), "
            "       COUNT(*) FILTER (WHERE received_at > NOW() - INTERVAL '5 minutes'), "
            "       COUNT(*) FILTER (WHERE received_at > NOW() - INTERVAL '1 hour') "
            "FROM realtime.trip_updates WHERE agency_id = 'ttc'"
        ),
        "ttc.service_alerts": (
            "SELECT MAX(last_seen_at), "
            "       COUNT(*) FILTER (WHERE last_seen_at > NOW() - INTERVAL '5 minutes'), "
            "       COUNT(*) FILTER (WHERE last_seen_at > NOW() - INTERVAL '1 hour') "
            "FROM realtime.service_alerts WHERE agency_id = 'ttc'"
        ),
    }

    snapshot_at = datetime.now(UTC)
    summary: dict[str, str] = {}

    with postgres.connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT feed_key, last_record_at FROM ops.feed_watermark")
            watermarks: dict[str, datetime] = dict(cur.fetchall())

            for feed_key, query in queries.items():
                cur.execute(query)
                row = cur.fetchone()
                hot_max, count_5m, count_1h = row if row else (None, 0, 0)

                last_at, source = _resolve_last_record(hot_max, watermarks.get(feed_key))
                lag_s = int((snapshot_at - last_at).total_seconds()) if last_at else None
                status = _classify(feed_key, lag_s)

                if hot_max is not None:
                    cur.execute(
                        """
                        INSERT INTO ops.feed_watermark (feed_key, last_record_at, updated_at)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (feed_key) DO UPDATE
                            SET last_record_at = GREATEST(ops.feed_watermark.last_record_at,
                                                          EXCLUDED.last_record_at),
                                updated_at = EXCLUDED.updated_at
                        """,
                        (feed_key, hot_max, snapshot_at),
                    )

                cur.execute(
                    """
                    INSERT INTO ops.freshness_snapshot
                        (snapshot_at, feed_key, last_record_at, last_record_source,
                         record_count_5min, record_count_1h, lag_seconds, status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (snapshot_at, feed_key, last_at, source, count_5m, count_1h, lag_s, status),
                )
                summary[feed_key] = f"{status} (lag={lag_s}s, 5m={count_5m}, source={source})"
        conn.commit()

    context.add_output_metadata(
        {feed_key: MetadataValue.text(s) for feed_key, s in summary.items()}
    )


def _resolve_last_record(
    hot_max: datetime | None, watermark: datetime | None
) -> tuple[datetime | None, str | None]:
    """
    Pick the timestamp to report as last_record_at and say where it came from.

    The hot tier wins whenever it has rows. When it is empty the watermark is the
    only memory of when data last flowed; when both are missing the feed has
    genuinely never ingested and the source is None.
    """
    if hot_max is not None:
        return hot_max, "hot"
    if watermark is not None:
        return watermark, "watermark"
    return None, None


def _classify(feed_key: str, lag_s: int | None) -> str:
    """Map a lag reading to a status string."""
    if lag_s is None:
        return "down"
    healthy, lagging, stale = FRESHNESS_THRESHOLDS.get(feed_key, (60, 180, 600))
    if lag_s <= healthy:
        return "healthy"
    if lag_s <= lagging:
        return "lagging"
    if lag_s <= stale:
        return "stale"
    return "down"


@asset(
    name="daily_partition_maintenance",
    group_name="ops",
    compute_kind="python",
    description=(
        "Creates the next 7 days of partitions, drops days older than 3, and drops each "
        "agency's days earlier once their S3 archive is verified."
    ),
)
def daily_partition_maintenance(
    context,
    postgres: PostgresResource,
) -> None:
    """
    Range partitioning requires the partitions to exist before data lands in them.
    We create 7 days ahead so a missed run doesn't break ingestion the next day.

    Retention, in two steps:
      1. Whole days older than 3 are dropped, all agencies together, archived or not.
         (Detached if attached, then dropped; orphans from the old detach-without-drop
         behaviour are swept up by name pattern.) This is the hard cap on disk use.
      2. Each agency's own slice of a day is dropped earlier (QL_TTC_HOT_DAYS,
         QL_MIWAY_HOT_DAYS), but only when ops.cold_exports proves that slice is in S3.
    """
    today = date.today()
    created = []

    with postgres.connection() as conn:
        with conn.cursor() as cur:
            for offset in range(0, 8):  # today through today+7
                day = today + timedelta(days=offset)
                for parent in REALTIME_PARENTS:
                    base = parent.split(".")[1]
                    # The day's shape (one slice per agency) is defined once, in SQL.
                    cur.execute("SELECT ops.ensure_realtime_day(%s, %s)", (base, day))
                    if cur.fetchone()[0]:
                        created.append(_partition_name(parent, day))

            # Drop partitions whose data is > 3 days old (was: detach-only, which leaked orphans)
            cutoff = today - timedelta(days=HOT_DAYS_MAX)
            lost = _unarchived_before(cur, cutoff)
            dropped = []
            for parent in REALTIME_PARENTS:
                dropped.extend(_drop_old_partitions(cur, parent, cutoff))
        conn.commit()

    # After the commit above: a problem here must never undo or block the hard cap.
    settings = get_settings()
    trimmed: list[str] = []
    held: list[str] = []
    for agency, days in (("ttc", settings.ttc_hot_days), ("miway", settings.miway_hot_days)):
        hot_days = min(max(days, 0), HOT_DAYS_MAX)
        done, kept = _trim_archived(context, postgres, agency, today - timedelta(days=hot_days))
        trimmed += done
        held += kept
    context.add_output_metadata(
        {
            "agency_days_trimmed": MetadataValue.text(", ".join(trimmed) or "none"),
            "agency_days_held": MetadataValue.text(", ".join(held) or "none"),
            "dropped_unarchived": MetadataValue.text(", ".join(lost) or "none"),
            "partitions_created": MetadataValue.int(len(created)),
            "partitions_dropped": MetadataValue.int(len(dropped)),
            "created_names": MetadataValue.text(", ".join(created) if created else "none"),
            "dropped_names": MetadataValue.text(", ".join(dropped) if dropped else "none"),
        }
    )
    if lost:
        # The drop itself is right (disk first) and is committed. Failing the run is how the
        # loss gets seen: a log line in a green run is not.
        raise RuntimeError(f"Dropped at the {HOT_DAYS_MAX}-day cap without an archive: {lost}")


def _unarchived_before(cur: Any, cutoff: date) -> list[str]:
    """
    Agency-days about to hit the hard cap with rows but no ops.cold_exports record.

    Only days since the ledger began count, so the first days after migration 0009 and a
    dev box without S3 (empty ledger) don't raise false alarms.
    """
    cur.execute("SELECT MIN(day) FROM ops.cold_exports")
    ledger_start = cur.fetchone()[0]
    if ledger_start is None:
        return []
    lost = []
    for parent in REALTIME_PARENTS:
        schema, base = parent.split(".")
        cur.execute(
            """
            SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND c.relispartition
              AND c.relname ~ %s
            ORDER BY 1
            """,
            (schema, f"^{base}_p[0-9]{{8}}$"),
        )
        for (name,) in cur.fetchall():
            day = datetime.strptime(name[-8:], "%Y%m%d").date()
            if not ledger_start <= day < cutoff:
                continue
            for agency in ARCHIVED_AGENCIES:
                cur.execute(
                    f"""
                    SELECT EXISTS (SELECT 1 FROM {schema}.{name} WHERE agency_id = %(a)s)
                       AND NOT EXISTS (SELECT 1 FROM ops.cold_exports
                                       WHERE table_name = %(t)s AND agency_id = %(a)s
                                         AND day = %(d)s)
                    """,
                    {"a": agency, "t": base, "d": day},
                )
                if cur.fetchone()[0]:
                    lost.append(f"{agency}/{base}/{day}")
    return lost


def _partition_name(parent: str, day: date) -> str:
    """e.g. realtime.vehicle_positions + 2026-04-14 -> vehicle_positions_p20260414"""
    base = parent.split(".")[1]
    return f"{base}_p{day.strftime('%Y%m%d')}"


def _trim_archived(
    context: Any, postgres: PostgresResource, agency: str, cutoff: date
) -> tuple[list[str], list[str]]:
    """
    Drop one agency's slice of each day before `cutoff`, if that slice is safely in S3.

    "Safely" = ops.cold_exports has the agency-day with exactly the row count still in
    Postgres. The ledger row is only written after the upload was read back. A slice that
    can't be proven archived is held, and falls to the 3-day cap like everything else.

    Each slice gets its own transaction and a short lock_timeout, retried a few times, so
    a long reader can't block ingestion or the other slices.
    Returns (dropped, held) names.
    """
    dropped: list[str] = []
    held: list[str] = []
    for parent in REALTIME_PARENTS:
        schema, base = parent.split(".")
        names = postgres.fetch_all(
            """
            SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relkind = 'r' AND c.relname ~ %s
            ORDER BY 1
            """,
            (schema, f"^{base}_p[0-9]{{8}}_{agency}$"),
        )
        for (name,) in names:
            day = datetime.strptime(name.split("_p")[-1][:8], "%Y%m%d").date()
            if day >= cutoff:
                continue
            for attempt in range(TRIM_ATTEMPTS):
                try:
                    problem = _trim_slice(postgres, schema, name, base, agency, day)
                    break
                except psycopg.errors.LockNotAvailable:
                    problem = "locked by another query"
                    if attempt + 1 < TRIM_ATTEMPTS:
                        time.sleep(TRIM_RETRY_SECONDS)
                except psycopg.Error as exc:
                    problem = str(exc)
                    break
            if problem:
                context.log.warning(f"{name}: kept, will retry tomorrow: {problem}")
                held.append(name)
            else:
                dropped.append(name)
    return dropped, held


def _trim_slice(
    postgres: PostgresResource, schema: str, name: str, base: str, agency: str, day: date
) -> str | None:
    """Drop one agency-day if its archive matches; otherwise say why not."""
    with postgres.connection() as conn, conn.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '10s'")
        cur.execute(f"SELECT COUNT(*) FROM {schema}.{name}")
        rows = cur.fetchone()[0]
        cur.execute(
            "SELECT row_count FROM ops.cold_exports "
            "WHERE table_name = %s AND agency_id = %s AND day = %s",
            (base, agency, day),
        )
        archived = cur.fetchone()
        if rows and (archived is None or archived[0] != rows):
            return (
                f"{rows:,} rows in Postgres, archive has "
                f"{f'{archived[0]:,}' if archived else 'no record'}"
            )
        cur.execute(f"DROP TABLE {schema}.{name}")
        conn.commit()
    return None


def _drop_old_partitions(cur, parent: str, cutoff: date) -> list[str]:
    """
    Drop partitions whose date is strictly before cutoff. Returns names dropped.

    Finds partition-shaped tables by name pattern ({base}_pYYYYMMDD) via pg_class,
    NOT via pg_inherits — so this also reclaims previously-detached orphan tables
    left behind by the earlier detach-without-drop behavior. Attached partitions
    are detached first, then dropped; already-detached orphans are dropped directly.
    """
    schema, base = parent.split(".")

    # Names currently attached to this parent (so we know which need detaching first).
    cur.execute(
        """
        SELECT child.relname
        FROM pg_inherits
        JOIN pg_class parent_cls ON pg_inherits.inhparent = parent_cls.oid
        JOIN pg_class child ON pg_inherits.inhrelid = child.oid
        JOIN pg_namespace ns ON parent_cls.relnamespace = ns.oid
        WHERE ns.nspname = %s AND parent_cls.relname = %s
        """,
        (schema, base),
    )
    attached = {row[0] for row in cur.fetchall()}

    # All partition-shaped tables for this parent, attached OR orphaned.
    cur.execute(
        """
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace ns ON c.relnamespace = ns.oid
        WHERE ns.nspname = %s
          AND c.relkind IN ('r', 'p')
          AND c.relname ~ %s
        """,
        (schema, f"^{base}_p[0-9]{{8}}$"),
    )

    dropped = []
    for (child_name,) in cur.fetchall():
        suffix = child_name.rsplit("_p", 1)[1]
        try:
            child_date = date(int(suffix[0:4]), int(suffix[4:6]), int(suffix[6:8]))
        except (ValueError, IndexError):
            continue
        if child_date < cutoff:
            if child_name in attached:
                cur.execute(f"ALTER TABLE {parent} DETACH PARTITION {schema}.{child_name}")
            cur.execute(f"DROP TABLE IF EXISTS {schema}.{child_name}")
            dropped.append(child_name)

    # Agency slices go with their day. This only catches one left behind on its own.
    cur.execute(
        """
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace ns ON c.relnamespace = ns.oid
        WHERE ns.nspname = %s AND c.relkind = 'r' AND NOT c.relispartition
          AND c.relname ~ %s
        """,
        (schema, f"^{base}_p[0-9]{{8}}_[a-z0-9]+$"),
    )
    for (name,) in cur.fetchall():
        if name[len(base) + 2 :][:8] < cutoff.strftime("%Y%m%d"):
            cur.execute(f"DROP TABLE {schema}.{name}")
            dropped.append(name)
    return dropped


# -----------------------------------------------------------------------------
# Cold-tier export (daily reload)
# -----------------------------------------------------------------------------

# Daily partitions for the cold-tier export. start_date is the earliest day that
# could ever be archived; pick the day the cold tier began accumulating (the prod
# reset / first real ingestion day). Partitions before any data existed will simply
# find 0 rows and skip.
EXPORT_PARTITIONS = DailyPartitionsDefinition(start_date="2026-06-18")


@asset(
    name="daily_parquet_export",
    group_name="ops",
    compute_kind="python",
    partitions_def=EXPORT_PARTITIONS,
    description=(
        "Exports one day's realtime feeds to the S3 cold tier as Parquet. "
        "Partitioned by day: the partition key IS the day to archive, so past "
        "partitions can be backfilled from the UI (limited to days still inside "
        "the 3-day hot-tier retention window — older partitions have no source "
        "data and skip)."
    ),
)
def daily_parquet_export(
    context,
    postgres: PostgresResource,
    s3: S3Resource,
) -> None:
    """TTC's cold-tier archival. See _export_agency_day."""
    context.add_output_metadata(
        _export_agency_day(context, postgres, s3, "ttc", _partition_day(context))
    )


# MiWay archiving starts with the feature; earlier days have no data.
MIWAY_EXPORT_PARTITIONS = DailyPartitionsDefinition(start_date="2026-12-25")


@asset(
    name="miway_parquet_export",
    group_name="miway",
    compute_kind="python",
    partitions_def=MIWAY_EXPORT_PARTITIONS,
    description=(
        "Exports one day of MiWay realtime feeds to the S3 cold tier under miway/. "
        "Its verified ledger row is what lets the day leave Postgres early."
    ),
)
def miway_parquet_export(
    context,
    postgres: PostgresResource,
    s3: S3Resource,
) -> None:
    """
    MiWay's cold-tier archival. Separate from TTC's so that neither can fail the other,
    each has its own run-time budget, and either can be backfilled alone.

    Also archives earlier days still in Postgres that have no ledger record, so one failed
    night repairs itself before the 3-day cap. The requested day goes first.
    """
    day = _partition_day(context)
    context.add_output_metadata(_export_agency_day(context, postgres, s3, "miway", day))
    if s3.is_configured():
        for missed in _missed_days(postgres, "miway", day):
            context.log.warning(f"miway {missed}: no archive on record, exporting it now.")
            _export_agency_day(context, postgres, s3, "miway", missed)


def _partition_day(context: Any) -> date:
    """The partition key is the 'YYYY-MM-DD' UTC day to archive."""
    return datetime.strptime(context.partition_key, "%Y-%m-%d").date()


def _missed_days(postgres: PostgresResource, agency: str, before: date) -> list[date]:
    """Days before `before` with this agency's rows still hot and an unrecorded table."""
    missed: set[date] = set()
    for offset in range(1, HOT_DAYS_MAX + 1):
        day = before - timedelta(days=offset)
        start = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
        for table, ts_col in EXPORT_FEEDS.items():
            row = postgres.fetch_one(
                f"""
                SELECT EXISTS (SELECT 1 FROM realtime.{table}
                               WHERE {ts_col} >= %s AND {ts_col} < %s AND agency_id = %s)
                   AND NOT EXISTS (SELECT 1 FROM ops.cold_exports
                                   WHERE table_name = %s AND agency_id = %s AND day = %s)
                """,
                (start, start + timedelta(days=1), agency, table, agency, day),
            )
            if row and row[0]:
                missed.add(day)
    return sorted(missed)


def _cold_key(agency: str, table: str, day: date) -> str:
    """
    TTC keeps its original keys (trip_updates/dt=...), which existing readers depend on.
    Other agencies get their own prefix instead of joining those datasets: ids overlap
    between agencies, so a reader that doesn't filter would silently blend them.
    """
    prefix = "" if agency == "ttc" else f"{agency}/"
    return f"{prefix}{table}/dt={day.isoformat()}/part-0.parquet"


def _export_agency_day(
    context: Any, postgres: PostgresResource, s3: S3Resource, agency: str, target_day: date
) -> dict[str, Any]:
    """
    One Parquet file per table for one agency and one UTC day. Returns output metadata.

    The nightly schedule targets yesterday; backfills target past partitions.

    Backfill caveat: a partition older than the hot tier finds 0 rows and records status
    'skipped_no_data' rather than failing, and leaves any existing archive alone. You
    cannot recover data retention already dropped.

    Memory-safe (named server-side cursor + held-open ParquetWriter) and idempotent
    (deterministic key; a re-run overwrites that day, unless the recorded archive has more
    rows than Postgres does now).

    After each upload the object is read back (size) and compared with the local file, and
    the result goes in ops.cold_exports. A failed check is a warning, not an error: the
    upload itself succeeded, and the only consequence is that nothing is trimmed early.
    """
    if not s3.is_configured():
        context.log.warning("S3 not configured; skipping export.")
        return {"status": MetadataValue.text("skipped_no_s3")}

    # Half-open [day_start, day_end).
    day_start = datetime.combine(target_day, datetime.min.time(), tzinfo=UTC)
    day_end = day_start + timedelta(days=1)
    # A day still being written would be archived short.
    if day_end > datetime.now(UTC):
        raise ValueError(f"{target_day} is not over yet (UTC); refusing to archive it.")

    client = s3.client()
    bucket = s3.bucket

    context.log.info(f"{agency} cold-tier export for {target_day} ({day_start} .. {day_end})")

    per_feed: dict[str, dict] = {}
    any_rows = False

    with postgres.connection() as conn:
        for table, ts_col in EXPORT_FEEDS.items():
            query = (
                f"SELECT * FROM realtime.{table} "
                f"WHERE {ts_col} >= %s AND {ts_col} < %s AND agency_id = %s "
                f"ORDER BY {ts_col}"
            )

            with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
                local_path = tmp.name

            writer = None
            total_rows = 0
            try:
                with conn.cursor(name=f"export_{table}_{target_day:%Y%m%d}") as cur:
                    cur.itersize = EXPORT_FETCH_ROWS
                    cur.execute(query, (day_start, day_end, agency))
                    schema = _arrow_schema(cur.description)

                    batch: list[tuple] = []
                    for row in cur:
                        batch.append(row)
                        if len(batch) >= EXPORT_CHUNK_ROWS:
                            writer, n = _write_batch(writer, local_path, schema, batch)
                            total_rows += n
                            batch = []
                    if batch:
                        writer, n = _write_batch(writer, local_path, schema, batch)
                        total_rows += n

                if writer is None:
                    context.log.warning(f"{table}: 0 rows for {target_day} — skipping")
                    per_feed[table] = {"rows": 0, "bytes": 0}
                    continue
                writer.close()
                writer = None
                any_rows = True

                key = _cold_key(agency, table, target_day)
                if not _may_overwrite(context, postgres, table, agency, target_day, total_rows):
                    per_feed[table] = {"rows": total_rows, "bytes": 0}
                    continue
                client.upload_file(local_path, bucket, key)
                size = os.path.getsize(local_path)

                context.log.info(
                    f"{table}: {total_rows:,} rows -> s3://{bucket}/{key} "
                    f"({size / 1e6:.2f} MB, zstd)"
                )
                per_feed[table] = {"rows": total_rows, "bytes": size}
                _record_verified(
                    context,
                    postgres,
                    client,
                    bucket,
                    key,
                    local_path,
                    table=table,
                    agency=agency,
                    day=target_day,
                    rows=total_rows,
                )
            finally:
                if writer is not None:
                    writer.close()
                if os.path.exists(local_path):
                    os.remove(local_path)

    return {
        "status": MetadataValue.text("ok" if any_rows else "skipped_no_data"),
        "target_day": MetadataValue.text(str(target_day)),
        "trip_updates_rows": MetadataValue.int(per_feed.get("trip_updates", {}).get("rows", 0)),
        "vehicle_positions_rows": MetadataValue.int(
            per_feed.get("vehicle_positions", {}).get("rows", 0)
        ),
        "total_bytes": MetadataValue.int(sum(f["bytes"] for f in per_feed.values())),
    }


# Postgres type OID -> Arrow type. These are the types Arrow inferred from the Python
# values before the schema was explicit, so files stay compatible with older days.
# Anything else (geography arrives as hex text) is a string.
_ARROW_TYPES = {
    20: pa.int64(),  # int8
    21: pa.int64(),  # int2
    23: pa.int64(),  # int4
    700: pa.float64(),  # float4
    701: pa.float64(),  # float8
    1082: pa.date32(),  # date
    1184: pa.timestamp("us", tz="UTC"),  # timestamptz
}


def _arrow_schema(description) -> pa.Schema:
    """
    Column types from the query, not from the data. Inferring from the first batch types
    a column that happens to be all-NULL there as `null`, and the export then fails on
    the first later batch with a real value: a column added mid-day, or one that only a
    second agency populates.
    """
    return pa.schema([(d.name, _ARROW_TYPES.get(d.type_code, pa.string())) for d in description])


def _may_overwrite(
    context: Any, postgres: PostgresResource, table: str, agency: str, day: date, rows: int
) -> bool:
    """
    Guard an existing archive before uploading over it.

    Refuses when the ledger records more rows than Postgres has now (a partial restore, a
    trimmed day): the archive is the better copy. Otherwise withdraws the ledger row, so it
    can't vouch for the old upload while a new one is in flight or fails verification.
    Ledger trouble never stops an export.
    """
    try:
        recorded = postgres.fetch_one(
            "SELECT row_count FROM ops.cold_exports "
            "WHERE table_name = %s AND agency_id = %s AND day = %s",
            (table, agency, day),
        )
        if recorded and recorded[0] > rows:
            context.log.warning(
                f"{agency}/{table}/{day}: archive has {recorded[0]:,} rows, Postgres only "
                f"{rows:,}. Keeping the archive."
            )
            return False
        if recorded:
            postgres.execute(
                "DELETE FROM ops.cold_exports "
                "WHERE table_name = %s AND agency_id = %s AND day = %s",
                (table, agency, day),
            )
    except psycopg.Error as exc:
        context.log.warning(f"ops.cold_exports not readable, exporting anyway: {exc}")
    return True


def _record_verified(
    context: Any,
    postgres: PostgresResource,
    client: Any,
    bucket: str,
    key: str,
    local_path: str,
    *,
    table: str,
    agency: str,
    day: date,
    rows: int,
) -> None:
    """Read the upload back and, only if everything agrees, write the ledger row."""
    size = os.path.getsize(local_path)
    file_rows = pq.read_metadata(local_path).num_rows
    try:
        remote_size = client.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except Exception as exc:
        context.log.warning(f"{key}: could not verify the upload ({type(exc).__name__}: {exc})")
        return
    if remote_size != size or file_rows != rows:
        context.log.warning(
            f"{key}: verification mismatch (bytes {remote_size} vs {size}, "
            f"rows {file_rows} vs {rows}); not recorded as archived."
        )
        return
    try:
        postgres.execute(
            """
            INSERT INTO ops.cold_exports (table_name, agency_id, day, s3_key, row_count, byte_size)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (table_name, agency_id, day) DO UPDATE
                SET s3_key = EXCLUDED.s3_key, row_count = EXCLUDED.row_count,
                    byte_size = EXCLUDED.byte_size, verified_at = NOW()
            """,
            (table, agency, day, key, rows, size),
        )
    except psycopg.Error as exc:
        # No record is the safe state: the day is simply not trimmed early.
        context.log.warning(f"{key}: uploaded, but not recorded in ops.cold_exports: {exc}")


def _write_batch(writer, local_path: str, schema: pa.Schema, batch: list[tuple]):
    """Append a batch of rows to the open ParquetWriter, opening it on first use.

    Returns (writer, rows_written).
    """
    # By column, not a dict per row: far less memory on a box with no swap.
    columns = zip(*batch, strict=True)
    arrow_batch = pa.Table.from_arrays(
        [pa.array(col, type=f.type) for col, f in zip(columns, schema, strict=True)], schema=schema
    )
    if writer is None:
        writer = pq.ParquetWriter(local_path, schema, compression="zstd")
    writer.write_table(arrow_batch)
    return writer, len(batch)
