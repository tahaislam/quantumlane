"""MiWay ingestion: the feed behaviours that shaped it, all observed or expected live."""

from __future__ import annotations

import io
import os
import subprocess
import sys
import threading
import time
import zipfile
from contextlib import contextmanager, nullcontext, suppress
from datetime import UTC, date, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from typing import Any

import httpx
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.transit import gtfs_realtime_pb2 as rt

from quantumlane_ingestion.assets import _realtime, miway, ops, static_gtfs
from quantumlane_ingestion.assets.ops import _arrow_schema, _write_batch
from quantumlane_ingestion.parser import WHOLE_TRIP_SEQUENCE, service_alert_rows, trip_update_rows
from quantumlane_ingestion.resources import GTFSRTResource, gtfs_rt
from quantumlane_ingestion.settings import Settings

NOW = datetime(2026, 1, 5, 12, 0, tzinfo=UTC)


def _feed(age_s: int = 10) -> rt.FeedMessage:
    feed = rt.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = int(datetime.now(UTC).timestamp()) - age_s
    return feed


def _trip(feed: rt.FeedMessage, trip_id: str, route: str, relationship: int | None = None) -> Any:
    entity = feed.entity.add(id=trip_id)
    entity.trip_update.trip.trip_id = trip_id
    entity.trip_update.trip.route_id = route
    if relationship is not None:
        entity.trip_update.trip.schedule_relationship = relationship
    return entity.trip_update


# --- parser -------------------------------------------------------------------------


def test_skipped_stop_is_kept_and_distinguishable() -> None:
    feed = _feed()
    tu = _trip(feed, "t", "1")
    tu.stop_time_update.add(stop_sequence=1, stop_id="A").departure.time = 1_800_000_000
    tu.stop_time_update.add(
        stop_sequence=2,
        stop_id="B",
        schedule_relationship=rt.TripUpdate.StopTimeUpdate.SKIPPED,
    )
    rows = trip_update_rows(feed, agency_id="miway", received_at=NOW)
    assert [r["stop_schedule_relationship"] for r in rows] == [None, 1]
    assert rows[1]["departure_time"] is None


def test_cancelled_trip_without_stops_is_kept_only_when_extended() -> None:
    feed = _feed()
    _trip(feed, "gone", "1", rt.TripDescriptor.CANCELED)
    _trip(feed, "empty-but-running", "1")
    assert trip_update_rows(feed, agency_id="ttc", received_at=NOW) == []
    rows = trip_update_rows(feed, agency_id="miway", received_at=NOW, extended=True)
    assert [(r["trip_id"], r["stop_sequence"], r["schedule_relationship"]) for r in rows] == [
        ("gone", WHOLE_TRIP_SEQUENCE, 3)
    ]


def test_delay_is_derived_only_for_a_trip_with_a_bus() -> None:
    feed = _feed()
    for trip, vehicle in (("bus", "v1"), ("no-bus", "")):
        tu = _trip(feed, trip, "1")
        tu.vehicle.id = vehicle
        event = tu.stop_time_update.add(stop_sequence=1).departure
        event.time, event.scheduled_time = 1_800_000_090, 1_800_000_000

    def columns(**options: bool) -> list[tuple[str | None, int | None]]:
        rows = trip_update_rows(feed, agency_id="x", received_at=NOW, **options)
        return [(r["vehicle_id"], r["departure_delay_s"]) for r in rows]

    assert columns() == [(None, None), (None, None)]  # TTC rows unchanged
    assert columns(extended=True) == [("v1", 90), (None, None)]


@pytest.mark.parametrize("bus_first", [True, False])
def test_a_trip_published_twice_keeps_the_copy_with_the_bus(bus_first: bool) -> None:
    feed = _feed()
    for vehicle in ("v1", "") if bus_first else ("", "v1"):
        tu = _trip(feed, "t", "1")
        tu.vehicle.id = vehicle
        tu.stop_time_update.add(stop_sequence=1)
    rows = trip_update_rows(feed, agency_id="miway", received_at=NOW, extended=True)
    assert [r["vehicle_id"] for r in rows] == ["v1"]


def test_garbage_timestamps_cost_a_field_not_the_poll() -> None:
    feed = _feed()
    tu = _trip(feed, "t", "1")
    tu.stop_time_update.add(stop_sequence=1).departure.time = 1_800_000_000_000  # milliseconds
    assert trip_update_rows(feed, agency_id="x", received_at=NOW)[0]["departure_time"] is None
    alert = feed.entity.add(id="a").alert
    alert.active_period.add(start=1_800_000_000, end=2**63)
    alert.header_text.translation.add(text="a\x00b")
    row = service_alert_rows(feed, agency_id="x", received_at=NOW)[0]
    assert (row["active_period_end"], row["header_text"]) == (None, "ab")
    assert row["active_period_start"] is not None


# --- settings ------------------------------------------------------------------------------


def test_miway_is_off_by_default() -> None:
    assert Settings().miway_enabled is False


@pytest.mark.parametrize("enabled", [False, True])
def test_nothing_miway_is_scheduled_unless_enabled(enabled: bool) -> None:
    code = (
        "from quantumlane_ingestion.definitions import defs\n"
        "job = defs.resolve_job_def('ttc_realtime_30s_job')\n"
        "print(*sorted(k.to_user_string() for k in job.asset_layer.executable_asset_keys))\n"
        "print(*sorted(s.name for s in defs.get_repository_def().schedule_defs))\n"
    )
    env = os.environ | {"QL_MIWAY_ENABLED": str(enabled), "QL_MIWAY_HOT_DAYS": "99"}
    out = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", code], env=env, capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr  # an odd HOT_DAYS must not take TTC down
    job, schedules = out.stdout.splitlines()[-2:]
    assert {"ttc_trip_updates", "ttc_vehicle_positions"} <= set(job.split())
    assert ("miway_realtime" in job) is enabled
    assert ("miway" in schedules) is enabled


# --- HTTP -------------------------------------------------------------------------------


def test_quick_fetch_tries_once_and_overrides_accept() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers["accept"])
        return httpx.Response(503)

    res = GTFSRTResource(max_retries=3)
    res._client = httpx.Client(
        transport=httpx.MockTransport(handler), headers={"Accept": "application/x-protobuf"}
    )
    with pytest.raises(httpx.HTTPStatusError):
        res.fetch_protobuf("https://example.test/f.pb", quick=True, accept="*/*")
    assert seen == ["*/*"]


def test_quick_fetch_has_a_hard_deadline_against_a_trickling_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bytes keep arriving, so a per-read timeout never fires. Only a deadline helps."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            with suppress(OSError):
                for _ in range(100):
                    self.wfile.write(b"x")
                    self.wfile.flush()
                    time.sleep(0.05)

        def log_message(self, *_: Any) -> None: ...

    monkeypatch.setattr(gtfs_rt, "QUICK_DEADLINE_SECONDS", 0.3)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        res = GTFSRTResource()
        res._client = httpx.Client(trust_env=False)
        started = time.monotonic()
        with pytest.raises(httpx.TimeoutException):
            res.fetch_protobuf(f"http://127.0.0.1:{server.server_port}/", quick=True)
        assert time.monotonic() - started < 2
    finally:
        server.shutdown()


# --- miway_realtime: the three feeds are independent ------------------------------------------


def test_one_failing_feed_does_not_cost_the_others(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, dict[str, Any]] = {}

    def fake(name: str) -> Any:
        def run(context: Any, _http: Any, _pg: Any, **kwargs: Any) -> None:
            calls[name] = kwargs
            if name == "trip_updates":
                raise RuntimeError("down")
            context.add_output_metadata({"rows": 1})

        return run

    for name in ("trip_updates", "service_alerts", "vehicle_positions"):
        monkeypatch.setattr(miway, f"run_{name}", fake(name))
    monkeypatch.setattr(miway, "get_settings", lambda: Settings(miway_enabled=True))
    metadata: dict[str, Any] = {}
    context = SimpleNamespace(
        log=SimpleNamespace(error=lambda *_: None), add_output_metadata=metadata.update
    )
    body = miway.miway_realtime.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    with pytest.raises(RuntimeError, match="trip_updates"):
        body(context, None, None)
    assert metadata == {"service_alerts/rows": 1, "vehicle_positions/rows": 1}
    for kwargs in calls.values():
        # These two are what keep a slow or dead MiWay from hurting TTC or lying to the API.
        assert kwargs["fetch_options"]["quick"] is True
        assert kwargs["max_feed_age_s"] == miway.MAX_FEED_AGE_S
    assert calls["trip_updates"]["extended"] is True

    monkeypatch.setattr(miway, "get_settings", Settings)
    calls.clear()
    with pytest.raises(RuntimeError, match="off"):
        body(context, None, None)
    assert not calls


# --- static loader: one agency's reload never touches another's ---------------------------------


def _static_zip() -> bytes:
    files = {
        "agency.txt": "agency_id,agency_name,agency_timezone\n1,A,America/Toronto\n",
        "routes.txt": "route_id,route_type\n1,3\n",
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\ns,S,43.6,-79.6\n",
        "trips.txt": "route_id,service_id,trip_id\n1,w,t\n",
        "stop_times.txt": "trip_id,stop_sequence,stop_id,arrival_time,departure_time\n"
        "t,1,s,24:10:00,24:10:00\n",
        "calendar_dates.txt": "service_id,date,exception_type\nw,20260105,1\n",
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        for name, text in files.items():
            zf.writestr(name, text)
    return buffer.getvalue()


@pytest.mark.parametrize("orphans", [0, 3])
def test_static_reload_is_scoped_and_rolls_back_on_orphans(
    monkeypatch: pytest.MonkeyPatch, orphans: int
) -> None:
    statements: list[str] = []
    committed: list[bool] = []

    class Cursor:
        def execute(self, sql: str, _params: Any = ()) -> None:
            statements.append(sql)

        executemany = execute

        def fetchone(self) -> tuple[int]:
            return (orphans,)

        @contextmanager
        def copy(self, sql: str) -> Any:
            statements.append(sql)
            yield SimpleNamespace(write=lambda _line: None)

    @contextmanager
    def cursor() -> Any:
        yield Cursor()

    @contextmanager
    def connection() -> Any:
        yield SimpleNamespace(cursor=cursor, commit=lambda: committed.append(True))

    monkeypatch.setattr(static_gtfs, "download_zip", lambda *_a, **_k: _static_zip())
    context = SimpleNamespace(
        log=SimpleNamespace(info=lambda *_: None), add_output_metadata=lambda *_: None
    )
    with pytest.raises(ValueError, match="orphan") if orphans else nullcontext():
        static_gtfs.load_static_gtfs(
            context,
            SimpleNamespace(connection=connection),  # type: ignore[arg-type]
            feed_id="miway",
            url="u",
            default_agency_id="miway",
            user_agent="t",
            timeout=1,
        )
    assert committed == ([] if orphans else [True])
    truncates = [s for s in statements if s.startswith("TRUNCATE")]
    assert len(truncates) == 1
    tables = truncates[0].removeprefix("TRUNCATE ").split(", ")
    assert len(tables) == 8 and all(t.endswith("_miway") for t in tables)


# --- run_trip_updates --------------------------------------------------------------------


class _Pg:
    def __init__(self) -> None:
        self.signatures = self.failures = 0

    def execute(self, sql: str, params: Any = ()) -> None:
        self.signatures += "feed_field_signatures" in sql
        self.failures += "ingestion_failures" in sql

    @contextmanager
    def connection(self) -> Any:
        yield SimpleNamespace(commit=lambda: None)


def _poll(monkeypatch: pytest.MonkeyPatch, feed: rt.FeedMessage) -> tuple[Any, int]:
    stored: list[dict[str, Any]] = []
    monkeypatch.setattr(
        _realtime, "_bulk_insert_trip_updates", lambda _conn, rows: stored.extend(rows)
    )
    pg = _Pg()
    context = SimpleNamespace(
        log=SimpleNamespace(warning=lambda *_: None), add_output_metadata=lambda *_: None
    )
    http = SimpleNamespace(fetch_protobuf=lambda *_a, **_k: feed.SerializeToString())
    _realtime.run_trip_updates(
        context,
        http,  # type: ignore[arg-type]
        pg,  # type: ignore[arg-type]
        agency_id="miway",
        url="u",
        max_feed_age_s=300,
    )
    return [r["route_id"] for r in stored], pg.signatures


def test_frozen_or_empty_feed_does_not_count_as_alive(monkeypatch: pytest.MonkeyPatch) -> None:
    def with_trip(feed: rt.FeedMessage) -> rt.FeedMessage:
        _trip(feed, "t", "1").stop_time_update.add(stop_sequence=1)
        return feed

    assert _poll(monkeypatch, with_trip(_feed())) == (["1"], 1)
    assert _poll(monkeypatch, with_trip(_feed(age_s=3600))) == ([], 0)
    assert _poll(monkeypatch, with_trip(_feed(age_s=-3600))) == ([], 0)  # clock nonsense
    assert _poll(monkeypatch, _feed()) == ([], 0)


def test_a_row_without_its_key_is_skipped_not_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    feed = _feed()
    tu = _trip(feed, "t", "1")
    tu.stop_time_update.add(stop_id="valid GTFS-RT, but no stop_sequence")
    tu.stop_time_update.add(stop_sequence=2)
    assert _poll(monkeypatch, feed) == (["1"], 1)


def test_a_failed_poll_is_recorded_and_raised() -> None:
    def down(*_a: Any, **_k: Any) -> bytes:
        raise httpx.ConnectError("down")

    pg = _Pg()
    with pytest.raises(httpx.ConnectError):
        _realtime.run_trip_updates(
            None,
            SimpleNamespace(fetch_protobuf=down),  # type: ignore[arg-type]
            pg,  # type: ignore[arg-type]
            agency_id="ttc",
            url="u",
        )
    assert (pg.failures, pg.signatures) == (1, 0)


# --- hot-tier trimming: nothing leaves Postgres unless the archive matches ---------------------


class _TrimPg:
    """Answers the three queries _trim_archived makes and records what it drops."""

    def __init__(self, rows: int, archived: int | None) -> None:
        self.rows, self.archived, self.dropped = rows, archived, list[str]()
        self._result: tuple[int] | None = None

    def fetch_all(self, _sql: str, params: Any) -> list[tuple[str]]:
        base = params[1].removeprefix("^").split("_p[")[0]
        return [(f"{base}_p2026010{d}_miway",) for d in (3, 4, 5)]

    @contextmanager
    def connection(self) -> Any:
        yield self

    @contextmanager
    def cursor(self) -> Any:
        yield self

    def commit(self) -> None: ...

    def execute(self, sql: str, params: Any = ()) -> None:
        if "COUNT(*)" in sql:
            self._result = (self.rows,)
        elif "ops.cold_exports" in sql:
            self._result = None if self.archived is None else (self.archived,)
        elif "DROP TABLE" in sql:
            self.dropped.append(sql.split(".")[1])

    def fetchone(self) -> tuple[int] | None:
        return self._result


@pytest.mark.parametrize(
    ("rows", "archived", "drops"),
    [(10, 10, True), (10, None, False), (10, 9, False), (0, None, True)],
)
def test_trim_requires_a_matching_archive(rows: int, archived: int | None, drops: bool) -> None:
    pg = _TrimPg(rows, archived)
    context = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    dropped, held = ops._trim_archived(context, pg, "miway", date(2026, 1, 5))  # type: ignore[arg-type]
    old = [f"{t}_p2026010{d}_miway" for t in ("vehicle_positions", "trip_updates") for d in (3, 4)]
    assert (dropped, held) == ((old, []) if drops else ([], old))
    assert pg.dropped == dropped  # and never the 5th, which is inside retention


def test_each_agency_gets_its_own_clamped_retention(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, int] = {}

    def trim(_context: Any, _pg: Any, agency: str, cutoff: date) -> tuple[list[str], list[str]]:
        calls[agency] = (date.today() - cutoff).days
        return [], []

    class Pg:
        @contextmanager
        def connection(self) -> Any:
            yield self

        cursor = connection

        def commit(self) -> None: ...

        def execute(self, *_: Any) -> None: ...

        def fetchone(self) -> tuple[None]:
            return (None,)

    monkeypatch.setattr(ops, "_trim_archived", trim)
    monkeypatch.setattr(ops, "_drop_old_partitions", lambda *_: [])
    context = SimpleNamespace(add_output_metadata=lambda *_: None)
    body = ops.daily_partition_maintenance.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    for settings, expected in (
        (Settings(), {"ttc": 2, "miway": 1}),
        (Settings(ttc_hot_days=9, miway_hot_days=-4), {"ttc": 3, "miway": 0}),
    ):
        monkeypatch.setattr(ops, "get_settings", lambda s=settings: s)
        body(context, Pg())
        assert calls == expected


@pytest.mark.parametrize("remote", [None, 1])
def test_unverified_upload_is_not_recorded(tmp_path: Any, remote: int | None) -> None:
    path = str(tmp_path / "x.parquet")
    pq.write_table(pa.table({"a": [1, 2]}), path)

    def head_object(**_: Any) -> dict[str, Any]:
        if remote is None:
            raise RuntimeError("403")
        return {"ContentLength": remote}

    def record(client_head: Any, rows: int) -> list[Any]:
        ledger: list[Any] = []
        ops._record_verified(
            SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None)),
            SimpleNamespace(execute=lambda _sql, params: ledger.append(params)),  # type: ignore[arg-type]
            SimpleNamespace(head_object=client_head),
            "bucket",
            "key",
            path,
            table="trip_updates",
            agency="miway",
            day=date(2026, 1, 4),
            rows=rows,
        )
        return ledger

    size = (tmp_path / "x.parquet").stat().st_size
    assert record(head_object, 2) == []
    assert record(lambda **_: {"ContentLength": size}, 3) == []
    assert len(record(lambda **_: {"ContentLength": size}, 2)) == 1


@pytest.mark.parametrize(
    ("recorded", "rows", "allowed", "withdrawn"),
    [(None, 5, True, False), (5, 5, True, True), (9, 5, False, False)],
)
def test_a_better_archive_is_never_overwritten(
    recorded: int | None, rows: int, allowed: bool, withdrawn: bool
) -> None:
    deleted: list[Any] = []
    pg = SimpleNamespace(
        fetch_one=lambda *_: None if recorded is None else (recorded,),
        execute=lambda sql, _params: deleted.append(sql),
    )
    context = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    ok = ops._may_overwrite(context, pg, "trip_updates", "miway", date(2026, 1, 4), rows)  # type: ignore[arg-type]
    assert (ok, bool(deleted)) == (allowed, withdrawn)


def test_ledger_trouble_never_stops_an_export(tmp_path: Any) -> None:
    def broken(*_: Any) -> None:
        raise psycopg.OperationalError("down")

    pg = SimpleNamespace(fetch_one=broken, execute=broken)
    context = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    day = date(2026, 1, 4)
    assert ops._may_overwrite(context, pg, "trip_updates", "ttc", day, 1)  # type: ignore[arg-type]
    path = tmp_path / "x.parquet"
    pq.write_table(pa.table({"a": [1]}), path)
    client = SimpleNamespace(head_object=lambda **_: {"ContentLength": path.stat().st_size})
    ops._record_verified(
        context,
        pg,
        client,
        "b",
        "k",
        str(path),  # type: ignore[arg-type]
        table="trip_updates",
        agency="ttc",
        day=day,
        rows=1,
    )


def test_agencies_never_share_an_archive_prefix() -> None:
    day = date(2026, 1, 4)
    assert ops._cold_key("ttc", "trip_updates", day) == "trip_updates/dt=2026-01-04/part-0.parquet"
    assert (
        ops._cold_key("miway", "trip_updates", day)
        == "miway/trip_updates/dt=2026-01-04/part-0.parquet"
    )


# --- cold-tier export ----------------------------------------------------------------------


def test_export_survives_a_column_that_starts_out_all_null(tmp_path: Any) -> None:
    schema = _arrow_schema(
        [SimpleNamespace(name="id", type_code=25), SimpleNamespace(name="n", type_code=21)]
    )
    path = str(tmp_path / "x.parquet")
    writer, _ = _write_batch(None, path, schema, [("a", None)])
    writer, _ = _write_batch(writer, path, schema, [("b", 1)])
    writer.close()
    table = pq.read_table(path)
    assert table.schema.field("n").type == pa.int64()
    assert table.column("n").to_pylist() == [None, 1]
