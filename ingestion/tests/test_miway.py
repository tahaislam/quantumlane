"""MiWay ingestion: the feed behaviours that shaped it, all observed or expected live."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.transit import gtfs_realtime_pb2 as rt

from quantumlane_ingestion.assets import _realtime, ops
from quantumlane_ingestion.assets.ops import _arrow_schema, _write_batch
from quantumlane_ingestion.parser import WHOLE_TRIP_SEQUENCE, trip_update_rows
from quantumlane_ingestion.resources import GTFSRTResource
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


def test_cancelled_trip_without_stops_is_kept_only_on_request() -> None:
    feed = _feed()
    _trip(feed, "gone", "1", rt.TripDescriptor.CANCELED)
    _trip(feed, "empty-but-running", "1")
    assert trip_update_rows(feed, agency_id="ttc", received_at=NOW) == []
    rows = trip_update_rows(
        feed, agency_id="miway", received_at=NOW, keep_stopless_cancellations=True
    )
    assert [(r["trip_id"], r["stop_sequence"], r["schedule_relationship"]) for r in rows] == [
        ("gone", WHOLE_TRIP_SEQUENCE, 3)
    ]


def test_delay_is_derived_from_scheduled_time_only_on_request() -> None:
    feed = _feed()
    stop = _trip(feed, "t", "1").stop_time_update.add(stop_sequence=1)
    stop.departure.time, stop.departure.scheduled_time = 1_800_000_090, 1_800_000_000
    stop.arrival.time = 1_800_000_000  # no scheduled time: nothing to derive from
    explicit = _trip(feed, "u", "1").stop_time_update.add(stop_sequence=1).departure
    explicit.time, explicit.scheduled_time, explicit.delay = 1_800_000_090, 1_800_000_000, 7

    def delays(**options: bool) -> list[tuple[int | None, int | None]]:
        rows = trip_update_rows(feed, agency_id="x", received_at=NOW, **options)
        return [(r["arrival_delay_s"], r["departure_delay_s"]) for r in rows]

    assert delays() == [(None, None), (None, 7)]
    assert delays(derive_delay=True) == [(None, 90), (None, 7)]


# --- settings ------------------------------------------------------------------------------


def test_miway_is_off_by_default_and_hot_days_are_capped() -> None:
    assert Settings().miway_enabled is False
    with pytest.raises(ValueError):
        Settings(miway_hot_days=4)  # past the 3-day cap it would do nothing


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


# --- run_trip_updates --------------------------------------------------------------------


class _Pg:
    def __init__(self) -> None:
        self.signatures = 0

    def execute(self, sql: str, params: Any = ()) -> None:
        self.signatures += "feed_field_signatures" in sql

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
    assert _poll(monkeypatch, _feed()) == ([], 0)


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
