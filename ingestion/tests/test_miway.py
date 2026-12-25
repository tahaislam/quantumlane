"""MiWay ingestion: the feed behaviours that shaped it, all observed or expected live."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.transit import gtfs_realtime_pb2 as rt

from quantumlane_ingestion.assets import _realtime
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


# --- settings: one variable turns it on and bounds storage -----------------------------


@pytest.mark.parametrize(
    ("raw", "enabled", "ids"),
    [
        ("", False, frozenset()),
        (" , ", False, frozenset()),
        ("1, 2a", True, frozenset({"1", "2A"})),
        ("all", True, None),
    ],
)
def test_miway_routes_setting(raw: str, enabled: bool, ids: frozenset[str] | None) -> None:
    s = Settings(miway_routes=raw)
    assert (s.miway_enabled, s.miway_route_ids) == (enabled, ids)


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


def _poll(monkeypatch: pytest.MonkeyPatch, feed: rt.FeedMessage, routes: Any) -> tuple[Any, int]:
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
        route_ids=routes,
    )
    return [r["route_id"] for r in stored], pg.signatures


def test_only_listed_routes_are_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    feed = _feed()
    for route in ("1", "2"):
        _trip(feed, f"t{route}", route).stop_time_update.add(stop_sequence=1)
    assert _poll(monkeypatch, feed, frozenset({"2"})) == (["2"], 1)
    # Nothing on our route right now is still a live feed, not an outage.
    assert _poll(monkeypatch, feed, frozenset({"9"})) == ([], 1)


def test_frozen_or_empty_feed_does_not_count_as_alive(monkeypatch: pytest.MonkeyPatch) -> None:
    frozen = _feed(age_s=int(timedelta(hours=1).total_seconds()))
    _trip(frozen, "t", "1").stop_time_update.add(stop_sequence=1)
    assert _poll(monkeypatch, frozen, None) == ([], 0)
    assert _poll(monkeypatch, _feed(), frozenset({"1"})) == ([], 0)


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
