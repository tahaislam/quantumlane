"""
Private MiWay routes: token gate, discoverability, TTC-only public surface, and the
classification rules. The SQL was exercised against Postgres/PostGIS with live MiWay
data; here the DB is mocked at the data-access boundary, like the other API tests.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from quantumlane_api import miway_commute as mc
from quantumlane_api.settings import get_settings

URL = "/v1/private/miway/status?routes=1&stops=0001"
AUTH = {"Authorization": "Bearer t0ken"}
NOW = datetime(2026, 1, 5, 12, 0, tzinfo=UTC)


@pytest.fixture
def with_token() -> Iterator[None]:
    settings = get_settings()
    old = settings.private_api_token
    settings.private_api_token = SecretStr("t0ken")
    yield
    settings.private_api_token = old


def _db(sql: str, params: Any = ()) -> list[dict[str, Any]]:
    """Route 1 serves stop 0001 and nothing else is in the database."""
    if (
        "SELECT DISTINCT t.route_id" in sql
        and "1" in params["routes"]
        and "0001" in params["stops"]
    ):
        return [{"route_id": "1", "stop_id": "0001"}]
    return []


# --- token gate ---------------------------------------------------------------------------


def test_404_when_no_token_configured(api_client: TestClient) -> None:
    assert get_settings().private_api_token is None
    assert api_client.get(URL, headers=AUTH).status_code == 404


@pytest.mark.parametrize("value", [None, "Bearer wrong", "t0ken", "", "Bearer "])
def test_404_on_missing_or_bad_token(
    api_client: TestClient, with_token: None, value: str | None
) -> None:
    headers = {} if value is None else {"Authorization": value}
    assert api_client.get(URL, headers=headers).status_code == 404


def test_no_poll_on_record_means_silence_is_not_trusted(
    api_client: TestClient, with_token: None
) -> None:
    with patch("quantumlane_api.db.fetch_all", side_effect=_db):
        r = api_client.get(URL, headers=AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["feed_ok"] is False
    # And an empty timetable is reported, not passed off as "nothing wrong".
    assert [i["kind"] for i in body["items"]] == ["no_service"]
    assert r.headers["cache-control"] == "no-store"


@pytest.mark.parametrize(
    "query",
    [
        "routes=1&stops=9999",
        "routes=99&stops=0001",
        "routes=1&stops=",
        "routes=1&stops=%00",
        "routes=1,2&stops=0001",
    ],
)
def test_a_typo_is_an_error_not_an_all_clear(
    api_client: TestClient, with_token: None, query: str
) -> None:
    with patch("quantumlane_api.db.fetch_all", side_effect=_db):
        r = api_client.get(f"/v1/private/miway/status?{query}", headers=AUTH)
    assert r.status_code == 400


def test_absent_from_openapi(api_client: TestClient) -> None:
    assert "private" not in api_client.get("/openapi.json").text


# --- public endpoints stay TTC-only (MiWay route numbers overlap TTC's) ---------------------


@pytest.mark.parametrize(
    ("path", "needle"),
    [
        ("/v1/agencies", "feed_id = 'ttc'"),
        ("/v1/routes", "feed_id = 'ttc'"),
        ("/v1/stops/nearby?lat=43.6&lon=-79.4", "feed_id = 'ttc'"),
        ("/v1/vehicle-positions/latest", "agency_id = 'ttc'"),
        ("/v1/routes/1/vehicles", "agency_id = 'ttc'"),
        ("/v1/stats/daily", "agency_id = 'ttc'"),
        ("/v1/freshness", "starts_with(feed_key, 'ttc.')"),
    ],
)
def test_public_queries_are_scoped_to_ttc(api_client: TestClient, path: str, needle: str) -> None:
    seen: list[str] = []
    with patch(
        "quantumlane_api.db.fetch_all", side_effect=lambda sql, _p=(): seen.append(sql) or []
    ):
        assert api_client.get(path).status_code == 200
    assert seen
    for sql in seen:  # daily stats reads two tables in one statement; both need the filter
        assert sql.count(needle) == max(1, sql.count("FROM realtime."))


# --- classification ---------------------------------------------------------------------------


def _bus(**over: Any) -> dict[str, Any]:
    """A bus due in 10 min whose trip started 20 min ago, live in the latest poll."""
    row = {
        "route_id": "1",
        "trip_id": "t",
        "service_date": date(2026, 1, 5),
        "trip_headsign": "1 E Somewhere",
        "stop_id": "0001",
        "scheduled": NOW + timedelta(minutes=10),
        "trip_starts": NOW - timedelta(minutes=20),
        "cancelled": False,
        "skipped": False,
        "live_at": NOW - timedelta(seconds=30),
        "in_latest": True,
        "predicted": NOW + timedelta(minutes=10),
        "peak_delay_s": None,
    }
    return row | over


def _at(minutes: float) -> datetime:
    return NOW + timedelta(minutes=minutes)


# Last seen 6 minutes ago, i.e. gone from the feed for longer than a glitch.
GONE = {"in_latest": False, "live_at": _at(-6)}
NEVER_SEEN = {"in_latest": False, "live_at": None, "predicted": None}


@pytest.mark.parametrize(
    ("over", "expected"),
    [
        ({"predicted": _at(11)}, "live"),
        ({"predicted": _at(22), "peak_delay_s": 720}, "delay"),
        ({"predicted": _at(19), "peak_delay_s": 660}, "delay"),  # hovering: stays reported
        ({"predicted": _at(17), "peak_delay_s": 660}, "live"),  # recovered
        ({"predicted": _at(6)}, "early"),
        ({"predicted": _at(16), "scheduled": _at(20)}, "live"),  # early, but too far out to say
        ({"cancelled": True}, "cancelled"),
        ({"skipped": True, "predicted": None}, "skipped"),
        ({"predicted": None}, None),  # tracked, but this stop is behind it
        ({"predicted": _at(-2)}, None),
        ({"in_latest": False}, "scheduled"),  # one missed poll is not a missing bus
        (GONE, "not_tracking"),
        (NEVER_SEEN, "not_tracking"),
        (NEVER_SEEN | {"trip_starts": _at(2)}, "scheduled"),  # hasn't started yet
        # Late, then something worse. By the timetable these buses are long gone, and
        # someone is at the stop waiting for them.
        (GONE | {"scheduled": _at(-5), "predicted": _at(10)}, "not_tracking"),
        ({"scheduled": _at(-5), "predicted": _at(10), "cancelled": True}, "cancelled"),
        (NEVER_SEEN | {"scheduled": _at(-5), "cancelled": True}, "cancelled"),
        ({"scheduled": _at(-5), "predicted": None, "skipped": True}, "skipped"),
        # First stop of the trip: can only be missed after it was due.
        (NEVER_SEEN | {"scheduled": _at(-4), "trip_starts": _at(-4)}, "not_tracking"),
        (NEVER_SEEN | {"scheduled": _at(-11)}, None),
        # It passed the stop and then finished its trip: not a missing bus.
        (GONE | {"scheduled": _at(-7), "predicted": _at(-6)}, None),
        (GONE | {"scheduled": _at(-7), "predicted": None}, None),
    ],
)
def test_classify(over: dict[str, Any], expected: str | None) -> None:
    got = mc.classify(_bus(**over), NOW, min_delay=10)
    assert (got and got["status"]) == expected


def test_early_can_be_turned_off() -> None:
    got = mc.classify(_bus(predicted=_at(4)), NOW, min_delay=10, min_early=0)
    assert got and got["status"] == "live"


def test_delay_item_changes_only_when_it_gets_worse() -> None:
    def item_id(now_late: float, peak: float) -> str:
        d = mc.classify(_bus(predicted=_at(10 + now_late), peak_delay_s=peak * 60), NOW, 10)
        assert d
        item = mc.departure_item(d)
        assert item
        return item["id"]

    assert item_id(12, 12) == item_id(14, 14) == item_id(11, 14)
    assert item_id(21, 21) != item_id(14, 14)
    assert item_id(16, 21) == item_id(21, 21)  # easing off is not news


def test_skips_are_per_bus_unless_every_bus_skips() -> None:
    def bus(trip: str, minutes: int, skipped: bool) -> dict[str, Any]:
        predicted = None if skipped else _at(minutes)
        d = mc.classify(
            _bus(trip_id=trip, scheduled=_at(minutes), skipped=skipped, predicted=predicted),
            NOW,
            10,
        )
        assert d
        return d

    one = mc.departure_items([bus("a", 5, True), bus("b", 20, False)])
    assert len(one) == 1 and "bus 1 E Somewhere: will NOT stop" in one[0]["text"]
    every = mc.departure_items([bus("a", 5, True), bus("b", 20, True)])
    assert [i["text"] for i in every] == ["No route 1 buses are stopping at 0001 right now"]
    later = mc.departure_items([bus("b", 20, True), bus("c", 35, True)])
    assert later[0]["id"] == every[0]["id"]  # once a day, not once per bus


def test_reworded_alert_is_a_new_item() -> None:
    def ids(text: str) -> list[str]:
        row = {
            "alert_id": "9",
            "header_text": "1 Somewhere",
            "description_text": text,
            "first_seen_at": NOW,
        }
        query = mc.TripQuery(routes=["1"], stops=["0001"])
        return [a["id"] for a in mc.alerts(lambda *_: [row], query)]

    assert ids("Minor detour") == ids("Minor detour")
    assert ids("Minor detour") != ids("No service")


def test_alert_text_uses_the_description() -> None:
    assert mc.alert_text("10 Bristol", "Stop\n moved ") == "Stop moved"
    assert mc.alert_text("10 Bristol", None) == "10 Bristol"
    assert len(mc.alert_text(None, "x" * 999)) == mc.MAX_ALERT_TEXT
