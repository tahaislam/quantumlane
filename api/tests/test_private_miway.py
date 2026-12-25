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
    """Knows route 1 and stop 0001; everything else is empty."""
    if "AS kind" in sql:
        return [
            {"kind": k, "code": c}
            for k, c, asked in (("route", "1", "routes"), ("stop", "0001", "stops"))
            if c in params[asked]
        ]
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
    assert (r.json()["count"], r.json()["feed_ok"]) == (0, False)
    assert r.headers["cache-control"] == "no-store"


@pytest.mark.parametrize(
    "query", ["routes=1&stops=9999", "routes=99&stops=0001", "routes=1&stops="]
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
    row = {
        "route_id": "1",
        "trip_id": "t",
        "service_date": date(2026, 1, 5),
        "trip_headsign": "1 E Somewhere",
        "stop_id": "0001",
        "scheduled": NOW + timedelta(minutes=10),
        "trip_starts": NOW - timedelta(minutes=20),
        "predicted": None,
        "skipped": False,
        "cancelled": False,
        "in_latest": True,
        "seen_recently": True,
        "peak_delay_s": None,
    }
    return row | over


def _late(minutes: float) -> datetime:
    return NOW + timedelta(minutes=10 + minutes)


@pytest.mark.parametrize(
    ("over", "expected"),
    [
        ({"predicted": _late(1)}, "live"),
        ({"predicted": _late(12), "peak_delay_s": 720}, "delay"),
        ({"predicted": _late(9), "peak_delay_s": 660}, "delay"),  # hovering: stays reported
        ({"predicted": _late(7), "peak_delay_s": 660}, "live"),  # recovered
        ({"predicted": _late(-4)}, "early"),
        ({"cancelled": True}, "cancelled"),
        ({"skipped": True}, "skipped"),
        ({}, None),  # in the feed, but already past this stop
        ({"in_latest": False}, "scheduled"),  # one missed poll is not a missing bus
        ({"in_latest": False, "seen_recently": False}, "not_tracking"),
        (
            {"in_latest": False, "seen_recently": False, "trip_starts": NOW + timedelta(minutes=2)},
            "scheduled",  # hasn't started, so not expected in the feed yet
        ),
        ({"scheduled": NOW - timedelta(minutes=5), "in_latest": False}, None),
        ({"scheduled": NOW - timedelta(minutes=5), "predicted": _late(-8)}, "live"),
    ],
)
def test_classify(over: dict[str, Any], expected: str | None) -> None:
    got = mc.classify(_bus(**over), NOW, min_delay=10)
    assert (got and got["status"]) == expected


def test_delay_item_changes_only_when_it_gets_worse() -> None:
    def item_id(now_late: float, peak: float) -> str:
        d = mc.classify(_bus(predicted=_late(now_late), peak_delay_s=peak * 60), NOW, 10)
        assert d
        item = mc.departure_item(d)
        assert item
        return item["id"]

    assert item_id(12, 12) == item_id(14, 14) == item_id(11, 14)
    assert item_id(21, 21) != item_id(14, 14)
    assert item_id(16, 21) == item_id(21, 21)  # easing off is not news


def test_closed_stop_is_one_item_per_day_not_one_per_bus() -> None:
    ids = set()
    for trip in ("a", "b"):
        d = mc.classify(_bus(trip_id=trip, skipped=True), NOW, 10)
        assert d
        item = mc.departure_item(d)
        assert item
        ids.add(item["id"])
    assert len(ids) == 1


def test_alert_text_uses_the_description() -> None:
    assert mc.alert_text("10 Bristol", "Stop\n moved ") == "Stop moved"
    assert mc.alert_text("10 Bristol", None) == "10 Bristol"
    assert len(mc.alert_text(None, "x" * 999)) == mc.MAX_ALERT_TEXT
