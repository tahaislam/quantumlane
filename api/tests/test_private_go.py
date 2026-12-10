"""
Private GO routes: token gate, discoverability, and the pure helpers behind them.

The SQL itself was exercised against a local Postgres+PostGIS with migrations 0001-0007
and synthetic GO fixtures; here the DB is mocked at the data-access boundary, like the
other API tests, so CI needs no database.
"""

from __future__ import annotations

from collections.abc import Iterator
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from quantumlane_api import go_commute as gc
from quantumlane_api.settings import get_settings

DISRUPTIONS = "/v1/private/go/disruptions"


@pytest.fixture
def with_token() -> Iterator[str]:
    settings = get_settings()
    old = settings.private_api_token
    settings.private_api_token = SecretStr("t0ken")
    try:
        yield "t0ken"
    finally:
        settings.private_api_token = old


def _empty_db(sql: str, params=()):
    return []


# --- token gate ---------------------------------------------------------------


def test_private_routes_404_when_no_token_configured(api_client: TestClient) -> None:
    assert get_settings().private_api_token is None
    r = api_client.get(DISRUPTIONS, headers={"Authorization": "Bearer anything"})
    assert r.status_code == 404


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer wrong"}, {"Authorization": "t0ken"}, {"Authorization": ""}],
)
def test_private_routes_404_on_missing_or_bad_token(
    api_client: TestClient, with_token: str, headers: dict[str, str]
) -> None:
    assert api_client.get(DISRUPTIONS, headers=headers).status_code == 404


def test_private_disruptions_ok_with_token(api_client: TestClient, with_token: str) -> None:
    with patch("quantumlane_api.db.fetch_all", side_effect=_empty_db):
        r = api_client.get(DISRUPTIONS, headers={"Authorization": f"Bearer {with_token}"})
    assert r.status_code == 200
    body = r.json()
    assert body["lines"] == ["MI", "LW"]  # default lines
    assert body["count"] == 0 and body["fingerprint"] == "clear"
    # No freshness snapshots at all -> unknown -> silence is NOT trustworthy.
    assert body["feed_ok"] is False
    assert "stale" in body["summary"]
    assert r.headers["cache-control"] == "no-store"


def test_private_routes_absent_from_openapi(api_client: TestClient) -> None:
    spec = api_client.get("/openapi.json").json()
    assert not [p for p in spec["paths"] if "private" in p]


# --- public endpoints never leak GO rows ---------------------------------------


@pytest.mark.parametrize(
    ("path", "needle"),
    [
        ("/v1/routes", "feed_id = 'ttc'"),
        ("/v1/stops/nearby?lat=43.6&lon=-79.4", "feed_id = 'ttc'"),
        ("/v1/vehicle-positions/latest", "agency_id = 'ttc'"),
        ("/v1/freshness", "starts_with(feed_key, 'ttc.')"),
    ],
)
def test_public_queries_are_scoped_to_ttc(api_client: TestClient, path: str, needle: str) -> None:
    seen: list[str] = []

    def spy(sql: str, params=()):
        seen.append(sql)
        return []

    with patch("quantumlane_api.db.fetch_all", side_effect=spy):
        assert api_client.get(path).status_code == 200
    assert any(needle in s for s in seen), seen


# --- pure helpers ------------------------------------------------------------------


def test_parse_codes() -> None:
    assert gc.parse_codes(" mi, LW ,mi,") == ["MI", "LW"]
    assert gc.parse_codes(None) == []


@pytest.mark.parametrize(
    ("delay_s", "band"), [(0, 0), (299, 0), (300, 5), (12 * 60, 10), (25 * 60, 20), (3 * 3600, 120)]
)
def test_delay_band(delay_s: int, band: int) -> None:
    assert gc.delay_band(delay_s) == band


def test_fingerprint_is_order_independent() -> None:
    assert gc.fingerprint(["b", "a"]) == gc.fingerprint(["a", "b"])
    assert gc.fingerprint([]) == "clear"


def test_feeds_ok_requires_trip_updates_and_alerts() -> None:
    health = {f: {"status": "healthy", "lag_seconds": 1} for f in gc.GO_FEEDS}
    assert gc.feeds_ok(health)
    health["go.vehicle_positions"]["status"] = "down"  # positions don't gate alerting
    assert gc.feeds_ok(health)
    health["go.service_alerts"]["status"] = "stale"
    assert not gc.feeds_ok(health)


def test_summary_lines() -> None:
    items = [
        {
            "kind": "cancellation",
            "line": "MI",
            "departure_local": "07:05",
            "headsign": "Union Station",
        },
        {
            "kind": "delay",
            "line": "LW",
            "departure_local": "06:30",
            "headsign": "Union Station",
            "delay_minutes": 12,
        },
        {"kind": "alert", "lines": ["MI"], "header": "Signal issue", "effect": "X"},
    ]
    assert gc.summarize(items, feed_ok=True).splitlines() == [
        "MI 07:05 to Union Station: CANCELLED",
        "LW 06:30 to Union Station: 12 min late",
        "MI: Signal issue",
    ]
    assert gc.summarize([], feed_ok=True) == "No disruptions reported."
