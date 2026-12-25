"""
Private, token-gated routes: personal integrations that are not part of the public API.

Currently: MiWay bus status and schedule for chosen stops, polled by Home Assistant.

Deliberately unlisted:
    - include_in_schema=False: absent from /api/docs and openapi.json.
    - Every route requires `Authorization: Bearer <QL_PRIVATE_API_TOKEN>`. A missing or
      wrong token, or no token configured on the server, all answer 404 — the same as
      a path that doesn't exist. Rejections are logged server-side, without the token.
    - Responses are `Cache-Control: no-store`.

Routes and stops arrive as request parameters and are never stored in this repository:
together they say where someone boards, and when.

The SQL lives in miway_commute.py (one data-access path per question).
"""

from __future__ import annotations

import hmac
from datetime import date, datetime, time, timedelta
from typing import Annotated, Any

import structlog
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response

from quantumlane_api import db
from quantumlane_api import miway_commute as mc
from quantumlane_api.settings import get_settings

log = structlog.get_logger(__name__)


def require_token(request: Request, authorization: Annotated[str | None, Header()] = None) -> None:
    configured = get_settings().private_api_token
    expected = configured.get_secret_value() if configured else ""
    presented = ""
    if authorization and authorization.lower().startswith("bearer "):
        presented = authorization[7:].strip()
    if not expected or not hmac.compare_digest(presented.encode(), expected.encode()):
        log.warning(
            "private_route_rejected",
            path=request.url.path,
            reason="disabled" if not expected else "bad_token",
        )
        raise HTTPException(status_code=404, detail="Not Found")


def _no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"


router = APIRouter(
    prefix="/v1/private",
    include_in_schema=False,
    dependencies=[Depends(require_token), Depends(_no_store)],
)


def _fetch_all(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return db.fetch_all(sql, params)


def _routes_and_stops(routes: str, stops: str) -> tuple[list[str], list[str]]:
    try:
        route_ids, stop_ids = mc.parse_codes(routes), mc.parse_codes(stops)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not route_ids or not stop_ids:
        raise HTTPException(status_code=400, detail="routes and stops are both required")
    bad_routes, bad_stops = mc.unserved_codes(_fetch_all, route_ids, stop_ids)
    if bad_routes or bad_stops:
        raise HTTPException(
            status_code=400,
            detail=(
                "no boardable service from today on in the loaded MiWay schedule for "
                f"routes={bad_routes} stops={bad_stops} in this combination"
            ),
        )
    return route_ids, stop_ids


@router.get("/miway/status")
def miway_status(
    routes: str,
    stops: str,
    min_delay_minutes: Annotated[int, Query(ge=3, le=120)] = 10,
    min_early_minutes: Annotated[int, Query(ge=0, le=30)] = 3,
    lookahead_minutes: Annotated[int, Query(ge=10, le=240)] = 60,
) -> dict[str, Any]:
    """Next buses at the boarding stops, what is wrong with them, and relevant alerts."""
    route_ids, stop_ids = _routes_and_stops(routes, stops)
    return mc.status(
        _fetch_all,
        mc.TripQuery(
            routes=route_ids,
            stops=stop_ids,
            min_delay_minutes=min_delay_minutes,
            min_early_minutes=min_early_minutes,
            lookahead_minutes=lookahead_minutes,
        ),
    )


@router.get("/miway/schedule")
def miway_schedule(
    routes: str,
    stops: str,
    service_date: Annotated[date | None, Query(alias="date")] = None,
    after: time | None = None,
    before: time | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> dict[str, Any]:
    """Planned buses at the boarding stops on a date (default: tomorrow in Toronto)."""
    route_ids, stop_ids = _routes_and_stops(routes, stops)
    day = service_date or (datetime.now(mc.TORONTO).date() + timedelta(days=1))
    return mc.schedule(
        _fetch_all,
        routes=route_ids,
        stops=stop_ids,
        service_date=day,
        after=after,
        before=before,
        limit=limit,
    )
