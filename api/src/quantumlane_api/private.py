"""
Private, token-gated routes: personal integrations that are not part of the public API.

Currently: GO Transit commute disruptions and schedule, polled by Home Assistant.

Deliberately low-profile:
    - include_in_schema=False: absent from /api/docs and openapi.json.
    - Every route requires `Authorization: Bearer <QL_PRIVATE_API_TOKEN>`. A missing or
      wrong token, or no token configured on the server, all answer 404 — the same as
      a path that doesn't exist — so the routes can't be discovered by probing.
      Rejections are logged server-side (without the presented token) for debugging.
    - Responses are `Cache-Control: no-store`.

The SQL lives in go_commute.py (one data-access path per question).
"""

from __future__ import annotations

import hmac
from datetime import date, datetime, time, timedelta
from typing import Annotated, Any

import structlog
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response

from quantumlane_api import db
from quantumlane_api import go_commute as gc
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


router = APIRouter(
    prefix="/v1/private",
    include_in_schema=False,
    dependencies=[Depends(require_token)],
)


def _fetch_all(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return db.fetch_all(sql, params)


def _no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"


@router.get("/go/disruptions")
def go_disruptions(
    response: Response,
    lines: str = "MI,LW",
    stops: str | None = None,
    min_delay_minutes: Annotated[int, Query(ge=1, le=180)] = 10,
    horizon_hours: Annotated[int, Query(ge=1, le=96)] = 36,
    include_network_alerts: bool = True,
) -> dict[str, Any]:
    """
    Live disruptions on the given GO lines. Designed for a Home Assistant REST sensor:
    `count` as state, `fingerprint` changes when the set of items changes, `ids` lets
    an automation notify only on new ones, `feed_ok` says whether silence is trustworthy.
    """
    _no_store(response)
    line_codes = gc.parse_codes(lines)
    if not line_codes:
        raise HTTPException(status_code=400, detail="lines is required, e.g. MI,LW")
    stop_ids = gc.resolve_stop_ids(_fetch_all, gc.parse_codes(stops)) if stops else []
    if stops and not stop_ids:
        raise HTTPException(status_code=400, detail=f"no GO stops match {stops!r}")
    q = gc.DisruptionQuery(
        lines=line_codes,
        stops=stop_ids,
        min_delay_minutes=min_delay_minutes,
        horizon_hours=horizon_hours,
        include_network_alerts=include_network_alerts,
    )
    return gc.disruptions(_fetch_all, q)


def _parse_hhmm(value: str | None, name: str) -> time | None:
    if value is None:
        return None
    try:
        h, m = value.split(":")
        # GTFS times may exceed 24h (after-midnight trips); time() can't, so cap at 23:59.
        return time(min(int(h), 23), int(m))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"{name} must be HH:MM") from exc


@router.get("/go/schedule")
def go_schedule(
    response: Response,
    line: str,
    from_stop: Annotated[str, Query(alias="from")],
    to_stop: Annotated[str, Query(alias="to")],
    service_date: Annotated[date | None, Query(alias="date")] = None,
    after: str | None = None,
    before: str | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 30,
) -> dict[str, Any]:
    """
    Planned trips from one GO stop to another on a line, for a date (default: tomorrow
    in Toronto). `from`/`to` take a stop_id ('UN') or a name fragment ('Meadowvale').
    `after`/`before` (HH:MM, local) bound the departure from the from-stop.
    """
    _no_store(response)
    line_codes = gc.parse_codes(line)
    if len(line_codes) != 1:
        raise HTTPException(status_code=400, detail="line must be one code, e.g. MI")
    from_ids = gc.resolve_stop_ids(_fetch_all, [from_stop])
    to_ids = gc.resolve_stop_ids(_fetch_all, [to_stop])
    if not from_ids or not to_ids:
        raise HTTPException(status_code=400, detail="from/to did not match any GO stop")
    day = service_date or (datetime.now(gc.TORONTO).date() + timedelta(days=1))
    trips = gc.schedule(
        _fetch_all,
        line=line_codes[0],
        from_stops=from_ids,
        to_stops=to_ids,
        service_date=day,
        after=_parse_hhmm(after, "after"),
        before=_parse_hhmm(before, "before"),
        limit=limit,
    )
    return {
        "date": day.isoformat(),
        "weekday": day.strftime("%A"),
        "line": line_codes[0],
        "from": from_ids,
        "to": to_ids,
        "count": len(trips),
        "first_local": trips[0]["departs_local"] if trips else None,
        "trips": trips,
    }
