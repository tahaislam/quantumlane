"""
GO Transit ingestion: the Metrolinx API key must never escape into errors or logs.

The key travels as a query parameter, and httpx embeds the full request URL in its
error messages. These tests drive GTFSRTResource through an httpx MockTransport and
assert the key is absent from whatever propagates (message, args, traceback chain).
"""

from __future__ import annotations

import traceback

import httpx
import pytest

from quantumlane_ingestion.resources import FeedFetchError, GTFSRTResource, redact
from quantumlane_ingestion.settings import Settings

SECRET = "s3cr3t-metrolinx-key-0123456789"
URL = "https://api.example.test/OpenDataAPI/api/V1/Gtfs.proto/Feed/Alerts"


def _resource(handler) -> GTFSRTResource:
    res = GTFSRTResource(max_retries=1)
    res._client = httpx.Client(transport=httpx.MockTransport(handler))
    return res


def test_redact_scrubs_every_occurrence_and_ignores_empty() -> None:
    assert redact(f"a {SECRET} b {SECRET}", [SECRET, ""]) == "a *** b ***"


def test_key_is_sent_as_query_param_and_body_returned() -> None:
    seen: list[httpx.URL] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url)
        return httpx.Response(200, content=b"\x0a\x00", headers={"content-type": "x"})

    body = _resource(handler).fetch_protobuf(URL, secret_params={"key": SECRET})
    assert body == b"\x0a\x00"
    assert seen[0].params["key"] == SECRET


@pytest.mark.parametrize("status", [401, 403, 404, 500])
def test_http_error_never_leaks_key(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, content=b"nope")

    with pytest.raises(FeedFetchError) as info:
        _resource(handler).fetch_protobuf(URL, secret_params={"key": SECRET})

    exc = info.value
    rendered = "".join(traceback.format_exception(exc))
    assert SECRET not in str(exc)
    assert SECRET not in rendered
    assert exc.__cause__ is None and exc.__suppress_context__
    assert str(status) in str(exc)  # still debuggable


def test_connect_error_never_leaks_key() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"boom for {request.url}", request=request)

    with pytest.raises(FeedFetchError) as info:
        _resource(handler).fetch_protobuf(URL, secret_params={"key": SECRET})
    assert SECRET not in "".join(traceback.format_exception(info.value))


def test_go_secret_params_absent_without_key() -> None:
    assert Settings(go_api_key=None).go_secret_params() is None
    assert Settings(go_api_key="").go_secret_params() is None
    assert Settings(go_api_key=SECRET).go_secret_params() == {"key": SECRET}


def test_go_api_key_is_masked_in_settings_repr() -> None:
    assert SECRET not in repr(Settings(go_api_key=SECRET))


def test_default_go_urls_carry_no_credentials() -> None:
    s = Settings()
    for url in (s.go_vehicle_positions_url, s.go_trip_updates_url, s.go_service_alerts_url):
        assert "key=" not in url
