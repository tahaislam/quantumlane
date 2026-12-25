"""
GTFS-Realtime HTTP resource. Wraps httpx with sensible defaults: timeout, retries,
and a polite User-Agent identifying QuantumLane to upstream maintainers.

Retry policy:
    Transient errors (timeout, connection error, 5xx) → up to 3 attempts with
    exponential backoff. 4xx fails fast — those are bugs in our request, not flakes.
"""

from __future__ import annotations

import threading
import time
from urllib.parse import quote, quote_plus

import httpx
import structlog
from dagster import ConfigurableResource, InitResourceContext
from pydantic import PrivateAttr
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from quantumlane_ingestion.settings import DEFAULT_USER_AGENT

log = structlog.get_logger(__name__)


# Whole-request limits in quick mode. MiWay's largest feed is well under 5 MB.
QUICK_DEADLINE_SECONDS = 8.0
QUICK_MAX_BYTES = 32 * 1024 * 1024


class FeedFetchError(RuntimeError):
    """A feed fetch failed. Its message has had every secret value scrubbed out."""


def redact(text: str, secrets: list[str]) -> str:
    """Replace each secret value in `text` with '***'. Empty secrets are ignored."""
    for value in secrets:
        for form in {value, quote(value, safe=""), quote_plus(value)} - {""}:
            text = text.replace(form, "***")  # as typed, and as it appears inside a URL
    return text


def _get_with_deadline(
    client: httpx.Client, url: str, params: dict[str, str] | None, headers: dict[str, str] | None
) -> httpx.Response:
    """
    GET that returns or raises within QUICK_DEADLINE_SECONDS, whatever the server does.

    The body is streamed against the deadline. Slow headers can't be interrupted from
    here, so the request runs in a daemon thread that is abandoned if it overstays; it
    can't keep the process alive.
    """
    deadline = time.monotonic() + QUICK_DEADLINE_SECONDS
    result: list[httpx.Response | Exception] = []

    def run() -> None:
        try:
            with client.stream(
                "GET", url, params=params, headers=headers, timeout=QUICK_DEADLINE_SECONDS
            ) as response:
                body = bytearray()
                for chunk in response.iter_bytes():
                    body += chunk
                    if len(body) > QUICK_MAX_BYTES:
                        raise ValueError(f"Response from {url} exceeds {QUICK_MAX_BYTES} bytes.")
                    if time.monotonic() > deadline:
                        raise httpx.ReadTimeout("deadline exceeded", request=response.request)
                decoded = {
                    k: v
                    for k, v in response.headers.items()
                    if k not in ("content-encoding", "content-length", "transfer-encoding")
                }
                result.append(
                    httpx.Response(
                        response.status_code,
                        headers=decoded,
                        content=bytes(body),
                        request=response.request,
                    )
                )
        except Exception as exc:
            result.append(exc)

    worker = threading.Thread(target=run, daemon=True, name="quick-fetch")
    worker.start()
    worker.join(QUICK_DEADLINE_SECONDS + 0.5)
    if not result:
        raise httpx.ReadTimeout(f"No response from {url} within {QUICK_DEADLINE_SECONDS}s.")
    if isinstance(result[0], Exception):
        raise result[0]
    return result[0]


def _is_transient(exc: BaseException) -> bool:
    """Return True if the exception represents a retryable failure."""
    if isinstance(exc, httpx.TimeoutException | httpx.ConnectError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return 500 <= exc.response.status_code < 600
    return False


class GTFSRTResource(ConfigurableResource):
    """HTTP client tuned for fetching GTFS-RT protobuf feeds."""

    timeout_seconds: float = 15.0
    user_agent: str = DEFAULT_USER_AGENT
    max_retries: int = 3

    _client: httpx.Client | None = PrivateAttr(default=None)

    def setup_for_execution(self, context: InitResourceContext) -> None:
        self._client = httpx.Client(
            timeout=self.timeout_seconds,
            headers={"User-Agent": self.user_agent, "Accept": "application/x-protobuf"},
            follow_redirects=True,
        )

    def teardown_after_execution(self, context: InitResourceContext) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None

    def fetch_protobuf(
        self,
        url: str,
        secret_params: dict[str, str] | None = None,
        *,
        quick: bool = False,
        accept: str | None = None,
    ) -> bytes:
        """
        Fetch a GTFS-RT feed and return the raw protobuf bytes.
        Retries on transient errors. Raises on permanent failures.

        secret_params: query parameters that carry credentials (e.g. Metrolinx's
        `key=`). They are added to the request only — `url` stays secret-free so it
        is safe to log — and any exception escaping this method is re-raised as a
        FeedFetchError with the secret values scrubbed out. Without that, httpx's
        error text (which embeds the full request URL) would carry the key into
        ops.ingestion_failures and Dagster's event log. `from None` drops the
        original exception from the traceback chain for the same reason.

        quick: one attempt with a hard overall deadline, for feeds that share a per-minute
        run with a more important one. The next poll is the retry; a slow upstream must
        not hold a run slot. (httpx's own timeout is per socket read, so a server that
        trickles bytes never trips it.)

        accept: override the client's Accept header, for servers that label protobuf
        differently and enforce content negotiation.
        """
        if self._client is None:
            raise RuntimeError("HTTP client not initialized.")

        @retry(
            stop=stop_after_attempt(1 if quick else self.max_retries),
            wait=wait_exponential(multiplier=1, min=1, max=10),
            retry=retry_if_exception(_is_transient),
            reraise=True,
        )
        def _do() -> bytes:
            assert self._client is not None
            headers = {"Accept": accept} if accept else None
            if quick:
                response = _get_with_deadline(self._client, url, secret_params, headers)
            else:
                response = self._client.get(url, params=secret_params, headers=headers)
            response.raise_for_status()
            content_type = response.headers.get("content-type", "")
            # TTC sometimes returns application/octet-stream; both are fine. Reject HTML — usually an error page.
            if "html" in content_type.lower():
                raise httpx.HTTPStatusError(
                    f"Got HTML instead of protobuf from {url}. Likely an upstream error page.",
                    request=response.request,
                    response=response,
                )
            return response.content

        if not secret_params:
            body = _do()
        else:
            try:
                body = _do()
            except Exception as exc:
                msg = redact(f"{type(exc).__name__}: {exc}", list(secret_params.values()))
                raise FeedFetchError(f"{msg} (url={url}, credentials redacted)") from None
        log.debug("fetched_feed", url=url, bytes=len(body))
        return body
