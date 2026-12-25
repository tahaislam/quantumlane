"""
GTFS-Realtime HTTP resource. Wraps httpx with sensible defaults: timeout, retries,
and a polite User-Agent identifying QuantumLane to upstream maintainers.

Retry policy:
    Transient errors (timeout, connection error, 5xx) → up to 3 attempts with
    exponential backoff. 4xx fails fast — those are bugs in our request, not flakes.
"""

from __future__ import annotations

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


QUICK_TIMEOUT_SECONDS = 8.0


class FeedFetchError(RuntimeError):
    """A feed fetch failed. Its message has had every secret value scrubbed out."""


def redact(text: str, secrets: list[str]) -> str:
    """Replace each secret value in `text` with '***'. Empty secrets are ignored."""
    for value in secrets:
        if value:
            text = text.replace(value, "***")
    return text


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

        quick: one attempt with a short timeout, for feeds that share a per-minute run
        with a more important one. The next poll is the retry; a slow upstream must not
        hold a run slot for minutes.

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
            response = self._client.get(
                url,
                params=secret_params,
                timeout=QUICK_TIMEOUT_SECONDS if quick else self.timeout_seconds,
                headers={"Accept": accept} if accept else None,
            )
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
