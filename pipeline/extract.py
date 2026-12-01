"""Extract: talk to the Polygon.io REST API.

Design goals:
  * Never lose a day silently: every call either returns a payload or raises.
  * Be a polite client: respect the free tier's 5 calls/minute and Retry-After.
  * Retry what is transient (429, 5xx, timeouts); fail fast on what is not
    (401/403 = bad key or plan; 400 = bad request).
  * Do NOT clean anything here. The raw payload is landed exactly as received
    so it can be re-processed later if the cleaning rules change (ELT, not ETL).
"""
from __future__ import annotations

import logging
import time
from datetime import date
from typing import Any, Iterator

import requests

from .config import Settings

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ExtractError(RuntimeError):
    """A failure the pipeline should stop on and report."""


class PolygonClient:
    def __init__(self, settings: Settings, session: requests.Session | None = None,
                 max_attempts: int = 5, sleep=time.sleep):
        if not settings.api_key:
            raise ExtractError("POLYGON_API_KEY is not set. Add it as a GitHub Actions secret "
                               "or export it locally, or run with --source fixture.")
        self.settings = settings
        self.session = session or requests.Session()
        self.max_attempts = max_attempts
        self._sleep = sleep
        self._last_call = 0.0

    # -- low level ---------------------------------------------------------
    def _throttle(self) -> None:
        wait = self.settings.min_seconds_between_calls - (time.monotonic() - self._last_call)
        if wait > 0:
            self._sleep(wait)
        self._last_call = time.monotonic()

    def _get(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        params = dict(params or {})
        params["apiKey"] = self.settings.api_key
        for attempt in range(1, self.max_attempts + 1):
            self._throttle()
            try:
                resp = self.session.get(url, params=params, timeout=60)
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt == self.max_attempts:
                    raise ExtractError(f"Network error after {attempt} attempts: {exc}") from exc
                self._backoff(attempt, None, f"network error: {exc}")
                continue

            if resp.status_code in RETRYABLE_STATUS:
                if attempt == self.max_attempts:
                    raise ExtractError(f"HTTP {resp.status_code} after {attempt} attempts: {url}")
                self._backoff(attempt, resp.headers.get("Retry-After"), f"HTTP {resp.status_code}")
                continue
            if resp.status_code in (401, 403):
                raise ExtractError(f"HTTP {resp.status_code}: API key rejected or the plan does not "
                                   f"cover this endpoint/date. Body: {resp.text[:300]}")
            if resp.status_code >= 400:
                raise ExtractError(f"HTTP {resp.status_code} for {url}: {resp.text[:300]}")

            try:
                body = resp.json()
            except ValueError as exc:
                raise ExtractError(f"Response was not JSON: {resp.text[:200]}") from exc
            if not isinstance(body, dict) or body.get("status") not in ("OK", "DELAYED"):
                raise ExtractError(f"Unexpected response envelope: {str(body)[:300]}")
            return body
        raise AssertionError("unreachable")

    def _backoff(self, attempt: int, retry_after: str | None, reason: str) -> None:
        delay = float(retry_after) if retry_after and retry_after.isdigit() else min(2 ** attempt * 5, 120)
        log.warning("Attempt %d failed (%s); retrying in %.0fs", attempt, reason, delay)
        self._sleep(delay)

    # -- endpoints ---------------------------------------------------------
    def grouped_daily(self, trading_date: date) -> dict[str, Any]:
        """One call = OHLCV for every US stock (incl. OTC) on one trading day."""
        url = f"{self.settings.api_base_url}/v2/aggs/grouped/locale/us/market/stocks/{trading_date.isoformat()}"
        return self._get(url, {"adjusted": "true", "include_otc": "true"})

    def ticker_pages(self, market: str) -> Iterator[dict[str, Any]]:
        """Reference data for all active tickers in one market ("stocks" = exchange-listed,
        "otc" = over-the-counter), one page (<=1000 rows) at a time."""
        url: str | None = f"{self.settings.api_base_url}/v3/reference/tickers"
        params: dict[str, Any] | None = {"market": market, "active": "true", "limit": 1000}
        while url:
            page = self._get(url, params)
            yield page
            url, params = page.get("next_url"), None  # next_url already carries the cursor
