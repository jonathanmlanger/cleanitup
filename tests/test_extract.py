"""Unit tests for the API client's failure handling (no network needed)."""
from datetime import date

import pytest
import requests

from pipeline.config import load_settings
from pipeline.extract import ExtractError, PolygonClient


class FakeResponse:
    def __init__(self, status, body=None, headers=None, text=""):
        self.status_code, self._body, self.headers, self.text = status, body, headers or {}, text

    def json(self):
        if self._body is None:
            raise ValueError("not json")
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


OK = {"status": "OK", "resultsCount": 1, "results": [{"T": "ZZA"}]}


@pytest.fixture
def make_client(monkeypatch):
    monkeypatch.setenv("POLYGON_API_KEY", "test-key")
    sleeps = []

    def _make(responses):
        session = FakeSession(responses)
        client = PolygonClient(load_settings("polygon"), session=session, sleep=sleeps.append)
        return client, session, sleeps
    return _make


def test_retries_on_rate_limit_and_honours_retry_after(make_client):
    client, session, sleeps = make_client([FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, OK)])
    assert client.grouped_daily(date(2026, 11, 30)) == OK
    assert len(session.calls) == 2
    assert 7.0 in sleeps


def test_retries_network_errors(make_client):
    client, session, _ = make_client([requests.ConnectionError("reset"), FakeResponse(503), FakeResponse(200, OK)])
    assert client.grouped_daily(date(2026, 11, 30)) == OK
    assert len(session.calls) == 3


def test_gives_up_after_max_attempts(make_client):
    client, session, _ = make_client([FakeResponse(500)] * 5)
    with pytest.raises(ExtractError, match="HTTP 500 after 5 attempts"):
        client.grouped_daily(date(2026, 11, 30))


def test_auth_errors_fail_fast_without_retry(make_client):
    client, session, _ = make_client([FakeResponse(403, text="NOT_AUTHORIZED")])
    with pytest.raises(ExtractError, match="403"):
        client.grouped_daily(date(2026, 11, 30))
    assert len(session.calls) == 1


@pytest.mark.parametrize("bad", [
    FakeResponse(200, None, text="<html>gateway</html>"),   # not JSON
    FakeResponse(200, {"status": "ERROR", "error": "x"}),   # wrong envelope
    FakeResponse(200, ["not", "a", "dict"]),
])
def test_rejects_malformed_envelopes(make_client, bad):
    client, _, _ = make_client([bad])
    with pytest.raises(ExtractError):
        client.grouped_daily(date(2026, 11, 30))


def test_requests_otc_and_adjusted_data(make_client):
    client, session, _ = make_client([FakeResponse(200, OK)])
    client.grouped_daily(date(2026, 11, 30))
    url, params = session.calls[0]
    assert url.endswith("/v2/aggs/grouped/locale/us/market/stocks/2026-11-30")
    assert params["include_otc"] == "true" and params["adjusted"] == "true"


def test_follows_pagination_cursor(make_client):
    pages = [FakeResponse(200, {"status": "OK", "results": [1], "next_url": "https://x/next?cursor=abc"}),
             FakeResponse(200, {"status": "OK", "results": [2]})]
    client, session, _ = make_client(pages)
    assert len(list(client.ticker_pages("otc"))) == 2
    assert session.calls[0][1]["market"] == "otc"
    assert session.calls[1][0] == "https://x/next?cursor=abc"


def test_missing_api_key_is_a_clear_error(monkeypatch):
    monkeypatch.delenv("POLYGON_API_KEY", raising=False)
    with pytest.raises(ExtractError, match="POLYGON_API_KEY"):
        PolygonClient(load_settings("polygon"))
