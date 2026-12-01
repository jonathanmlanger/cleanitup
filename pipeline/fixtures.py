"""Offline stand-in for PolygonClient.

Produces payloads with the same shape as the real API, deterministically seeded
by date, with the kinds of defects seen in real market feeds deliberately mixed
in. Used by CI (no secrets needed) and by anyone cloning the repo to try it.

All data produced here is SYNTHETIC. Every ticker starts with "ZZ" so it can
never be mistaken for a real security.
"""
from __future__ import annotations

import math
import os
import random
import string
from datetime import date, datetime, time, timezone
from typing import Any, Iterator
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")

# (ticker, starting price, typical daily volume, daily volatility, type)
UNIVERSE = [
    ("ZZMEGA", 190.0, 55_000_000, 0.015, "CS"),
    ("ZZBLUE", 410.0, 22_000_000, 0.012, "CS"),
    ("ZZSOLR", 38.0, 9_000_000, 0.035, "CS"),
    ("ZZBNKX", 52.0, 6_500_000, 0.018, "CS"),
    ("ZZSPYX", 560.0, 70_000_000, 0.009, "ETF"),
    ("ZZZOOM", 7.40, 4_000_000, 0.060, "CS"),
    ("ZZGENE", 3.10, 12_000_000, 0.090, "CS"),
    ("ZZFUEL", 1.85, 25_000_000, 0.110, "CS"),
    ("ZZMOON", 0.42, 80_000_000, 0.150, "CS"),
    ("ZZCRYO", 0.0815, 140_000_000, 0.180, "OS"),
    ("ZZLITH", 2.75, 6_000_000, 0.080, "CS"),
    ("ZZPHRM", 4.60, 3_500_000, 0.070, "CS"),
    ("ZZDRON", 0.95, 30_000_000, 0.120, "CS"),
    ("ZZQBIT", 9.80, 15_000_000, 0.075, "CS"),
    ("ZZSHEL", 0.0031, 900_000_000, 0.220, "OS"),
    ("ZZGENEW", 0.21, 400_000, 0.200, "WARRANT"),
    ("ZZBRK.B", 455.0, 3_000_000, 0.010, "CS"),
    ("ZZMOONU", 10.05, 20_000, 0.010, "UNIT"),
]

# Pad the universe with ~300 generated tickers so daily defect *rates* look like
# a real feed (a handful of bad rows out of hundreds), not 4 out of 18.
_filler = random.Random("universe")
while len(UNIVERSE) < 320:
    sym = "ZZ" + "".join(_filler.choices(string.ascii_uppercase, k=_filler.choice([2, 3])))
    if any(sym == u[0] for u in UNIVERSE):
        continue
    price = round(math.exp(_filler.uniform(math.log(0.005), math.log(300))), 4)
    vol = 0.02 + (0.15 if price < 5 else 0.0) * _filler.random()
    UNIVERSE.append((sym, price, int(_filler.uniform(5e4, 3e7)), vol, "OS" if price < 0.5 else "CS"))


def _session_ts_ms(d: date) -> int:
    """Polygon stamps daily bars at 16:00 New York time, in epoch milliseconds."""
    return int(datetime.combine(d, time(16, 0), tzinfo=NY).timestamp() * 1000)


def _is_holiday(d: date) -> bool:
    # Enough to exercise the "weekday with no session" path.
    return (d.month, d.day) in {(1, 1), (7, 4), (12, 25), (11, 26)}


class FixtureClient:
    def __init__(self, *_: Any, **__: Any):
        pass

    def _price_path(self, ticker: str, p0: float, vol: float, d: date) -> tuple[float, float]:
        """Random walk anchored to a fixed epoch so every date is reproducible on its own."""
        rng = random.Random(f"{ticker}-walk")
        price, prev = p0, p0
        for _ in range((d - date(2024, 1, 1)).days):
            prev = price
            price = max(price * math.exp(rng.gauss(0, vol)), 0.0001)
        return prev, price

    def grouped_daily(self, trading_date: date) -> dict[str, Any]:
        rng = random.Random(trading_date.toordinal())
        if trading_date.weekday() >= 5 or _is_holiday(trading_date):
            # The real API returns OK with no results for non-sessions.
            return {"queryCount": 0, "resultsCount": 0, "adjusted": True, "status": "OK",
                    "request_id": f"fixture-{trading_date}"}

        ts = _session_ts_ms(trading_date)
        results: list[dict[str, Any]] = []
        for ticker, p0, v0, vol, _type in UNIVERSE:
            prev, close = self._price_path(ticker, p0, vol, trading_date)
            o = prev * math.exp(rng.gauss(0, vol / 2))
            h = max(o, close) * (1 + abs(rng.gauss(0, vol / 2)))
            l = min(o, close) * (1 - abs(rng.gauss(0, vol / 2)))
            v = max(int(v0 * math.exp(rng.gauss(0, 0.5))), 0)
            results.append({"T": ticker, "v": float(v), "vw": round((o + h + l + close) / 4, 4),
                            "o": round(o, 4), "c": round(close, 4), "h": round(h, 4),
                            "l": round(l, 4), "t": ts, "n": max(v // 300, 1)})

        # --- Inject realistic defects, a different mix each day --------------
        pick = lambda: rng.randrange(len(results))  # noqa: E731
        defects = rng.sample([
            "string_number", "high_below_low", "negative_volume", "missing_close",
            "duplicate_row", "lowercase_ticker", "missing_ticker", "wrong_timestamp",
            "zero_price", "missing_vwap", "garbage_number", "spike",
        ], k=4)
        for kind in defects:
            i = pick()
            r = results[i]
            if kind == "string_number":
                r["o"] = str(r["o"])                       # type drift: numbers as strings (still usable)
            elif kind == "high_below_low":
                r["h"], r["l"] = r["l"], r["h"]            # inverted range
            elif kind == "negative_volume":
                r["v"] = -abs(r["v"])
            elif kind == "missing_close":
                r.pop("c")
            elif kind == "duplicate_row":
                results.append(dict(r))                    # same ticker twice
            elif kind == "lowercase_ticker":
                r["T"] = " " + r["T"].lower() + " "        # needs normalising, not rejecting
            elif kind == "missing_ticker":
                r["T"] = None
            elif kind == "wrong_timestamp":
                r["t"] = ts - 86_400_000 * 3               # stale bar leaked into this day
            elif kind == "zero_price":
                r["l"] = 0.0
            elif kind == "missing_vwap":
                r.pop("vw", None); r.pop("n", None)        # optional fields absent
            elif kind == "garbage_number":
                r["c"] = "N/A"
            elif kind == "spike":
                r["c"] = round(r["c"] * 25, 4); r["h"] = r["c"]  # +2400%: real for pennies, or a bad print?

        if os.getenv("FIXTURE_CHAOS"):
            # Demo switch: simulate an upstream incident that corrupts ~15% of rows.
            for r in rng.sample(results, k=len(results) // 7):
                r["c"] = None

        return {"queryCount": len(results), "resultsCount": len(results), "adjusted": True,
                "results": results, "status": "OK", "request_id": f"fixture-{trading_date}"}

    def ticker_pages(self, market: str) -> Iterator[dict[str, Any]]:
        names = {"CS": "Common Stock", "OS": "Ordinary Shares", "ETF": "Exchange Traded Fund",
                 "WARRANT": "Warrant", "UNIT": "Unit"}
        # Like the real API, OTC securities live in a separate "otc" market and
        # usually carry no primary exchange.
        rows = [{"ticker": t, "name": f"{t.title()} Holdings ({names[k]})",
                 "market": "otc" if k == "OS" else "stocks", "locale": "us",
                 "primary_exchange": None if k == "OS" else "XNAS", "type": k,
                 "active": True, "currency_name": "usd"} for t, *_, k in UNIVERSE]
        rows = [r for r in rows if r["market"] == market]
        # Real reference data is paged; mimic that with two pages.
        yield {"status": "OK", "results": rows[:10], "count": 10, "next_url": "fixture://page2"}
        yield {"status": "OK", "results": rows[10:], "count": len(rows) - 10}
