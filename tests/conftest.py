from datetime import date
import pandas as pd
import pytest
import requests

from src import pipeline


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def reject(*args, **kwargs):
        pytest.fail("Live HTTP is disabled in synthetic tests")

    monkeypatch.setattr(requests.Session, "request", reject)


@pytest.fixture
def market(monkeypatch):
    """Prices are keyed to the date, independent of the requested window."""
    corrections = {}

    def series(symbol, start, end):
        for ts in pd.date_range(start, end):
            day = ts.date()
            if symbol in ("AAPL", "SPY") and ts.weekday() >= 5:
                continue
            i = (day - date(2024, 1, 1)).days
            price = 100 + i + (i * len(symbol)) % 11
            yield ts.value // 1_000_000, corrections.get((symbol, day), price)

    def btc(self, start_date, end_date, **kwargs):
        return {"prices": list(series("BTC", start_date, end_date))}

    def massive(self, symbol, start_date, end_date, **kwargs):
        return {
            "results": [
                {"t": t, "c": v} for t, v in series(symbol, start_date, end_date)
            ]
        }

    monkeypatch.setattr(pipeline.CoinGeckoClient, "market_chart_range", btc)
    monkeypatch.setattr(pipeline.MassiveClient, "get_time_series", massive)
    return corrections
