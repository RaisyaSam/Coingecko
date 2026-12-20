from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from src.ingestion.fetch_coingecko import fetch_btc_daily_prices
from src.ingestion.fetch_massive import _normalize_massive_response
from src.processing.data_quality import (
    check_duplicates,
    check_non_positive_prices,
    check_nulls,
    missing_dates_report,
)


def test_quality_counts_by_asset():
    prices = pd.DataFrame(
        {
            "date": pd.to_datetime(
                ["2024-02-28", "2024-02-28", "2024-03-01", "2024-03-01"]
            ).date,
            "asset_symbol": ["BTC", "BTC", "BTC", "USD"],
            "price": [0, -2, None, 1],
        }
    )
    assert check_duplicates(prices, ["date", "asset_symbol"]).index.tolist() == [0, 1]
    assert check_non_positive_prices(prices).index.tolist() == [0, 1]
    assert check_nulls(prices, ["date", "price"]) == {"date": 0, "price": 1}
    gaps = missing_dates_report(prices, "date", "asset_symbol")
    assert dict(zip(gaps.asset_symbol, gaps.missing_days)) == {"BTC": 1, "USD": 0}


@pytest.mark.parametrize(
    "payload", [{}, {"results": []}, {"results": [{"t": 1, "close": 9}]}]
)
def test_massive_contract(payload):
    with pytest.raises(ValueError, match="No rows|Unexpected"):
        _normalize_massive_response("AAPL", "stock", payload)


def fetch(rows):
    client = SimpleNamespace(market_chart_range=lambda **kwargs: {"prices": rows})
    return fetch_btc_daily_prices(
        client, "bitcoin", "USD", date(1970, 1, 1), date(1970, 1, 2)
    )


def test_empty_btc_feed():
    with pytest.raises(ValueError, match="No prices"):
        fetch([])


def test_btc_latest_timestamp_wins_even_when_unsorted():
    frame = fetch([[80000, "15.5"], [1000, "12"], [86400000, "14"]])
    assert list(frame) == ["date", "asset_symbol", "price", "source"]
    assert frame.price.tolist() == [15.5, 14]
    assert frame.date.tolist() == [date(1970, 1, 1), date(1970, 1, 2)]
