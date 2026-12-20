import statistics
import pandas as pd
import pytest

from src.processing.metrics import build_metrics
from src.analytics.reports import dca_btc, investment_value


@pytest.mark.parametrize("window", [7, 30, 90, 180, 365])
def test_metrics_against_independent_formula(window):
    dates = pd.date_range("2024-01-01", periods=380)
    btc = [100 + i + i % 5 for i in range(len(dates))]
    stock = [180 + i + i % 7 for i in range(len(dates))]
    data = pd.DataFrame({"date": dates, "BTC": btc, "AAPL": stock}).melt(
        id_vars="date", var_name="asset_symbol", value_name="price"
    )
    result = build_metrics(data.iloc[::-1])
    rows = result[result.asset_symbol == "AAPL"]
    last = rows.iloc[-1]
    assert pd.isna(rows.iloc[0].daily_return)
    assert pd.isna(rows.iloc[window - 1][f"r{window}d"])
    assert last.daily_return == pytest.approx(stock[-1] / stock[-2] - 1)
    expected = stock[-1] / stock[-1 - window] - 1
    assert last[f"r{window}d"] == pytest.approx(expected)
    assert last[f"rel_r{window}d"] == pytest.approx(
        expected - (btc[-1] / btc[-1 - window] - 1)
    )
    if window in (30, 90, 365):

        def returns(xs):
            return [xs[i] / xs[i - 1] - 1 for i in range(-window, 0)]

        assert last[f"vol_{window}d"] == pytest.approx(statistics.stdev(returns(stock)))
        assert last[f"corr_btc_{window}d"] == pytest.approx(
            statistics.correlation(returns(stock), returns(btc))
        )


def test_btc_only_and_monthly_purchases():
    dates = pd.to_datetime(["2024-01-02", "2024-01-31", "2024-02-01", "2024-02-29"])
    prices = pd.DataFrame(
        {"date": dates, "asset_symbol": "BTC", "price": [10, 25, 20, 30]}
    )
    assert dca_btc(prices, 100) == {"btc_units": 15, "final_value": 450, "months": 2}
    assert investment_value(prices, "BTC", 100, dates[0], dates[-1]) == 300
    assert build_metrics(prices).corr_btc_30d.isna().all()
