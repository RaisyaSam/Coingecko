from datetime import date
import duckdb
import pandas as pd
import pytest

from src import pipeline

START = date(2024, 1, 1)
END = date(2024, 2, 29)
CHANGE = date(2024, 2, 8)


def run(root, start=START, end=END):
    config = {
        "storage": {
            "warehouse_path": str(root / "prices.db"),
            **{k + "_dir": str(root / k) for k in ["raw", "processed", "output"]},
        },
        "assets": {
            "crypto": [{}],
            "fx": [{"symbol": "USD"}, {"symbol": "EUR", "pair": "EURUSD"}],
            "stocks": [{"symbol": "AAPL"}],
            "index": [{"symbol": "SPY"}],
        },
        "massive": {"base_url": "https://massive.invalid", "api_key": ""},
        "coingecko": {"base_url": "https://coingecko.invalid"},
    }
    pipeline.run(config, start, end)


def snapshot(root):
    with duckdb.connect(str(root / "prices.db")) as db:
        return db.sql(
            """
            SELECT d.date, a.asset_symbol, p.price, p.source,
                   m.* EXCLUDE (date_key, asset_key)
            FROM fact_daily_price p
            JOIN fact_daily_metrics m USING (date_key,asset_key)
            JOIN dim_asset a USING (asset_key)
            JOIN dim_date d USING (date_key)
            ORDER BY 1,2
        """
        ).df()


def test_schema_quality_and_outputs(tmp_path, market):
    run(tmp_path)
    raw = pd.read_parquet(next((tmp_path / "raw").glob("*.parquet")))
    assert list(raw) == ["date", "asset_symbol", "price", "source"]
    assert raw.price.gt(0).all() and not raw.isna().any().any()
    assert not raw.duplicated(["date", "asset_symbol"]).any()
    assert set(raw.source) == {"coingecko", "massive", "synthetic"}
    assert set(raw.asset_symbol) == {"AAPL", "BTC", "SPY", "USD", "EUR"}
    assert raw.loc[raw.asset_symbol == "USD", "price"].eq(1).all()
    expected = 60 * 3 + 44 * 2
    assert len(raw) == len(snapshot(tmp_path)) == expected
    with duckdb.connect(str(tmp_path / "prices.db")) as db:
        for table in ["fact_daily_price", "fact_daily_metrics"]:
            assert db.sql(
                f"SELECT count(*),count(DISTINCT (date_key,asset_key)) FROM {table}"
            ).fetchone() == (expected, expected)
        schema = dict(
            db.sql(
                "SELECT column_name,data_type FROM information_schema.columns WHERE table_name='fact_daily_price'"
            ).fetchall()
        )
        assert schema == dict(
            date_key="INTEGER",
            asset_key="INTEGER",
            price="DOUBLE",
            source="VARCHAR",
            ingested_at="TIMESTAMP",
        )
        assert db.sql("SELECT count(*) FROM dim_date").fetchone() == (60,)
    processed = pd.read_parquet(next((tmp_path / "processed").glob("*.parquet")))
    assert len(processed) == expected
    output = tmp_path / "output"
    assert pd.read_csv(output / "data_quality_report.csv").value.eq(0).all()
    gaps = pd.read_csv(output / "missing_days_by_asset.csv").set_index("asset_symbol")
    assert gaps.loc["AAPL", "missing_days"] == 16
    assert gaps.loc["BTC", "missing_days"] == 0
    assert set(pd.read_csv(output / "summary_metrics.csv").window) == {"7D", "1M"}
    assert "BTC" in (output / "written_analysis.md").read_text()


def test_replay_preserves_business_results(tmp_path, market):
    run(tmp_path)
    first = snapshot(tmp_path)
    reports = {f: f.read_bytes() for f in (tmp_path / "output").iterdir()}
    run(tmp_path)
    pd.testing.assert_frame_equal(first, snapshot(tmp_path), check_exact=True)
    assert all(f.read_bytes() == value for f, value in reports.items())


def test_historical_correction_matches_clean_rebuild(tmp_path, market):
    run(tmp_path)
    before = snapshot(tmp_path)
    market["BTC", CHANGE] = 210.0
    run(tmp_path, CHANGE, CHANGE)
    repaired = snapshot(tmp_path)
    run(tmp_path / "clean")
    pd.testing.assert_frame_equal(repaired, snapshot(tmp_path / "clean"))
    earlier = before.date < pd.Timestamp(CHANGE)
    pd.testing.assert_frame_equal(before[earlier], repaired[earlier])
    following = (before.date == pd.Timestamp("2024-02-09")) & (
        before.asset_symbol == "BTC"
    )
    assert not before[following].daily_return.equals(repaired[following].daily_return)
    run(tmp_path, CHANGE, CHANGE)
    pd.testing.assert_frame_equal(repaired, snapshot(tmp_path))


def test_incremental_ranges_match_full_load(tmp_path, market):
    run(tmp_path, START, date(2024, 1, 31))
    run(tmp_path, date(2024, 2, 1), END)
    run(tmp_path / "full")
    pd.testing.assert_frame_equal(snapshot(tmp_path), snapshot(tmp_path / "full"))


def test_failed_backfill_rolls_back_prices_and_metrics(tmp_path, market, monkeypatch):
    run(tmp_path)
    original = snapshot(tmp_path)
    market["BTC", CHANGE] = 210.0

    def fail(prices):
        raise RuntimeError("synthetic calculation failure")

    monkeypatch.setattr(pipeline, "build_metrics", fail)
    with pytest.raises(RuntimeError, match="synthetic calculation failure"):
        run(tmp_path, CHANGE, CHANGE)
    pd.testing.assert_frame_equal(original, snapshot(tmp_path))


def test_fill_missing_partition_and_scope_export(tmp_path, market):
    run(tmp_path, START, date(2024, 2, 7))
    run(tmp_path, date(2024, 2, 9), END)
    assert pd.Timestamp(CHANGE) not in set(snapshot(tmp_path).date)
    run(tmp_path, CHANGE, CHANGE)
    run(tmp_path / "full")
    pd.testing.assert_frame_equal(snapshot(tmp_path), snapshot(tmp_path / "full"))
    export = pd.read_parquet(
        tmp_path / "processed" / f"metrics_{CHANGE}_{CHANGE}.parquet"
    )
    assert set(export.date) == {pd.Timestamp(CHANGE)}
    assert len(export) == 5
    assert export.daily_return.notna().all()


def test_bad_prices_are_reported_before_filtering(tmp_path, market):
    market["BTC", CHANGE] = -1
    market["AAPL", CHANGE] = 0
    run(tmp_path)
    report = pd.read_csv(tmp_path / "output" / "data_quality_report.csv").set_index(
        "metric"
    )
    assert report.loc["non_positive_prices", "value"] == 2
    facts = snapshot(tmp_path)
    assert facts.price.gt(0).all()
    assert set(facts.loc[facts.date == pd.Timestamp(CHANGE), "asset_symbol"]) == {
        "USD",
        "SPY",
        "EUR",
    }
