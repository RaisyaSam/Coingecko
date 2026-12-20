![Coingecko by Raisya Sam · Bitcoin and traditional markets compared](assets/banner.png)

# Coingecko

**How do you compare Bitcoin with markets that close for the weekend?**

I built this Python pipeline to compare Bitcoin with currencies, stocks and an S&P 500 proxy. It checks daily prices, keeps raw observations in Parquet and models returns, volatility and correlations in DuckDB. The default window is 364 days.

[Run the pipeline](#quick-start) · [Read the calculations](src/processing/metrics.py) · [Explore the model](#data-model) · [View a sample report](output/written_analysis.md)

## Reading the numbers

A Monday stock return can span the weekend. Bitcoin’s Monday return typically covers just one day. The pipeline calculates returns per asset, then joins each return to Bitcoin by date. Matching end dates can still leave different holding periods.

Rolling windows count observations. Check the [missing dates](output/missing_days_by_asset.csv) and [quality report](output/data_quality_report.csv) before interpreting a change in correlation.

## Data sources

| Market | Instruments | Source |
| --- | --- | --- |
| Cryptocurrency | BTC | CoinGecko API |
| Foreign exchange | EUR, GBP and a USD baseline | Massive API and a fixed USD reference |
| Stocks | AAPL, GOOGL, MSFT | Massive API |
| Index proxy | SPY | Massive API |

## Pipeline architecture

```mermaid
flowchart LR
  A[CoinGecko] --> C[Python ingestion]
  B[Massive] --> C
  C --> D[Raw Parquet]
  D --> E[Data quality checks]
  E --> F[DuckDB star schema]
  F --> G[Returns and correlations]
  G --> H[CSV and Markdown reports]
```

<details>
<summary>Project structure</summary>

    .
    ├── config
    │   └── config.yaml
    │
    ├── data
    │   ├── raw
    │   │   └── raw_prices_*.parquet
    │   ├── processed
    │   │   └── metrics_*.parquet
    │   └── warehouse
    │       └── warehouse.duckdb
    │
    ├── output
    │   ├── data_quality_report.csv
    │   ├── missing_days_by_asset.csv
    │   ├── summary_metrics.csv
    │   └── written_analysis.md
    │
    ├── src
    │   ├── pipeline.py
    │   ├── ingestion
    │   │   ├── massive_client.py
    │   │   ├── coingecko_client.py
    │   │   ├── fetch_massive.py
    │   │   └── fetch_coingecko.py
    │   │
    │   ├── processing
    │   │   ├── metrics.py
    │   │   └── data_quality.py
    │   │
    │   ├── analytics
    │   │   ├── reports.py
    │   │   └── written_analysis.py
    │   │
    │   ├── models
    │   │   └── warehouse.py
    │   │
    │   └── utils
    │       ├── logger.py
    │       ├── dates.py
    │       ├── io.py
    │       └── rate_limiter.py
    │
    ├── run_pipeline.py
    ├── requirements.txt
    └── README.md

</details>

## Data model

The DuckDB star schema links daily prices and metrics through asset and date keys.

### Dimensions

#### dim_date

| Column | Description |
|-------|-------------|
| date_key | integer key (YYYYMMDD) |
| date | calendar date |
| year | year |
| month | month |
| day | day |
| iso_week | ISO week |
| quarter | quarter |

#### dim_asset

| Column | Description |
|-------|-------------|
| asset_key | surrogate key |
| asset_symbol | ticker |
| asset_name | asset name |
| asset_type | crypto / fx / stock / index |
| currency | quote currency |

### Fact Tables

#### fact_daily_price

| Column | Description |
|-------|-------------|
| date_key | date dimension key |
| asset_key | asset dimension key |
| price | closing price |
| source | data source |
| ingested_at | ingestion timestamp |

#### fact_daily_metrics

| Column | Description |
|-------|-------------|
| date_key | date dimension key |
| asset_key | asset dimension key |
| daily_return | daily return |
| vol_30d | 30 day volatility |
| vol_90d | 90 day volatility |
| vol_365d | 365 day volatility |
| corr_btc_30d | BTC correlation (30d) |
| corr_btc_90d | BTC correlation (90d) |
| corr_btc_365d | BTC correlation (365d) |
| r7d | 7 day return |
| r30d | 30 day return |
| r90d | 90 day return |
| r180d | 180 day return |
| r365d | 365 day return |
| rel_r7d | return relative to BTC |
| rel_r30d | return relative to BTC |
| rel_r90d | return relative to BTC |
| rel_r180d | return relative to BTC |
| rel_r365d | return relative to BTC |

## Test without API keys

[GitHub Actions runs](https://github.com/RaisyaSam/Coingecko/actions/workflows/validate.yml) · [Synthetic fixtures](tests/conftest.py) · [Warehouse tests](tests/test_pipeline.py)

Use Python 3.12 in a fresh virtual environment.

```sh
python -m pip install -r requirements-test.txt
python -m pip check
python -m pytest -q
```

Tests replace the two API client methods with deterministic responses and block live HTTP requests. They exercise the real normalisation, Parquet, DuckDB, metrics and reporting code in temporary directories. No market data credentials or local configuration files are needed. CI treats Python warnings as errors and runs on pushes, pull requests and manual dispatch.

The suite checks malformed inputs, calendar gaps, out-of-order observations, rolling statistics and investment calculations. It compares a split load, a missing-day backfill and a historical correction with clean rebuilds. It also injects a calculation failure to verify rollback.

## Quick start

### 1 Create Virtual Environment

    python -m venv .venv
    source .venv/bin/activate

Windows:

    .venv\Scripts\activate

### 2 Install Dependencies

    pip install -r requirements.txt

### 3 Configure API Keys

Copy the YAML configuration outside the repository and set the API keys in that copy.

    cp config/config.yaml ../coingecko.local.yaml

Example settings

``` yaml
massive:
  base_url: https://api.massive.com
  api_key: YOUR_KEY

coingecko:
  base_url: https://api.coingecko.com/api/v3
  api_key: YOUR_KEY
```

### 4 Run the Pipeline

Default:

    python run_pipeline.py --config ../coingecko.local.yaml

Optional custom range:

    python run_pipeline.py --config ../coingecko.local.yaml --start 2025-01-01 --end 2025-12-31

## Output artifacts

Raw data

    data/raw/*.parquet

Processed metrics

    data/processed/*.parquet

Warehouse

    data/warehouse/warehouse.duckdb

Reports

    output/summary_metrics.csv
    output/written_analysis.md

## Data quality checks

The pipeline validates:

-   null values
-   duplicates
-   non-positive prices
-   missing trading days

Outputs:

    output/data_quality_report.csv
    output/missing_days_by_asset.csv

## Design decisions

### DuckDB

Chosen for:

-   fast local analytics
-   Parquet integration
-   zero infrastructure setup

### Idempotent Loads

Upserts are done using:

    (date_key, asset_key)

Only the requested range is fetched. DuckDB commits the price upsert and the recalculated metrics together. A historical price can change later returns, so this small warehouse recomputes metrics over all stored observations. Replays preserve business values while ingestion timestamps can change.

Exports cover the requested range and are outside the database transaction. Previously exported Parquet files are snapshots. Rerun their date range to refresh them after a correction.

### Modular Architecture

Pipeline layers:

-   ingestion
-   processing
-   models
-   analytics
-   utils

### Production Extension

DuckDB can be replaced with:

-   BigQuery
-   Snowflake
-   Redshift
-   Postgres

without changing ingestion logic.

## FX Data Notes

FX values represent USD per 1 unit of currency.

Example:

    EURUSD = 1.10

Meaning:

    1 EUR = 1.10 USD

USD is stored as **1.0** as the baseline.

---

**[Raisya Sam](https://github.com/RaisyaSam)** · Data Engineer · Malaysia

[Explore SettleTrace](https://github.com/RaisyaSam/SettleTrace) · [More projects](https://github.com/RaisyaSam?tab=repositories)
