# VN Price Pipeline

Daily ELT pipeline for Vietnamese gold prices, fuel prices and exchange rates, compared with world gold and Brent oil.

**Stack:** Apache Airflow 3.4 (CeleryExecutor), PostgreSQL 16, dbt 1.11, Metabase, Docker Compose

> Personal learning project, built with AI assistance. Code comments are in Vietnamese because they double as my study notes.

## Architecture

```mermaid
flowchart LR
    vcb[Vietcombank<br/>exchange rates, JSON] --> d1
    pnj[PNJ<br/>domestic gold, JSON] --> d2
    xau[currency-api<br/>world gold, JSON] --> d2
    web[webgia.com<br/>Petrolimex fuel, HTML] --> d3
    fred[FRED<br/>Brent oil, CSV] --> d3

    subgraph Airflow
        d1[vcb_exchange_rates<br/>09:00]
        d2[gold_prices<br/>09:15]
        d3[fuel_prices<br/>20:00]
        d4[analytics_marts<br/>asset-triggered]
        d5[data_freshness_check<br/>11:00]
    end

    subgraph PostgreSQL
        raw[(raw<br/>JSONB, append-only)] --> stg[(staging<br/>views)] --> marts[(marts<br/>tables)]
    end

    d1 & d2 & d3 --> raw
    d1 & d2 & d3 -. asset event .-> d4
    d4 --> marts
    marts --> metabase[Metabase]
```

All schedules use Vietnam time.

| DAG | What it does |
|---|---|
| `vcb_exchange_rates` | Loads the previous day's Vietcombank rates, then builds and tests the models that depend on them |
| `gold_prices` | Loads PNJ and world gold prices in parallel, with a second URL as fallback for world gold |
| `fuel_prices` | Takes a snapshot of Petrolimex prices and loads the last 14 days of Brent prices |
| `analytics_marts` | Builds the tables that combine several sources, whenever one of the three DAGs above finishes |
| `data_freshness_check` | Fails if raw tables stop receiving data or marts become empty or outdated |

## Run it

Requires Docker Desktop with at least 6 GB of RAM.

1. Create `.env` and change the two passwords in it:

   ```bash
   cp .env.example .env
   ```

2. Build the image and start everything:

   ```bash
   docker compose up -d --build
   ```

3. Open Airflow at http://localhost:8080 (`airflow` / `airflow`). Turn on `analytics_marts`, then turn on and trigger `vcb_exchange_rates`, `gold_prices` and `fuel_prices`.

4. Open Metabase at http://localhost:3000. Create an account and connect it to PostgreSQL: host `postgres`, port `5432`, database `warehouse`, with the user and password from `.env`. Dashboards are stored in the Metabase database and are not part of this repository.

These credentials are for local use only.

### Backfill

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id vcb_exchange_rates --from-date 2026-11-02 --to-date 2026-11-30 --dry-run
```

Remove `--dry-run` to start it. Each run loads the day before its logical date. Fuel prices cannot be backfilled because the source only shows the current price, so that task skips itself.

## Data model

| Table in `marts` | One row per | Content |
|---|---|---|
| `fct_exchange_rates_daily` | currency, day | Buy and sell rates, daily change |
| `fct_gold_prices_daily` | gold type, day | Open, high, low and close |
| `fct_fuel_price_periods` | product, price period | Period in which each fuel price was valid |
| `fct_fuel_prices_daily` | product, day | Fuel price on any given day |
| `fct_gold_premium_daily` | day | SJC gold compared with the world price in VND |
| `fct_fuel_vs_oil_daily` | product, day | Retail fuel compared with Brent in VND per liter |
| `fct_market_overview_daily` | day | One column per indicator |
| `fct_monthly_summary` | indicator, month | Monthly summary |
| `dim_date` | day | Calendar |

The dbt project has 14 models, 1 seed and 78 data tests.

## Design decisions

- **Raw data is stored unchanged and only appended.** Re-running a day adds a new raw row, and staging keeps the latest one. Results stay correct, and models can be rebuilt without calling the source again.
- **Errors are split into temporary and permanent.** Timeouts and HTTP 408, 429 and 5xx are retried with exponential backoff. Other 4xx errors and unexpected formats fail immediately.
- **Cross-source tables run on Airflow Assets, not at a fixed time.** A slow or retried ingestion run can no longer finish after the tables that need it.
- **A one-slot Airflow pool runs one dbt command at a time,** so parallel backfill runs do not rebuild the same tables at once.
- **Freshness has its own DAG.** A paused DAG or a renamed source can leave data outdated without any task failing.

## Limitations

- The sources are public pages and endpoints with no guarantee of stability. Each one is called about once a day.
- Fuel price history starts on the first day the pipeline runs.
- FRED publishes Brent prices about a week late, so recent days use the last known value (10 days at most).
- The gold comparison ignores tax, processing and shipping costs.
