# Basket Craft Pipeline — Design Spec

**Date:** 2026-04-17
**Status:** Approved

## Overview

A manually triggered Python ETL pipeline that extracts sales data from the Basket Craft MySQL database, aggregates it into a monthly summary by product category, and loads it into a local PostgreSQL instance running in Docker. The destination table powers a monthly sales dashboard showing revenue, order counts, and average order value.

## Architecture

```
run_pipeline.py
  │
  ├── extract.py   →  MySQL (Basket Craft)
  ├── transform.py →  pandas aggregation
  └── load.py      →  PostgreSQL (Docker)
```

Each stage is a standalone module with one responsibility. `run_pipeline.py` chains them and owns logging and error handling.

### Project Layout

```
basket-craft-pipeline/
├── run_pipeline.py      # entry point
├── config.py            # reads credentials from .env
├── extract.py           # MySQL queries → DataFrames
├── transform.py         # joins + aggregation
├── load.py              # truncate + bulk insert to PostgreSQL
├── requirements.txt
└── .env.example         # credential template
```

## Technology Choices

| Concern         | Library                  |
|-----------------|--------------------------|
| MySQL connection | `mysql-connector-python` |
| Transformation  | `pandas`                 |
| PostgreSQL load | `psycopg2`               |
| Config/env vars | `python-dotenv`          |

## Data Flow

### Extract

Three queries from MySQL, each returning a DataFrame:

- `orders` — `order_id`, `customer_id`, `order_date`, `status`
- `order_items` — `order_item_id`, `order_id`, `product_id`, `quantity`, `unit_price`
- `products` — `product_id`, `product_name`, `category`

Only orders with `status = 'completed'` are extracted.

`extract.py` logs the actual column names returned on each run to assist with schema verification during initial setup.

### Transform

Join order_items → orders → products, compute `line_total = quantity × unit_price`, truncate `order_date` to the first of the month, then group by `(category, month)`:

| Metric            | Calculation                         |
|-------------------|-------------------------------------|
| `total_revenue`   | `SUM(line_total)`                   |
| `order_count`     | `COUNT(DISTINCT order_id)`          |
| `avg_order_value` | `total_revenue / order_count`       |

### Load

**Strategy:** truncate-and-reload. The `TRUNCATE monthly_sales_summary` statement is issued inside `load.py`, not before the pipeline starts. This means if extract or transform fails, the destination table retains data from the previous successful run.

## Destination Schema

```sql
CREATE TABLE monthly_sales_summary (
    category         VARCHAR(100),
    month            DATE,           -- first day of month, e.g. 2024-03-01
    total_revenue    NUMERIC(12, 2),
    order_count      INTEGER,
    avg_order_value  NUMERIC(10, 2),
    loaded_at        TIMESTAMP DEFAULT NOW()
);
```

## Configuration

Credentials are stored in a `.env` file (gitignored). `config.py` reads them via `python-dotenv` and exposes two connection-factory functions.

```
# .env (gitignored — use .env.example as template)
MYSQL_HOST=
MYSQL_PORT=3306
MYSQL_USER=
MYSQL_PASSWORD=
MYSQL_DATABASE=

POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_USER=
POSTGRES_PASSWORD=
POSTGRES_DATABASE=
```

## Error Handling

- Each stage is wrapped in a `try/except` in `run_pipeline.py`
- On failure: log the error with full traceback and stage name, exit with code 1
- No retries; the operator re-runs manually after investigating
- All log lines include a timestamp and stage label

## Trigger

Manual only. The operator runs `python run_pipeline.py` to execute a full refresh.

## Out of Scope

- Scheduling / automation
- Incremental / upsert loading
- Dashboard front-end (PostgreSQL is the delivery point)
- Data quality checks beyond row-count logging
