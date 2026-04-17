# Basket Craft Pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a manually triggered Python ETL pipeline that extracts completed-order data from a Basket Craft MySQL database, aggregates it into a monthly sales summary by product category, and loads it into a local PostgreSQL instance running in Docker.

**Architecture:** Three single-responsibility modules (`extract.py`, `transform.py`, `load.py`) are chained by `run_pipeline.py`, which owns logging and error handling. Configuration is read from a `.env` file via `config.py`. Each run truncates and reloads the destination table.

**Tech Stack:** `mysql-connector-python`, `pandas`, `psycopg2-binary`, `python-dotenv`, `pytest`

---

## File Map

| File | Created/Modified | Responsibility |
|------|-----------------|---------------|
| `requirements.txt` | Create | Python dependencies |
| `.env.example` | Create | Credential template |
| `init_db.sql` | Create | PostgreSQL schema DDL |
| `config.py` | Create | DB connection factories |
| `extract.py` | Create | MySQL queries → DataFrames |
| `transform.py` | Create | Joins + monthly aggregation |
| `load.py` | Create | Truncate + bulk insert to PostgreSQL |
| `run_pipeline.py` | Create | Entry point, logging, error handling |
| `tests/test_transform.py` | Create | Unit tests for transformation logic |

---

## Task 1: Project Scaffolding

**Files:**
- Create: `requirements.txt`
- Create: `.env.example`
- Create: `tests/` directory

- [ ] **Step 1: Create `requirements.txt`**

```
mysql-connector-python==8.3.0
pandas==2.2.2
psycopg2-binary==2.9.9
python-dotenv==1.0.1
pytest==8.1.1
```

- [ ] **Step 2: Create `.env.example`**

```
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

- [ ] **Step 3: Create your `.env` from the template**

```bash
cp .env.example .env
```

Open `.env` and fill in your Basket Craft MySQL credentials. Leave the Postgres values for now — you'll set them in Task 3.

- [ ] **Step 4: Install dependencies**

```bash
pip install -r requirements.txt
```

Expected: all five packages install without errors.

- [ ] **Step 5: Create the tests directory**

```bash
mkdir tests
```

- [ ] **Step 6: Commit**

```bash
git add requirements.txt .env.example
git commit -m "feat: add project scaffolding and dependencies"
```

---

## Task 2: Configuration Module

**Files:**
- Create: `config.py`

- [ ] **Step 1: Create `config.py`**

```python
import os
import mysql.connector
import psycopg2
from dotenv import load_dotenv

load_dotenv()


def get_mysql_connection():
    return mysql.connector.connect(
        host=os.environ["MYSQL_HOST"],
        port=int(os.environ.get("MYSQL_PORT", 3306)),
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
    )


def get_postgres_connection():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DATABASE"],
    )
```

- [ ] **Step 2: Verify MySQL credentials work**

```bash
python3 -c "from config import get_mysql_connection; c = get_mysql_connection(); print('MySQL OK'); c.close()"
```

Expected output: `MySQL OK`

If you see `Access denied` or `Can't connect`, double-check the values in your `.env`.

- [ ] **Step 3: Commit**

```bash
git add config.py
git commit -m "feat: add configuration module"
```

---

## Task 3: PostgreSQL Schema Setup

**Files:**
- Create: `init_db.sql`

- [ ] **Step 1: Start a PostgreSQL container**

```bash
docker run --name basket-craft-pg \
  -e POSTGRES_USER=pipeline \
  -e POSTGRES_PASSWORD=pipeline \
  -e POSTGRES_DB=basket_craft \
  -p 5432:5432 \
  -d postgres:16
```

Expected: Docker prints a container ID and returns immediately.

- [ ] **Step 2: Update `.env` with Postgres credentials**

Open `.env` and set:

```
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_USER=pipeline
POSTGRES_PASSWORD=pipeline
POSTGRES_DATABASE=basket_craft
```

- [ ] **Step 3: Create `init_db.sql`**

```sql
CREATE TABLE IF NOT EXISTS monthly_sales_summary (
    category         VARCHAR(100),
    month            DATE,
    total_revenue    NUMERIC(12, 2),
    order_count      INTEGER,
    avg_order_value  NUMERIC(10, 2),
    loaded_at        TIMESTAMP DEFAULT NOW()
);
```

- [ ] **Step 4: Run the DDL against the container**

```bash
docker exec -i basket-craft-pg psql -U pipeline -d basket_craft < init_db.sql
```

Expected output: `CREATE TABLE`

- [ ] **Step 5: Verify the table exists**

```bash
docker exec -it basket-craft-pg psql -U pipeline -d basket_craft -c "\dt"
```

Expected: `monthly_sales_summary` appears in the table list.

- [ ] **Step 6: Verify Postgres connection from Python**

```bash
python3 -c "from config import get_postgres_connection; c = get_postgres_connection(); print('Postgres OK'); c.close()"
```

Expected output: `Postgres OK`

- [ ] **Step 7: Commit**

```bash
git add init_db.sql
git commit -m "feat: add PostgreSQL schema DDL"
```

---

## Task 4: Extract Module

**Files:**
- Create: `extract.py`

- [ ] **Step 1: Create `extract.py`**

```python
import logging
import pandas as pd

logger = logging.getLogger(__name__)


def _query(cursor, sql):
    cursor.execute(sql)
    columns = [desc[0] for desc in cursor.description]
    return pd.DataFrame(cursor.fetchall(), columns=columns)


def extract(conn):
    cursor = conn.cursor()
    try:
        orders = _query(cursor, """
            SELECT order_id, order_date, status
            FROM orders
            WHERE status = 'completed'
        """)
        logger.info("[EXTRACT] orders: %d rows, columns: %s", len(orders), list(orders.columns))

        order_items = _query(cursor, """
            SELECT order_item_id, order_id, product_id, quantity, unit_price
            FROM order_items
        """)
        logger.info("[EXTRACT] order_items: %d rows, columns: %s", len(order_items), list(order_items.columns))

        products = _query(cursor, """
            SELECT product_id, product_name, category
            FROM products
        """)
        logger.info("[EXTRACT] products: %d rows, columns: %s", len(products), list(products.columns))
    finally:
        cursor.close()

    return orders, order_items, products
```

- [ ] **Step 2: Smoke-test the extract against MySQL**

```bash
python3 -c "
from config import get_mysql_connection
from extract import extract
import logging
logging.basicConfig(level=logging.INFO)
conn = get_mysql_connection()
orders, items, products = extract(conn)
conn.close()
print('orders shape:', orders.shape)
print('items shape:', items.shape)
print('products shape:', products.shape)
"
```

Expected: three log lines showing row counts and actual column names from the database.

**Adjust column names if needed.** If the log shows your MySQL table uses different column names (e.g., `order_date` is actually `created_at`, `unit_price` is actually `price`), update the SQL in `extract.py` to use aliases:

```sql
SELECT order_item_id, order_id, product_id, quantity, price AS unit_price
FROM order_items
```

Alias every column to match what `transform.py` expects: `order_id`, `order_date`, `order_item_id`, `product_id`, `quantity`, `unit_price`, `product_name`, `category`.

- [ ] **Step 3: Commit**

```bash
git add extract.py
git commit -m "feat: add extract module"
```

---

## Task 5: Transform Module (TDD)

**Files:**
- Create: `tests/test_transform.py`
- Create: `transform.py`

- [ ] **Step 1: Write the failing tests in `tests/test_transform.py`**

```python
import pandas as pd
import pytest
from transform import transform


def _orders():
    return pd.DataFrame({
        "order_id":   [1,            2,            3],
        "order_date": ["2024-03-10", "2024-03-15", "2024-04-05"],
    })


def _order_items():
    return pd.DataFrame({
        "order_item_id": [1,  2,   3,  4],
        "order_id":      [1,  1,   2,  3],
        "product_id":    [10, 20,  10, 20],
        "quantity":      [2,  1,   3,  2],
        "unit_price":    [5.00, 10.00, 5.00, 10.00],
    })


def _products():
    return pd.DataFrame({
        "product_id":   [10,       20],
        "product_name": ["Widget", "Gadget"],
        "category":     ["Widgets", "Gadgets"],
    })


def test_output_columns():
    result = transform(_orders(), _order_items(), _products())
    assert set(result.columns) == {
        "category", "month", "total_revenue", "order_count", "avg_order_value"
    }


def test_month_truncation():
    result = transform(_orders(), _order_items(), _products())
    for month in result["month"]:
        assert month.day == 1, f"Expected first of month, got {month}"


def test_revenue_march_widgets():
    # Order 1: 2×5.00=10.00, Order 2: 3×5.00=15.00 → total 25.00
    result = transform(_orders(), _order_items(), _products())
    row = result[(result["category"] == "Widgets") & (result["month"].dt.month == 3)]
    assert len(row) == 1
    assert row.iloc[0]["total_revenue"] == 25.00


def test_order_count_march_widgets():
    # Orders 1 and 2 both fall in March under Widgets
    result = transform(_orders(), _order_items(), _products())
    row = result[(result["category"] == "Widgets") & (result["month"].dt.month == 3)]
    assert row.iloc[0]["order_count"] == 2


def test_avg_order_value_march_widgets():
    # revenue=25.00, orders=2 → AOV=12.50
    result = transform(_orders(), _order_items(), _products())
    row = result[(result["category"] == "Widgets") & (result["month"].dt.month == 3)]
    assert row.iloc[0]["avg_order_value"] == 12.50


def test_april_is_a_separate_month():
    result = transform(_orders(), _order_items(), _products())
    months = result["month"].dt.month.unique().tolist()
    assert 3 in months
    assert 4 in months
```

- [ ] **Step 2: Run the tests — they must all fail**

```bash
pytest tests/test_transform.py -v
```

Expected: `ModuleNotFoundError: No module named 'transform'` — that's correct, the module doesn't exist yet.

- [ ] **Step 3: Create `transform.py`**

```python
import logging
import pandas as pd

logger = logging.getLogger(__name__)


def transform(orders, order_items, products):
    df = order_items.merge(orders[["order_id", "order_date"]], on="order_id")
    df = df.merge(products[["product_id", "category"]], on="product_id")

    df["line_total"] = df["quantity"] * df["unit_price"]
    df["month"] = pd.to_datetime(df["order_date"]).dt.to_period("M").dt.to_timestamp()

    summary = (
        df.groupby(["category", "month"])
        .agg(
            total_revenue=("line_total", "sum"),
            order_count=("order_id", "nunique"),
        )
        .reset_index()
    )

    summary["avg_order_value"] = (summary["total_revenue"] / summary["order_count"]).round(2)
    summary["total_revenue"] = summary["total_revenue"].round(2)

    logger.info("[TRANSFORM] output: %d rows", len(summary))
    return summary
```

- [ ] **Step 4: Run the tests — they must all pass**

```bash
pytest tests/test_transform.py -v
```

Expected:
```
tests/test_transform.py::test_output_columns PASSED
tests/test_transform.py::test_month_truncation PASSED
tests/test_transform.py::test_revenue_march_widgets PASSED
tests/test_transform.py::test_order_count_march_widgets PASSED
tests/test_transform.py::test_avg_order_value_march_widgets PASSED
tests/test_transform.py::test_april_is_a_separate_month PASSED
6 passed
```

- [ ] **Step 5: Commit**

```bash
git add tests/test_transform.py transform.py
git commit -m "feat: add transform module with tests"
```

---

## Task 6: Load Module

**Files:**
- Create: `load.py`

- [ ] **Step 1: Create `load.py`**

```python
import logging

logger = logging.getLogger(__name__)

INSERT_SQL = """
    INSERT INTO monthly_sales_summary
        (category, month, total_revenue, order_count, avg_order_value)
    VALUES (%s, %s, %s, %s, %s)
"""


def load(conn, summary):
    rows = [
        (
            row["category"],
            row["month"].date(),
            float(row["total_revenue"]),
            int(row["order_count"]),
            float(row["avg_order_value"]),
        )
        for _, row in summary.iterrows()
    ]

    cursor = conn.cursor()
    try:
        cursor.execute("TRUNCATE TABLE monthly_sales_summary")
        logger.info("[LOAD] Truncated monthly_sales_summary")
        cursor.executemany(INSERT_SQL, rows)
        conn.commit()
        logger.info("[LOAD] Inserted %d rows", len(rows))
    finally:
        cursor.close()
```

- [ ] **Step 2: Smoke-test the load with a synthetic DataFrame**

```bash
python3 -c "
import pandas as pd
from config import get_postgres_connection
from load import load
import logging
logging.basicConfig(level=logging.INFO)

summary = pd.DataFrame({
    'category': ['Widgets'],
    'month': pd.to_datetime(['2024-03-01']),
    'total_revenue': [100.00],
    'order_count': [5],
    'avg_order_value': [20.00],
})
conn = get_postgres_connection()
load(conn, summary)
conn.close()
"
```

Expected log output:
```
[LOAD] Truncated monthly_sales_summary
[LOAD] Inserted 1 rows
```

- [ ] **Step 3: Verify the row landed in Postgres**

```bash
docker exec -it basket-craft-pg psql -U pipeline -d basket_craft \
  -c "SELECT * FROM monthly_sales_summary;"
```

Expected: one row with category=Widgets, month=2024-03-01, total_revenue=100.00, order_count=5, avg_order_value=20.00.

- [ ] **Step 4: Commit**

```bash
git add load.py
git commit -m "feat: add load module"
```

---

## Task 7: Pipeline Entry Point

**Files:**
- Create: `run_pipeline.py`

- [ ] **Step 1: Create `run_pipeline.py`**

```python
import logging
import sys

from config import get_mysql_connection, get_postgres_connection
from extract import extract
from transform import transform
from load import load

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)


def run():
    logger.info("[PIPELINE] Starting")

    try:
        logger.info("[EXTRACT] Connecting to MySQL")
        mysql_conn = get_mysql_connection()
        orders, order_items, products = extract(mysql_conn)
        mysql_conn.close()
    except Exception:
        logger.error("[EXTRACT] Failed", exc_info=True)
        sys.exit(1)

    try:
        summary = transform(orders, order_items, products)
    except Exception:
        logger.error("[TRANSFORM] Failed", exc_info=True)
        sys.exit(1)

    try:
        logger.info("[LOAD] Connecting to PostgreSQL")
        pg_conn = get_postgres_connection()
        load(pg_conn, summary)
        pg_conn.close()
    except Exception:
        logger.error("[LOAD] Failed", exc_info=True)
        sys.exit(1)

    logger.info("[PIPELINE] Complete")


if __name__ == "__main__":
    run()
```

- [ ] **Step 2: Commit**

```bash
git add run_pipeline.py
git commit -m "feat: add pipeline entry point"
```

---

## Task 8: End-to-End Smoke Test

- [ ] **Step 1: Run the full pipeline**

```bash
python3 run_pipeline.py
```

Expected log output (timestamps will vary):
```
2026-04-17T12:00:00 INFO [PIPELINE] Starting
2026-04-17T12:00:00 INFO [EXTRACT] Connecting to MySQL
2026-04-17T12:00:01 INFO [EXTRACT] orders: NNN rows, columns: [...]
2026-04-17T12:00:01 INFO [EXTRACT] order_items: NNN rows, columns: [...]
2026-04-17T12:00:01 INFO [EXTRACT] products: NNN rows, columns: [...]
2026-04-17T12:00:01 INFO [TRANSFORM] output: NNN rows
2026-04-17T12:00:01 INFO [LOAD] Connecting to PostgreSQL
2026-04-17T12:00:01 INFO [LOAD] Truncated monthly_sales_summary
2026-04-17T12:00:01 INFO [LOAD] Inserted NNN rows
2026-04-17T12:00:01 INFO [PIPELINE] Complete
```

If you see a column-not-found error during transform, go back to `extract.py` Task 4 Step 2 and add the necessary column aliases.

- [ ] **Step 2: Verify data in PostgreSQL**

```bash
docker exec -it basket-craft-pg psql -U pipeline -d basket_craft \
  -c "SELECT category, month, total_revenue, order_count, avg_order_value FROM monthly_sales_summary ORDER BY month, category LIMIT 20;"
```

Confirm the rows look reasonable: months should be first-of-month dates, revenue and AOV should be positive numbers, order counts should be positive integers.

- [ ] **Step 3: Run the pipeline a second time to confirm truncate-and-reload**

```bash
python3 run_pipeline.py
```

Then re-run the query above. Row count should be the same as the first run — no duplicates.

- [ ] **Step 4: Run all tests one final time**

```bash
pytest tests/ -v
```

Expected: all 6 tests pass.

- [ ] **Step 5: Final commit**

```bash
git add -A
git commit -m "feat: complete basket-craft ETL pipeline"
```
