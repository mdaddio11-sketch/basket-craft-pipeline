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
