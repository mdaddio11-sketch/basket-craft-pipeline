CREATE TABLE IF NOT EXISTS monthly_sales_summary (
    category         VARCHAR(100),
    month            DATE,
    total_revenue    NUMERIC(12, 2),
    order_count      INTEGER,
    avg_order_value  NUMERIC(10, 2),
    loaded_at        TIMESTAMP DEFAULT NOW()
);
