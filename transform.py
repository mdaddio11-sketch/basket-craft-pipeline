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
