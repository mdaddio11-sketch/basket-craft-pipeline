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
            SELECT order_id, created_at AS order_date
            FROM orders
        """)
        logger.info("[EXTRACT] orders: %d rows, columns: %s", len(orders), list(orders.columns))

        order_items = _query(cursor, """
            SELECT order_item_id, order_id, product_id,
                   1 AS quantity,
                   price_usd AS unit_price
            FROM order_items
        """)
        logger.info("[EXTRACT] order_items: %d rows, columns: %s", len(order_items), list(order_items.columns))

        products = _query(cursor, """
            SELECT product_id, product_name,
                   product_name AS category
            FROM products
        """)
        logger.info("[EXTRACT] products: %d rows, columns: %s", len(products), list(products.columns))
    finally:
        cursor.close()

    return orders, order_items, products
