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
