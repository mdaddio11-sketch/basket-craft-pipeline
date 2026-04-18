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
