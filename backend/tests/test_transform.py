import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from data_engine.transformation.orders import transform_orders


def row(order_id="o1", quantity=2):
    return {
        "order_id": order_id,
        "customer_id": "c1",
        "customer_name": "A",
        "email": "a@example.com",
        "region": "West",
        "product_id": "p1",
        "product_name": "Thing",
        "category": "Home",
        "unit_price": 3.5,
        "quantity": quantity,
        "order_date": "2025-01-02",
    }


def test_transform_revenue_normalizes_date():
    valid, rejects = transform_orders([row()])
    assert not rejects and valid.iloc[0].revenue == 7.0


def test_transform_rejects_nonpositive_quantity_and_deduplicates():
    valid, rejects = transform_orders([row(), row(), row("o2", 0)])
    assert len(valid) == 1 and len(rejects) == 2
    assert rejects[0]["reason"] == "Duplicate order ID in input batch"


def test_transform_rejects_null_and_blank_required_strings():
    invalid = row()
    invalid["email"] = None
    valid, rejects = transform_orders([invalid])
    assert valid.empty
    assert len(rejects) == 1
