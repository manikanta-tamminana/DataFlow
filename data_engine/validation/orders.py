"""Pandera contract for normalized order data."""

import pandera as pa
from pandera import Check, Column

order_schema = pa.DataFrameSchema(
    {
        "order_id": Column(str, nullable=False, unique=True),
        "customer_id": Column(str, nullable=False),
        "product_id": Column(str, nullable=False),
        "quantity": Column(int, Check.ge(1), nullable=False),
        "unit_price": Column(float, Check.ge(0), nullable=False),
        "order_date": Column(object, nullable=False),
        "revenue": Column(float, Check.ge(0), nullable=False),
    },
    strict=False,
    coerce=True,
)


def validate_orders(frame):
    """Return a validated frame or raise a detailed Pandera schema error."""
    return order_schema.validate(frame, lazy=True)
