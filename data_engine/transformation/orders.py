import pandas as pd

REQUIRED = {
    "order_id",
    "customer_id",
    "customer_name",
    "email",
    "region",
    "product_id",
    "product_name",
    "category",
    "unit_price",
    "quantity",
    "order_date",
}


def transform_orders(records: list[dict]) -> tuple[pd.DataFrame, list[dict]]:
    """Normalize rows, return accepted rows and explicit rejects."""
    if not records:
        return pd.DataFrame(columns=sorted(REQUIRED)), []
    frame = pd.DataFrame(records)
    missing = REQUIRED - set(frame.columns)
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(sorted(missing))}")
    frame = frame.drop_duplicates(subset=["order_id"], keep="last").copy()
    frame["order_id"] = frame["order_id"].astype(str).str.strip()
    frame["order_date"] = pd.to_datetime(
        frame["order_date"], errors="coerce", utc=True
    ).dt.date
    for col in ("quantity", "unit_price"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    for col in (
        "customer_id",
        "product_id",
        "customer_name",
        "email",
        "region",
        "product_name",
        "category",
    ):
        frame[col] = frame[col].astype("string").str.strip()
    reasons = (
        frame["order_id"].eq("")
        | frame["order_date"].isna()
        | frame["quantity"].isna()
        | frame["unit_price"].isna()
        | frame["quantity"].le(0)
        | frame["unit_price"].lt(0)
    )
    invalid = frame[reasons].copy()
    rejects = [
        {
            "order_id": str(r.get("order_id", "")),
            "reason": "Invalid ID, date, quantity, or unit price",
            "record": r.where(pd.notna(r), None).to_dict(),
        }
        for _, r in invalid.iterrows()
    ]
    valid = frame[~reasons].copy()
    valid["quantity"] = valid["quantity"].astype(int)
    valid["revenue"] = valid["quantity"] * valid["unit_price"]
    return valid, rejects
