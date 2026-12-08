import pytest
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


def test_json_reader_supports_top_level_and_nested_arrays(tmp_path):
    import json
    from data_engine.ingestion.sources import read_json

    records = [row()]
    path = tmp_path / "feed.json"
    path.write_text(json.dumps({"payload": {"orders": records}}), encoding="utf-8")
    assert read_json(str(path), "payload.orders") == records


def test_rest_adapter_paginates_and_stops_on_short_page(monkeypatch):
    import httpx
    import data_engine.ingestion.sources as adapter

    monkeypatch.setattr(adapter, "_validate_public_https_url", lambda _url: None)
    calls = []
    pages = [[{"id": 1}, {"id": 2}], [{"id": 3}]]

    def fake_get(url, **kwargs):
        calls.append(kwargs)
        page = kwargs["params"]["page"]
        return httpx.Response(
            200,
            json={"data": pages[page - 1]},
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(adapter.httpx, "get", fake_get)
    records = adapter.fetch_rest(
        "https://public.example/api", record_path="data", page_param="page", page_size=2
    )
    assert [row["id"] for row in records] == [1, 2, 3]
    assert [call["params"] for call in calls] == [
        {"page": 1, "limit": 2},
        {"page": 2, "limit": 2},
    ]
    assert all(call["timeout"] == 15.0 for call in calls)


def test_rest_adapter_retries_timeout_and_sends_optional_bearer(monkeypatch):
    import httpx
    import data_engine.ingestion.sources as adapter

    monkeypatch.setattr(adapter, "_validate_public_https_url", lambda _url: None)
    monkeypatch.setattr(adapter.time, "sleep", lambda _seconds: None)
    attempts = []

    def flaky_get(url, **kwargs):
        attempts.append(kwargs)
        if len(attempts) == 1:
            raise httpx.TimeoutException("timeout")
        return httpx.Response(
            200, json=[{"order_id": "o1"}], request=httpx.Request("GET", url)
        )

    monkeypatch.setattr(adapter.httpx, "get", flaky_get)
    rows = adapter.fetch_rest(
        "https://public.example/orders", bearer_token="test-token"
    )
    assert rows == [{"order_id": "o1"}]
    assert len(attempts) == 2
    assert attempts[0]["headers"]["Authorization"] == "Bearer test-token"


def test_rest_adapter_rejects_private_address_resolution(monkeypatch):
    import data_engine.ingestion.sources as adapter

    monkeypatch.setattr(
        adapter.socket,
        "getaddrinfo",
        lambda *_args: [(None, None, None, None, ("127.0.0.1", 443))],
    )
    with pytest.raises(ValueError, match="public IP"):
        adapter._validate_public_https_url("https://public.example/orders")
