"""Small, deterministic source adapters used by the DataFlow pipeline."""

import csv
import ipaddress
import json
import socket
import time
from pathlib import Path
from urllib.parse import urlparse

import httpx


def read_csv(path: str) -> list[dict]:
    with Path(path).open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def read_json(path: str, record_path: str = "") -> list[dict]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, list):
        return records_at(data, record_path)
    return records_at(data, record_path or "records")


def records_at(payload: object, path: str) -> list[dict]:
    """Extract a record array from a JSON API response or return a top-level list."""
    node = payload
    if path:
        for part in path.split("."):
            if not isinstance(node, dict) or part not in node:
                raise ValueError(f"JSON record path does not exist: {path}")
            node = node[part]
    if isinstance(node, list) and all(isinstance(item, dict) for item in node):
        return node
    raise ValueError(
        "The configured JSON record path must resolve to an array of objects"
    )


def _validate_public_https_url(url: str) -> None:
    parsed = urlparse(url)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username
        or parsed.password
    ):
        raise ValueError(
            "REST source must use HTTPS and must not contain embedded credentials"
        )
    try:
        addresses = {
            item[4][0]
            for item in socket.getaddrinfo(parsed.hostname, parsed.port or 443)
        }
    except OSError as exc:
        raise ValueError("REST source host could not be resolved") from exc
    if not addresses or any(
        not ipaddress.ip_address(address).is_global for address in addresses
    ):
        raise ValueError("REST source host must resolve only to public IP addresses")


def fetch_rest(
    url: str,
    *,
    record_path: str = "",
    page_param: str | None = None,
    page_size: int = 100,
    max_pages: int = 100,
    timeout_seconds: float = 15.0,
    retries: int = 2,
    bearer_token: str | None = None,
) -> list[dict]:
    """Fetch bounded JSON pages with timeouts and retry on transient failures.

    Redirects are disabled so a public URL cannot redirect into a private network.
    The host is checked before every request to reduce SSRF and DNS-rebinding risk.
    """
    if not 1 <= page_size <= 1000 or not 1 <= max_pages <= 100:
        raise ValueError("page_size must be <= 1000 and max_pages must be <= 100")
    headers = {"Accept": "application/json"}
    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"
    results: list[dict] = []
    for page in range(1, max_pages + 1):
        _validate_public_https_url(url)
        params = {page_param: page, "limit": page_size} if page_param else None
        for attempt in range(retries + 1):
            try:
                response = httpx.get(
                    url,
                    params=params,
                    headers=headers,
                    timeout=timeout_seconds,
                    follow_redirects=False,
                )
                response.raise_for_status()
                records = records_at(response.json(), record_path)
                break
            except (
                httpx.TimeoutException,
                httpx.NetworkError,
                httpx.HTTPStatusError,
            ) as exc:
                retryable = not isinstance(
                    exc, httpx.HTTPStatusError
                ) or exc.response.status_code in {408, 425, 429, 500, 502, 503, 504}
                if attempt >= retries or not retryable:
                    raise RuntimeError(
                        f"REST extraction failed after {attempt + 1} attempt(s): {type(exc).__name__}"
                    ) from exc
                retry_after = (
                    exc.response.headers.get("Retry-After")
                    if isinstance(exc, httpx.HTTPStatusError)
                    else None
                )
                try:
                    delay = (
                        min(float(retry_after), 5.0)
                        if retry_after
                        else min(0.25 * 2**attempt, 2.0)
                    )
                except ValueError:
                    delay = min(0.25 * 2**attempt, 2.0)
                time.sleep(delay)
        results.extend(records)
        if not page_param or len(records) < page_size:
            break
    return results
