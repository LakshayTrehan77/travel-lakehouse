import time
import urllib.error
import urllib.request
import json

from common.config import HTTP_MAX_RETRIES, HTTP_BACKOFF_SECONDS
from common.logging_utils import get_logger

logger = get_logger("http_client")


class ApiRequestError(Exception):
    pass


def get_json(url: str, timeout: int = 30, headers: dict = None) -> dict:
    headers = headers or {"User-Agent": "travel-lakehouse-ingest/1.0"}
    last_error = None

    for attempt in range(1, HTTP_MAX_RETRIES + 1):
        try:
            request = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(request, timeout=timeout) as response:
                if response.status >= 400:
                    raise ApiRequestError(f"HTTP {response.status} from {url}")
                payload = response.read()
                return json.loads(payload)
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, ApiRequestError) as exc:
            last_error = exc
            wait_seconds = HTTP_BACKOFF_SECONDS * (2 ** (attempt - 1))
            logger.warning(
                "Request failed (attempt %s/%s) for %s: %s. Retrying in %ss",
                attempt, HTTP_MAX_RETRIES, url, exc, wait_seconds,
            )
            if attempt < HTTP_MAX_RETRIES:
                time.sleep(wait_seconds)

    logger.error("All retries exhausted for %s", url)
    raise ApiRequestError(f"Failed to fetch {url} after {HTTP_MAX_RETRIES} attempts") from last_error


def get_paginated_json(url_template: str, page_param: str = "page", start_page: int = 1,
                        max_pages: int = 50, page_key_for_total: str = None) -> list:
    results = []
    page = start_page
    total_pages = None

    while True:
        url = f"{url_template}&{page_param}={page}" if "?" in url_template else f"{url_template}?{page_param}={page}"
        data = get_json(url)

        if isinstance(data, list) and page_key_for_total and len(data) > 0:
            meta = data[0]
            if isinstance(meta, dict) and page_key_for_total in meta:
                total_pages = meta[page_key_for_total]
            results.extend(data[1] if len(data) > 1 else [])
        else:
            results.extend(data if isinstance(data, list) else [data])

        if total_pages is not None and page >= total_pages:
            break
        if page >= max_pages:
            logger.warning("Reached max_pages=%s limit for %s", max_pages, url_template)
            break
        if total_pages is None and not data:
            break

        page += 1

    return results
