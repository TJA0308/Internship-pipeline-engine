from __future__ import annotations

import time

import httpx

USER_AGENT = "personal-internship-tracker/0.1 (personal use; public job-board APIs only)"


class PoliteClient:
    """Tiny HTTP client that is deliberately gentle with job boards.

    - at most one request per `min_interval` seconds to the same host
    - honours Retry-After on HTTP 429, otherwise backs off exponentially
    - retries 429/5xx a couple of times, then raises (the queue's retry takes over on Day 2)
    """

    def __init__(self, min_interval: float = 1.0, max_retries: int = 2, timeout: float = 30.0):
        self.min_interval = min_interval
        self.max_retries = max_retries
        self._client = httpx.Client(timeout=timeout, headers={"User-Agent": USER_AGENT})
        self._last_request: dict[str, float] = {}

    def _wait_for_host(self, host: str) -> None:
        last = self._last_request.get(host)
        if last is not None:
            remaining = self.min_interval - (time.monotonic() - last)
            if remaining > 0:
                time.sleep(remaining)
        self._last_request[host] = time.monotonic()

    def get_json(self, url: str):
        host = httpx.URL(url).host
        for attempt in range(self.max_retries + 1):
            self._wait_for_host(host)
            resp = self._client.get(url)
            retryable = resp.status_code == 429 or resp.status_code >= 500
            if retryable and attempt < self.max_retries:
                retry_after = resp.headers.get("Retry-After", "")
                delay = float(retry_after) if retry_after.isdigit() else 2.0 * 2**attempt
                time.sleep(delay)
                continue
            resp.raise_for_status()
            return resp.json()
        raise RuntimeError("unreachable")

    def close(self) -> None:
        self._client.close()
