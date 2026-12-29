"""Pulls the source API: follows pages, stays under 10 requests/second, backs off."""
import random
import time

import httpx

MAX_ATTEMPTS = 6


class SourceClient:
    def __init__(self, base_url, token, transport=None, sleep=time.sleep, clock=time.monotonic,
                 per_second=10):
        self.base = base_url.rstrip("/")
        self.http = httpx.Client(headers={"Authorization": f"Bearer {token}"}, timeout=10,
                                 transport=transport)
        self.sleep, self.clock = sleep, clock
        self.interval, self.next_at = 1 / per_second, 0.0

    def get(self, path):
        for attempt in range(MAX_ATTEMPTS):
            wait = self.next_at - self.clock()
            if wait > 0:
                self.sleep(wait)
            self.next_at = self.clock() + self.interval
            backoff = min(2 ** attempt, 30) + random.random()
            try:
                response = self.http.get(self.base + path)
            except httpx.TransportError:
                self.sleep(backoff)
                continue
            if response.status_code == 429 or response.status_code >= 500:
                retry_after = response.headers.get("Retry-After", "")
                self.sleep(float(retry_after) if retry_after.isdigit() else backoff)
                continue
            response.raise_for_status()
            return response.json()
        raise RuntimeError("source API still failing after retries")

    def member_pages(self):
        page = 1
        while True:
            body = self.get(f"/members?page={page}")
            yield body
            if not body.get("next_page"):
                return
            page += 1

    def claims(self):
        return self.get("/claims/recent")
