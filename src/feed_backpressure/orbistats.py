"""Minimal REST pull adapter for the documented Orbistats customer feed."""
from __future__ import annotations
import json, os, time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from .models import FeedEvent

class OrbistatsClient:
    """Uses GET /api/customer/provider-data; host/key are supplied by the account."""
    def __init__(self, base_url: str | None = None, customer_key: str | None = None,
                 timeout: float = 15.0) -> None:
        self.base_url = (base_url or os.getenv("ORBISTATS_BASE_URL", "")).rstrip("/")
        self.customer_key = customer_key or os.getenv("ORBISTATS_CUSTOMER_KEY", "")
        self.timeout = timeout
        if not self.base_url: raise ValueError("Set ORBISTATS_BASE_URL to the host provided for your account")
        if not self.customer_key: raise ValueError("Set ORBISTATS_CUSTOMER_KEY")

    def pull(self, *, since: str | int = 0, limit: int = 50, source_name: str | None = None) -> tuple[list[FeedEvent], str | int | None]:
        if not 1 <= limit <= 1000: raise ValueError("limit must be between 1 and 1000")
        params = {"limit": limit, "since": since}
        if source_name: params["sourceName"] = source_name
        url = f"{self.base_url}/api/customer/provider-data?{urlencode(params)}"
        request = Request(url, headers={"X-Customer-Key": self.customer_key, "Accept": "application/json"})
        with urlopen(request, timeout=self.timeout) as response:
            body = json.loads(response.read().decode("utf-8"))
        if not isinstance(body, dict) or not isinstance(body.get("messages"), list):
            raise ValueError("Unexpected provider-data response envelope")
        now = time.time()
        events = [FeedEvent.from_orbistats_message(m, now) for m in body["messages"]]
        return events, body.get("cursor")
