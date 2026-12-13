from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from playwright.async_api import (
    Browser,
    BrowserContext,
    Page,
    Playwright,
    async_playwright,
)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DTEK_URL = "https://www.dtek-dnem.com.ua/ua/shutdowns"

CACHE_TTL_SEC = int(os.getenv("CACHE_TTL_SEC", "600"))
DIRECTORY_TTL_SEC = int(os.getenv("DIRECTORY_TTL_SEC", "3600"))
STALE_CACHE_MAX_AGE_SEC = int(os.getenv("STALE_CACHE_MAX_AGE_SEC", "86400"))
MAX_SCHEDULE_CACHE_ENTRIES = int(os.getenv("MAX_SCHEDULE_CACHE_ENTRIES", "128"))

PAGE_NAVIGATION_TIMEOUT_MS = int(os.getenv("PAGE_NAVIGATION_TIMEOUT_MS", "45000"))
PAGE_DATA_TIMEOUT_MS = int(os.getenv("PAGE_DATA_TIMEOUT_MS", "15000"))
AJAX_TIMEOUT_MS = int(os.getenv("AJAX_TIMEOUT_MS", "30000"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("dtek-proxy")


# ---------------------------------------------------------------------------
# Cache helpers
# ---------------------------------------------------------------------------

@dataclass
class CacheEntry:
    value: Any
    expires_at: float  # time.monotonic()
    stored_at: float   # time.time()

    def is_fresh(self, now_monotonic: float | None = None) -> bool:
        now = time.monotonic() if now_monotonic is None else now_monotonic
        return self.expires_at > now

    def is_usable_as_stale(self, now_epoch: float | None = None) -> bool:
        now = time.time() if now_epoch is None else now_epoch
        return now - self.stored_at <= STALE_CACHE_MAX_AGE_SEC


def make_cache_entry(value: Any, ttl_sec: int) -> CacheEntry:
    return CacheEntry(
        value=value,
        expires_at=time.monotonic() + max(1, ttl_sec),
        stored_at=time.time(),
    )


def normalize_cache_part(value: str) -> str:
    return " ".join(value.casefold().split())


# Address schedule cache is an LRU cache with a hard size limit.
_schedule_cache: OrderedDict[tuple[str, str], CacheEntry] = OrderedDict()
_directory_cache: CacheEntry | None = None
_fact_cache: CacheEntry | None = None

# Separate locks prevent unrelated cache refreshes from sharing one global lock.
_bootstrap_lock = asyncio.Lock()
_schedule_refresh_lock = asyncio.Lock()


# ---------------------------------------------------------------------------
# DTEK browser client
# ---------------------------------------------------------------------------

class DtekBrowserClient:
    """Keeps one Chromium process/context/page alive and reuses its session.

    Page operations are serialized because a single Page cannot safely navigate
    and evaluate multiple independent DTEK requests at the same time.
    """

    def __init__(self) -> None:
        self._playwright: Playwright | None = None
        self._browser: Browser | None = None
        self._context: BrowserContext | None = None
        self._page: Page | None = None
        self._lifecycle_lock = asyncio.Lock()
        self._page_lock = asyncio.Lock()

    def is_ready(self) -> bool:
        return bool(
            self._browser
            and self._browser.is_connected()
            and self._page
            and not self._page.is_closed()
        )

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self.is_ready():
                return

            await self._dispose_unlocked()
            logger.info("Starting persistent Playwright/Chromium instance")

            self._playwright = await async_playwright().start()
            try:
                self._browser = await self._playwright.chromium.launch(
                    headless=True,
                    timeout=PAGE_NAVIGATION_TIMEOUT_MS,
                    args=[
