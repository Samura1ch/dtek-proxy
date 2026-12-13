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
                        "--no-sandbox",
                        "--disable-setuid-sandbox",
                        "--disable-dev-shm-usage",
                        "--disable-gpu",
                        "--disable-extensions",
                        "--disable-background-networking",
                        "--disable-default-apps",
                        "--no-first-run",
                        "--mute-audio",
                    ],
                )
                self._context = await self._browser.new_context(
                    user_agent=(
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) "
                        "Chrome/131.0.0.0 Safari/537.36"
                    ),
                    locale="uk-UA",
                    timezone_id="Europe/Kyiv",
                    viewport={"width": 1280, "height": 720},
                )
                self._page = await self._context.new_page()
                self._page.set_default_timeout(PAGE_DATA_TIMEOUT_MS)
                self._page.set_default_navigation_timeout(PAGE_NAVIGATION_TIMEOUT_MS)
                await self._page.route("**/*", self._route_handler)
            except Exception:
                await self._dispose_unlocked()
                raise

            logger.info("Persistent Chromium instance is ready")

    async def close(self) -> None:
        async with self._lifecycle_lock:
            await self._dispose_unlocked()

    async def _dispose_unlocked(self) -> None:
        if self._context is not None:
            try:
                await self._context.close()
            except Exception:
                pass
        self._context = None
        self._page = None

        if self._browser is not None:
            try:
                await self._browser.close()
            except Exception:
                pass
        self._browser = None

        if self._playwright is not None:
            try:
                await self._playwright.stop()
            except Exception:
                pass
        self._playwright = None

    async def _route_handler(self, route: Any) -> None:
        # These resources are not needed to read the embedded schedule data.
        if route.request.resource_type in {"image", "media", "font", "stylesheet"}:
            await route.abort()
        else:
            await route.continue_()

    async def _get_ready_page(self, *, require_csrf: bool = False) -> Page:
        await self.start()
        assert self._page is not None

        response = await self._page.goto(
            DTEK_URL,
            wait_until="domcontentloaded",
            timeout=PAGE_NAVIGATION_TIMEOUT_MS,
        )
        if response is not None and response.status >= 400:
            raise RuntimeError(f"DTEK page returned HTTP {response.status}")

        if require_csrf:
            await self._page.wait_for_selector(
                'meta[name="csrf-token"]',
                state="attached",
                timeout=PAGE_DATA_TIMEOUT_MS,
            )
        else:
            # Replaces the fixed 1.5-second sleep with a condition-based wait.
            # Keep it non-fatal so the page.content() fallback below can still
            # handle markup where the data is not exposed in document.scripts.
            try:
                await self._page.wait_for_function(
                    """() => Array.from(document.scripts).some(
                        script => script.textContent && script.textContent.includes('DisconSchedule')
                    )""",
                    timeout=PAGE_DATA_TIMEOUT_MS,
                )
            except Exception:
                logger.debug("DisconSchedule was not found in script tags before timeout")

        return self._page

    async def fetch_bootstrap(self) -> tuple[dict[str, list[str]] | None, dict[str, Any] | None]:
        """Fetches streets + fact + preset from one DTEK page load."""
        started = time.perf_counter()
        async with self._page_lock:
            page = await self._get_ready_page()
            scripts_text = await page.evaluate(
                """() => Array.from(document.scripts)
                    .map(script => script.textContent || '')
                    .filter(text => text.includes('DisconSchedule'))"""
            )

            blocks = scripts_text if isinstance(scripts_text, list) else []
            streets_obj = _extract_js_prop_from_scripts(blocks, "streets")
            fact_obj = _extract_js_prop_from_scripts(blocks, "fact")
            preset_obj = _extract_js_prop_from_scripts(blocks, "preset")

            # Keep the original page-content fallback for markup variations.
            if streets_obj is None or fact_obj is None:
                html_text = await page.content()
                if streets_obj is None:
                    streets_obj = _extract_js_prop_from_scripts([html_text], "streets")
                if fact_obj is None:
                    fact_obj = _extract_js_prop_from_scripts([html_text], "fact")
                if preset_obj is None:
                    preset_obj = _extract_js_prop_from_scripts([html_text], "preset")

            streets_map: dict[str, list[str]] | None = None
            if isinstance(streets_obj, dict):
                cleaned: dict[str, list[str]] = {}
                for city, streets in streets_obj.items():
                    if isinstance(city, str) and isinstance(streets, list):
                        cleaned[city.strip()] = [
                            street.strip()
                            for street in streets
                            if isinstance(street, str) and street.strip()
                        ]
                if cleaned:
                    streets_map = cleaned

            fact_payload: dict[str, Any] | None = None
            if isinstance(fact_obj, dict) and isinstance(fact_obj.get("data"), dict):
                fact_payload = {
                    "data": {},
                    "fact": fact_obj,
                    "preset": preset_obj if isinstance(preset_obj, dict) else {},
                }

            if streets_map is None and fact_payload is None:
                raise RuntimeError(
                    "Не удалось извлечь DisconSchedule.streets или DisconSchedule.fact со страницы ДТЭК."
                )

            logger.info(
                "DTEK bootstrap completed in %.2fs (streets=%s, fact=%s)",
                time.perf_counter() - started,
                streets_map is not None,
                fact_payload is not None,
            )
            return streets_map, fact_payload

    async def fetch_schedule(self, city: str, street: str) -> dict[str, Any]:
        started = time.perf_counter()
        async with self._page_lock:
            page = await self._get_ready_page(require_csrf=True)
            csrf_token = await page.get_attribute(
                'meta[name="csrf-token"]', "content"
            )
            if not csrf_token:
                raise RuntimeError("Не удалось получить CSRF-токен со страницы ДТЭК.")

            data = await page.evaluate(
                """async ({ city, street, csrf, timeoutMs }) => {
                    const formData = new URLSearchParams();
                    formData.append('method', 'getHomeNum');
                    formData.append('data[0][name]', 'city');
                    formData.append('data[0][value]', city);
                    formData.append('data[1][name]', 'street');
                    formData.append('data[1][value]', street);
                    formData.append('data[2][name]', 'updateFact');
                    formData.append('data[2][value]', new Date().toLocaleDateString('uk-UA'));

                    const controller = new AbortController();
                    const timer = setTimeout(() => controller.abort(), timeoutMs);
                    try {
                        const response = await fetch('/ua/ajax', {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
                                'X-Requested-With': 'XMLHttpRequest',
                                'X-CSRF-Token': csrf
                            },
                            body: formData.toString(),
                            signal: controller.signal
                        });
                        if (!response.ok) {
                            throw new Error('AJAX HTTP ' + response.status);
                        }
                        return await response.json();
                    } finally {
                        clearTimeout(timer);
                    }
                }""",
                {
                    "city": city,
                    "street": street,
                    "csrf": csrf_token,
                    "timeoutMs": AJAX_TIMEOUT_MS,
                },
            )

            if not isinstance(data, dict) or "data" not in data:
                raise RuntimeError(
                    f"Неожиданный формат ответа от ДТЭК: {str(data)[:200]}"
                )

            logger.info(
                "DTEK address schedule fetched in %.2fs (city=%r, street=%r)",
                time.perf_counter() - started,
                city,
                street,
            )
            return data


# ---------------------------------------------------------------------------
# Embedded JavaScript object extraction
# ---------------------------------------------------------------------------

def _extract_balanced_json_object(
    text: str, start_pos: int
) -> dict[str, Any] | None:
    brace_start = text.find("{", start_pos)
    if brace_start == -1:
        return None

    depth = 0
    in_string = False
    escape = False

    for idx in range(brace_start, len(text)):
        char = text[idx]
        if escape:
            escape = False
            continue
        if char == "\\" and in_string:
            escape = True
            continue
        if char == '"':
            in_string = not in_string
            continue
        if in_string:
            continue
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                candidate = text[brace_start : idx + 1]
                try:
                    parsed = json.loads(candidate)
                except json.JSONDecodeError:
                    return None
                return parsed if isinstance(parsed, dict) else None
    return None


def _extract_js_prop_from_scripts(
    scripts_text: list[str], prop_name: str
) -> dict[str, Any] | None:
    markers = (
        f"DisconSchedule.{prop_name}",
        f"DisconSchedule['{prop_name}']",
        f'DisconSchedule["{prop_name}"]',
    )
    for block in scripts_text:
        if not isinstance(block, str):
            continue
        for marker in markers:
            position = block.find(marker)
            if position != -1:
                value = _extract_balanced_json_object(
                    block, position + len(marker)
                )
                if value is not None:
                    return value
    return None


# ---------------------------------------------------------------------------
# Application lifecycle and cache refresh helpers
# ---------------------------------------------------------------------------

browser_client = DtekBrowserClient()


@asynccontextmanager
async def lifespan(_: FastAPI):
    # Pre-warm Chromium at startup. If launch fails, keep the API alive;
    # the first DTEK request will try to initialize the browser again.
    try:
        await browser_client.start()
    except Exception:
        logger.exception("Could not pre-start Chromium; it will be retried on demand")

    yield

    await browser_client.close()


app = FastAPI(title="DTEK Schedule API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["POST", "OPTIONS", "GET"],
    allow_headers=["*"],
)


class AddressQuery(BaseModel):
    city: str = Field(min_length=1, max_length=200)
    street: str = Field(min_length=1, max_length=200)


async def _refresh_bootstrap_if_needed(*, need_directory: bool, need_fact: bool) -> None:
    """Single-flight refresh: one DTEK page load can fill both shared caches."""
    global _directory_cache, _fact_cache

    async with _bootstrap_lock:
        now = time.monotonic()
        directory_fresh = _directory_cache is not None and _directory_cache.is_fresh(now)
        fact_fresh = _fact_cache is not None and _fact_cache.is_fresh(now)

        if (not need_directory or directory_fresh) and (not need_fact or fact_fresh):
            return

        streets_map, fact_payload = await browser_client.fetch_bootstrap()
        if streets_map is not None:
            _directory_cache = make_cache_entry(streets_map, DIRECTORY_TTL_SEC)
        if fact_payload is not None:
            _fact_cache = make_cache_entry(fact_payload, CACHE_TTL_SEC)


def _get_schedule_cache_entry(key: tuple[str, str]) -> CacheEntry | None:
    entry = _schedule_cache.get(key)
    if entry is not None:
        _schedule_cache.move_to_end(key)
    return entry


def _store_schedule_cache(key: tuple[str, str], payload: dict[str, Any]) -> None:
    _schedule_cache[key] = make_cache_entry(payload, CACHE_TTL_SEC)
    _schedule_cache.move_to_end(key)

    while len(_schedule_cache) > MAX_SCHEDULE_CACHE_ENTRIES:
        evicted_key, _ = _schedule_cache.popitem(last=False)
        logger.debug("Evicted schedule cache entry: %r", evicted_key)


def _refresh_fact_cache_from_schedule(payload: dict[str, Any]) -> None:
    global _fact_cache
    fact_obj = payload.get("fact")
    if isinstance(fact_obj, dict) and isinstance(fact_obj.get("data"), dict):
        _fact_cache = make_cache_entry(
            {
                "data": {},
                "fact": fact_obj,
                "preset": payload.get("preset") if isinstance(payload.get("preset"), dict) else {},
            },
            CACHE_TTL_SEC,
        )


def _set_cache_header(response: Response, status: str, stored_at: float | None = None) -> None:
    response.headers["X-Cache-Status"] = status
    if stored_at is not None:
        response.headers["X-Cache-Age"] = str(max(0, int(time.time() - stored_at)))


@app.get("/")
@app.get("/health")
async def health():
    return {
        "ok": True,
        "browser_ready": browser_client.is_ready(),
        "cache": {
            "schedules": len(_schedule_cache),
            "directory": _directory_cache is not None,
            "fact": _fact_cache is not None,
        },
    }


@app.get("/directory")
async def directory(response: Response):
    global _directory_cache

    now = time.monotonic()
    if _directory_cache is not None and _directory_cache.is_fresh(now):
        _set_cache_header(response, "HIT", _directory_cache.stored_at)
        return {"streets": _directory_cache.value}

    stale_entry = _directory_cache
    try:
        await _refresh_bootstrap_if_needed(need_directory=True, need_fact=False)
    except Exception as exc:
        logger.exception("DTEK directory refresh failed")
        if stale_entry is not None and stale_entry.is_usable_as_stale():
            _set_cache_header(response, "STALE", stale_entry.stored_at)
            return {"streets": stale_entry.value, "stale": True}
        raise HTTPException(
            status_code=502,
            detail="Не удалось получить справочник ДТЭК.",
        ) from exc

    if _directory_cache is not None:
        _set_cache_header(response, "MISS")
        return {"streets": _directory_cache.value}

    if stale_entry is not None and stale_entry.is_usable_as_stale():
        _set_cache_header(response, "STALE", stale_entry.stored_at)
        return {"streets": stale_entry.value, "stale": True}

    raise HTTPException(status_code=502, detail="ДТЭК не вернул справочник улиц.")


@app.get("/fact")
async def fact(response: Response):
    global _fact_cache

    now = time.monotonic()
    if _fact_cache is not None and _fact_cache.is_fresh(now):
        _set_cache_header(response, "HIT", _fact_cache.stored_at)
        return _fact_cache.value

    stale_entry = _fact_cache
    try:
        await _refresh_bootstrap_if_needed(need_directory=False, need_fact=True)
    except Exception as exc:
        logger.exception("DTEK fact refresh failed")
        if stale_entry is not None and stale_entry.is_usable_as_stale():
            _set_cache_header(response, "STALE", stale_entry.stored_at)
            return stale_entry.value
        raise HTTPException(
            status_code=502,
            detail="Не удалось получить общий график ДТЭК.",
        ) from exc

    if _fact_cache is not None:
        _set_cache_header(response, "MISS")
        return _fact_cache.value

    if stale_entry is not None and stale_entry.is_usable_as_stale():
        _set_cache_header(response, "STALE", stale_entry.stored_at)
        return stale_entry.value

    raise HTTPException(status_code=502, detail="ДТЭК не вернул общий график.")


@app.post("/")
@app.post("/schedule")
async def schedule(query: AddressQuery, response: Response):
    city = query.city.strip()
    street = query.street.strip()
    if not city or not street:
        raise HTTPException(status_code=400, detail="Укажите city и street.")

    key = (normalize_cache_part(city), normalize_cache_part(street))
    now = time.monotonic()
    cached = _get_schedule_cache_entry(key)
    if cached is not None and cached.is_fresh(now):
        _set_cache_header(response, "HIT", cached.stored_at)
        return cached.value

    # The DTEK page is shared, so refresh operations are intentionally
    # serialized. Re-check after acquiring the lock to avoid duplicate fetches.
    async with _schedule_refresh_lock:
        now = time.monotonic()
        cached = _get_schedule_cache_entry(key)
        if cached is not None and cached.is_fresh(now):
            _set_cache_header(response, "HIT", cached.stored_at)
            return cached.value

        stale_entry = cached
        try:
            payload = await browser_client.fetch_schedule(city, street)
            _store_schedule_cache(key, payload)
            _refresh_fact_cache_from_schedule(payload)
            _set_cache_header(response, "MISS")
            return payload
        except Exception as exc:
            logger.exception(
                "DTEK address schedule refresh failed (city=%r, street=%r)",
                city,
                street,
            )
            if stale_entry is not None and stale_entry.is_usable_as_stale():
                _set_cache_header(response, "STALE", stale_entry.stored_at)
                return stale_entry.value
            raise HTTPException(
                status_code=502,
                detail="Не удалось получить график для указанного адреса.",
            ) from exc
