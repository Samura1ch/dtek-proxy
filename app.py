import asyncio
import json
import time
from typing import Any
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from playwright.async_api import async_playwright

DTEK_URL = "https://www.dtek-dnem.com.ua/ua/shutdowns"
CACHE_TTL_SEC = 600  # 10 минут для графиков по адресу и общего fact
DIRECTORY_TTL_SEC = 3600  # 1 час для справочника городов и улиц

app = FastAPI(title="DTEK Schedule API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["POST", "OPTIONS", "GET"],
    allow_headers=["*"],
)

_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
_dir_cache: tuple[float, dict[str, list[str]]] | None = None
_fact_cache: tuple[float, dict[str, Any]] | None = None
_lock = asyncio.Lock()


class AddressQuery(BaseModel):
    city: str
    street: str


def _create_browser_args() -> list[str]:
    return [
        "--no-sandbox",
        "--disable-setuid-sandbox",
        "--disable-dev-shm-usage",
        "--disable-gpu",
        "--disable-extensions",
        "--no-first-run",
        "--mute-audio",
    ]


async def _open_dtek_page(playwright_instance):
    browser = await playwright_instance.chromium.launch(
        headless=True,
        args=_create_browser_args(),
    )
    context = await browser.new_context(
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        locale="uk-UA",
        viewport={"width": 1280, "height": 720},
    )
    page = await context.new_page()

    async def route_handler(route):
        if route.request.resource_type in {"image", "media", "font", "stylesheet"}:
            await route.abort()
        else:
            await route.continue_()

    await page.route("**/*", route_handler)
    await page.goto(DTEK_URL, wait_until="domcontentloaded", timeout=60000)
    return browser, page


def _extract_balanced_json_object(text: str, start_pos: int) -> dict[str, Any] | None:
    brace_start = text.find("{", start_pos)
    if brace_start == -1:
        return None

    depth = 0
    in_string = False
    escape = False

    for idx in range(brace_start, len(text)):
        ch = text[idx]
        if escape:
            escape = False
            continue
        if ch == "\\" and in_string:
            escape = True
            continue
        if ch == '"':
            in_string = not in_string
            continue
        if in_string:
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                candidate = text[brace_start : idx + 1]
                try:
                    parsed = json.loads(candidate)
                    return parsed if isinstance(parsed, dict) else None
                except Exception:
                    return None
    return None


def _extract_js_prop_from_scripts(scripts_text: list[str], prop_name: str) -> dict[str, Any] | None:
    markers = (
        f"DisconSchedule.{prop_name}",
        f"DisconSchedule['{prop_name}']",
        f'DisconSchedule["{prop_name}"]',
    )
    for block in scripts_text:
        if not isinstance(block, str):
            continue
        for marker in markers:
            pos = block.find(marker)
            if pos != -1:
                obj = _extract_balanced_json_object(block, pos + len(marker))
                if obj:
                    return obj
    return None


async def fetch_directory_from_dtek() -> dict[str, list[str]]:
    async with async_playwright() as p:
        browser, page = await _open_dtek_page(p)
        try:
            await page.wait_for_timeout(1500)
            scripts_text = await page.evaluate(
                """() => {
                    const out = [];
                    for (const s of document.scripts) {
                        if (s.textContent && s.textContent.includes('DisconSchedule')) {
                            out.push(s.textContent);
                        }
                    }
                    return out;
                }"""
            )
            raw_obj = _extract_js_prop_from_scripts(scripts_text or [], "streets")
            if not raw_obj:
                html_text = await page.content()
                raw_obj = _extract_js_prop_from_scripts([html_text], "streets")

            if raw_obj:
                cleaned: dict[str, list[str]] = {}
                for city, streets in raw_obj.items():
                    if isinstance(city, str) and isinstance(streets, list):
                        cleaned[city.strip()] = [
                            str(s).strip() for s in streets if isinstance(s, str) and s.strip()
                        ]
                if cleaned:
                    return cleaned

            raise RuntimeError("Не удалось извлечь DisconSchedule.streets со страницы ДТЭК.")
        finally:
            await browser.close()


async def fetch_fact_from_dtek() -> dict[str, Any]:
    async with async_playwright() as p:
        browser, page = await _open_dtek_page(p)
        try:
            await page.wait_for_timeout(1500)
            scripts_text = await page.evaluate(
                """() => {
                    const out = [];
                    for (const s of document.scripts) {
                        if (s.textContent && s.textContent.includes('DisconSchedule')) {
                            out.push(s.textContent);
                        }
                    }
                    return out;
                }"""
            )
            blocks = scripts_text or []
            fact_obj = _extract_js_prop_from_scripts(blocks, "fact")
            preset_obj = _extract_js_prop_from_scripts(blocks, "preset")

            if not fact_obj:
                html_text = await page.content()
                fact_obj = _extract_js_prop_from_scripts([html_text], "fact")
                if not preset_obj:
                    preset_obj = _extract_js_prop_from_scripts([html_text], "preset")

            if not fact_obj or "data" not in fact_obj:
                raise RuntimeError("Не удалось извлечь DisconSchedule.fact со страницы ДТЭК.")

            return {"data": {}, "fact": fact_obj, "preset": preset_obj or {}}
        finally:
            await browser.close()


async def fetch_from_dtek(city: str, street: str) -> dict[str, Any]:
    async with async_playwright() as p:
        browser, page = await _open_dtek_page(p)
        try:
            await page.wait_for_selector('meta[name="csrf-token"]', state="attached", timeout=30000)
            csrf_token = await page.get_attribute('meta[name="csrf-token"]', "content")
            if not csrf_token:
                raise RuntimeError("Не удалось получить CSRF-токен со страницы ДТЭК.")

            data = await page.evaluate(
                """async ({ city, street, csrf }) => {
                    const formData = new URLSearchParams();
                    formData.append('method', 'getHomeNum');
                    formData.append('data[0][name]', 'city');
                    formData.append('data[0][value]', city);
                    formData.append('data[1][name]', 'street');
                    formData.append('data[1][value]', street);
                    formData.append('data[2][name]', 'updateFact');
                    formData.append('data[2][value]', new Date().toLocaleDateString('uk-UA'));

                    const res = await fetch('/ua/ajax', {
                        method: 'POST',
                        headers: {
                            'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
                            'X-Requested-With': 'XMLHttpRequest',
                            'X-CSRF-Token': csrf
                        },
                        body: formData.toString()
                    });
                    if (!res.ok) {
                        throw new Error('AJAX HTTP ' + res.status);
                    }
                    return await res.json();
                }""",
                {"city": city, "street": street, "csrf": csrf_token},
            )
            if not isinstance(data, dict) or "data" not in data:
                raise RuntimeError(f"Неожиданный формат ответа от ДТЭК: {str(data)[:200]}")
            return data
        finally:
            await browser.close()


@app.get("/")
@app.get("/health")
async def health():
    return {"ok": True}


@app.get("/directory")
async def directory():
    global _dir_cache
    now = time.monotonic()
    if _dir_cache and _dir_cache[0] > now:
        return {"streets": _dir_cache[1]}

    async with _lock:
        now = time.monotonic()
        if _dir_cache and _dir_cache[0] > now:
            return {"streets": _dir_cache[1]}

        try:
            streets_map = await fetch_directory_from_dtek()
        except Exception as exc:
            if _dir_cache:
                return {"streets": _dir_cache[1], "stale": True}
            print(f"[fetch_directory_from_dtek error] {type(exc).__name__}: {exc}", flush=True)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

        _dir_cache = (now + DIRECTORY_TTL_SEC, streets_map)
        return {"streets": streets_map}


@app.get("/fact")
async def fact():
    global _fact_cache
    now = time.monotonic()
    if _fact_cache and _fact_cache[0] > now:
        return _fact_cache[1]

    async with _lock:
        now = time.monotonic()
        if _fact_cache and _fact_cache[0] > now:
            return _fact_cache[1]

        try:
            payload = await fetch_fact_from_dtek()
        except Exception as exc:
            if _fact_cache:
                return _fact_cache[1]
            print(f"[fetch_fact_from_dtek error] {type(exc).__name__}: {exc}", flush=True)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

        _fact_cache = (now + CACHE_TTL_SEC, payload)
        return payload


@app.post("/")
@app.post("/schedule")
async def schedule(query: AddressQuery):
    city = query.city.strip()
    street = query.street.strip()
    if not city or not street:
        raise HTTPException(status_code=400, detail="Укажите city и street.")

    key = (city, street)
    now = time.monotonic()
    cached = _cache.get(key)
    if cached and cached[0] > now:
        return cached[1]

    async with _lock:
        now = time.monotonic()
        cached = _cache.get(key)
        if cached and cached[0] > now:
            return cached[1]

        try:
            payload = await fetch_from_dtek(city, street)
        except Exception as exc:
            print(f"[fetch_from_dtek error] {type(exc).__name__}: {exc}", flush=True)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

        _cache[key] = (now + CACHE_TTL_SEC, payload)
        return payload
