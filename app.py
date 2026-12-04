import asyncio
import time
from typing import Any
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from playwright.async_api import async_playwright

DTEK_URL = "https://www.dtek-dnem.com.ua/ua/shutdowns"
CACHE_TTL_SEC = 600  # 10 минут

app = FastAPI(title="DTEK Schedule API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["POST", "OPTIONS", "GET"],
    allow_headers=["*"],
)

_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
_lock = asyncio.Lock()


class AddressQuery(BaseModel):
    city: str
    street: str


async def fetch_from_dtek(city: str, street: str) -> dict[str, Any]:
    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-dev-shm-usage",
                "--disable-gpu",
                "--disable-extensions",
                "--no-first-run",
                "--mute-audio",
            ],
        )
        try:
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
            await page.wait_for_selector('meta[name="csrf-token"]', state="attached", timeout=30000)
            csrf_token = await page.get_attribute('meta[name="csrf-token"]', "content")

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
