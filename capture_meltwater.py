"""
Captura automática · Demo Argentina (envío directo al worker)
=============================================================
Abre el reporte compartido con Playwright, espera el snapshot `.json.gz`, lo
baja en la misma sesión, valida que traiga datos, lo recorta a los campos que
usa el tablero y lo envía al worker:

    POST <WORKER_INGEST_URL>      (termina en /ingest)
    header x-sync-token: <SYNC_TOKEN>

Si el worker falla, la corrida de GitHub falla (visible).

Secrets del repositorio:
  MELTWATER_URL        (requerido) link público del reporte
  MELTWATER_PASSWORD   (opcional)  contraseña del link
  WORKER_INGEST_URL    (requerido) dirección /ingest del worker
  SYNC_TOKEN           (requerido) mismo valor que el SYNC_TOKEN del worker

El repositorio es público: ni el link del reporte ni los tokens se imprimen.
"""

import asyncio
import os
import re
import sys
import json
import gzip
import time
import random
import urllib.request
import urllib.error
import traceback
from pathlib import Path
from urllib.parse import urlparse
from playwright.async_api import async_playwright


# ── Config ───────────────────────────────────────────────────────────────────
def _req(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        sys.exit(f"FALTA el secret/env requerido: {name}")
    return val


MELTWATER_URL = _req("MELTWATER_URL")
MELTWATER_PASSWORD = os.environ.get("MELTWATER_PASSWORD", "")
WORKER_INGEST_URL = _req("WORKER_INGEST_URL").rstrip("/")
if not WORKER_INGEST_URL.endswith("/ingest"):
    WORKER_INGEST_URL += "/ingest"
SYNC_TOKEN = _req("SYNC_TOKEN")

MAX_WAIT_SECONDS = int(os.environ.get("MAX_WAIT_SECONDS", "300"))
POLL_INTERVAL_MS = int(os.environ.get("POLL_INTERVAL_MS", "5000"))
STALL_RELOAD_SECONDS = int(os.environ.get("STALL_RELOAD_SECONDS", "120"))
JITTER_SECONDS = int(os.environ.get("JITTER_SECONDS", "0"))
HEADLESS = os.environ.get("HEADLESS", "true").lower() != "false"
PROXY_URL = os.environ.get("PROXY_URL", "").strip()

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

DEBUG_DIR = Path("debug_output")
DEBUG_DIR.mkdir(exist_ok=True)

# Campos de cada publicación que usa el worker. El reporte completo pesa ~28 MB y
# queda cerca del límite de memoria de Cloudflare; el resto se descarta acá.
HIT_FIELDS = (
    "sourceId", "informationType", "mediaType", "title", "body", "ingress",
    "matchSentence", "url", "originalUrl", "reach", "engagement", "date",
    "authorName", "author", "sourceName", "source", "publisher", "siteName",
)


def redact(text) -> str:
    """Quita el id del reporte y los tokens firmados de cualquier texto."""
    text = re.sub(r"report/public/[^/?\s\"'&]+", "report/public/***", str(text))
    text = re.sub(r"(report_id|snapshot_token|X-Amz-[A-Za-z-]+|Signature|token)=[^&\s\"']+",
                  r"\1=***", text)
    return text


def slim_hit(hit: dict) -> dict:
    g = (hit or {}).get("gyda") or hit or {}
    out = {k: g[k] for k in HIT_FIELDS if g.get(k) is not None}
    if isinstance(g.get("images"), list):
        out["images"] = [{"link": i.get("link")} for i in g["images"] if isinstance(i, dict)]
    if isinstance(g.get("authors"), list):
        out["authors"] = [{"name": a.get("name"), "avatarUrl": a.get("avatarUrl")}
                          for a in g["authors"][:1] if isinstance(a, dict)]
    if isinstance(g.get("mainAuthor"), dict):
        out["mainAuthor"] = {k: g["mainAuthor"].get(k)
                             for k in ("name", "displayName", "screenName", "avatarUrl")}
    return {"gyda": out}


def slim(data: dict) -> dict:
    """Recorta las publicaciones. Métricas, series y análisis de IA quedan intactos."""
    for t in ((data or {}).get("insightPage") or {}).get("tabs") or []:
        for row in t.get("rows") or []:
            for card in row.get("cards") or []:
                for frag in card.get("fragments") or []:
                    d = frag.get("data") or {}
                    if isinstance(d.get("hits"), list):
                        d["hits"] = [slim_hit(h) for h in d["hits"]]
    return data


def compute_signal(data: dict) -> int:
    """Suma de 'señal' recorriendo tabs/rows/cards/fragments. 0 = snapshot vacío."""
    ip = (data or {}).get("insightPage") or {}
    signal = 0
    for t in ip.get("tabs") or []:
        for row in t.get("rows") or []:
            for card in row.get("cards") or []:
                for frag in card.get("fragments") or []:
                    d = frag.get("data") or {}
                    hits = d.get("hits")
                    if isinstance(hits, list):
                        signal += len(hits)
                    tot = d.get("total")
                    if isinstance(tot, (int, float)):
                        signal += tot
                    date = (d.get("aggs") or {}).get("date") or {}
                    for v in date.get("values") or []:
                        signal += (v.get("counts") or {}).get("doc") or 0
    return signal


async def fetch_gz(page, url: str):
    """Baja el .gz en la misma sesión y devuelve (signal, size, raw_json_bytes)."""
    resp = await page.request.get(url, timeout=45_000)
    if not resp.ok:
        print(f"  GET gz status {resp.status}", flush=True)
        return -1, 0, None
    body = await resp.body()
    size = len(body)
    if len(body) >= 2 and body[0] == 0x1F and body[1] == 0x8B:
        try:
            body = gzip.decompress(body)
        except Exception as e:
            print(f"  gzip.decompress fallo: {e}", flush=True)
            return -1, size, None
    try:
        # strict=False: el export puede traer saltos de línea crudos dentro de strings
        data = json.loads(body.decode("utf-8", errors="replace"), strict=False)
    except Exception as e:
        print(f"  json.loads fallo: {e}", flush=True)
        return -1, size, None
    signal = compute_signal(data)
    # re-serializamos: JSON válido, estricto y liviano para el worker
    clean = json.dumps(slim(data), ensure_ascii=False, separators=(",", ":")).encode("utf-8", "replace")
    return signal, size, clean


def _proxy_kwargs():
    if not PROXY_URL:
        return {}
    p = urlparse(PROXY_URL)
    server = f"{p.scheme}://{p.hostname}" + (f":{p.port}" if p.port else "")
    proxy = {"server": server}
    if p.username:
        proxy["username"] = p.username
    if p.password:
        proxy["password"] = p.password
    print(f"→ Usando proxy: {server}", flush=True)
    return {"proxy": proxy}


async def capture_snapshot() -> bytes:
    gz = {"url": None}
    snapshot_statuses = []
    all_responses = []
    payload = None

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=HEADLESS,
            args=[
                "--no-sandbox",
                "--disable-blink-features=AutomationControlled",
                "--disable-dev-shm-usage",
                "--disable-features=IsolateOrigins,site-per-process",
            ],
        )
        context = await browser.new_context(
            viewport={"width": 1366, "height": 768},
            locale="es-ES",
            user_agent=BROWSER_UA,
            extra_http_headers={"Accept-Language": "es-ES,es;q=0.9,en;q=0.8"},
            **_proxy_kwargs(),
        )
        await context.add_init_script(
            "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"
        )
        page = await context.new_page()

        def on_response(response):
            url, st = response.url, response.status
            all_responses.append(redact(f"{st} {url.split('?')[0]}")[:160])
            if "snapshot" in url:
                snapshot_statuses.append(redact(f"{st} {url.split('?')[0]}")[:120])
            if "insightPageSnapshot.json.gz" in url and st == 200:
                gz["url"] = url
                print("✓ URL .gz detectada", flush=True)

        page.on("response", on_response)

        print("→ Navegando a Meltwater...", flush=True)
        for intento in (1, 2, 3):
            try:
                await page.goto(MELTWATER_URL, wait_until="domcontentloaded", timeout=60_000)
                break
            except Exception:
                if intento == 3:
                    raise
                print(f"⚠ No cargó el reporte (intento {intento}). Reintento...", flush=True)
                await page.wait_for_timeout(5_000)
        print(f"  page.title = {await page.title()}", flush=True)

        # ── Password gate ───────────────────────────────────────────────────
        try:
            await page.wait_for_selector("#passcode", timeout=20_000, state="attached")
            print("→ Password gate detectado, enviando passcode...", flush=True)
            await page.wait_for_function(
                "() => document.getElementById('passcode') && "
                "document.getElementById('submit') && "
                "typeof submitPasscode === 'function'",
                timeout=15_000,
            )
            await page.evaluate(
                """(pwd) => {
                    const input = document.getElementById('passcode');
                    input.value = pwd;
                    input.dispatchEvent(new Event('input', { bubbles: true }));
                    submitPasscode();
                }""",
                MELTWATER_PASSWORD,
            )
            await page.wait_for_load_state("domcontentloaded", timeout=30_000)
            await page.wait_for_timeout(2_000)
        except Exception:
            print("→ Sin password gate (¿reporte abierto?)", flush=True)

        try:
            await page.wait_for_load_state("networkidle", timeout=30_000)
        except Exception:
            pass

        # ── Espera del .gz (sin reloads agresivos) ──────────────────────────
        print(f"→ Esperando .gz (hasta {MAX_WAIT_SECONDS}s)...", flush=True)
        deadline = time.time() + MAX_WAIT_SECONDS
        last_reload = time.time()

        while time.time() < deadline:
            if gz["url"]:
                signal, size, raw = await fetch_gz(page, gz["url"])
                print(f"  señal={signal}  size={size}B", flush=True)
                if signal > 0 and raw:
                    payload = raw
                    print(f"✓ Snapshot CON datos (señal={signal}).", flush=True)
                    break
                print("⚠ Snapshot vacío (regenerando). Sigo esperando...", flush=True)
                gz["url"] = None

            if (time.time() - last_reload) > STALL_RELOAD_SECONDS:
                print(f"→ Stall > {STALL_RELOAD_SECONDS}s. Reload suave.", flush=True)
                try:
                    await page.reload(wait_until="domcontentloaded", timeout=45_000)
                    await page.wait_for_load_state("networkidle", timeout=30_000)
                except Exception:
                    pass
                last_reload = time.time()

            await page.wait_for_timeout(POLL_INTERVAL_MS)

        try:
            await page.screenshot(path=str(DEBUG_DIR / "final.png"))
        except Exception:
            pass
        try:
            (DEBUG_DIR / "page.html").write_text(redact((await page.content())[:50_000]))
        except Exception:
            pass
        (DEBUG_DIR / "responses.txt").write_text("\n".join(all_responses))
        (DEBUG_DIR / "snapshot_statuses.txt").write_text("\n".join(snapshot_statuses))

        await browser.close()

    if not payload:
        diag = "\n".join(snapshot_statuses[-10:]) or "(sin requests a /snapshot)"
        raise RuntimeError(
            f"No se obtuvo un .gz con datos en {MAX_WAIT_SECONDS}s.\n"
            f"Últimos estados del endpoint snapshot:\n{diag}\n"
            f"502 persistente = Meltwater bloquea la IP de salida."
        )
    return payload


def post_to_worker(payload: bytes) -> int:
    print(f"→ POST al worker ({len(payload)//1024} KB)...", flush=True)
    req = urllib.request.Request(
        WORKER_INGEST_URL, data=payload, method="POST",
        headers={
            "Content-Type": "application/json",
            "x-sync-token": SYNC_TOKEN,
            # UA de navegador: el default Python-urllib da 403 (Cloudflare code 1010)
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/plain, */*",
        },
    )
    for intento in (1, 2, 3):
        try:
            with urllib.request.urlopen(req, timeout=90) as resp:
                status, body = resp.status, resp.read().decode("utf-8", errors="replace")
            try:
                j = json.loads(body)
                resumen = (f"ok={j.get('ok')} señal={j.get('signal')} "
                           f"avisos del reporte={len(j.get('avisos') or [])}")
            except ValueError:
                resumen = "(respuesta no JSON)"
            print(f"✓ Worker respondió {status}: {resumen}", flush=True)
            return status
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")[:300]
            print(f"✗ Worker respondió {e.code}: {body}", flush=True)
            if e.code < 500 or intento == 3:
                return e.code
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            print(f"✗ Sin conexión con el worker (intento {intento}): {e}", flush=True)
            if intento == 3:
                raise
        time.sleep(10)


async def main():
    try:
        if JITTER_SECONDS > 0:
            d = random.randint(0, JITTER_SECONDS)
            print(f"→ Jitter: {d}s", flush=True)
            await asyncio.sleep(d)

        payload = await capture_snapshot()
        status = post_to_worker(payload)
        if status != 200:
            sys.exit(f"El worker devolvió status {status} (422 = snapshot vacío, 401 = SYNC_TOKEN, 403 = Cloudflare).")
        print("✓ Pipeline completo OK.", flush=True)
    except SystemExit:
        raise
    except Exception as e:
        detalle = redact(f"{e}\n\n{traceback.format_exc()}")
        print(f"\n✗ ERROR: {detalle}", flush=True)
        (DEBUG_DIR / "error.txt").write_text(detalle)
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
