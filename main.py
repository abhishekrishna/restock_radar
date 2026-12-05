import os, secrets, asyncio, time
from datetime import datetime, timezone

import asyncpg
import httpx
from playwright.async_api import async_playwright
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from dotenv import load_dotenv

load_dotenv()

TG_TOKEN = os.environ["TG_BOT_TOKEN"]
TG_GROUP_CHAT_ID = os.environ["TG_GROUP_CHAT_ID"]     # e.g. @link2alert
TG_GROUP_LINK = os.environ["TG_GROUP_LINK"]           # e.g. https://t.me/link2alert
DATABASE_URL = os.environ["DATABASE_URL"]             # Supabase connection string
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "20"))
HEARTBEAT_SECONDS = int(os.environ.get("HEARTBEAT_SECONDS", "7200"))  # default: every 2 hours

USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

PRICE_SELECTORS = [
    "span.a-price span.a-offscreen",
    "#priceblock_ourprice",
    "#priceblock_dealprice",
    "#priceblock_saleprice",
    ".a-price .a-offscreen",
]


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


# ---- database: a single asyncpg pool shared across the app ----
pool: asyncpg.Pool | None = None


async def init_db():
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    async with pool.acquire() as conn:
        await conn.execute("""
            create table if not exists jobs (
                job_id text primary key,
                product_url text not null,
                job_status text not null default 'active',      -- active / paused
                last_status text not null default 'checking',   -- checking / in_stock / out_of_stock / error
                last_price text,
                last_checked_at timestamptz,
                invite_link text,
                created_at timestamptz not null default now()
            )
        """)
    log("Connected to Postgres and ensured jobs table exists")


def tg_api(method, **params):
    r = httpx.post(f"https://api.telegram.org/bot{TG_TOKEN}/{method}", data=params, timeout=15)
    r.raise_for_status()
    return r.json()


def notify_group(text):
    try:
        tg_api("sendMessage", chat_id=TG_GROUP_CHAT_ID, text=text)
    except Exception as e:
        log(f"telegram notify failed: {e}")


BLOCK_SIGNATURES = [
    "enter the characters you see below",
    "to discuss automated access",
    "api-services-support@amazon.com",
    "robot check",
    "sorry, we just need to make sure you're not a robot",
    "unusual traffic from your computer",
    "/errors/validatecaptcha",
]


def looks_blocked(html: str) -> bool:
    low = html.lower()
    return any(sig in low for sig in BLOCK_SIGNATURES)


# --- a single persistent browser/context/page, reused across every check ---
# (one real session with real cookies behaves far less "bot-like" to Amazon
#  than a fresh request every time)
_pw = None
browser = None
context = None
page = None


async def block_heavy(route):
    if route.request.resource_type in ("image", "media", "font"):
        await route.abort()
    else:
        await route.continue_()


async def init_browser():
    global _pw, browser, context, page
    _pw = await async_playwright().start()
    browser = await _pw.chromium.launch(headless=True)
    context = await browser.new_context(user_agent=USER_AGENT, locale="en-IN")
    await context.route("**/*", block_heavy)
    page = await context.new_page()
    page.set_default_timeout(15000)
    log("Playwright browser ready")


async def close_browser():
    try:
        if browser:
            await browser.close()
        if _pw:
            await _pw.stop()
    except Exception as e:
        log(f"browser shutdown error: {e}")


async def check_product(url: str):
    """Returns (status, price) where status is 'in_stock' or 'out_of_stock'.
    Raises if the page looks like a bot-block/CAPTCHA page, or doesn't look
    like a real product page at all, so a block is never mistaken for
    'out of stock'."""
    await page.goto(url, wait_until="domcontentloaded")

    html = await page.content()
    if looks_blocked(html):
        raise RuntimeError("blocked/CAPTCHA page returned instead of product page")

    title_count = await page.locator("#productTitle, #title").count()
    if title_count == 0:
        raise RuntimeError("product page markup not found (possible block or layout change)")

    in_stock = (await page.locator("#buy-now-button").count()) > 0 \
        or (await page.locator("#add-to-cart-button").count()) > 0

    price = None
    if in_stock:
        for sel in PRICE_SELECTORS:
            loc = page.locator(sel)
            if await loc.count():
                txt = (await loc.first.inner_text()).strip()
                if txt:
                    price = txt
                    break

    return ("in_stock" if in_stock else "out_of_stock"), price


async def poll_loop():
    log(f"Poll loop started (every {POLL_SECONDS}s)")
    while True:
        try:
            async with pool.acquire() as conn:
                jobs = await conn.fetch("select * from jobs where job_status='active'")

            if not jobs:
                log("no active jobs")

            for job in jobs:
                short_url = job["product_url"][:60]
                try:
                    status, price = await check_product(job["product_url"])

                    async with pool.acquire() as conn:
                        await conn.execute(
                            "update jobs set last_status=$1, last_price=$2, last_checked_at=now() "
                            "where job_id=$3",
                            status, price, job["job_id"])

                    price_txt = f" ({price})" if price else ""
                    log(f"[{job['job_id']}] {status}{price_txt} - {short_url}")

                    if status != job["last_status"]:
                        log(f"[{job['job_id']}] status changed: {job['last_status']} -> {status}, notifying group")
                        if status == "in_stock":
                            full_price_txt = f" \u2014 {price}" if price else ""
                            notify_group(f"\U0001F7E2 In stock{full_price_txt}\n{job['product_url']}")
                        else:
                            notify_group(f"\u26AA Not available right now\n{job['product_url']}")
                except Exception as e:
                    log(f"[{job['job_id']}] check error: {e}")
                    async with pool.acquire() as conn:
                        await conn.execute(
                            "update jobs set last_status='error', last_checked_at=now() where job_id=$1",
                            job["job_id"])
        except Exception as e:
            log(f"poll loop error: {e}")
        await asyncio.sleep(POLL_SECONDS)


async def heartbeat_loop():
    """Every HEARTBEAT_SECONDS, send one summary message to the group
    with the current status of every active job, regardless of change."""
    log(f"Heartbeat loop started (every {HEARTBEAT_SECONDS}s)")
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        try:
            async with pool.acquire() as conn:
                jobs = await conn.fetch("select * from jobs where job_status='active'")

            if not jobs:
                log("heartbeat: no active jobs, skipping")
                continue

            lines = [f"\U0001F553 Status update ({len(jobs)} watched)"]
            for job in jobs:
                mark = {"in_stock": "\U0001F7E2", "out_of_stock": "\u26AA",
                        "checking": "\u23F3", "error": "\U0001F534"}.get(job["last_status"], "\u26AA")
                price_txt = f" ({job['last_price']})" if job["last_price"] else ""
                lines.append(f"{mark} {job['product_url'][:60]}{price_txt}")

            text = "\n".join(lines)
            notify_group(text)
            log("heartbeat sent to group")
        except Exception as e:
            log(f"heartbeat error: {e}")


app = FastAPI()


@app.on_event("startup")
async def startup():
    await init_db()
    await init_browser()
    asyncio.create_task(poll_loop())
    asyncio.create_task(heartbeat_loop())


@app.on_event("shutdown")
async def shutdown():
    if pool:
        await pool.close()
    await close_browser()


PAGE = """
<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Stock Alert</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
  :root{
    --bg:#ffffff; --fg:#09090b; --muted:#71717a; --border:#e4e4e7;
    --card:#ffffff; --subtle:#f4f4f5; --ring:#09090b;
    --green:#16a34a; --green-bg:#f0fdf4; --red:#dc2626; --red-bg:#fef2f2;
    --amber:#d97706; --amber-bg:#fffbeb;
    color-scheme:light;
  }
  *{box-sizing:border-box}
  html,body{height:100%}
  body{
    margin:0;font-family:'Inter',-apple-system,Segoe UI,Roboto,sans-serif;
    color:var(--fg);background:var(--bg);
    display:flex;align-items:flex-start;justify-content:center;
    padding:64px 18px;min-height:100%;
  }
  .wrap{width:100%;max-width:440px}
  .top{display:flex;align-items:center;justify-content:space-between;margin-bottom:28px}
  .brand{display:flex;align-items:center;gap:8px;font-weight:600;font-size:.95rem}
  .brand .sq{width:20px;height:20px;border-radius:5px;background:var(--fg)}
  button.ghost{
    background:transparent;border:1px solid var(--border);color:var(--fg);
    font-size:.82rem;font-weight:500;padding:7px 12px;border-radius:8px;cursor:pointer;
    transition:background .12s;
  }
  button.ghost:hover{background:var(--subtle)}

  h1{font-size:1.4rem;font-weight:700;margin:0 0 6px;letter-spacing:-0.01em}
  p.sub{color:var(--muted);font-size:.88rem;margin:0 0 24px;line-height:1.5}

  .card{
    background:var(--card);border:1px solid var(--border);border-radius:14px;
    padding:20px;
  }
  .field-label{font-size:.78rem;color:var(--muted);margin-bottom:7px;display:block;font-weight:500}
  input[type=text]{
    width:100%;padding:11px 13px;border-radius:9px;border:1px solid var(--border);
    background:#fff;color:var(--fg);font-size:.9rem;font-family:inherit;outline:none;
    transition:border-color .12s, box-shadow .12s;
  }
  input[type=text]:focus{border-color:var(--ring);box-shadow:0 0 0 3px rgba(9,9,11,0.08)}
  button.primary{
    width:100%;padding:11px;margin-top:12px;border:none;border-radius:9px;
    font-size:.9rem;font-weight:600;font-family:inherit;cursor:pointer;
    background:var(--fg);color:#fff;transition:opacity .12s;
  }
  button.primary:hover{opacity:.88}
  button.primary:disabled{opacity:.4;cursor:default}

  .status-card{margin-top:14px;animation:rise .25s ease both}
  @keyframes rise{from{opacity:0;transform:translateY(6px)}to{opacity:1;transform:translateY(0)}}
  .status-row{display:flex;align-items:center;gap:10px;padding:14px 16px;border-radius:11px;border:1px solid var(--border)}
  .status-row.in_stock{background:var(--green-bg);border-color:#bbf7d0}
  .status-row.out_of_stock{background:var(--subtle)}
  .status-row.checking{background:var(--amber-bg);border-color:#fde68a}
  .status-row.error{background:var(--red-bg);border-color:#fecaca}
  .dot{width:8px;height:8px;border-radius:50%;flex-shrink:0}
  .dot.in_stock{background:var(--green)}
  .dot.out_of_stock{background:var(--muted)}
  .dot.checking{background:var(--amber);animation:pulse 1.3s ease-in-out infinite}
  .dot.error{background:var(--red)}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}
  .status-text{font-size:.85rem;font-weight:500;flex:1}
  .status-sub{font-size:.75rem;color:var(--muted);margin-top:2px}
  .price-pill{font-size:.78rem;font-weight:600;color:var(--green);background:#dcfce7;
    padding:3px 9px;border-radius:999px}

  a.btn-link{
    display:block;margin-top:12px;padding:11px;border-radius:9px;text-align:center;
    background:var(--fg);color:#fff;text-decoration:none;font-weight:600;font-size:.88rem;
  }

  .footnote{text-align:center;color:var(--muted);font-size:.74rem;margin-top:20px}
  .footnote a{color:var(--fg)}

  .overlay{
    position:fixed;inset:0;background:rgba(0,0,0,0.4);display:none;
    align-items:flex-start;justify-content:center;padding:60px 16px;z-index:10;
  }
  .overlay.open{display:flex}
  .modal{
    background:#fff;border-radius:14px;border:1px solid var(--border);
    width:100%;max-width:560px;max-height:75vh;overflow:auto;
  }
  .modal-head{display:flex;align-items:center;justify-content:space-between;
    padding:16px 18px;border-bottom:1px solid var(--border);position:sticky;top:0;background:#fff}
  .modal-head h2{font-size:1rem;margin:0}
  button.icon{background:none;border:none;font-size:1.1rem;cursor:pointer;color:var(--muted);padding:4px}
  table{width:100%;border-collapse:collapse;font-size:.82rem}
  th{text-align:left;color:var(--muted);font-weight:500;padding:9px 18px;border-bottom:1px solid var(--border)}
  td{padding:10px 18px;border-bottom:1px solid var(--subtle);vertical-align:top}
  td.url{max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  .badge{font-size:.72rem;font-weight:600;padding:2px 8px;border-radius:999px;display:inline-block}
  .badge.in_stock{background:var(--green-bg);color:var(--green)}
  .badge.out_of_stock{background:var(--subtle);color:var(--muted)}
  .badge.checking{background:var(--amber-bg);color:var(--amber)}
  .badge.error{background:var(--red-bg);color:var(--red)}
  .empty{padding:30px 18px;text-align:center;color:var(--muted);font-size:.85rem}
</style></head><body>
<div class="wrap">
  <div class="top">
    <div class="brand"><span class="sq"></span>Stock Alert</div>
    <button class="ghost" onclick="openOrders()">All orders</button>
  </div>

  <h1>Know the second it's back in stock</h1>
  <p class="sub">Paste the product link and join the alert group instantly.</p>

  <div class="card" id="panel">
    <label class="field-label" for="url">Product link</label>
    <input type="text" id="url" placeholder="https://www.amazon.in/dp/...">
    <button class="primary" id="btn" onclick="submitUrl()">Watch this product</button>
  </div>

  <div id="statusArea"></div>
  <p class="footnote">Free during early access</p>
</div>

<div class="overlay" id="overlay">
  <div class="modal">
    <div class="modal-head">
      <h2>All orders</h2>
      <button class="icon" onclick="closeOrders()">&times;</button>
    </div>
    <div id="ordersBody"><div class="empty">Loading...</div></div>
  </div>
</div>

<script>
let currentJob = null;
let pollTimer = null;

async function submitUrl(){
  const url = document.getElementById('url').value.trim();
  if(!url.startsWith('http')){ alert('Paste a valid product link'); return; }
  const btn = document.getElementById('btn');
  btn.disabled = true; btn.textContent = 'Setting up...';
  const res = await fetch('/watch', {method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({product_url: url})});
  const data = await res.json();
  btn.disabled = false; btn.textContent = 'Watch this product';
  currentJob = data.job_id;
  renderStatus({last_status:'checking', last_price:null, last_checked_at:null, invite_link:data.invite_link});
  pollStatus();
}

function statusLabel(s){
  return {checking:'Checking...', in_stock:'In stock', out_of_stock:'Not available', error:'Check failed'}[s] || s;
}

function renderStatus(job){
  const s = job.last_status;
  const sub = job.last_checked_at ? ('Last checked ' + new Date(job.last_checked_at).toLocaleTimeString()) : 'First check running...';
  document.getElementById('statusArea').innerHTML = `
    <div class="status-card">
      <div class="status-row ${s}">
        <span class="dot ${s}"></span>
        <div style="flex:1">
          <div class="status-text">${statusLabel(s)}</div>
          <div class="status-sub">${sub}</div>
        </div>
        ${job.last_price ? `<span class="price-pill">${job.last_price}</span>` : ''}
      </div>
      <a class="btn-link" href="${job.invite_link}" target="_blank">Join the alert group &rarr;</a>
    </div>`;
}

async function pollStatus(){
  if(!currentJob) return;
  const r = await fetch('/job-status/' + currentJob);
  if(r.ok){
    const data = await r.json();
    renderStatus(data);
  }
  clearTimeout(pollTimer);
  pollTimer = setTimeout(pollStatus, 5000);
}

async function openOrders(){
  document.getElementById('overlay').classList.add('open');
  const body = document.getElementById('ordersBody');
  body.innerHTML = '<div class="empty">Loading...</div>';
  const r = await fetch('/jobs');
  if(!r.ok){ body.innerHTML = '<div class="empty">Could not load orders</div>'; return; }
  const rows = await r.json();
  if(!rows.length){ body.innerHTML = '<div class="empty">No orders yet</div>'; return; }
  body.innerHTML = `<table>
    <tr><th>Product</th><th>Status</th><th>Price</th><th>Checked</th></tr>
    ${rows.map(j => `<tr>
      <td class="url"><a href="${j.product_url}" target="_blank">${j.product_url}</a></td>
      <td><span class="badge ${j.last_status}">${statusLabel(j.last_status)}</span></td>
      <td>${j.last_price || '-'}</td>
      <td>${j.last_checked_at ? new Date(j.last_checked_at).toLocaleTimeString() : '-'}</td>
    </tr>`).join('')}
  </table>`;
}

function closeOrders(){
  document.getElementById('overlay').classList.remove('open');
}
</script>
</body></html>
"""


@app.get("/", response_class=HTMLResponse)
async def home():
    return PAGE


@app.post("/watch")
async def watch(payload: dict):
    product_url = (payload.get("product_url") or "").strip()
    if not product_url.startswith("http"):
        raise HTTPException(400, "Invalid URL")

    job_id = secrets.token_hex(8)

    async with pool.acquire() as conn:
        await conn.execute(
            "insert into jobs (job_id, product_url, invite_link) values ($1,$2,$3)",
            job_id, product_url, TG_GROUP_LINK)

    return {"job_id": job_id, "invite_link": TG_GROUP_LINK}


@app.get("/job-status/{job_id}")
async def job_status(job_id: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow("select * from jobs where job_id=$1", job_id)
    if not row:
        raise HTTPException(404)
    return dict(row)


@app.get("/jobs")
async def list_jobs():
    # NOTE: open endpoint during the no-auth testing phase. Add key/auth back
    # once payment/accounts are reintroduced.
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "select job_id, product_url, last_status, last_price, last_checked_at, created_at "
            "from jobs order by created_at desc")
    return [dict(r) for r in rows]