import asyncio
import html
import json
import logging
import os
import re
import sqlite3
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal

from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError, TelegramRetryAfter
from aiogram.filters import CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
)

from smscode import ApiError, SMSCode

try:
    import uvloop

    run = uvloop.run
except ImportError:
    run = asyncio.run

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

# ───────────────────────── config ─────────────────────────
BOT_TOKEN = os.environ["BOT_TOKEN"]
SMSCODE_TOKEN = os.environ["SMSCODE_TOKEN"]
ADMIN_ID = int(os.environ["ADMIN_ID"])
DATA_DIR = os.getenv("DATA_DIR", ".")
BUY_INTERVAL = float(os.getenv("BUY_INTERVAL", "0.2"))  # seconds between buy attempts
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "1.0"))  # OTP poll (one call for all orders)
MAX_INFLIGHT = int(os.getenv("MAX_INFLIGHT", "60"))  # max parallel create requests
MAX_RATE = float(os.getenv("MAX_RATE", "40"))  # max create requests per second (site limit: 50/s)

bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
api = SMSCode(SMSCODE_TOKEN)

# ───────────────────────── storage ─────────────────────────
os.makedirs(DATA_DIR, exist_ok=True)
db = sqlite3.connect(os.path.join(DATA_DIR, "bot.db"), isolation_level=None)
db.row_factory = sqlite3.Row
db.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
db.execute(
    """CREATE TABLE IF NOT EXISTS orders (
        id INTEGER PRIMARY KEY, msg_id INTEGER, phone TEXT, label TEXT,
        price TEXT, rev INTEGER DEFAULT 0, done INTEGER DEFAULT 0, ts REAL,
        otps TEXT DEFAULT '', state TEXT DEFAULT 'wait')"""
)
for _col in ("otps TEXT DEFAULT ''", "state TEXT DEFAULT 'wait'"):  # upgrade older DBs
    try:
        db.execute(f"ALTER TABLE orders ADD COLUMN {_col}")
    except sqlite3.OperationalError:
        pass
db.execute(
    """CREATE TABLE IF NOT EXISTS history (
        id INTEGER PRIMARY KEY AUTOINCREMENT, phone TEXT, label TEXT,
        price TEXT, code TEXT, ts REAL)"""
)


def load_cfg():
    cfg = {"service": None, "single": None, "multi": []}
    row = db.execute("SELECT v FROM kv WHERE k='cfg'").fetchone()
    if row:
        cfg.update(json.loads(row["v"]))
    return cfg


def save_cfg(cfg):
    db.execute("INSERT OR REPLACE INTO kv (k, v) VALUES ('cfg', ?)", (json.dumps(cfg),))


def save_order(oid, phone, label, price, msg_id=None, otps=""):
    db.execute(
        "INSERT OR REPLACE INTO orders "
        "(id, msg_id, phone, label, price, rev, done, ts, otps, state) "
        "VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?, 'wait')",
        (oid, msg_id, phone, label, price, time.time(), otps),
    )


def get_order_row(oid):
    return db.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()


def mark_done(oid):
    db.execute("UPDATE orders SET done=1 WHERE id=?", (oid,))


# ───────────────────────── helpers ─────────────────────────
_cache = {}


async def cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = await fn()
    _cache[key] = (time.time(), val)
    return val


def ikb(*rows):
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=t, callback_data=d) for t, d in row] for row in rows
        ]
    )


def fmt_secs(s):
    s = max(0, int(s))
    return f"{s // 60}m {s % 60}s" if s >= 60 else f"{s}s"


def card_text(phone, label, price, otps):
    """number · country · price, then every OTP received on this number."""
    t = f"<code>{phone}</code> · {html.escape(label)} · ${price}"
    for x in (otps or "").split("\n"):
        if x:
            t += f"\n🔑 <code>{html.escape(x)}</code>"
    return t


def card_kb(oid, state):
    second = (
        ("🔁 Another OTP", f"a:{oid}") if state == "otp" else ("⏳ Waiting for OTP", f"w:{oid}")
    )
    return ikb([("❌ Cancel", f"c:{oid}"), second])


PRICE_RE = re.compile(r"^\d+(?:[.,]\d+)?$")
SKIP_TOKENS = {"-", ":", "=", "–", "—", "|"}


def parse_entries(text):
    """'Iraq 0.75 Belarus 0.50' (one line or many) -> ([(name, price)], [errors])."""
    entries, errors, words = [], [], []
    for tok in text.replace("\n", " ").split():
        tok = tok.strip(",;")
        if not tok or tok in SKIP_TOKENS:
            continue
        if not PRICE_RE.match(tok):
            words.append(tok)
            continue
        price = Decimal(tok.replace(",", "."))
        if not words:
            errors.append(f"{tok} (no country name before the price)")
        elif price <= 0:
            errors.append(f"{' '.join(words)} (price must be above 0)")
        else:
            entries.append((" ".join(words), format(price.normalize(), "f")))
        words = []
    if words:
        errors.append(f"{' '.join(words)} (no price)")
    return entries, errors


async def find_countries(q):
    countries = [c for c in await cached("countries", 3600, api.countries) if c.get("active", True)]
    q = q.strip().lower()
    exact = [c for c in countries if c["name"].lower() == q]
    if exact:
        return exact
    return [c for c in countries if c["name"].lower().startswith(q)] or [
        c for c in countries if q in c["name"].lower()
    ]


async def pick_country(name):
    hits = await find_countries(name)
    if len(hits) == 1:
        return hits[0], None
    if not hits:
        return None, "country not found"
    return None, "be more specific: " + ", ".join(c["name"] for c in hits[:6])


async def resolve_catalog(country_id, platform_id):
    key = ("cat", country_id, platform_id)
    hit = _cache.get(key)
    if hit:
        return hit[1]
    prods = await api.products(country_id, platform_id)
    if not prods:
        return None
    pick = next((p for p in prods if p.get("operator_id") is None), prods[0])
    _cache[key] = (time.time(), pick["catalog_product_id"])
    return pick["catalog_product_id"]


async def cancel_wait(oid):
    try:
        o = await api.order(oid)
    except ApiError:
        return None
    at = o.get("cancel_available_at")
    if not at:
        return None
    try:
        dt = datetime.fromisoformat(at)
    except ValueError:
        return None
    return fmt_secs((dt - datetime.now(timezone.utc)).total_seconds())


# ───────────────────────── telegram outbox ─────────────────────────
class Outbox:
    """Ordered send/edit queue. Telegram limits message rate, so everything
    goes through one worker that obeys RetryAfter instead of dropping messages."""

    def __init__(self):
        self.q = asyncio.Queue()

    def send(self, text, markup=None, save_for=None):
        self.q.put_nowait({"t": "send", "text": text, "kb": markup, "save": save_for})

    def edit(self, oid, text, markup=None):
        self.q.put_nowait({"t": "edit", "oid": oid, "text": text, "kb": markup})

    def mk(self, oid, markup):
        self.q.put_nowait({"t": "mk", "oid": oid, "kb": markup})

    async def _do(self, j):
        if j["t"] == "send":
            m = await bot.send_message(ADMIN_ID, j["text"], reply_markup=j["kb"])
            if j["save"]:
                db.execute("UPDATE orders SET msg_id=? WHERE id=?", (m.message_id, j["save"]))
            return
        row = get_order_row(j["oid"])
        if not (row and row["msg_id"]):
            return
        if j["t"] == "edit":
            await bot.edit_message_text(
                j["text"], chat_id=ADMIN_ID, message_id=row["msg_id"], reply_markup=j["kb"]
            )
        else:
            await bot.edit_message_reply_markup(
                chat_id=ADMIN_ID, message_id=row["msg_id"], reply_markup=j["kb"]
            )

    async def worker(self):
        while True:
            j = await self.q.get()
            for _ in range(6):
                try:
                    await self._do(j)
                    break
                except TelegramRetryAfter as e:
                    await asyncio.sleep(e.retry_after + 0.5)
                except TelegramAPIError as e:
                    log.warning("telegram error: %s", e)
                    break
                except Exception:
                    log.exception("outbox error")
                    break
            await asyncio.sleep(0.03)


outbox = Outbox()

# ───────────────────────── auto-buy engine ─────────────────────────
FATAL = {"UNAUTHORIZED", "FORBIDDEN", "VALIDATION_ERROR"}


class Engine:
    def __init__(self):
        self.running = False
        self.mode = None
        self.targets = []
        self.stats = Counter()
        self.sem = asyncio.Semaphore(MAX_INFLIGHT)
        self.pause_until = 0.0
        self.loop_task = None
        self.tasks = set()
        self.bg = set()
        self.bal_check_at = 0.0
        self.last_error = ""

    def start(self, mode, targets):
        self.running = True
        self.mode = mode
        self.targets = targets
        self.stats = Counter()
        self.pause_until = 0.0
        self.bal_check_at = 0.0
        self.last_error = ""
        self.loop_task = asyncio.create_task(self._loop())

    def stop(self):
        self.running = False
        if self.loop_task:
            self.loop_task.cancel()
            self.loop_task = None

    async def drain(self, timeout=20):
        """Wait for buy requests that were already sent, so counts and messages are final."""
        pending = list(self.tasks)
        if pending:
            await asyncio.wait(pending, timeout=timeout)

    def halt(self, text):
        if self.running:
            self.stop()
            t = asyncio.create_task(self._announce(text))
            self.bg.add(t)
            t.add_done_callback(self.bg.discard)

    async def _announce(self, text):
        await asyncio.sleep(0)
        await self.drain()
        outbox.send(f"{text}\n{stats_text()}")  # queued after every number already bought

    async def _loop(self):
        """Never exits on its own: 'no number available' is normal and just means try again.
        Every country is tried in parallel each tick, so a number that shows up in any
        country is bought on the very next tick."""
        nxt = time.monotonic()
        while self.running:
            now = time.monotonic()
            if now < self.pause_until:
                await asyncio.sleep(self.pause_until - now)
                nxt = time.monotonic()
                continue
            # each country every BUY_INTERVAL; stretched only if that would pass MAX_RATE req/s
            interval = max(BUY_INTERVAL, len(self.targets) / MAX_RATE)
            for t in self.targets:
                if self.sem.locked():
                    break
                task = asyncio.create_task(self._buy(t))
                self.tasks.add(task)
                task.add_done_callback(self.tasks.discard)
            nxt += interval
            delay = nxt - time.monotonic()
            if delay < -1:  # fell behind, don't burst to catch up
                nxt = time.monotonic()
                delay = 0
            await asyncio.sleep(max(0, delay))

    async def _buy(self, t):
        async with self.sem:
            if not self.running:
                return
            try:
                data = await api.create(t["catalog_id"], t["price"], uuid.uuid4().hex)
            except ApiError as e:
                self._on_error(e)
                return
        for o in data.get("orders", []):
            self.stats["bought"] += 1
            oid = o["id"]
            phone = o.get("phone_number", "?")
            price = (o.get("amount") or {}).get("amount", t["price"])
            save_order(oid, phone, t["name"], price)
            outbox.send(card_text(phone, t["name"], price, ""), card_kb(oid, "wait"), save_for=oid)

    def _check_balance(self):
        now = time.monotonic()
        if now < self.bal_check_at:
            return
        self.bal_check_at = now + 2
        t = asyncio.create_task(self._balance_task())
        self.bg.add(t)
        t.add_done_callback(self.bg.discard)

    async def _balance_task(self):
        try:
            b = await api.balance()
            amount = Decimal(str(b["amount"]))
            floor = min(Decimal(t["price"]) for t in self.targets)
        except Exception:
            return
        # balance below the cheapest price you allow: nothing can be bought any more
        if self.running and amount < floor:
            self.halt(f"⛔ Balance finished (${b['amount']}). Auto stopped.")

    def _on_error(self, e):
        c = e.code
        if c == "NO_OFFER_AVAILABLE":
            self.stats["no_offer"] += 1
        elif c == "INSUFFICIENT_BALANCE":
            # one pricier country must not stop the others: check the real balance first
            self.stats["too_expensive"] += 1
            self._check_balance()
        elif c == "PROVIDER_ERROR" and "no numbers" in (e.message or "").lower():
            self.stats["no_offer"] += 1
        elif c == "RATE_LIMIT_EXCEEDED" or e.status == 429:
            self.stats["rate_limited"] += 1
            self.pause_until = time.monotonic() + (e.retry_after or 5)
        elif c in ("FX_RATE_UNAVAILABLE", "SERVICE_UNAVAILABLE") or e.status == 503:
            self.pause_until = time.monotonic() + (e.retry_after or 10)
        elif c in FATAL:
            self.halt(f"⛔ Auto stopped: {html.escape(str(e))}")
        else:
            self.stats["errors"] += 1
            self.last_error = str(e)


engine = Engine()


def stats_text():
    s = engine.stats
    t = f"Bought: {s['bought']} · No offer: {s['no_offer']} · Errors: {s['errors']}"
    if s["too_expensive"]:
        t += f" · Over balance: {s['too_expensive']}"
    if engine.last_error:
        t += f"\nLast error: {html.escape(engine.last_error)}"
    return t


# ───────────────────────── OTP poller ─────────────────────────
finalizing = set()


def handle_sms(o, row):
    """New SMS on an order: add it under the number, save to history, show Another OTP."""
    oid = row["id"]
    code, msg = o.get("otp_code"), o.get("otp_message")
    shown = str(code) if code else (msg or "")[:150].replace("\n", " ")
    otps = ((row["otps"] or "") + "\n" + shown).strip("\n")
    db.execute("UPDATE orders SET otps=?, state='otp' WHERE id=?", (otps, oid))
    db.execute(
        "INSERT INTO history (phone, label, price, code, ts) VALUES (?, ?, ?, ?, ?)",
        (row["phone"], row["label"], row["price"], shown, time.time()),
    )
    outbox.edit(
        oid, card_text(row["phone"], row["label"], row["price"], otps), card_kb(oid, "otp")
    )


async def finalize(oid):
    try:
        o = await api.order(oid)
        status = o.get("status", "")
        if status in ("ACTIVE", "OTP_RECEIVED"):
            return
        mark_done(oid)
        row = get_order_row(oid)
        had_otp = bool(row and (row["otps"] or "").strip())
        if had_otp and o.get("can_reactivate"):
            markup = ikb([("🔁 Another OTP", f"a:{oid}")])
        else:
            label = {"EXPIRED": "⌛ Expired", "CANCELED": "❌ Canceled"}.get(status, "✅ Done")
            markup = ikb([(label, "x")])
        outbox.mk(oid, markup)
    except ApiError:
        pass
    finally:
        finalizing.discard(oid)


async def poller():
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        try:
            rows = {r["id"]: r for r in db.execute("SELECT * FROM orders WHERE done=0")}
            if not rows:
                continue
            active = await api.active()
            seen = set()
            for o in active:
                oid = o["id"]
                seen.add(oid)
                row = rows.get(oid)
                if not row:
                    continue
                rev = o.get("sms_revision", 0)
                if rev > row["rev"] and (o.get("otp_code") or o.get("otp_message")):
                    db.execute("UPDATE orders SET rev=? WHERE id=?", (rev, oid))
                    handle_sms(o, row)
            for oid, row in rows.items():
                if oid not in seen and oid not in finalizing and time.time() - row["ts"] > 5:
                    finalizing.add(oid)
                    asyncio.create_task(finalize(oid))
        except ApiError as e:
            if e.status == 429:
                await asyncio.sleep(e.retry_after or 5)
        except Exception:
            log.exception("poller error")


# ───────────────────────── UI ─────────────────────────
HOME = "🏠 Home"
CLEAR = "🧹 Clear All"
SAUTO = "▶️ Single Auto"
MAUTO = "🌐 Multi Auto"
STOP = "🛑 Stop"
SCOUNTRY = "🌍 Single Country"
MANAGE = "🌐 Manage Multi List"
BAL = "💳 Balance"
HIST = "📊 History"
SERV = "📲 Service"

MAIN_KB = ReplyKeyboardMarkup(
    keyboard=[
        [KeyboardButton(text=HOME), KeyboardButton(text=CLEAR)],
        [KeyboardButton(text=SAUTO), KeyboardButton(text=MAUTO), KeyboardButton(text=STOP)],
        [KeyboardButton(text=SCOUNTRY), KeyboardButton(text=MANAGE)],
        [KeyboardButton(text=BAL), KeyboardButton(text=HIST), KeyboardButton(text=SERV)],
    ],
    resize_keyboard=True,
)

W = {"mode": None}  # what the next text message means (single-user bot)

dp = Dispatcher()
dp.message.filter(F.from_user.id == ADMIN_ID)
dp.callback_query.filter(F.from_user.id == ADMIN_ID)


async def home_text():
    cfg = load_cfg()
    svc, s = cfg["service"], cfg["single"]
    lines = [
        "🏠 <b>Home</b>",
        f"Service: {html.escape(svc['name'])}" if svc else "Service: not set",
        f"Single: {html.escape(s['name'])} ${s['price']}" if s else "Single: not set",
        f"Multi: {len(cfg['multi'])} countries",
        f"Status: ▶️ Running ({engine.mode})" if engine.running else "Status: ⏹ Stopped",
    ]
    try:
        b = await api.balance()
        lines.append(f"Balance: ${b['amount']}")
    except ApiError:
        pass
    return "\n".join(lines)


def multi_view(cfg):
    multi = cfg["multi"]
    if multi:
        text = "🌐 <b>Multi List</b>\n" + "\n".join(
            f"• {html.escape(c['name'])} ${c['price']}" for c in multi
        )
    else:
        text = "🌐 <b>Multi List</b>\n(empty)"
    rows, pair = [], []
    for c in multi:
        pair.append((f"🗑 {c['name']}", f"del:{c['id']}"))
        if len(pair) == 2:
            rows.append(pair)
            pair = []
    if pair:
        rows.append(pair)
    rows.append([("➕ Add / Update Country", "add")])
    return text, ikb(*rows)


MULTI_PROMPT = (
    "Send countries with prices, all at once. One line or many lines, both work:\n"
    "<code>Iraq 0.75 Belarus 0.50 Ukraine 0.45</code>\n"
    "A country already in the list gets its price updated."
)


@dp.message(CommandStart())
@dp.message(F.text == HOME)
async def h_home(m: Message):
    W["mode"] = None
    await m.answer(await home_text(), reply_markup=MAIN_KB)


@dp.message(F.text == CLEAR)
async def h_clear(m: Message):
    W["mode"] = None
    cfg = load_cfg()
    cfg["single"], cfg["multi"] = None, []
    save_cfg(cfg)
    await m.answer("🧹 Cleared all countries.", reply_markup=MAIN_KB)


ALLOWED_SERVICES = ("whatsapp", "telegram")


@dp.message(F.text == SERV)
async def h_service(m: Message):
    W["mode"] = None
    try:
        services = await cached("services", 3600, api.services)
    except ApiError as e:
        await m.answer(f"Error: {html.escape(str(e))}")
        return
    active = [s for s in services if s.get("active", True)]
    hits = [s for s in active if s["name"].lower() in ALLOWED_SERVICES]
    if not hits:
        hits = [s for s in active if any(a in s["name"].lower() for a in ALLOWED_SERVICES)]
    if not hits:
        await m.answer("WhatsApp / Telegram not found in the service list.")
        return
    rows = [[(s["name"], f"svc:{s['id']}")] for s in hits[:6]]
    await m.answer("Select a service:", reply_markup=ikb(*rows))


@dp.message(F.text == SCOUNTRY)
async def h_single(m: Message):
    W["mode"] = "single"
    await m.answer("Send: <code>Country price</code>\nExample: <code>Ukraine 0.45</code>")


@dp.message(F.text == MANAGE)
async def h_manage(m: Message):
    W["mode"] = None
    text, markup = multi_view(load_cfg())
    await m.answer(text, reply_markup=markup)


@dp.message(F.text == BAL)
async def h_balance(m: Message):
    W["mode"] = None
    try:
        b = await api.balance()
        await m.answer(f"💳 Balance: <b>${b['amount']}</b>")
    except ApiError as e:
        await m.answer(f"Error: {html.escape(str(e))}")


@dp.message(F.text == HIST)
async def h_history(m: Message):
    W["mode"] = None
    rows = db.execute(
        "SELECT phone, label, price, code, MAX(ts) AS t, COUNT(*) AS n "
        "FROM history GROUP BY phone ORDER BY t DESC LIMIT 20"
    ).fetchall()
    if not rows:
        await m.answer("📊 No OTP received yet.")
        return
    lines = []
    for r in rows:
        line = f"<code>{r['phone']}</code> · {html.escape(r['label'])} · ${r['price']} · 🔑 <code>{html.escape(r['code'] or '')}</code>"
        if r["n"] > 1:
            line += f" (×{r['n']})"
        lines.append(line)
    await m.answer("📊 <b>History</b>\n" + "\n".join(lines))


async def start_engine(m: Message, mode):
    W["mode"] = None
    if engine.running:
        await m.answer("Already running. Press Stop first.")
        return
    cfg = load_cfg()
    svc = cfg["service"]
    if not svc:
        await m.answer("Select a service first (📲 Service).")
        return
    entries = [cfg["single"]] if mode == "single" and cfg["single"] else []
    if mode == "multi":
        entries = cfg["multi"]
    if not entries:
        await m.answer("No country set. Use Single Country or Manage Multi List.")
        return
    targets, skipped = [], []
    try:
        for e in entries:
            cid = await resolve_catalog(e["id"], svc["id"])
            if cid is None:
                skipped.append(e["name"])
            else:
                targets.append({"name": e["name"], "price": e["price"], "catalog_id": cid})
    except ApiError as e:
        await m.answer(f"Error: {html.escape(str(e))}")
        return
    if not targets:
        await m.answer("No product found for these countries with this service.")
        return
    engine.start(mode, targets)
    text = f"▶️ {mode.title()} Auto started: {', '.join(t['name'] for t in targets)}"
    if skipped:
        text += f"\nSkipped (no product): {', '.join(skipped)}"
    await m.answer(text, reply_markup=MAIN_KB)


@dp.message(F.text == SAUTO)
async def h_sauto(m: Message):
    await start_engine(m, "single")


@dp.message(F.text == MAUTO)
async def h_mauto(m: Message):
    await start_engine(m, "multi")


@dp.message(F.text == STOP)
async def h_stop(m: Message):
    W["mode"] = None
    if not engine.running:
        await m.answer("Not running.", reply_markup=MAIN_KB)
        return
    engine.stop()
    await m.answer("⏹ Stopping…", reply_markup=MAIN_KB)
    await engine.drain()
    outbox.send("⏹ Stopped.\n" + stats_text())  # after every number already bought


@dp.message(F.text & ~F.text.startswith("/"))
async def h_text(m: Message):
    mode = W["mode"]
    if mode == "single":
        entries, _ = parse_entries(m.text)
        if not entries:
            await m.answer("Format: <code>Country price</code> (e.g. <code>Ukraine 0.45</code>)")
            return
        name, price = entries[0]
        country, err = await pick_country(name)
        if err:
            await m.answer(f"✖ {html.escape(name)}: {html.escape(err)}")
            return
        cfg = load_cfg()
        cfg["single"] = {"id": country["id"], "name": country["name"], "price": price}
        save_cfg(cfg)
        W["mode"] = None
        await m.answer(f"✅ Single: {country['name']} ${price}", reply_markup=MAIN_KB)
    elif mode == "multi_add":
        entries, errors = parse_entries(m.text)
        cfg = load_cfg()
        saved = 0
        for name, price in entries:
            country, err = await pick_country(name)
            if err:
                errors.append(f"{name} ({err})")
                continue
            cfg["multi"] = [c for c in cfg["multi"] if c["id"] != country["id"]]
            cfg["multi"].append({"id": country["id"], "name": country["name"], "price": price})
            saved += 1
        save_cfg(cfg)
        W["mode"] = None
        text, markup = multi_view(cfg)
        head = f"✅ Saved {saved} {'country' if saved == 1 else 'countries'}\n\n"
        if errors:
            text += "\n\n⚠️ Not saved:\n" + "\n".join(f"• {html.escape(e)}" for e in errors)
        await m.answer(head + text, reply_markup=markup)
    else:
        await m.answer("Use the buttons below.", reply_markup=MAIN_KB)


# ───────────────────────── callbacks ─────────────────────────
@dp.callback_query(F.data.startswith("svc:"))
async def cb_service(cb: CallbackQuery):
    sid = int(cb.data[4:])
    services = await cached("services", 3600, api.services)
    s = next((x for x in services if x["id"] == sid), None)
    if not s:
        await cb.answer("Service not found", show_alert=True)
        return
    cfg = load_cfg()
    cfg["service"] = {"id": s["id"], "name": s["name"]}
    save_cfg(cfg)
    W["mode"] = None
    await cb.answer("Service set")
    await cb.message.edit_text(f"✅ Service: {html.escape(s['name'])}")


@dp.callback_query(F.data == "add")
async def cb_add(cb: CallbackQuery):
    W["mode"] = "multi_add"
    await cb.answer()
    await cb.message.answer(MULTI_PROMPT)


@dp.callback_query(F.data.startswith("del:"))
async def cb_del(cb: CallbackQuery):
    cid = int(cb.data[4:])
    cfg = load_cfg()
    cfg["multi"] = [c for c in cfg["multi"] if c["id"] != cid]
    save_cfg(cfg)
    await cb.answer("Removed")
    text, markup = multi_view(cfg)
    try:
        await cb.message.edit_text(text, reply_markup=markup)
    except TelegramAPIError:
        pass


@dp.callback_query(F.data == "x")
async def cb_noop(cb: CallbackQuery):
    await cb.answer()


@dp.callback_query(F.data.startswith("w:"))
async def cb_waiting(cb: CallbackQuery):
    await cb.answer("Waiting for OTP…")


@dp.callback_query(F.data.startswith("c:"))
async def cb_cancel(cb: CallbackQuery):
    oid = int(cb.data[2:])
    row = get_order_row(oid)
    if row and (row["otps"] or "").strip():
        await cb.answer("Can't cancel after an OTP was received.", show_alert=True)
        return
    try:
        r = await api.cancel(oid)
    except ApiError as e:
        if e.code == "CANCEL_TOO_EARLY":
            wait = await cancel_wait(oid)
            text = f"Cancel available in {wait}" if wait else "Too early to cancel. Try again shortly."
        else:
            text = e.message or e.code
        await cb.answer(text, show_alert=True)
        return
    mark_done(oid)
    refund = (r.get("refund_amount") or {}).get("amount", "?")
    await cb.answer(f"Canceled. Refunded ${refund}", show_alert=True)
    try:
        await cb.message.edit_reply_markup(reply_markup=ikb([("❌ Canceled", "x")]))
    except TelegramAPIError:
        pass


@dp.callback_query(F.data.startswith("a:"))
async def cb_another(cb: CallbackQuery):
    """Another OTP on the same number. Order still active: ask for a resend and wait for the
    next SMS. Order already ended: reactivate the number (charged by the site)."""
    oid = int(cb.data[2:])
    row = get_order_row(oid)
    if not row:
        await cb.answer("Order not found", show_alert=True)
        return
    try:
        o = await api.order(oid)
    except ApiError as e:
        await cb.answer(e.message or e.code, show_alert=True)
        return
    status = o.get("status", "")
    if status in ("ACTIVE", "OTP_RECEIVED"):
        note = "Waiting for the next OTP"
        if o.get("can_resend"):
            try:
                r = await api.resend(oid)
                if r.get("resent"):
                    note = "Resend requested. Waiting for the next OTP"
            except ApiError:
                pass
        db.execute("UPDATE orders SET state='wait' WHERE id=?", (oid,))
        await cb.answer(note)
        try:
            await cb.message.edit_reply_markup(reply_markup=card_kb(oid, "wait"))
        except TelegramAPIError:
            pass
        return
    if status == "COMPLETED" and o.get("can_reactivate"):
        try:
            data = await api.reactivate(oid, uuid.uuid4().hex)
        except ApiError as e:
            await cb.answer(e.message or e.code, show_alert=True)
            return
        orders = data.get("orders", [])
        if not orders:
            await cb.answer("Reactivation failed", show_alert=True)
            return
        no = orders[0]
        nid = no["id"]
        price = (no.get("amount") or {}).get("amount", row["price"])
        save_order(
            nid,
            no.get("phone_number", row["phone"]),
            row["label"],
            row["price"],
            msg_id=row["msg_id"],
            otps=row["otps"] or "",
        )
        mark_done(oid)
        await cb.answer(f"Reactivated · ${price}")
        try:
            await cb.message.edit_reply_markup(reply_markup=card_kb(nid, "wait"))
        except TelegramAPIError:
            pass
        return
    await cb.answer("This number can't receive another OTP.", show_alert=True)


# ───────────────────────── main ─────────────────────────
async def main():
    background = [asyncio.create_task(outbox.worker()), asyncio.create_task(poller())]
    try:
        await bot.send_message(ADMIN_ID, "✅ Bot online", reply_markup=MAIN_KB)
    except TelegramAPIError as e:
        log.warning("could not message admin: %s", e)
    try:
        await dp.start_polling(bot)
    finally:
        engine.stop()
        for t in background:
            t.cancel()
        await api.close()
        await bot.session.close()


if __name__ == "__main__":
    run(main())
