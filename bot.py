import asyncio
import html
import json
import logging
import os
import sqlite3
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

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
    ReplyParameters,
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
MAX_INFLIGHT = int(os.getenv("MAX_INFLIGHT", "30"))  # max parallel create requests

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
        price TEXT, rev INTEGER DEFAULT 0, done INTEGER DEFAULT 0, ts REAL)"""
)


def load_cfg():
    cfg = {"service": None, "single": None, "multi": []}
    row = db.execute("SELECT v FROM kv WHERE k='cfg'").fetchone()
    if row:
        cfg.update(json.loads(row["v"]))
    return cfg


def save_cfg(cfg):
    db.execute("INSERT OR REPLACE INTO kv (k, v) VALUES ('cfg', ?)", (json.dumps(cfg),))


def save_order(oid, phone, label, price):
    db.execute(
        "INSERT OR REPLACE INTO orders (id, phone, label, price, rev, done, ts) "
        "VALUES (?, ?, ?, ?, 0, 0, ?)",
        (oid, phone, label, price, time.time()),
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


def number_text(label, phone, price, oid, status=None):
    s = f"📱 <code>{phone}</code>\n{html.escape(label)} · ${price}\nOrder #{oid}"
    if status:
        s += f"\nStatus: <b>{status}</b>"
    return s


def parse_line(line):
    parts = line.strip().rsplit(None, 1)
    if len(parts) != 2:
        return None
    name, p = parts
    try:
        price = Decimal(p.replace(",", "."))
    except InvalidOperation:
        return None
    if price <= 0:
        return None
    return name.strip(), format(price.normalize(), "f")


async def find_countries(q):
    countries = [c for c in await cached("countries", 3600, api.countries) if c.get("active", True)]
    q = q.strip().lower()
    if q.isdigit():
        return [c for c in countries if c["id"] == int(q)]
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

    def send(self, text, markup=None, reply_order=None, save_for=None):
        self.q.put_nowait(
            {"t": "send", "text": text, "kb": markup, "reply": reply_order, "save": save_for}
        )

    def edit(self, oid, text, markup=None):
        self.q.put_nowait({"t": "edit", "oid": oid, "text": text, "kb": markup})

    async def _do(self, j):
        if j["t"] == "send":
            kwargs = {}
            if j["reply"]:
                row = get_order_row(j["reply"])
                if row and row["msg_id"]:
                    kwargs["reply_parameters"] = ReplyParameters(
                        message_id=row["msg_id"], allow_sending_without_reply=True
                    )
            m = await bot.send_message(ADMIN_ID, j["text"], reply_markup=j["kb"], **kwargs)
            if j["save"]:
                db.execute("UPDATE orders SET msg_id=? WHERE id=?", (m.message_id, j["save"]))
        else:
            row = get_order_row(j["oid"])
            if row and row["msg_id"]:
                await bot.edit_message_text(
                    j["text"], chat_id=ADMIN_ID, message_id=row["msg_id"], reply_markup=j["kb"]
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
        self.last_error = ""

    def start(self, mode, targets):
        self.running = True
        self.mode = mode
        self.targets = targets
        self.stats = Counter()
        self.pause_until = 0.0
        self.last_error = ""
        self.loop_task = asyncio.create_task(self._loop())

    def stop(self):
        self.running = False
        if self.loop_task:
            self.loop_task.cancel()
            self.loop_task = None

    def halt(self, text):
        if self.running:
            self.stop()
            outbox.send(f"{text}\n{stats_text()}")

    async def _loop(self):
        i = 0
        nxt = time.monotonic()
        while self.running:
            now = time.monotonic()
            if now < self.pause_until:
                await asyncio.sleep(self.pause_until - now)
                nxt = time.monotonic()
                continue
            if not self.sem.locked():
                t = self.targets[i % len(self.targets)]
                i += 1
                task = asyncio.create_task(self._buy(t))
                self.tasks.add(task)
                task.add_done_callback(self.tasks.discard)
            nxt += BUY_INTERVAL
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
            outbox.send(
                number_text(t["name"], phone, price, oid),
                ikb([("❌ Cancel", f"c:{oid}")]),
                save_for=oid,
            )

    def _on_error(self, e):
        c = e.code
        if c == "NO_OFFER_AVAILABLE":
            self.stats["no_offer"] += 1
        elif c == "INSUFFICIENT_BALANCE":
            self.halt("⛔ Balance finished. Auto stopped.")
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
    if engine.last_error:
        t += f"\nLast error: {html.escape(engine.last_error)}"
    return t


# ───────────────────────── OTP poller ─────────────────────────
finalizing = set()


async def on_sms(o, row):
    oid = row["id"]
    code, msg = o.get("otp_code"), o.get("otp_message")
    try:
        full = await api.order(oid)
    except ApiError:
        full = {}
    buttons = []
    if full.get("can_finish", True):
        buttons.append(("✅ Finish", f"f:{oid}"))
    if full.get("can_resend"):
        buttons.append(("📨 Resend", f"r:{oid}"))
    text = f"📩 <code>{row['phone']}</code>\n"
    if code:
        text += f"🔑 OTP: <code>{html.escape(str(code))}</code>\n"
    if msg:
        text += html.escape(msg)
    outbox.send(text, ikb(buttons) if buttons else None, reply_order=oid)


async def finalize(row):
    oid = row["id"]
    try:
        o = await api.order(oid)
        status = o.get("status", "")
        if status in ("ACTIVE", "OTP_RECEIVED"):
            return
        mark_done(oid)
        markup = None
        if status == "COMPLETED" and o.get("can_reactivate"):
            markup = ikb([("🔁 Another OTP", f"ra:{oid}")])
        outbox.edit(oid, number_text(row["label"], row["phone"], row["price"], oid, status), markup)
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
                    asyncio.create_task(on_sms(o, row))
            for oid, row in rows.items():
                if oid not in seen and oid not in finalizing and time.time() - row["ts"] > 5:
                    finalizing.add(oid)
                    asyncio.create_task(finalize(row))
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
            f"• {html.escape(c['name'])} ${c['price']} ({c['id']})" for c in multi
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
    try:
        orders = await api.orders(15)
    except ApiError as e:
        await m.answer(f"Error: {html.escape(str(e))}")
        return
    if not orders:
        await m.answer("No orders yet.")
        return
    icons = {"ACTIVE": "🟡", "OTP_RECEIVED": "🟢", "COMPLETED": "✅", "CANCELED": "❌", "EXPIRED": "⌛"}
    lines = [
        f"{icons.get(o['status'], '•')} #{o['id']} <code>{o.get('phone_number', '?')}</code> "
        f"{o['status']} ${(o.get('amount') or {}).get('amount', '?')}"
        for o in orders
    ]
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
    await m.answer("⏹ Stopped.\n" + stats_text(), reply_markup=MAIN_KB)


@dp.message(F.text & ~F.text.startswith("/"))
async def h_text(m: Message):
    mode = W["mode"]
    if mode == "single":
        parsed = parse_line(m.text.splitlines()[0])
        if not parsed:
            await m.answer("Format: <code>Country price</code> (e.g. <code>Ukraine 0.45</code>)")
            return
        country, err = await pick_country(parsed[0])
        if err:
            await m.answer(f"✖ {html.escape(err)}")
            return
        cfg = load_cfg()
        cfg["single"] = {"id": country["id"], "name": country["name"], "price": parsed[1]}
        save_cfg(cfg)
        W["mode"] = None
        await m.answer(f"✅ Single: {country['name']} ${parsed[1]}", reply_markup=MAIN_KB)
    elif mode == "multi_add":
        cfg = load_cfg()
        report = []
        for line in m.text.splitlines():
            if not line.strip():
                continue
            parsed = parse_line(line)
            if not parsed:
                report.append(f"✖ {html.escape(line)} (use: Country price)")
                continue
            country, err = await pick_country(parsed[0])
            if err:
                report.append(f"✖ {html.escape(line)} ({html.escape(err)})")
                continue
            cfg["multi"] = [c for c in cfg["multi"] if c["id"] != country["id"]]
            cfg["multi"].append({"id": country["id"], "name": country["name"], "price": parsed[1]})
            report.append(f"✔ {html.escape(country['name'])} ${parsed[1]}")
        save_cfg(cfg)
        W["mode"] = None
        await m.answer("\n".join(report), reply_markup=MAIN_KB)
        text, markup = multi_view(cfg)
        await m.answer(text, reply_markup=markup)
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
    await cb.message.answer(
        "Send countries, one per line:\n<code>Ukraine 0.45\nTaiwan 0.45</code>\n"
        "(sending an existing country updates its price)"
    )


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


@dp.callback_query(F.data.startswith("c:"))
async def cb_cancel(cb: CallbackQuery):
    oid = int(cb.data[2:])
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
    row = get_order_row(oid)
    if row:
        try:
            await cb.message.edit_text(
                number_text(row["label"], row["phone"], row["price"], oid, "CANCELED")
            )
        except TelegramAPIError:
            pass


@dp.callback_query(F.data.startswith("f:"))
async def cb_finish(cb: CallbackQuery):
    oid = int(cb.data[2:])
    try:
        await api.finish(oid)
    except ApiError as e:
        await cb.answer(e.message or e.code, show_alert=True)
        return
    await cb.answer("Finished")
    markup = None
    try:
        if (await api.order(oid)).get("can_reactivate"):
            markup = ikb([("🔁 Another OTP", f"ra:{oid}")])
    except ApiError:
        pass
    try:
        await cb.message.edit_reply_markup(reply_markup=markup)
    except TelegramAPIError:
        pass


@dp.callback_query(F.data.startswith("r:"))
async def cb_resend(cb: CallbackQuery):
    oid = int(cb.data[2:])
    try:
        r = await api.resend(oid)
    except ApiError as e:
        await cb.answer(e.message or e.code, show_alert=True)
        return
    await cb.answer(
        "SMS resend requested" if r.get("resent") else "This platform does not support resend",
        show_alert=True,
    )


@dp.callback_query(F.data.startswith("ra:"))
async def cb_reactivate_preview(cb: CallbackQuery):
    oid = int(cb.data[3:])
    try:
        cost = await api.reactivate_cost(oid)
    except ApiError as e:
        await cb.answer(e.message or e.code, show_alert=True)
        return
    await cb.answer()
    row = get_order_row(oid)
    phone = row["phone"] if row else "this number"
    await cb.message.answer(
        f"Another OTP on <code>{phone}</code> costs <b>${cost['amount']}</b>.",
        reply_markup=ikb([("✅ Confirm", f"rc:{oid}")]),
    )


@dp.callback_query(F.data.startswith("rc:"))
async def cb_reactivate(cb: CallbackQuery):
    oid = int(cb.data[3:])
    try:
        data = await api.reactivate(oid, uuid.uuid4().hex)
    except ApiError as e:
        await cb.answer(e.message or e.code, show_alert=True)
        return
    await cb.answer("Reactivated")
    old = get_order_row(oid)
    label = old["label"] if old else "Reactivated"
    for o in data.get("orders", []):
        nid = o["id"]
        phone = o.get("phone_number", old["phone"] if old else "?")
        price = (o.get("amount") or {}).get("amount", "?")
        save_order(nid, phone, label, price)
        outbox.send(
            number_text(label, phone, price, nid), ikb([("❌ Cancel", f"c:{nid}")]), save_for=nid
        )
    try:
        await cb.message.edit_reply_markup(reply_markup=None)
    except TelegramAPIError:
        pass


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
