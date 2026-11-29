limport os
import json
import html
import time
import uuid
import asyncio
import logging
from collections import Counter
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass, field, asdict
from decimal import Decimal
from typing import Dict, List
from telegram import Update, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, MessageHandler, CallbackQueryHandler, TypeHandler, ApplicationHandlerStop, filters, ContextTypes
from telegram.error import TimedOut, NetworkError, RetryAfter
from telegram.request import HTTPXRequest

from smscode import ApiError, SMSCode

try:
    from telegram import CopyTextButton
except Exception:
    CopyTextButton = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

BOT_TOKEN = os.environ["BOT_TOKEN"]
SMSCODE_TOKEN = os.environ["SMSCODE_TOKEN"]

# 🔒 Only this Telegram ID can use the bot
_owner = os.getenv("ADMIN_ID") or os.getenv("OWNER_ID")
if not _owner:
    raise SystemExit("ADMIN_ID is not set")
OWNER_ID = int(_owner)
ALLOWED_IDS = {OWNER_ID}

# 📁 Railway Volume path (auto-set by Railway when a Volume is attached)
DATA_DIR = os.getenv("RAILWAY_VOLUME_MOUNT_PATH") or os.getenv("DATA_DIR") or "."
os.makedirs(DATA_DIR, exist_ok=True)
DB_FILE = os.path.join(DATA_DIR, "activations.json")
SETTINGS_FILE = os.path.join(DATA_DIR, "settings.json")

# ============================ ⚙️ TUNING SETTINGS ============================
LOCAL_TZ = timezone(timedelta(hours=6))   # UTC+6

# ⚡ SPEED
SEARCH_DELAY = 0.05
BUY_COOLDOWN = 0.05
NO_BALANCE_RETRY = 2
POLL_INTERVAL = 0.7           # ONE request checks every number (/orders/active)
SINGLE_WORKERS = 3            # parallel buyers in Single Auto
CREATE_RATE = float(os.getenv("CREATE_RATE", "40"))   # max buy requests/second, all workers together (site limit: 50)
DB_KEEP_DAYS = 7              # old records are trimmed to keep the bot light

# 🗑 Auto-delete
NOTIFY_DELETE_SECONDS = 8
PROMPT_DELETE_SECONDS = 120
INFO_DELETE_SECONDS = 30 * 60
NUMBER_MSG_DELETE_SECONDS = 30 * 60
DELETE_USER_MESSAGES = True
# ========================================================================

ALLOWED_SERVICE_NAMES = ("whatsapp", "telegram")

COUNTRY_ALIASES = {
    "usa": "united states", "us": "united states", "america": "united states",
    "uk": "united kingdom", "england": "united kingdom", "britain": "united kingdom",
    "uae": "united arab emirates", "russia": "russian federation",
    "vietnam": "viet nam", "korea": "south korea", "czechia": "czech republic",
    "ivory coast": "cote d'ivoire", "burma": "myanmar", "holland": "netherlands",
}

# ---- button labels ----
BTN_HOME = "🏠 Home"
BTN_CLEAR = "🧹 Clear All"
BTN_SINGLE_AUTO = "▶️ Single Auto"
BTN_MULTI_AUTO = "🌐 Multi Auto"
BTN_STOP = "🛑 Stop"
BTN_SINGLE_COUNTRY = "🌍 Single Country"
BTN_MANAGE = "🌐 Manage Multi List"
BTN_BALANCE = "💳 Balance"
BTN_HISTORY = "📊 History"
BTN_SERVICE = "📲 Service"

ALL_BUTTONS = {
    BTN_HOME, BTN_CLEAR, BTN_SINGLE_AUTO, BTN_MULTI_AUTO, BTN_STOP, BTN_SINGLE_COUNTRY,
    BTN_MANAGE, BTN_BALANCE, BTN_HISTORY, BTN_SERVICE, "/start",
}

CLEARABLE = {"waiting_code", "code_received", "waiting_another_code"}


@dataclass
class UserState:
    country: str = ""
    country_name: str = ""
    service: str = ""            # SMSCode platform id
    service_name: str = ""
    max_price: float = 0.0
    awaiting_input: str = ""
    multi_countries: List[dict] = field(default_factory=list)


# ----------------------------- GLOBAL STATE -----------------------------
auto_runs: Dict[int, dict] = {}
run_counter = 0
act_meta: Dict[str, dict] = {}
info_msgs: Dict[tuple, int] = {}
finalizing = set()
_bg_tasks = set()
api = SMSCode(SMSCODE_TOKEN)

# 💳 balance cache (30s TTL)
_balance_cache = {"val": None, "ts": 0.0}
_balance_lock = asyncio.Lock()


def spawn(coro):
    t = asyncio.create_task(coro)
    _bg_tasks.add(t)
    t.add_done_callback(_bg_tasks.discard)
    return t


def esc(x) -> str:
    return html.escape(str(x))


def _atomic_write(path: str, text: str):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


# ----------------------------- SETTINGS FILE -----------------------------
def load_settings() -> Dict[str, UserState]:
    if not os.path.exists(SETTINGS_FILE):
        return {}
    try:
        with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        known = UserState.__dataclass_fields__
        return {k: UserState(**{a: b for a, b in v.items() if a in known}) for k, v in raw.items()}
    except Exception:
        return {}


def save_settings(data: Dict[str, UserState]):
    try:
        _atomic_write(SETTINGS_FILE, json.dumps({k: asdict(v) for k, v in data.items()}, indent=2))
    except Exception as e:
        log.warning("Settings save error: %s", e)


user_settings: Dict[str, UserState] = load_settings()


def get_state(user_id: int) -> UserState:
    uid = str(user_id)
    if uid not in user_settings:
        user_settings[uid] = UserState()
        save_settings(user_settings)
    return user_settings[uid]


# ----------------------------- CACHE / COUNTRY LOOKUP -----------------------------
_cache = {}


async def cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = await fn()
    _cache[key] = (time.time(), val)
    return val


async def get_countries():
    return [c for c in await cached("countries", 3600, api.countries) if c.get("active", True)]


async def get_services():
    return [s for s in await cached("services", 3600, api.services) if s.get("active", True)]


async def find_country(text: str):
    """-> (id, name, error). Names only; several words are fine."""
    q = " ".join(text.lower().split())
    if not q:
        return None, None, "empty name"
    countries = await get_countries()
    for cand in (q, COUNTRY_ALIASES.get(q)):
        if not cand:
            continue
        exact = [c for c in countries if c["name"].lower() == cand]
        if len(exact) == 1:
            return str(exact[0]["id"]), exact[0]["name"], None
        starts = [c for c in countries if c["name"].lower().startswith(cand)]
        if len(starts) == 1:
            return str(starts[0]["id"]), starts[0]["name"], None
        if len(starts) > 1:
            return None, None, "be more specific: " + ", ".join(c["name"] for c in starts[:5])
        contains = [c for c in countries if cand in c["name"].lower()]
        if len(contains) == 1:
            return str(contains[0]["id"]), contains[0]["name"], None
        if len(contains) > 1:
            return None, None, "be more specific: " + ", ".join(c["name"] for c in contains[:5])
    return None, None, "country not found"


def parse_entries(text: str):
    """'Iraq 0.75 Belarus 0.50' (one line or many) -> ([(name, price)], [errors])."""
    entries, errors, words = [], [], []
    for tok in text.replace("\n", " ").split():
        tok = tok.strip(",;")
        if not tok or tok in ("-", ":", "=", "–", "—", "|"):
            continue
        if not (tok.replace(".", "", 1).replace(",", "", 1).isdigit()):
            words.append(tok)
            continue
        price = Decimal(tok.replace(",", "."))
        if not words:
            errors.append(f"{tok} (no country name before the price)")
        elif price <= 0:
            errors.append(f"{' '.join(words)} (price must be above 0)")
        else:
            entries.append((" ".join(words), float(price)))
        words = []
    if words:
        errors.append(f"{' '.join(words)} (no price)")
    return entries, errors


def fmt_price(p) -> str:
    return format(Decimal(str(p)).normalize(), "f")


# ----------------------------- TIME FORMAT -----------------------------
def parse_iso(s):
    try:
        dt = datetime.fromisoformat(s)
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def fmt_dt(dt: datetime) -> str:
    """e.g. 25 Nov 3:45 PM (local time)"""
    l = dt.astimezone(LOCAL_TZ)
    return f"{l.day} {l.strftime('%b')} {int(l.strftime('%I'))}:{l.strftime('%M %p')}"


def fmt_secs(s) -> str:
    s = max(0, int(s))
    return f"{s // 60}m {s % 60}s" if s >= 60 else f"{s}s"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ----------------------------- DATABASE (non-blocking save) -----------------------------
def prune_db():
    cutoff = datetime.now(timezone.utc) - timedelta(days=DB_KEEP_DAYS)
    keep = []
    for r in DB:
        dt = parse_iso(r.get("created_at", ""))
        if dt is None or dt >= cutoff:
            keep.append(r)
    if len(keep) != len(DB):
        DB[:] = keep


def load_db():
    if os.path.exists(DB_FILE):
        try:
            with open(DB_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return []
    return []


DB: List[dict] = load_db()
prune_db()

_db_flush_scheduled = False
_db_lock = asyncio.Lock()


def _write_db_now():
    try:
        _atomic_write(DB_FILE, json.dumps(DB))
    except Exception as e:
        log.warning("DB save error: %s", e)


async def _flush_db():
    global _db_flush_scheduled
    await asyncio.sleep(0.3)           # batch many updates into one write
    _db_flush_scheduled = False
    prune_db()
    data = json.dumps(DB)
    async with _db_lock:
        try:
            await asyncio.to_thread(_atomic_write, DB_FILE, data)
        except Exception as e:
            log.warning("DB save error: %s", e)


def save_db():
    global _db_flush_scheduled
    if _db_flush_scheduled:
        return
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        _write_db_now()
        return
    _db_flush_scheduled = True
    spawn(_flush_db())


def add_activation(record):
    DB.append(record)
    save_db()


def update_activation(act_id, **kwargs):
    for item in reversed(DB):
        if item.get("id") == act_id:
            item.update(kwargs)
            break
    save_db()


# ----------------------------- SMSCODE API HELPERS -----------------------------
async def get_balance_amount(force=False):
    now = time.time()
    if not force and _balance_cache["val"] is not None and (now - _balance_cache["ts"]) < 30:
        return _balance_cache["val"]
    async with _balance_lock:
        now = time.time()
        if not force and _balance_cache["val"] is not None and (now - _balance_cache["ts"]) < 30:
            return _balance_cache["val"]
        try:
            b = await api.balance()
            val = str(b["amount"])
        except Exception:
            return None
        _balance_cache["val"] = val
        _balance_cache["ts"] = time.time()
        return val


def invalidate_balance():
    _balance_cache["val"] = None
    _balance_cache["ts"] = 0.0


class RateLimiter:
    """Shared by all buyers so the site's 50 requests/second limit is never crossed."""

    def __init__(self, rate: float):
        self.interval = 1.0 / rate
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self):
        async with self._lock:
            now = time.monotonic()
            wait = self._next - now
            if wait > 0:
                await asyncio.sleep(wait)
                now = time.monotonic()
            self._next = max(self._next, now) + self.interval

    def slow_down(self, secs: float):
        self._next = max(self._next, time.monotonic() + secs)


create_limiter = RateLimiter(CREATE_RATE)

_cat_cache = {}


async def resolve_catalog(country_id, platform_id):
    """catalog_product_id for country + service (cached; 'none' is re-checked after 60s)."""
    key = (str(country_id), str(platform_id))
    hit = _cat_cache.get(key)
    now = time.time()
    if hit and (hit[1] is not None or now - hit[0] < 60):
        return hit[1]
    prods = await api.products(int(country_id), int(platform_id))
    cat = None
    if prods:
        pick = next((p for p in prods if p.get("operator_id") is None), prods[0])
        cat = pick["catalog_product_id"]
    _cat_cache[key] = (now, cat)
    return cat


def classify_error(e: ApiError):
    c = e.code
    if c == "NO_OFFER_AVAILABLE" or (c == "PROVIDER_ERROR" and "no numbers" in (e.message or "").lower()):
        return "no_offer", None
    if c == "INSUFFICIENT_BALANCE":
        return "no_balance", None
    if c == "RATE_LIMIT_EXCEEDED" or e.status == 429:
        return "rate", e.retry_after or 5
    if c in ("FX_RATE_UNAVAILABLE", "SERVICE_UNAVAILABLE") or e.status == 503:
        return "rate", e.retry_after or 10
    if c in ("UNAUTHORIZED", "FORBIDDEN", "VALIDATION_ERROR"):
        return "fatal", str(e)
    return "error", str(e)


async def buy_once(service, country_id, max_price):
    """One buy attempt -> (kind, payload): ok / no_offer / no_product / no_balance / rate / fatal / error."""
    try:
        cat = await resolve_catalog(country_id, service)
        if cat is None:
            return "no_product", None
        await create_limiter.acquire()
        data = await api.create(cat, fmt_price(max_price), uuid.uuid4().hex)
    except ApiError as e:
        return classify_error(e)
    orders = data.get("orders") or []
    return ("ok", orders) if orders else ("no_offer", None)


async def cancel_wait(act_id):
    try:
        o = await api.order(int(act_id))
    except Exception:
        return None
    dt = parse_iso(o.get("cancel_available_at") or "")
    if not dt:
        return None
    return fmt_secs((dt - datetime.now(timezone.utc)).total_seconds())


# ----------------------------- MESSAGE HELPERS -----------------------------
async def _delete_later(bot, chat_id, msg_id, delay):
    if delay and delay > 0:
        await asyncio.sleep(delay)
    try:
        await bot.delete_message(chat_id, msg_id)
    except Exception:
        pass


def schedule_delete(bot, chat_id, msg_id, delay):
    if delay is None or delay < 0 or not msg_id:
        return
    spawn(_delete_later(bot, chat_id, msg_id, delay))


async def notify(bot, chat_id, text, delay=NOTIFY_DELETE_SECONDS, markup=None):
    try:
        m = await bot.send_message(chat_id, text, parse_mode="HTML", reply_markup=markup)
        schedule_delete(bot, chat_id, m.message_id, delay)
        return m
    except Exception:
        return None


async def send_info(bot, chat_id, uid, kind, text, markup=None, delay=INFO_DELETE_SECONDS):
    old = info_msgs.pop((uid, kind), None)
    if old:
        schedule_delete(bot, chat_id, old, 0)
    try:
        m = await bot.send_message(chat_id, text, parse_mode="HTML", reply_markup=markup)
    except Exception:
        return None
    info_msgs[(uid, kind)] = m.message_id
    schedule_delete(bot, chat_id, m.message_id, delay)
    return m


# ----------------------------- KEYBOARD -----------------------------
def bottom_keyboard():
    kb = [
        [KeyboardButton(BTN_HOME), KeyboardButton(BTN_CLEAR)],
        [KeyboardButton(BTN_SINGLE_AUTO), KeyboardButton(BTN_MULTI_AUTO), KeyboardButton(BTN_STOP)],
        [KeyboardButton(BTN_SINGLE_COUNTRY), KeyboardButton(BTN_MANAGE)],
        [KeyboardButton(BTN_BALANCE), KeyboardButton(BTN_HISTORY), KeyboardButton(BTN_SERVICE)],
    ]
    try:
        return ReplyKeyboardMarkup(kb, resize_keyboard=True, is_persistent=True)
    except TypeError:
        return ReplyKeyboardMarkup(kb, resize_keyboard=True)


MENU_TEXT = "🤖 <b>SMSCode Bot</b>\nMenu is ready 👇"
menu_anchor: Dict[int, int] = {}


async def send_menu(bot, chat_id):
    try:
        m = await bot.send_message(chat_id, MENU_TEXT, parse_mode="HTML", reply_markup=bottom_keyboard())
    except Exception:
        return
    old = menu_anchor.get(chat_id)
    menu_anchor[chat_id] = m.message_id
    if old:
        schedule_delete(bot, chat_id, old, 0)


def copy_button_inline(code):
    label = f"📋 {str(code)[:24]}"
    if CopyTextButton is not None:
        return InlineKeyboardButton(label, copy_text=CopyTextButton(text=str(code)[:256]))
    return InlineKeyboardButton(label, callback_data=f"copy_{str(code)[:40]}")


# ----------------------------- NUMBER MESSAGE (compact) -----------------------------
def build_number_text(meta: dict) -> str:
    price = f" ${esc(meta['price'])}" if meta.get("price") else ""
    c = f" · {esc(meta['country'])}{price}" if meta.get("country") else ""
    lines = [f"🟢 <code>{esc(meta['number'])}</code>{c}"]
    for code in meta["codes"]:
        lines.append(f"🔑 <code>{esc(code)}</code>")

    state = meta.get("state", "active")
    if state == "cancelled":
        lines.append("❌ Cancelled")
    elif state == "cleared":
        lines.append("🧹 Cleared")
    elif state == "finished":
        lines.append("✅ Done")
    elif state == "expired":
        lines.append("⌛ Expired")
    elif meta.get("waiting"):
        lines.append("⏳ Another OTP...")
    elif not meta["codes"]:
        lines.append("⏳ Waiting...")
    return "\n".join(lines)


def build_number_kb(meta: dict):
    state = meta.get("state", "active")
    rows = []
    copy_btns = [copy_button_inline(code) for code in meta["codes"]]
    for i in range(0, len(copy_btns), 3):
        rows.append(copy_btns[i:i + 3])

    if state == "active":
        if not meta["codes"]:
            rows.append([InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_{meta['id']}")])
        else:
            rows.append([
                InlineKeyboardButton("🔄 Another", callback_data=f"another_{meta['id']}"),
                InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_{meta['id']}"),
            ])
    return InlineKeyboardMarkup(rows) if rows else None


async def _wait_ready(meta, timeout=20):
    ev = meta.get("ready")
    if ev is not None and not ev.is_set():
        try:
            await asyncio.wait_for(ev.wait(), timeout)
        except asyncio.TimeoutError:
            return False
    return True


async def refresh_msg(app, meta: dict):
    """Edits are serialized per number; text is built at the last moment so it is always the latest."""
    if not await _wait_ready(meta):
        return
    if not meta.get("message_id"):
        return
    if meta.get("state") == "cleared":
        return
    lock = meta.get("lock")
    try:
        if lock is not None:
            async with lock:
                await app.bot.edit_message_text(
                    chat_id=meta["chat_id"], message_id=meta["message_id"],
                    text=build_number_text(meta), parse_mode="HTML",
                    reply_markup=build_number_kb(meta),
                )
        else:
            await app.bot.edit_message_text(
                chat_id=meta["chat_id"], message_id=meta["message_id"],
                text=build_number_text(meta), parse_mode="HTML",
                reply_markup=build_number_kb(meta),
            )
    except Exception:
        pass


async def finalize_msg(app, meta: dict, state: str, delete_after):
    meta["state"] = state
    meta["waiting"] = False
    await refresh_msg(app, meta)
    if meta.get("message_id") and delete_after is not None:
        schedule_delete(app.bot, meta["chat_id"], meta["message_id"], delete_after)


def remove_msg(app, meta: dict):
    """Clear All: mark as cleared and delete the chat message right away (no edit)."""
    meta["state"] = "cleared"
    meta["waiting"] = False
    if meta.get("message_id"):
        schedule_delete(app.bot, meta["chat_id"], meta["message_id"], 0)


async def send_number_msg(app, meta: dict):
    """Runs in background so buying never waits for Telegram."""
    for _ in range(4):
        try:
            msg = await app.bot.send_message(
                meta["chat_id"], build_number_text(meta), parse_mode="HTML",
                reply_markup=build_number_kb(meta),
            )
            meta["message_id"] = msg.message_id
            break
        except RetryAfter as e:
            ra = e.retry_after
            ra = ra.total_seconds() if hasattr(ra, "total_seconds") else float(ra)
            await asyncio.sleep(ra + 0.2)
        except Exception:
            await asyncio.sleep(0.5)
    meta["ready"].set()
    if not meta.get("message_id"):
        return
    # cleared while the message was still being sent → remove it now
    if meta.get("state") == "cleared":
        schedule_delete(app.bot, meta["chat_id"], meta["message_id"], 0)
        return
    # something may have changed while the message was being sent
    if meta["codes"] or meta.get("waiting") or meta.get("state") != "active":
        await refresh_msg(app, meta)
    if meta.get("state") != "active":
        schedule_delete(app.bot, meta["chat_id"], meta["message_id"], NUMBER_MSG_DELETE_SECONDS)


async def _forget_meta(act_id, delay):
    await asyncio.sleep(delay)
    act_meta.pop(act_id, None)


# ----------------------------- OTP POLLING (one request for all numbers) -----------------------------
def on_new_code(app, meta: dict, code: str):
    if meta["codes"] and meta["codes"][-1] == code:
        return
    ts = now_iso()
    meta["codes"].append(code)
    meta["times"].append(ts)
    meta["waiting"] = False
    update_activation(
        meta["id"], status="code_received", codes=list(meta["codes"]),
        code_times=list(meta["times"]), received_at=ts,
    )
    spawn(refresh_msg(app, meta))      # don't slow polling down


async def finalize_order(app, key):
    """A number left the active list: find out why and update its message."""
    try:
        meta = act_meta.get(key)
        if not meta or meta.get("state") != "active":
            return
        try:
            o = await api.order(int(key))
        except Exception:
            return
        status = o.get("status", "")
        if status in ("ACTIVE", "OTP_RECEIVED"):
            return
        has = bool(meta["codes"])
        if status == "COMPLETED":
            new_state = "finished"
        elif status == "CANCELED":
            new_state = "finished" if has else "cancelled"
        else:
            new_state = "finished" if has else "expired"
        update_activation(key, status=new_state)
        invalidate_balance()
        await finalize_msg(app, meta, new_state, NUMBER_MSG_DELETE_SECONDS)
    finally:
        finalizing.discard(key)


async def active_poller(app):
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        try:
            tracked = {k: m for k, m in act_meta.items() if m.get("state") == "active"}
            if not tracked:
                continue
            active = await api.active()
            seen = set()
            for o in active:
                key = str(o["id"])
                seen.add(key)
                meta = tracked.get(key)
                if not meta:
                    continue
                rev = o.get("sms_revision") or 0
                if rev > meta.get("rev", 0):
                    meta["rev"] = rev
                    code = o.get("otp_code") or (o.get("otp_message") or "")[:150].replace("\n", " ")
                    if code:
                        on_new_code(app, meta, str(code))
            for key, meta in tracked.items():
                if key not in seen and key not in finalizing and time.time() - meta["created"] > 5:
                    finalizing.add(key)
                    spawn(finalize_order(app, key))
        except asyncio.CancelledError:
            raise
        except ApiError as e:
            if e.status == 429:
                await asyncio.sleep(e.retry_after or 5)
        except Exception:
            log.exception("poller error")


# ----------------------------- BUYING -----------------------------
async def process_purchase(app, chat_id, order, country_name, max_price, service):
    act_id = str(order["id"])
    raw_number = str(order.get("phone_number") or "").strip()
    number = raw_number if raw_number.startswith("+") else f"+{raw_number}"
    price = (order.get("amount") or {}).get("amount") or f"≤{max_price}"

    invalidate_balance()

    add_activation({
        "id": act_id, "number": number, "country": country_name,
        "service": service, "price": price, "status": "waiting_code",
        "codes": [], "code_times": [], "created_at": now_iso(),
    })

    meta = {
        "id": act_id, "number": number, "price": price, "country": country_name,
        "codes": [], "times": [], "waiting": False, "state": "active",
        "chat_id": chat_id, "message_id": None, "rev": 0, "created": time.time(),
        "ready": asyncio.Event(), "lock": asyncio.Lock(),
    }
    act_meta[act_id] = meta
    # ⚡ the poller sees the number right away; the Telegram message is sent in the background
    spawn(send_number_msg(app, meta))
    spawn(_forget_meta(act_id, 60 * 60))
    return True


def is_current(uid, run_id) -> bool:
    run = auto_runs.get(uid)
    return bool(run and run["id"] == run_id)


def is_waiting_balance(run) -> bool:
    return bool(run and run["workers"] and run["nobal"] >= run["workers"])


# Balance handling is silent: a buyer that can't afford waits and retries by itself, no messages.
def mark_no_balance(run, key):
    if run:
        run["nobal"].add(key)


def mark_balance_ok(run, key):
    if run:
        run["nobal"].discard(key)


async def stop_fatal(app, uid, chat_id, run_id, res):
    if is_current(uid, run_id):
        auto_runs.pop(uid, None)
        await notify(app.bot, chat_id, f"🛑 <b>Auto stopped:</b> <code>{esc(res)}</code>", delay=60)


async def handle_result(app, uid, chat_id, run_id, key, kind, payload, name, max_price, service):
    """Returns seconds to sleep before the next attempt, or None when this buyer must stop."""
    run = auto_runs.get(uid)
    if kind == "ok":
        mark_balance_ok(run, key)
        for order in payload:
            await process_purchase(app, chat_id, order, name, max_price, service)
        return BUY_COOLDOWN
    if kind == "no_offer":
        mark_balance_ok(run, key)
        return SEARCH_DELAY
    if kind == "no_product":
        mark_balance_ok(run, key)
        return 5
    if kind == "no_balance":
        mark_no_balance(run, key)
        return NO_BALANCE_RETRY
    if kind == "rate":
        create_limiter.slow_down(payload)
        return payload
    if kind == "fatal":
        await stop_fatal(app, uid, chat_id, run_id, payload)
        return None
    return 0.5          # temporary error


def _worker_done(uid, run_id, key):
    run = auto_runs.get(uid)
    if run and run["id"] == run_id:
        run["workers"].discard(key)
        run["nobal"].discard(key)


# ----------------------------- SINGLE AUTO (parallel workers) -----------------------------
async def auto_loop(app, user_id, chat_id, run_id, widx):
    key = f"s{widx}"
    run = auto_runs.get(user_id)
    if run:
        run["workers"].add(key)
    if widx:
        await asyncio.sleep(widx * 0.08)     # spread workers so requests are evenly spaced
    try:
        while is_current(user_id, run_id):
            try:
                st = get_state(user_id)
                if st.max_price <= 0 or not st.country or not st.service:
                    if is_current(user_id, run_id):
                        auto_runs.pop(user_id, None)
                        await notify(app.bot, chat_id, "⚠️ <b>Set a Single Country and Service first!</b>\nExample: <code>Colombia 0.35</code>", delay=20)
                    return
                kind, payload = await buy_once(st.service, st.country, st.max_price)
                delay = await handle_result(app, user_id, chat_id, run_id, key, kind, payload,
                                            st.country_name, st.max_price, st.service)
                if delay is None:
                    return
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                return
            except Exception:
                log.exception("single worker error")
                await asyncio.sleep(1)
    finally:
        _worker_done(user_id, run_id, key)


# ----------------------------- MULTI AUTO (one worker per country) -----------------------------
async def multi_worker(app, uid, chat_id, run_id, cid):
    run = auto_runs.get(uid)
    if run:
        run["workers"].add(cid)
    try:
        while is_current(uid, run_id):
            try:
                st = get_state(uid)
                c = next((x for x in st.multi_countries if str(x["id"]) == cid), None)
                if c is None or not st.service:
                    return                                   # country removed from list
                kind, payload = await buy_once(st.service, c["id"], c["max_price"])
                delay = await handle_result(app, uid, chat_id, run_id, cid, kind, payload,
                                            c["name"], c["max_price"], st.service)
                if delay is None:
                    return
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                return
            except Exception:
                log.exception("multi worker error")
                await asyncio.sleep(1)
    finally:
        _worker_done(uid, run_id, cid)


async def multi_supervisor(app, uid, chat_id, run_id):
    """Keeps one independent worker per country; picks up list changes live."""
    workers: Dict[str, asyncio.Task] = {}
    while is_current(uid, run_id):
        try:
            st = get_state(uid)
            if not st.multi_countries:
                if is_current(uid, run_id):
                    auto_runs.pop(uid, None)
                    await notify(app.bot, chat_id, "⚠️ <b>Multi List is empty!</b> Add countries first.", delay=20)
                break
            for c in list(st.multi_countries):
                cid = str(c["id"])
                t = workers.get(cid)
                if t is None or t.done():
                    workers[cid] = spawn(multi_worker(app, uid, chat_id, run_id, cid))
        except Exception:
            pass
        await asyncio.sleep(1)
    # workers exit by themselves (never cancel mid-purchase)


def start_auto(app, uid, chat_id, mode):
    global run_counter
    run_counter += 1
    run_id = run_counter
    auto_runs[uid] = {"mode": mode, "id": run_id, "workers": set(), "nobal": set()}
    if mode == "single":
        for i in range(SINGLE_WORKERS):
            spawn(auto_loop(app, uid, chat_id, run_id, i))
    else:
        spawn(multi_supervisor(app, uid, chat_id, run_id))


# ----------------------------- HISTORY (daily, per number) -----------------------------
def todays_numbers():
    """Numbers that received at least one OTP today (00:00 → 23:59, UTC+6).
    Each number counts ONCE no matter how many OTPs it got."""
    now_local = datetime.now(LOCAL_TZ)
    start = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)
    out = []
    for rec in DB:
        codes = rec.get("codes") or []
        times = rec.get("code_times") or []
        items = []
        for i, code in enumerate(codes):
            ts = times[i] if i < len(times) else (rec.get("received_at") or rec.get("created_at"))
            dt = parse_iso(ts) if ts else None
            if dt and start <= dt.astimezone(LOCAL_TZ) < end:
                items.append((dt, code))
        if items:
            items.sort(key=lambda x: x[0])
            out.append((items[-1][0], rec, items))
    out.sort(key=lambda x: x[0], reverse=True)
    return out, start


async def show_history(app, uid, chat_id):
    entries, start = todays_numbers()
    day_label = f"{start.strftime('%a')}, {start.day} {start.strftime('%b %Y')}"
    head = f"📊 <b>History</b> · {esc(day_label)}\n"

    if not entries:
        await send_info(app.bot, chat_id, uid, "history", head + "❌ No OTP today yet.")
        return

    counts = Counter((rec.get("country") or "?") for _, rec, _ in entries)
    ctext = " • ".join(f"{esc(n)} <b>{c}</b>" for n, c in counts.most_common())
    header = f"{head}📞 Total: <b>{len(entries)}</b>\n🌍 {ctext}\n━━━━━━━━━━\n"

    blocks = []
    for idx, (_, rec, items) in enumerate(entries, 1):
        b = f"{idx}. <code>{esc(rec.get('number'))}</code> 💰{esc(rec.get('price'))}\n"
        for dt, code in items:
            b += f"   🔑 <code>{esc(code)}</code> 🕒 {fmt_dt(dt)}\n"
        blocks.append(b)

    chunks, cur = [], header
    for b in blocks:
        if len(cur) + len(b) > 3800:
            chunks.append(cur)
            cur = ""
        cur += b
    chunks.append(cur)

    old = info_msgs.pop((uid, "history"), None)
    if old:
        schedule_delete(app.bot, chat_id, old, 0)
    for n, chunk in enumerate(chunks):
        try:
            m = await app.bot.send_message(chat_id, chunk, parse_mode="HTML")
            schedule_delete(app.bot, chat_id, m.message_id, INFO_DELETE_SECONDS)
            if n == 0:
                info_msgs[(uid, "history")] = m.message_id
        except Exception:
            pass


# ----------------------------- HOME (compact) -----------------------------
async def build_dashboard(uid) -> str:
    st = get_state(uid)
    run = auto_runs.get(uid)
    if is_waiting_balance(run):
        status = "🟡 Waiting balance"
    elif run and run["mode"] == "single":
        status = "🟢 Single Auto"
    elif run and run["mode"] == "multi":
        status = "🔵 Multi Auto"
    else:
        status = "🔴 Stopped"

    balance = await get_balance_amount() or "N/A"

    live = sum(1 for m in act_meta.values() if m.get("state") == "active")
    numbers_today = len(todays_numbers()[0])

    price_disp = "Not Set" if st.max_price == 0 else f"${fmt_price(st.max_price)}"
    service_disp = st.service_name or "Not Set"
    single_name = st.country_name or "Not Set"

    lines = [
        f"🤖 <b>Dashboard</b> · {status}",
        f"💳 <code>${esc(balance)}</code> · 📲 <code>{esc(service_disp)}</code> · 📦 <code>{live}</code> live · 📞 <code>{numbers_today}</code> today",
        f"🌍 <b>{esc(single_name)}</b> · <code>{esc(price_disp)}</code>",
        f"🌐 <b>Multi ({len(st.multi_countries)})</b>",
    ]
    if st.multi_countries:
        for c in st.multi_countries:
            lines.append(f"• {esc(c['name'])} <code>${esc(fmt_price(c['max_price']))}</code>")
    else:
        lines.append("• (empty)")
    return "\n".join(lines)


async def show_home(app, uid, chat_id):
    st = get_state(uid)
    st.awaiting_input = ""
    save_settings(user_settings)
    text = await build_dashboard(uid)
    await send_info(app.bot, chat_id, uid, "home", text)


# ----------------------------- MULTI LIST -----------------------------
def build_manage_view(uid):
    st = get_state(uid)
    text = "🌐 <b>Multi List</b>\n"
    kb = []
    if not st.multi_countries:
        text += "❌ Empty!\n"
    else:
        del_row = []
        for c in st.multi_countries:
            text += f"• <b>{esc(c['name'])}</b> <code>${esc(fmt_price(c['max_price']))}</code>\n"
            del_row.append(InlineKeyboardButton(f"🗑 {c['name']}", callback_data=f"del_multi_{c['id']}"))
            if len(del_row) == 2:
                kb.append(del_row)
                del_row = []
        if del_row:
            kb.append(del_row)
    kb.append([InlineKeyboardButton("➕ Add / Update Country", callback_data="prompt_add_multi")])
    return text, InlineKeyboardMarkup(kb)


async def show_manage_multi_menu(app, uid, chat_id, query=None):
    text, markup = build_manage_view(uid)
    if query is not None:
        try:
            await query.edit_message_text(text, parse_mode="HTML", reply_markup=markup)
        except Exception:
            pass
    else:
        await send_info(app.bot, chat_id, uid, "manage", text, markup=markup)


ADD_FORMAT_HELP = (
    "<code>Country Price</code>  (many at once is fine)\n\n"
    "Examples:\n"
    "• <code>Argentina 0.35</code>\n"
    "• <code>Iraq 0.75 Belarus 0.50 Ukraine 0.45</code>\n"
    "• <code>South Africa 0.40</code>\n"
    "Same country again = price updated."
)


# ----------------------------- SERVICE PICKER -----------------------------
async def show_service_picker(app, uid, chat_id):
    st = get_state(uid)
    try:
        services = await get_services()
    except ApiError as e:
        await notify(app.bot, chat_id, f"⚠️ <code>{esc(e)}</code>", delay=20)
        return
    hits = [s for s in services if s["name"].lower() in ALLOWED_SERVICE_NAMES]
    if not hits:
        hits = [s for s in services if any(a in s["name"].lower() for a in ALLOWED_SERVICE_NAMES)]
    if not hits:
        await notify(app.bot, chat_id, "⚠️ WhatsApp / Telegram not found in the service list.", delay=20)
        return
    rows = [[InlineKeyboardButton(s["name"], callback_data=f"svc_{s['id']}")] for s in hits[:6]]
    cur = f"\nCurrent: <b>{esc(st.service_name)}</b>" if st.service_name else ""
    await send_info(app.bot, chat_id, uid, "service", f"📲 <b>Select a service</b>{cur}",
                    markup=InlineKeyboardMarkup(rows), delay=PROMPT_DELETE_SECONDS)


# ----------------------------- Clear All -----------------------------
async def ask_clear_confirm(app, uid, chat_id):
    markup = InlineKeyboardMarkup([[
        InlineKeyboardButton("✅ Yes", callback_data="clear_yes"),
        InlineKeyboardButton("❌ No", callback_data="clear_no"),
    ]])
    await send_info(
        app.bot, chat_id, uid, "clear_confirm",
        "🧹 <b>Clear all active numbers?</b>\nThis will also stop Auto.",
        markup=markup, delay=60,
    )


async def clear_all(app, uid, chat_id):
    auto_runs.pop(uid, None)            # Clear All always stops Auto

    targets = [r for r in DB if r.get("status") in CLEARABLE]
    sem = asyncio.Semaphore(10)

    async def one(rec):
        has = bool(rec.get("codes"))
        async with sem:
            try:
                oid = int(rec["id"])
                if has:
                    await api.finish(oid)
                else:
                    await api.cancel(oid)
                return rec, has, None
            except ApiError as e:
                return rec, has, e
            except Exception as e:
                return rec, has, ApiError("ERROR", str(e))

    results = await asyncio.gather(*[one(r) for r in targets]) if targets else []

    cancelled = finished = failed = 0
    for rec, has, err in results:
        act_id = rec["id"]
        if err is not None and err.code == "CANCEL_TOO_EARLY":
            failed += 1
            continue
        if err is not None:
            update_activation(act_id, status="finished" if has else "expired")   # already over on the site
        elif has:
            finished += 1
            update_activation(act_id, status="finished")
        else:
            cancelled += 1
            update_activation(act_id, status="cancelled")
        meta = act_meta.get(act_id)
        if meta:
            remove_msg(app, meta)       # message disappears from the chat
    invalidate_balance()

    if not targets:
        text = "🧹 No active numbers to clear.\n🛑 Auto stopped."
    else:
        text = (
            "🧹 <b>Clear complete!</b>\n"
            f"❌ Cancelled: <b>{cancelled}</b>\n"
            f"✅ Finished (had OTP): <b>{finished}</b>"
        )
        if failed:
            text += f"\n⏳ <b>{failed}</b> could not be cancelled yet (too new). Press Clear again in a moment."
        text += "\n🛑 Auto stopped."
    await notify(app.bot, chat_id, text, delay=20)


# ----------------------------- INLINE BUTTON HANDLER -----------------------------
async def handle_inline_buttons(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data or ""
    app = context.application
    uid = query.from_user.id

    if data == "clear_yes":
        await query.answer("🧹 Clearing...")
        chat_id = query.message.chat_id if query.message else uid
        if query.message:
            schedule_delete(app.bot, chat_id, query.message.message_id, 0)
        info_msgs.pop((uid, "clear_confirm"), None)
        await clear_all(app, uid, chat_id)

    elif data == "clear_no":
        await query.answer("Cancelled")
        info_msgs.pop((uid, "clear_confirm"), None)
        if query.message:
            schedule_delete(app.bot, query.message.chat_id, query.message.message_id, 0)

    elif data.startswith("cancel_"):
        act_id = data.split("_", 1)[1]
        meta = act_meta.get(act_id)
        has_code = bool(meta and meta["codes"])
        try:
            if has_code:
                await api.finish(int(act_id))
            else:
                await api.cancel(int(act_id))
        except ApiError as e:
            if e.code == "CANCEL_TOO_EARLY":
                wait = await cancel_wait(act_id)
                msg = f"⏳ Cancel available in {wait}" if wait else "⏳ Too new, try Cancel again in a moment."
                await query.answer(msg, show_alert=True)
            else:
                await query.answer(f"⚠️ {(e.message or e.code)[:150]}", show_alert=True)
            return
        await query.answer()          # silent: the card itself changes to Cancelled / Done
        invalidate_balance()
        update_activation(act_id, status="finished" if has_code else "cancelled")
        if meta:
            await finalize_msg(app, meta, "finished" if has_code else "cancelled", 30)
        else:
            try:
                await query.edit_message_text("✅ <b>Done</b>" if has_code else "❌ <b>Cancelled</b>", parse_mode="HTML")
                if query.message:
                    schedule_delete(app.bot, query.message.chat_id, query.message.message_id, 30)
            except Exception:
                pass

    elif data.startswith("another_"):
        act_id = data.split("_", 1)[1]
        meta = act_meta.get(act_id)
        try:
            o = await api.order(int(act_id))
        except ApiError as e:
            await query.answer(f"⚠️ {(e.message or e.code)[:150]}", show_alert=True)
            return
        if o.get("status") in ("ACTIVE", "OTP_RECEIVED"):
            if o.get("can_resend"):
                try:
                    await api.resend(int(act_id))          # ask the platform to send again
                except ApiError:
                    pass
            await query.answer("🔄 Waiting for another OTP...")
            update_activation(act_id, status="waiting_another_code")
            if meta:
                meta["waiting"] = True
                await refresh_msg(app, meta)
        else:
            await query.answer("⌛ This number is no longer active.", show_alert=True)

    elif data.startswith("copy_"):
        code = data.split("_", 1)[1]
        await query.answer("Code sent below, tap it to copy ✅")
        if query.message:
            await notify(app.bot, query.message.chat_id, f"🔑 <code>{esc(code)}</code>", delay=60)

    elif data.startswith("svc_"):
        sid = data.split("_", 1)[1]
        try:
            services = await get_services()
        except ApiError:
            services = []
        s = next((x for x in services if str(x["id"]) == sid), None)
        if not s:
            await query.answer("Service not found", show_alert=True)
            return
        st = get_state(uid)
        st.service, st.service_name = str(s["id"]), s["name"]
        save_settings(user_settings)
        await query.answer("✅ Service set")
        chat_id = query.message.chat_id if query.message else uid
        if query.message:
            schedule_delete(app.bot, chat_id, query.message.message_id, 0)
        info_msgs.pop((uid, "service"), None)
        await notify(app.bot, chat_id, f"✅ <b>Service set to:</b> <code>{esc(s['name'])}</code>")

    elif data == "prompt_add_multi":
        await query.answer()
        st = get_state(uid)
        st.awaiting_input = "add_multi"
        save_settings(user_settings)
        if query.message:
            await notify(
                app.bot, query.message.chat_id,
                "➕ <b>To ADD / UPDATE countries, send:</b>\n" + ADD_FORMAT_HELP,
                delay=PROMPT_DELETE_SECONDS, markup=None,
            )

    elif data.startswith("del_multi_"):
        await query.answer()
        c_id = data.split("_")[2]
        st = get_state(uid)
        st.multi_countries = [c for c in st.multi_countries if str(c["id"]) != str(c_id)]
        save_settings(user_settings)
        await show_manage_multi_menu(app, uid, query.message.chat_id if query.message else None, query=query)

    else:
        await query.answer()


# ----------------------------- BOTTOM BUTTON / TEXT HANDLER -----------------------------
async def handle_bottom_buttons(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    text = (msg.text or "").strip()
    uid = update.effective_user.id
    cid = update.effective_chat.id
    app = context.application
    st = get_state(uid)

    if DELETE_USER_MESSAGES:
        schedule_delete(app.bot, cid, msg.message_id, 0)

    if text in ALL_BUTTONS:
        if text not in (BTN_MANAGE, BTN_SINGLE_COUNTRY):
            st.awaiting_input = ""
            save_settings(user_settings)

    elif st.awaiting_input:
        mode = st.awaiting_input

        if mode == "single_country":
            entries, errors = parse_entries(text)
            if entries:
                name, price = entries[0]
                cid_code, cname, err = await find_country(name)
                if cid_code:
                    st.country, st.country_name, st.max_price = cid_code, cname, price
                    st.awaiting_input = ""
                    save_settings(user_settings)
                    await notify(
                        app.bot, cid,
                        f"✅ <b>Single Country saved</b>\n🌍 <code>{esc(cname)}</code>\n💰 <code>${fmt_price(price)}</code>",
                    )
                else:
                    await notify(app.bot, cid, f"❌ <code>{esc(name)}</code>: {esc(err)}", delay=30)
            else:
                await notify(app.bot, cid, "❌ <b>Invalid format!</b> Send:\n" + ADD_FORMAT_HELP, delay=30)
            return

        elif mode == "add_multi":
            entries, errors = parse_entries(text)
            saved = []
            for name, price in entries:
                cid_code, cname, err = await find_country(name)
                if not cid_code:
                    errors.append(f"{name} ({err})")
                    continue
                st.multi_countries = [c for c in st.multi_countries if str(c["id"]) != cid_code]
                st.multi_countries.append({"id": cid_code, "name": cname, "max_price": price})
                saved.append(f"{cname} ${fmt_price(price)}")
            if saved:
                st.awaiting_input = ""
            save_settings(user_settings)
            if saved:
                await notify(app.bot, cid, f"✅ <b>Saved {len(saved)}:</b>\n" + "\n".join(f"• {esc(s)}" for s in saved), delay=15)
                await show_manage_multi_menu(app, uid, cid)
            if errors or not saved:
                bad = "\n".join(f"• {esc(e)}" for e in errors) if errors else ""
                await notify(app.bot, cid, "❌ <b>Not saved:</b>\n" + bad + "\n\n" + ADD_FORMAT_HELP, delay=30)
            return

    if text == BTN_HOME or text == "/start":
        await show_home(app, uid, cid)

    elif text == BTN_SINGLE_AUTO:
        if not st.service:
            await notify(app.bot, cid, "⚠️ Select a <b>📲 Service</b> first.", delay=20)
        elif st.max_price <= 0 or not st.country:
            await notify(
                app.bot, cid,
                "⚠️ Set <b>🌍 Single Country</b> first (country + price).\nExample: <code>Colombia 0.35</code>",
                delay=20,
            )
        else:
            start_auto(app, uid, cid, "single")
            await notify(app.bot, cid, f"🚀 <b>Single Auto started!</b> 🌍 {esc(st.country_name)}")

    elif text == BTN_MULTI_AUTO:
        if not st.service:
            await notify(app.bot, cid, "⚠️ Select a <b>📲 Service</b> first.", delay=20)
        elif not st.multi_countries:
            await notify(app.bot, cid, "⚠️ <b>Multi List is empty!</b> Add countries in <b>🌐 Manage Multi List</b> first.", delay=20)
        else:
            start_auto(app, uid, cid, "multi")
            await notify(app.bot, cid, f"🚀 <b>Multi Auto started!</b> 🌐 {len(st.multi_countries)} countries in parallel")

    elif text == BTN_STOP:
        auto_runs.pop(uid, None)
        await notify(app.bot, cid, "🛑 <b>Auto search stopped.</b>")

    elif text == BTN_CLEAR:
        await ask_clear_confirm(app, uid, cid)

    elif text == BTN_MANAGE:
        st.awaiting_input = "add_multi"
        save_settings(user_settings)
        await show_manage_multi_menu(app, uid, cid)

    elif text == BTN_SINGLE_COUNTRY:
        st.awaiting_input = "single_country"
        save_settings(user_settings)
        cur_price = "Not Set" if st.max_price == 0 else f"${fmt_price(st.max_price)}"
        await notify(
            app.bot, cid,
            "🌍 <b>Set Single Country, send:</b>\n" + ADD_FORMAT_HELP +
            f"\n\n📌 <b>Current:</b> {esc(st.country_name or 'Not Set')} | {esc(cur_price)}",
            delay=PROMPT_DELETE_SECONDS,
        )

    elif text == BTN_SERVICE:
        await show_service_picker(app, uid, cid)

    elif text == BTN_BALANCE:
        bal = await get_balance_amount(force=True)
        if bal is not None:
            await notify(app.bot, cid, f"💳 <b>Your Balance:</b> <code>${esc(bal)}</code>", delay=60)
        else:
            await notify(app.bot, cid, "⚠️ Could not read the balance right now.", delay=20)

    elif text == BTN_HISTORY:
        await show_history(app, uid, cid)


# ----------------------------- /start -----------------------------
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if DELETE_USER_MESSAGES and update.message:
        schedule_delete(context.application.bot, update.effective_chat.id, update.message.message_id, 0)
    await send_menu(context.application.bot, update.effective_chat.id)
    await show_home(context.application, update.effective_user.id, update.effective_chat.id)


async def access_guard(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if user is None or user.id not in ALLOWED_IDS:
        if update.callback_query:
            try:
                await update.callback_query.answer()
            except Exception:
                pass
        raise ApplicationHandlerStop


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    if isinstance(context.error, (NetworkError, TimedOut)):
        pass
    else:
        log.warning("Update %s caused error %s", update, context.error)


async def post_init(application):
    await send_menu(application.bot, OWNER_ID)
    spawn(active_poller(application))


async def shutdown(application):
    try:
        await api.close()
    except Exception:
        pass
    _write_db_now()


def main():
    t_request = HTTPXRequest(
        connection_pool_size=64,
        connect_timeout=30.0, read_timeout=30.0, write_timeout=30.0, pool_timeout=30.0,
    )
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .request(t_request)
        .concurrent_updates(True)
        .post_init(post_init)
        .post_shutdown(shutdown)
        .build()
    )

    app.add_handler(TypeHandler(Update, access_guard), group=-1)
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CallbackQueryHandler(handle_inline_buttons))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_bottom_buttons))
    app.add_error_handler(error_handler)

    log.info("🤖 Bot running")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
