"""
Escrow (ضمانت معامله) Telegram bot - MVP
aiogram 3.x + PostgreSQL (Neon) با asyncpg

جریان: ساخت معامله -> قبول خریدار -> واریز و ارسال رسید -> تأیید ادمین ->
تحویل توسط فروشنده -> تأیید/اختلاف توسط خریدار -> تسویه دستی توسط ادمین

نکته: در این نسخه پول دست ادمین (خودت) می‌مونه و تأیید واریز / تسویه دستی انجام می‌شه.
این برای شروع و مبلغ‌های کم عمداً انتخاب شده؛ ایمن‌تر از خودکارسازی ناقصه.
"""
import asyncio
import csv
import html
import io
import logging
import math
import os
import random
import re
import secrets
import time
from datetime import datetime, timedelta
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

try:
    from PIL import Image, ImageDraw, ImageFont
except ImportError:  # اگه Pillow نصب نباشه، کارت اعتبار به‌صورت متنی ارسال می‌شه
    Image = ImageDraw = ImageFont = None

import asyncpg
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ContentType, ParseMode
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command, CommandObject, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BotCommand,
    BotCommandScopeChat,
    BotCommandScopeDefault,
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    MenuButtonCommands,
    Message,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder

# ----------------------------- تنظیمات -----------------------------
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}
DATABASE_URL = os.getenv("DATABASE_URL", "")  # connection string از داشبورد Neon
PROXY = os.getenv("PROXY") or None            # مثلا socks5://127.0.0.1:1080 (روی Railway لازم نیست)
FEE_PERCENT = float(os.getenv("FEE_PERCENT", "3"))
MIN_AMOUNT = int(os.getenv("MIN_AMOUNT", "100000"))                 # تومان
NEW_SELLER_LIMIT = int(os.getenv("NEW_SELLER_LIMIT", "1000000"))    # سقف فروشنده جدید
NEW_SELLER_DEALS = int(os.getenv("NEW_SELLER_DEALS", "3"))          # بعد از چند معامله موفق سقف برداشته شه
REVIEW_HOURS = int(os.getenv("REVIEW_HOURS", "72"))                 # مهلت بررسی خریدار
PAY_INFO = os.getenv("PAY_INFO", "شماره کارت: 6037-XXXX-XXXX-XXXX\nبه نام: ...")

EXPORT_HOUR = int(os.getenv("EXPORT_HOUR", "2"))   # ساعت ارسال خروجی روزانه (به وقت ایران)
TZ = ZoneInfo("Asia/Tehran")
CHANNEL = os.getenv("REQUIRED_CHANNEL", "@amanatdarr")  # کانال عضویت اجباری؛ خالی = غیرفعال
CHANNEL_URL = f"https://t.me/{CHANNEL.lstrip('@')}"
# ویترین فروشنده‌ها و جایگاه ویژه (پولی)
VIP_PRICE = int(os.getenv("VIP_PRICE", "500000"))            # تومان برای هر دوره
VIP_DAYS = int(os.getenv("VIP_DAYS", "30"))                  # طول هر دوره
VIP_SLOTS = int(os.getenv("VIP_SLOTS", "5"))                 # حداکثر جایگاه ویژه‌ی همزمان
VIP_MIN_DEALS = int(os.getenv("VIP_MIN_DEALS", "3"))         # حداقل فروش موفق برای خرید جایگاه
SHOWCASE_MIN_DEALS = int(os.getenv("SHOWCASE_MIN_DEALS", "1"))  # حداقل فروش موفق برای دیده‌شدن در ویترین

logging.basicConfig(level=logging.INFO)
router = Router()

# ------------------------------ دیتابیس ------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    id BIGINT PRIMARY KEY,
    username TEXT,
    name TEXT,
    deals_done INTEGER NOT NULL DEFAULT 0,
    rating_sum INTEGER NOT NULL DEFAULT 0,
    rating_count INTEGER NOT NULL DEFAULT 0,
    banned INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS deals(
    id BIGSERIAL PRIMARY KEY,
    seller_id BIGINT NOT NULL,
    buyer_id BIGINT,
    title TEXT NOT NULL,
    amount BIGINT NOT NULL,
    fee BIGINT NOT NULL,
    payout_info TEXT,
    status TEXT NOT NULL,
    dispute_reason TEXT,
    created_at BIGINT,
    delivered_at BIGINT,
    reminded INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS meta(
    key TEXT PRIMARY KEY,
    value TEXT
);
ALTER TABLE deals ADD COLUMN IF NOT EXISTS completed_at BIGINT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS joined_at BIGINT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS featured_until BIGINT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS public_code TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS shop_desc TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS users_public_code_idx ON users(public_code);
ALTER TABLE users ADD COLUMN IF NOT EXISTS ads_off INTEGER NOT NULL DEFAULT 0;
ALTER TABLE deals ALTER COLUMN seller_id DROP NOT NULL;
CREATE TABLE IF NOT EXISTS deal_msgs(
    id BIGSERIAL PRIMARY KEY,
    deal_id BIGINT NOT NULL,
    from_id BIGINT NOT NULL,
    kind TEXT NOT NULL,
    chat_id BIGINT,
    msg_id BIGINT,
    text TEXT,
    created_at BIGINT
);
ALTER TABLE deal_msgs ADD COLUMN IF NOT EXISTS to_id BIGINT;
CREATE INDEX IF NOT EXISTS deal_msgs_deal_idx ON deal_msgs(deal_id);
CREATE TABLE IF NOT EXISTS req_channels(
    chat TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    title TEXT,
    added_at BIGINT
);
CREATE TABLE IF NOT EXISTS broadcasts(
    id BIGSERIAL PRIMARY KEY,
    kind TEXT,
    pct INTEGER,
    targeted INTEGER,
    sent INTEGER,
    failed INTEGER,
    created_at BIGINT
);
CREATE TABLE IF NOT EXISTS vip_orders(
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    amount BIGINT NOT NULL,
    days INTEGER NOT NULL,
    status TEXT NOT NULL,
    created_at BIGINT,
    decided_at BIGINT
);
CREATE INDEX IF NOT EXISTS vip_orders_user_idx ON vip_orders(user_id);
CREATE INDEX IF NOT EXISTS deals_seller_idx ON deals(seller_id);
CREATE INDEX IF NOT EXISTS deals_buyer_idx ON deals(buyer_id);
CREATE INDEX IF NOT EXISTS deals_status_idx ON deals(status);
CREATE TABLE IF NOT EXISTS ratings(
    deal_id BIGINT,
    rater_id BIGINT,
    target_id BIGINT,
    score INTEGER,
    PRIMARY KEY(deal_id, rater_id)
);
"""

pool: asyncpg.Pool = None  # type: ignore[assignment]


def clean_dsn(dsn: str) -> str:
    """asyncpg پارامترهای sslmode و channel_binding رو نمی‌فهمه؛ حذفشون می‌کنیم و ssl رو جدا می‌دیم."""
    p = urlsplit(dsn)
    q = [(k, v) for k, v in parse_qsl(p.query) if k not in ("sslmode", "channel_binding")]
    return urlunsplit(p._replace(query=urlencode(q)))


async def fetch(sql: str, *args):
    async with pool.acquire() as c:
        return await c.fetch(sql, *args)


async def fetchrow(sql: str, *args):
    async with pool.acquire() as c:
        return await c.fetchrow(sql, *args)


async def fetchval(sql: str, *args):
    async with pool.acquire() as c:
        return await c.fetchval(sql, *args)


async def execute(sql: str, *args) -> str:
    async with pool.acquire() as c:
        return await c.execute(sql, *args)


# وضعیت‌ها: created, accepted, paying, funded, delivered, completed,
#           disputed, refunded, split, cancelled
STATUS_FA = {
    "created": "ساخته‌شده (منتظر خریدار)",
    "accepted": "منتظر واریز خریدار",
    "paying": "در حال بررسی رسید واریز",
    "funded": "پول امانت گرفته شد، منتظر تحویل",
    "delivered": "تحویل شد، منتظر تأیید خریدار",
    "completed": "تکمیل شد ✅",
    "disputed": "در اختلاف ⚠️",
    "refunded": "پول به خریدار برگشت",
    "split": "تسویه نصف‌نصف",
    "cancelled": "لغو شد",
}


async def set_status(deal_id: int, from_statuses, to: str, **extra) -> bool:
    """تغییر وضعیت اتمیک؛ فقط اگه وضعیت فعلی درست باشه انجام می‌شه."""
    if isinstance(from_statuses, str):
        from_statuses = [from_statuses]
    cols = ["status"] + list(extra)          # نام ستون‌ها ثابت و داخلی‌ان، نه ورودی کاربر
    vals = [to] + list(extra.values())
    sets = ", ".join(f"{c}=${i + 1}" for i, c in enumerate(cols))
    n = len(vals)
    res = await execute(
        f"UPDATE deals SET {sets} WHERE id=${n + 1} AND status = ANY(${n + 2}::text[])",
        *vals,
        deal_id,
        list(from_statuses),
    )
    return res == "UPDATE 1"


async def get_deal(deal_id: int):
    return await fetchrow("SELECT * FROM deals WHERE id=$1", deal_id)


async def upsert_user(u) -> None:
    await execute(
        "INSERT INTO users(id, username, name, joined_at) VALUES($1,$2,$3,$4) "
        "ON CONFLICT (id) DO UPDATE SET username=EXCLUDED.username, name=EXCLUDED.name, "
        "joined_at=COALESCE(users.joined_at, EXCLUDED.joined_at)",
        u.id,
        u.username,
        u.full_name,
        int(time.time()),
    )
    await ensure_code(u.id)


async def get_user(uid: int):
    return await fetchrow("SELECT * FROM users WHERE id=$1", uid)


async def is_banned(uid: int) -> bool:
    u = await get_user(uid)
    return bool(u and u["banned"])


# ------------------------------ ابزارها ------------------------------
_FA_DIGITS = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")


def parse_amount(text: str):
    t = text.translate(_FA_DIGITS).replace(",", "").replace("٬", "").strip()
    if not t.isdigit() or len(t) > 12:
        return None
    return int(t)


def esc(s) -> str:
    return html.escape(str(s or ""))


def money(n: int) -> str:
    return f"{n:,} تومان"


async def user_tag(uid: int, reveal: bool = False) -> str:
    """نمایش کاربر. برای کاربرها فقط کد ناشناس؛ فقط ادمین (reveal=True) یوزرنیم و آیدی رو می‌بینه."""
    u = await get_user(uid)
    if not u:
        return str(uid)
    if reveal:
        who = (f"@{u['username']}" if u["username"] else esc(u["name"])) + f" [<code>{uid}</code>]"
    else:
        who = f"🆔 <code>{u['public_code'] or await ensure_code(uid)}</code>"
    if u["rating_count"]:
        avg = u["rating_sum"] / u["rating_count"]
        return f"{who} (⭐ {avg:.1f} | {u['deals_done']} معامله موفق)"
    return f"{who} (کاربر جدید)"


async def deal_text(d, reveal: bool = False) -> str:
    seller = await user_tag(d["seller_id"], reveal) if d["seller_id"] else "هنوز مشخص نشده"
    lines = [
        f"🧾 <b>معامله #{d['id']}</b>",
        f"📌 {esc(d['title'])}",
        f"💰 مبلغ: {money(d['amount'])}",
        f"🏷 کارمزد ضمانت: {money(d['fee'])}",
        f"👤 فروشنده: {seller}",
    ]
    if d["buyer_id"]:
        lines.append(f"🛒 خریدار: {await user_tag(d['buyer_id'], reveal)}")
    lines.append(f"📍 وضعیت: {STATUS_FA.get(d['status'], d['status'])}")
    return "\n".join(lines)


_CONTACT_RE = re.compile(
    r"(?<![\w.])@[A-Za-z][A-Za-z0-9_]{3,}|t\.me/|telegram\.(?:me|org)|wa\.me|whatsapp|instagram\.com|"
    r"(?<!\d)(?:\+98|0098|0)?9\d{9}(?!\d)",
    re.I,
)


def has_contact(text: str) -> bool:
    """آیدی تلگرام، لینک پیام‌رسان یا شماره‌ی موبایل (برای جلوگیری از بیرون‌رفتن از بات)."""
    return bool(text and _CONTACT_RE.search(text.translate(_FA_DIGITS)))


RELAY_STATUSES = ("accepted", "paying", "funded", "delivered", "disputed")


NOT_CMD = F.func(lambda m: not (getattr(m, "text", None) or "").startswith("/"))  # پیام عادی، نه دستور


def _btn(t: str, c: str, style: str = None):
    """style: primary (آبی) / success (سبز) / danger (قرمز) — دکمه‌ی رنگی تلگرام؛ اگه نسخه‌ی کتابخونه یا اپ نشناسه، دکمه‌ی عادی می‌شه."""
    if style:
        try:
            return InlineKeyboardButton(text=t, callback_data=c, style=style)
        except Exception:
            pass
    return InlineKeyboardButton(text=t, callback_data=c)


def kb(*rows):
    """rows: لیستی از لیست (متن, callback_data) یا (متن, callback_data, رنگ)"""
    b = InlineKeyboardBuilder()
    for row in rows:
        b.row(*[_btn(*item) for item in row])
    return b.as_markup()


async def notify(bot: Bot, uid: int, text: str, markup=None):
    try:
        await bot.send_message(uid, text, reply_markup=markup)
        return True
    except Exception as e:  # کاربر بات رو بلاک کرده و ...
        logging.warning("notify %s failed: %s", uid, e)
        return False


async def notify_admins(bot: Bot, text: str, markup=None):
    for aid in ADMIN_IDS:
        await notify(bot, aid, text, markup)


# ------------------------------ FSM ------------------------------
class NewDeal(StatesGroup):
    title = State()
    amount = State()
    payout = State()


class Receipt(StatesGroup):
    wait = State()


class Dispute(StatesGroup):
    reason = State()


class BuyDeal(StatesGroup):
    title = State()
    amount = State()


class SellerJoin(StatesGroup):
    payout = State()


class Deliver(StatesGroup):
    items = State()


class Relay(StatesGroup):
    text = State()


# ------------------------------ منو و شروع ------------------------------
def main_menu():
    return kb(
        [("🏆 ویترین فروشنده‌های برتر 🏆", "vit:0", "success")],
        [("🛒 خرید امن (من خریدارم)", "newbuy", "primary")],
        [("➕ معامله جدید (من فروشنده‌ام)", "new", "danger")],
        [("📂 معامله‌های من", "mine"), ("🪪 کارت اعتبار من", "mycard")],
    )


@router.message(CommandStart())
async def start(m: Message, command: CommandObject, state: FSMContext, bot: Bot):
    await state.clear()
    await upsert_user(m.from_user)
    if await is_banned(m.from_user.id):
        return
    if m.from_user.id in ADMIN_IDS:
        await set_admin_menu(bot, m.from_user.id)  # منوی همبرگری ادمین (بعد از اولین /start فعال می‌شه)
    arg = command.args or ""
    if arg.startswith("seller_") and valid_start_arg(arg):
        row = await fetchrow("SELECT id FROM users WHERE public_code=$1", arg[7:])
        if not row:
            return await m.answer("این فروشنده پیدا نشد.")
        return await show_seller(m, row["id"])
    if arg.startswith("deal_") and arg[5:].isdigit():
        d = await get_deal(int(arg[5:]))
        if not d:
            return await m.answer("معامله پیدا نشد.")
        uid = m.from_user.id
        if uid in (d["seller_id"], d["buyer_id"]):
            return await m.answer("این معامله‌ی خودته 🙂\n\n" + await deal_text(d), reply_markup=deal_actions(d, uid))
        if d["status"] != "created":
            return await m.answer("این معامله دیگه فعال نیست یا طرف مقابل داره.")
        if d["seller_id"] is None:  # معامله رو خریدار ساخته و منتظر فروشنده‌ست
            return await m.answer(
                await deal_text(d)
                + f"\n\n💰 مبلغی که بعد از تکمیل دریافت می‌کنی: <b>{money(d['amount'])}</b>"
                "\n\nاگه تو فروشنده‌ی این جنس هستی قبول کن؛ پول خریدار پیش ما امانته و بعد از تأیید خریدار به تو می‌رسه.",
                reply_markup=kb([("✅ قبول می‌کنم (فروشنده‌ام)", f"sacc:{d['id']}")]),
            )
        return await m.answer(
            await deal_text(d)
            + f"\n\n💳 مبلغ قابل پرداخت شما: <b>{money(d['amount'] + d['fee'])}</b>"
            "\n\nپول تا تأیید شما پیش ما امانت می‌مونه و به فروشنده نمی‌رسه.",
            reply_markup=kb([("✅ قبول می‌کنم", f"acc:{d['id']}")]),
        )
    await m.answer(
        "سلام 👋\nاینجا معامله‌ی امن انجام می‌دی: پول پیش بات امانت می‌مونه تا خریدار تحویل رو تأیید کنه.",
        reply_markup=main_menu(),
    )


# ------------------------------ ویترین فروشنده‌ها، کارت اعتبار و جایگاه ویژه ------------------------------
_START_ARG = re.compile(r"(deal_\d{1,15}|seller_[A-Z2-9]{6})")
_CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # بدون حروف و اعداد شبیه هم (O/0، I/1)
SHOWCASE_PER_PAGE = 8


class VipReceipt(StatesGroup):
    wait = State()


def new_code() -> str:
    return "".join(secrets.choice(_CODE_ALPHABET) for _ in range(6))


async def ensure_code(uid: int) -> str:
    """کد عمومی و ناشناس فروشنده؛ جای یوزرنیم و آیدی عددی نمایش داده می‌شه و از روش نمی‌شه کاربر رو پیدا کرد."""
    row = await fetchrow("SELECT public_code FROM users WHERE id=$1", uid)
    if row and row["public_code"]:
        return row["public_code"]
    for _ in range(8):
        try:
            await execute("UPDATE users SET public_code=$2 WHERE id=$1 AND public_code IS NULL", uid, new_code())
        except asyncpg.UniqueViolationError:
            continue
        row = await fetchrow("SELECT public_code FROM users WHERE id=$1", uid)
        if row and row["public_code"]:
            return row["public_code"]
    raise RuntimeError("could not assign public code")


async def backfill_codes():
    for r in await fetch("SELECT id FROM users WHERE public_code IS NULL"):
        await ensure_code(r["id"])


def valid_shop_desc(raw: str):
    """توضیح «چی می‌فروشی» رو بررسی می‌کنه؛ راه ارتباطی (یوزرنیم، لینک، شماره) قبول نیست تا خریدار از بات بیرون نره."""
    t = " ".join(raw.split())
    if not 3 <= len(t) <= 80:
        return None, "توضیح باید بین ۳ تا ۸۰ حرف باشه."
    low = t.lower()
    if "@" in t or any(x in low for x in ("t.me", "http", "www.", ".com", ".ir", ".me")):
        return None, "توی توضیح یوزرنیم، لینک یا آدرس سایت نذار؛ فقط بنویس چی می‌فروشی."
    if re.search(r"\d{7,}", t.translate(_FA_DIGITS)):
        return None, "توی توضیح شماره‌ی تماس یا کارت نذار؛ فقط بنویس چی می‌فروشی."
    return t, ""


def valid_start_arg(a: str) -> bool:
    return bool(_START_ARG.fullmatch(a or ""))


def vip_active(u) -> bool:
    return bool(u and u["featured_until"] and u["featured_until"] > time.time())


async def seller_stats(uid: int):
    """آمار فروشنده: تعداد فروش موفق، میانگین امتیازی که خریدارها دادن، تعداد رأی."""
    r = await fetchrow(
        "SELECT COUNT(DISTINCT d.id) AS sold, COALESCE(AVG(r.score),0)::float AS rating, COUNT(r.score) AS votes "
        "FROM deals d LEFT JOIN ratings r ON r.deal_id=d.id AND r.target_id=d.seller_id "
        "WHERE d.seller_id=$1 AND d.status='completed'",
        uid,
    )
    return r["sold"], float(r["rating"]), r["votes"]


async def showcase_rows(page: int):
    # ترتیب: اول جایگاه‌های ویژه، بعد امتیاز (با وزن‌دهی که یک رأی ۵ از ۵ نفر اول نشه)، بعد تعداد فروش
    return await fetch(
        "SELECT u.id, u.public_code, u.shop_desc, u.featured_until, COUNT(DISTINCT d.id) AS sold, "
        "COALESCE(AVG(r.score),0)::float AS rating, COUNT(r.score) AS votes "
        "FROM users u JOIN deals d ON d.seller_id=u.id AND d.status='completed' "
        "LEFT JOIN ratings r ON r.deal_id=d.id AND r.target_id=u.id "
        "WHERE u.banned=0 AND u.public_code IS NOT NULL AND u.shop_desc IS NOT NULL "
        "GROUP BY u.id HAVING COUNT(DISTINCT d.id) >= $1 "
        "ORDER BY (COALESCE(u.featured_until,0) > $2) DESC, "
        "((COALESCE(SUM(r.score),0) + 12.0) / (COUNT(r.score) + 3)) DESC, COUNT(DISTINCT d.id) DESC, u.id "
        "LIMIT $3 OFFSET $4",
        SHOWCASE_MIN_DEALS,
        int(time.time()),
        SHOWCASE_PER_PAGE + 1,
        page * SHOWCASE_PER_PAGE,
    )


async def vip_taken() -> int:
    return await fetchval("SELECT COUNT(*) FROM users WHERE featured_until > $1", int(time.time()))


async def vip_eligible(uid: int):
    u = await get_user(uid)
    if not u or not u["shop_desc"]:
        return False, "noshop"
    active = vip_active(u)
    sold, _, _ = await seller_stats(uid)
    if sold < VIP_MIN_DEALS and not active:
        return False, (
            f"برای ویژه شدن حداقل {VIP_MIN_DEALS} فروش موفق لازمه (الان {sold} تا داری). "
            "این شرط برای اعتماد خریدارهاست."
        )
    if not active and await vip_taken() >= VIP_SLOTS:
        return False, "ظرفیت جایگاه‌های ویژه فعلاً پره. وقتی یکی تموم شد دوباره /vip رو بزن."
    return True, ""


# ---- ساخت تصویر کارت اعتبار (فقط حروف لاتین و عدد؛ نیازی به فونت فارسی نداره) ----
def _font(size: int, bold: bool = False):
    try:
        return ImageFont.truetype("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf", size)
    except Exception:
        pass
    try:
        return ImageFont.load_default(size=size)  # Pillow >= 10.1: فونت داخلی با اندازه‌ی دلخواه
    except TypeError:
        return ImageFont.load_default()


def _star(d, cx, cy, r, fill):
    pts = []
    for i in range(10):
        ang = -math.pi / 2 + i * math.pi / 5
        rad = r if i % 2 == 0 else r * 0.45
        pts.append((cx + rad * math.cos(ang), cy + rad * math.sin(ang)))
    d.polygon(pts, fill=fill)


def make_card_png(code: str, sold: int, rating: float, votes: int, featured: bool, since: str, bot_username: str):
    if Image is None:
        return None
    W, H, M = 1012, 638, 28
    c1, c2 = ((64, 46, 6), (200, 152, 40)) if featured else ((16, 28, 66), (92, 46, 142))
    card = Image.new("RGB", (W, H))
    g = ImageDraw.Draw(card)
    for y in range(H):
        t = y / (H - 1)
        g.line([(0, y), (W, y)], fill=tuple(int(c1[i] + (c2[i] - c1[i]) * t) for i in range(3)))
    over = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    o = ImageDraw.Draw(over)
    o.ellipse((W - 380, -170, W + 120, 330), fill=(255, 255, 255, 26))
    o.ellipse((W - 600, 300, W - 80, 820), fill=(255, 255, 255, 16))
    card = Image.alpha_composite(card.convert("RGBA"), over).convert("RGB")
    d = ImageDraw.Draw(card, "RGBA")
    white, soft = (255, 255, 255, 255), (255, 255, 255, 190)

    d.text((56, 44), "AMANATDAR", font=_font(40, True), fill=white)
    d.text((58, 94), "SECURE ESCROW", font=_font(22), fill=soft)

    label = "FEATURED SELLER" if featured else ("VERIFIED SELLER" if sold else "NEW SELLER")
    lf = _font(26, True)
    lw = d.textlength(label, font=lf)
    x0 = W - 56 - lw - 44
    d.rounded_rectangle((x0, 44, W - 56, 96), radius=26, fill=(255, 214, 100, 255) if featured else (255, 255, 255, 44))
    d.text((x0 + 22, 56), label, font=lf, fill=(70, 46, 0, 255) if featured else white)

    d.rounded_rectangle((56, 160, 176, 250), radius=14, fill=(232, 196, 110, 255))
    for yy in (190, 220):
        d.line([(56, yy), (176, yy)], fill=(176, 134, 56, 255), width=2)
    d.line([(116, 160), (116, 250)], fill=(176, 134, 56, 255), width=2)

    nf = _font(118, True)
    d.text((56, 262), str(sold), font=nf, fill=white)
    nw = d.textlength(str(sold), font=nf)
    d.text((56 + nw + 26, 340), "SUCCESSFUL DEALS", font=_font(30, True), fill=soft)

    filled = int(round(rating)) if votes else 0
    for i in range(5):
        _star(d, 82 + i * 62, 466, 26, (255, 214, 90, 255) if i < filled else (255, 255, 255, 64))
    txt = f"{rating:.1f} / 5  ({votes} reviews)" if votes else "NO REVIEWS YET"
    d.text((56 + 5 * 62 + 14, 450), txt, font=_font(28), fill=soft)

    size = 54
    name = f"ID {code}"
    while size > 28 and d.textlength(name, font=_font(size, True)) > W - 112:
        size -= 4
    d.text((56, 520), name, font=_font(size, True), fill=white)

    ff = _font(24)
    d.text((56, 592), f"t.me/{bot_username}", font=ff, fill=soft)
    if since:
        s = f"MEMBER SINCE {since}"
        d.text((W - 56 - d.textlength(s, font=ff), 592), s, font=ff, fill=soft)

    mask = Image.new("L", (W, H), 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, W - 1, H - 1), radius=40, fill=255)
    out = Image.new("RGB", (W + 2 * M, H + 2 * M), (14, 14, 20))
    out.paste(card, (M, M), mask)
    buf = io.BytesIO()
    out.save(buf, "PNG", optimize=True)
    return buf.getvalue()


# ---- پروفایل و کارت ----
async def show_seller(msg: Message, uid: int):
    u = await get_user(uid)
    if not u or u["banned"]:
        return await msg.answer("این فروشنده پیدا نشد.")
    sold, rating, votes = await seller_stats(uid)
    code = await ensure_code(uid)
    shop = esc(u["shop_desc"]) if u["shop_desc"] else "هنوز ثبت نکرده"
    badge = "👑 فروشنده‌ی ویژه (تبلیغاتی)\n" if vip_active(u) else ""
    rate_txt = f"⭐ {rating:.1f} از {votes} رأی" if votes else "هنوز امتیازی ندارد"
    since = fmt_ts(u["joined_at"])[:10]
    text = (
        f"🪪 <b>پروفایل فروشنده</b>\n{badge}🆔 کد فروشنده: <code>{code}</code>\n🏪 می‌فروشه: {shop}\n"
        f"✅ {sold} فروش موفق\n{rate_txt}\n"
        + (f"📅 عضو از {since}\n" if since != "-" else "")
        + "\n🔒 پولت تا وقتی خودت تأیید نکنی به فروشنده نمی‌رسه."
    )
    # بدون یوزرنیم؛ ارتباط فقط از داخل بات (ناشناس) انجام می‌شه
    markup = None
    if msg.chat.id != uid:
        markup = kb(
            [("🛒 خرید امن از این فروشنده", f"buyfrom:{uid}", "success")],
            [("📩 پیام ناشناس به فروشنده", f"ask:{uid}")],
        )
    await msg.answer(text, reply_markup=markup)


@router.callback_query(F.data.startswith("seller:"))
async def seller_cb(c: CallbackQuery):
    await c.answer()
    try:
        uid = int(c.data.split(":")[1])
    except ValueError:
        return
    await show_seller(c.message, uid)


@router.callback_query(F.data == "mycard")
@router.message(Command("card"))
async def my_card(x, bot: Bot):
    msg = x.message if isinstance(x, CallbackQuery) else x
    if isinstance(x, CallbackQuery):
        await x.answer()
    uid = x.from_user.id
    u = await get_user(uid)
    if not u:
        return await msg.answer("کاربر پیدا نشد؛ اول /start رو بزن.")
    sold, rating, votes = await seller_stats(uid)
    if sold == 0:
        return await msg.answer("کارت اعتبارت بعد از اولین فروش موفقت ساخته می‌شه 🪪")
    me = await bot.get_me()
    code = await ensure_code(uid)
    link = f"https://t.me/{me.username}?start=seller_{code}"
    rate_txt = f"⭐ {rating:.1f} ({votes} رأی)" if votes else "هنوز رأیی نگرفتی"
    caption = (
        f"🪪 <b>کارت اعتبار شما</b>\n✅ {sold} فروش موفق | {rate_txt}\n\n"
        f"🔗 لینک پروفایل اختصاصی:\n{link}\n\n"
        "این کارت و لینک رو توی پیج، کانال و بایو بذار تا مشتری‌هات با خیال راحت از طریق ضمانت خرید کنن."
    )
    png = None
    try:
        since = datetime.fromtimestamp(u["joined_at"], TZ).strftime("%Y-%m") if u["joined_at"] else ""
        png = make_card_png(code, sold, rating, votes, vip_active(u), since, me.username)
    except Exception as e:
        logging.exception("card render failed: %s", e)
    if png:
        await msg.answer_photo(BufferedInputFile(png, filename="credit-card.png"), caption=caption)
    else:
        await msg.answer(caption)
    if not u["shop_desc"]:
        await msg.answer(
            "🏪 هنوز نگفتی چی می‌فروشی؛ بدون این، توی ویترین دیده نمی‌شی.",
            reply_markup=kb([("🏪 ثبت چی می‌فروشم", "shop:set")]),
        )


# ---- ویترین ----
@router.callback_query(F.data.startswith("vit:"))
@router.message(Command("sellers"))
async def showcase(x):
    page = 0
    if isinstance(x, CallbackQuery):
        await x.answer()
        msg = x.message
        try:
            page = max(0, int(x.data.split(":")[1]))
        except ValueError:
            page = 0
    else:
        msg = x
    rows = await showcase_rows(page)
    has_next = len(rows) > SHOWCASE_PER_PAGE
    rows = rows[:SHOWCASE_PER_PAGE]
    me = x.from_user.id
    my = await get_user(me)
    my_sold = (await seller_stats(me))[0] if my else 0
    need_shop = bool(my and not my["shop_desc"] and my_sold >= SHOWCASE_MIN_DEALS)
    nudge = kb([("🏪 ثبت چی می‌فروشم", "shop:set", "success")]) if need_shop else None
    show_vip = my_sold >= 1
    if not rows:
        if need_shop:
            return await msg.answer(
                "تو فروش موفق داری، ولی هنوز نگفتی چی می‌فروشی؛ برای همین توی ویترین نیستی.\n"
                "ثبتش کن تا خریدارها ببیننت 👇",
                reply_markup=nudge,
            )
        return await msg.answer("هنوز فروشنده‌ای با سابقه‌ی کافی توی ویترین نیست.")
    now = time.time()
    lines = [
        "🏆 <b>ویترین فروشنده‌ها</b>",
        "فروشنده‌هایی که معامله‌ی موفق ثبت‌شده دارن؛ امتیاز واقعی همیشه کنار اسمشونه.\n",
    ]
    if need_shop:
        lines.append("ℹ️ تو هم فروش موفق داری ولی چون هنوز نگفتی چی می‌فروشی، اینجا نیستی.\n")
    buttons = []
    seen_vip = seen_rest = False
    for n, r in enumerate(rows, page * SHOWCASE_PER_PAGE + 1):
        vip = bool(r["featured_until"] and r["featured_until"] > now)
        if vip and not seen_vip:
            lines.append("👑 <b>ویژه (تبلیغاتی)</b>")
            seen_vip = True
        if not vip and not seen_rest:
            lines.append("\n⭐ <b>برترین‌ها بر اساس امتیاز و فروش</b>" if seen_vip else "⭐ <b>برترین‌ها بر اساس امتیاز و فروش</b>")
            seen_rest = True
        rate_txt = f"⭐ {r['rating']:.1f} ({r['votes']})" if r["votes"] else "⭐ بدون امتیاز"
        lines.append(f"{n}. {'👑 ' if vip else ''}<code>{r['public_code']}</code> — ✅ {r['sold']} | {rate_txt}\n    🏪 {esc(r['shop_desc'])}")
        buttons.append([(f"{'👑 ' if vip else ''}{n}. {r['public_code']} · {r['shop_desc'][:18]}", f"seller:{r['id']}")])
    nav = []
    if page > 0:
        nav.append(("⬅️ قبلی", f"vit:{page - 1}"))
    if has_next:
        nav.append(("بعدی ➡️", f"vit:{page + 1}"))
    if nav:
        buttons.append(nav)
    if need_shop:
        buttons.append([("🏪 ثبت چی می‌فروشم", "shop:set", "success")])
    if show_vip:
        lines.append("\n👑 فروشنده‌ای؟ می‌تونی بالای این لیست باشی؛ شرایطش رو با دکمه‌ی پایین ببین.")
        buttons.append([("👑 بالای ویترین قرار بگیر (شرایط و قیمت)", "vip", "primary")])
    text, markup = "\n".join(lines), kb(*buttons)
    if isinstance(x, CallbackQuery) and page > 0:
        try:
            return await msg.edit_text(text, reply_markup=markup)
        except Exception:
            pass
    await msg.answer(text, reply_markup=markup)


# ---- جایگاه ویژه (پولی) ----
@router.callback_query(F.data == "vip")
@router.message(Command("vip"))
async def vip_info(x, state: FSMContext):
    msg = x.message if isinstance(x, CallbackQuery) else x
    if isinstance(x, CallbackQuery):
        await x.answer()
    uid = x.from_user.id
    ok, why = await vip_eligible(uid)
    if not ok:
        if why == "noshop":
            return await ask_shop(msg, uid, state, then="vip")
        return await msg.answer(why)
    u = await get_user(uid)
    taken = await vip_taken()
    status = ""
    if vip_active(u):
        status = f"\n✅ جایگاه ویژه‌ات تا {fmt_ts(u['featured_until'])} فعاله؛ تمدید از انتهای مدت فعلی حساب می‌شه.\n"
    await msg.answer(
        "👑 <b>جایگاه ویژه در ویترین</b>\n\n"
        "فروشنده‌ی ویژه بالای لیست ویترین و با نشان 👑 نمایش داده می‌شه و پروفایل و کارت اعتبارش طلایی می‌شه.\n\n"
        f"💰 قیمت: <b>{money(VIP_PRICE)}</b> برای {VIP_DAYS} روز\n"
        f"🎟 ظرفیت: {VIP_SLOTS} جایگاه همزمان (الان {taken} تا پره)\n"
        "ℹ️ ویژه‌ها توی بخش جدای «ویژه (تبلیغاتی)» بالای ویترین میان و امتیاز واقعی شما همچنان کنار اسمتون نمایش داده می‌شه."
        f"{status}",
        reply_markup=kb([("💳 پرداخت و فعال‌سازی", "vip_buy")]),
    )


@router.callback_query(F.data == "vip_buy")
async def vip_buy(c: CallbackQuery, state: FSMContext):
    await c.answer()
    uid = c.from_user.id
    ok, why = await vip_eligible(uid)
    if not ok:
        if why == "noshop":
            return await ask_shop(c.message, uid, state, then="vip")
        return await c.message.answer(why)
    row = await fetchrow(
        "SELECT id FROM vip_orders WHERE user_id=$1 AND status IN ('pending','paying') ORDER BY id DESC LIMIT 1", uid
    )
    oid = row["id"] if row else await fetchval(
        "INSERT INTO vip_orders(user_id, amount, days, status, created_at) VALUES($1,$2,$3,'pending',$4) RETURNING id",
        uid,
        VIP_PRICE,
        VIP_DAYS,
        int(time.time()),
    )
    await c.message.answer(
        f"👑 سفارش ویژه #{oid}\n\n💳 مبلغ: <b>{money(VIP_PRICE)}</b>\n{esc(PAY_INFO)}\n\n"
        f"⚠️ کد سفارش <b>V{oid}</b> رو همراه رسید بنویس.\n"
        "بعد از واریز دکمه‌ی زیر رو بزن و عکس رسید رو بفرست.",
        reply_markup=kb([("💳 واریز کردم (ارسال رسید)", f"vip_paid:{oid}")]),
    )


@router.callback_query(F.data.startswith("vip_paid:"))
async def vip_paid(c: CallbackQuery, state: FSMContext):
    oid = int(c.data.split(":")[1])
    o = await fetchrow("SELECT * FROM vip_orders WHERE id=$1", oid)
    if not o or o["user_id"] != c.from_user.id or o["status"] not in ("pending", "paying"):
        return await c.answer("امکان‌پذیر نیست.", show_alert=True)
    await state.set_state(VipReceipt.wait)
    await state.update_data(order_id=oid)
    await c.message.answer("📸 عکس رسید واریز رو بفرست:")
    await c.answer()


async def submit_vip_receipt(m: Message, bot: Bot, oid: int):
    res = await execute(
        "UPDATE vip_orders SET status='paying' WHERE id=$1 AND user_id=$2 AND status IN ('pending','paying')",
        oid,
        m.from_user.id,
    )
    if res != "UPDATE 1":
        return await m.answer("این سفارش دیگه فعال نیست.")
    o = await fetchrow("SELECT * FROM vip_orders WHERE id=$1", oid)
    await m.answer("رسید دریافت شد. بعد از تأیید ادمین، جایگاه ویژه‌ات فعال می‌شه ⏳")
    text = (
        f"👑 رسید سفارش ویژه #{oid}\nکاربر: {await user_tag(m.from_user.id, True)} (<code>{m.from_user.id}</code>)\n"
        f"مبلغ مورد انتظار: <b>{money(o['amount'])}</b> | {o['days']} روز"
    )
    markup = kb([("✅ تأیید و فعال‌سازی", f"vip_ok:{oid}"), ("❌ رد رسید", f"vip_no:{oid}")])
    delivered = 0
    for aid in ADMIN_IDS:
        try:
            await m.copy_to(aid)
        except Exception as e:
            logging.warning("copy vip receipt to admin failed: %s", e)
        if await notify(bot, aid, text, markup):
            delivered += 1
    if not delivered:
        logging.error("vip receipt %s reached NO admin; every admin must /start the bot once", oid)


@router.message(VipReceipt.wait, F.content_type.in_({ContentType.PHOTO, ContentType.DOCUMENT}))
async def vip_got_receipt(m: Message, state: FSMContext, bot: Bot):
    oid = (await state.get_data())["order_id"]
    await state.clear()
    await submit_vip_receipt(m, bot, oid)


@router.message(VipReceipt.wait)
async def vip_receipt_wrong(m: Message):
    await m.answer("لطفا فقط عکس رسید رو بفرست. (برای لغو: /cancel)")


async def has_pending_vip(m: Message) -> bool:
    """کاربر سفارش ویژه‌ی منتظر رسید داره و معامله‌ی منتظر واریز ندارد (تا رسیدها قاطی نشن)."""
    if not m.from_user:
        return False
    if not await fetchval("SELECT id FROM vip_orders WHERE user_id=$1 AND status IN ('pending','paying') LIMIT 1", m.from_user.id):
        return False
    return await fetchval("SELECT id FROM deals WHERE buyer_id=$1 AND status IN ('accepted','paying') LIMIT 1", m.from_user.id) is None


@router.message(
    StateFilter(None),
    F.chat.type == "private",
    F.content_type.in_({ContentType.PHOTO, ContentType.DOCUMENT}),
    has_pending_vip,
)
async def vip_receipt_direct(m: Message, bot: Bot):
    """رسید ویژه بدون زدن دکمه (یا بعد از ری‌استارت) رسیده."""
    row = await fetchrow(
        "SELECT id FROM vip_orders WHERE user_id=$1 AND status IN ('pending','paying') ORDER BY id DESC LIMIT 1",
        m.from_user.id,
    )
    await submit_vip_receipt(m, bot, row["id"])


@router.callback_query(F.data.startswith("vip_ok:"))
async def vip_ok(c: CallbackQuery, bot: Bot):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("فقط ادمین.", show_alert=True)
    oid = int(c.data.split(":")[1])
    now = int(time.time())
    o = await fetchrow(
        "UPDATE vip_orders SET status='paid', decided_at=$2 WHERE id=$1 AND status='paying' RETURNING user_id, days",
        oid,
        now,
    )
    if not o:
        return await c.answer("وضعیت سفارش عوض شده.", show_alert=True)
    until = await fetchval(
        "UPDATE users SET featured_until = GREATEST(COALESCE(featured_until,0), $2::bigint) + $3::bigint * 86400 "
        "WHERE id=$1 RETURNING featured_until",
        o["user_id"],
        now,
        o["days"],
    )
    await c.message.answer(f"سفارش ویژه #{oid} تأیید شد ✅ (فعال تا {fmt_ts(until)})")
    await notify(bot, o["user_id"], f"👑 جایگاه ویژه‌ات فعال شد! تا {fmt_ts(until)} بالای ویترین هستی.\nکارت اعتبار طلایی‌ات: /card")
    await c.answer()


@router.callback_query(F.data.startswith("vip_no:"))
async def vip_no(c: CallbackQuery, bot: Bot):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("فقط ادمین.", show_alert=True)
    oid = int(c.data.split(":")[1])
    o = await fetchrow(
        "UPDATE vip_orders SET status='rejected', decided_at=$2 WHERE id=$1 AND status='paying' RETURNING user_id",
        oid,
        int(time.time()),
    )
    if not o:
        return await c.answer("وضعیت سفارش عوض شده.", show_alert=True)
    await c.message.answer(f"سفارش ویژه #{oid} رد شد.")
    await notify(bot, o["user_id"], f"❌ رسید سفارش ویژه #{oid} تأیید نشد. اگه اشتباهی شده، دوباره از /vip شروع کن.")
    await c.answer()


class ShopDesc(StatesGroup):
    text = State()


def clean_shop_text(raw: str) -> str:
    t = " ".join((raw or "").split())
    return t.strip(" .,،:;؛-–—\"'«»")


async def save_shop(m: Message, raw: str, state: FSMContext) -> bool:
    text, err = valid_shop_desc(clean_shop_text(raw))
    if not text:
        await m.answer(err + "\nدوباره بنویس (یا /cancel).")
        return False
    then = (await state.get_data()).get("then")
    await state.clear()
    await execute("UPDATE users SET shop_desc=$2 WHERE id=$1", m.from_user.id, text)
    if then == "vip":
        await m.answer(f"✅ ثبت شد: <b>{esc(text)}</b>")
        await vip_info(m, state)
    else:
        await m.answer(
            f"✅ ثبت شد: <b>{esc(text)}</b>\nحالا توی پروفایل و ویترین با همین توضیح دیده می‌شی.",
            reply_markup=main_menu(),
        )
    return True


async def ask_shop(msg: Message, uid: int, state: FSMContext, then: str = None):
    u = await get_user(uid)
    cur = f"\nفعلی: <b>{esc(u['shop_desc'])}</b>\n" if u and u["shop_desc"] else ""
    await state.set_state(ShopDesc.text)
    await state.update_data(then=then)
    intro = "برای اینکه خریدارها بدونن با کی طرفن، اول بگو چی می‌فروشی.\n" if then == "vip" else ""
    await msg.answer(
        f"{intro}🏪 <b>چی می‌فروشی؟</b>\n"
        "فقط همین‌جا تایپ کن و بفرست؛ بقیه‌ش با من.\n"
        "مثال: اکانت و آیتم بازی کالاف\n"
        f"{cur}\n(یوزرنیم، لینک و شماره‌ی تماس ننویس.)"
    )


@router.callback_query(F.data == "shop:set")
async def shop_set_cb(c: CallbackQuery, state: FSMContext):
    await c.answer()
    await upsert_user(c.from_user)
    await ask_shop(c.message, c.from_user.id, state)


@router.message(Command("mystore"))
async def mystore(m: Message, command: CommandObject, state: FSMContext):
    await upsert_user(m.from_user)
    raw = (command.args or "").strip()
    if raw:
        return await save_shop(m, raw, state)
    await ask_shop(m, m.from_user.id, state)


@router.message(ShopDesc.text, F.text, NOT_CMD)
async def shop_text(m: Message, state: FSMContext):
    await save_shop(m, m.text, state)


@router.message(Command("cancel"))
async def cancel_state(m: Message, state: FSMContext):
    await state.clear()
    await m.answer("مرحله‌ی جاری لغو شد.", reply_markup=main_menu())


@router.callback_query(F.data == "mine")
@router.message(Command("mydeals"))
async def my_deals(x):
    uid = x.from_user.id
    rows = await fetch(
        "SELECT * FROM deals WHERE seller_id=$1 OR buyer_id=$1 ORDER BY id DESC LIMIT 10",
        uid,
    )
    msg = x.message if isinstance(x, CallbackQuery) else x
    if isinstance(x, CallbackQuery):
        await x.answer()
    if not rows:
        return await msg.answer("هنوز معامله‌ای نداری.")
    for d in rows:
        await msg.answer(await deal_text(d), reply_markup=deal_actions(d, uid))


def deal_actions(d, uid):
    """دکمه‌های مناسب نقش کاربر و وضعیت معامله"""
    i, st = d["id"], d["status"]
    is_seller, is_buyer = uid == d["seller_id"], uid == d["buyer_id"]
    rows = []
    if is_seller and st == "created" and d["buyer_id"]:  # خریدار برای این فروشنده معامله ساخته
        rows.append([("✅ قبول می‌کنم", f"sacc:{i}", "success")])
    if is_seller and st in ("created", "accepted"):
        rows.append([("❌ لغو معامله" if st == "accepted" or not d["buyer_id"] else "❌ رد می‌کنم", f"cancel:{i}")])
    if is_buyer and st == "created":
        rows.append([("❌ لغو معامله", f"cancel:{i}")])
    if is_buyer and st == "accepted":
        rows.append([("💳 واریز کردم (ارسال رسید)", f"paid:{i}")])
    if is_seller and st == "funded":
        rows.append([("📦 ارسال تحویل به خریدار", f"deliv:{i}")])
    if is_buyer and st == "delivered":
        rows.append([("✅ تأیید می‌کنم", f"rel:{i}")])
        rows.append([("⚠️ مشکل دارم", f"dis:{i}")])
    if (is_seller or is_buyer) and st in RELAY_STATUSES:
        rows.append([("💬 پیام به طرف مقابل", f"msg:{i}")])
    return kb(*rows) if rows else None


# ------------------------------ ساخت معامله ------------------------------
@router.callback_query(F.data == "new")
@router.message(Command("new"))
async def new_deal(x, state: FSMContext):
    msg = x.message if isinstance(x, CallbackQuery) else x
    if isinstance(x, CallbackQuery):
        await x.answer()
    await upsert_user(x.from_user)
    if await is_banned(x.from_user.id):
        return
    await state.set_state(NewDeal.title)
    await msg.answer("📌 شرح معامله رو بنویس (مثلا: اکانت COD Mobile لول ۱۵۰، ۴ اسکین Legendary):")


@router.message(NewDeal.title, F.text)
async def nd_title(m: Message, state: FSMContext):
    if len(m.text) < 5 or len(m.text) > 500:
        return await m.answer("شرح باید بین ۵ تا ۵۰۰ کاراکتر باشه.")
    await state.update_data(title=m.text.strip())
    await state.set_state(NewDeal.amount)
    await m.answer("💰 مبلغ معامله به تومان (فقط عدد):")


@router.message(NewDeal.amount, F.text)
async def nd_amount(m: Message, state: FSMContext):
    amount = parse_amount(m.text)
    if not amount or amount < MIN_AMOUNT:
        return await m.answer(f"مبلغ معتبر وارد کن (حداقل {money(MIN_AMOUNT)}).")
    u = await get_user(m.from_user.id)
    if u["deals_done"] < NEW_SELLER_DEALS and amount > NEW_SELLER_LIMIT:
        return await m.answer(
            f"تا {NEW_SELLER_DEALS} معامله موفق، سقف هر معامله {money(NEW_SELLER_LIMIT)} است. "
            "این برای امنیت خریدارهاست."
        )
    await state.update_data(amount=amount)
    await state.set_state(NewDeal.payout)
    await m.answer("🏦 شماره کارت (یا آدرس کیف پول) برای دریافت پول بعد از تکمیل معامله:")


@router.message(NewDeal.payout, F.text)
async def nd_payout(m: Message, state: FSMContext, bot: Bot):
    data = await state.get_data()
    await state.clear()
    fee = round(data["amount"] * FEE_PERCENT / 100)
    row = await fetchrow(
        "INSERT INTO deals(seller_id,title,amount,fee,payout_info,status,created_at) "
        "VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id",
        m.from_user.id,
        data["title"],
        data["amount"],
        fee,
        m.text.strip(),
        "created",
        int(time.time()),
    )
    deal_id = row["id"]
    me = await bot.get_me()
    link = f"https://t.me/{me.username}?start=deal_{deal_id}"
    await m.answer(
        await deal_text(await get_deal(deal_id))
        + f"\n\n🔗 این لینک رو برای خریدار بفرست:\n{link}",
        reply_markup=kb([("❌ لغو معامله", f"cancel:{deal_id}")]),
    )


@router.callback_query(F.data.startswith("cancel:"))
async def cancel(c: CallbackQuery, bot: Bot):
    d = await get_deal(int(c.data.split(":")[1]))
    uid = c.from_user.id
    if not d or not (
        (uid == d["seller_id"] and d["status"] in ("created", "accepted"))
        or (uid == d["buyer_id"] and d["status"] == "created")
    ):
        return await c.answer("در این مرحله لغو ممکن نیست؛ اگه مشکل داری از «پیام به طرف مقابل» استفاده کن.", show_alert=True)
    if await set_status(d["id"], ["created", "accepted"], "cancelled"):
        await c.message.answer(f"معامله #{d['id']} لغو شد.")
        other = d["buyer_id"] if uid == d["seller_id"] else d["seller_id"]
        if other:
            await notify(bot, other, f"{role_of(d, uid)} معامله #{d['id']} رو لغو کرد.")
    else:
        await c.message.answer("در این مرحله لغو ممکن نیست؛ اگه مشکل داری به پشتیبانی پیام بده.")
    await c.answer()


# ------------------------------ قبول و واریز ------------------------------
@router.callback_query(F.data.startswith("acc:"))
async def accept(c: CallbackQuery, bot: Bot):
    await upsert_user(c.from_user)
    if await is_banned(c.from_user.id):
        return await c.answer()
    d = await get_deal(int(c.data.split(":")[1]))
    if not d or d["seller_id"] is None or d["buyer_id"] is not None or d["seller_id"] == c.from_user.id:
        return await c.answer("امکان‌پذیر نیست.", show_alert=True)
    if await is_banned(d["seller_id"]):
        return await c.answer("این معامله دیگه فعال نیست.", show_alert=True)
    if not await set_status(d["id"], "created", "accepted", buyer_id=c.from_user.id):
        return await c.answer("این معامله دیگه در دسترس نیست.", show_alert=True)
    total = d["amount"] + d["fee"]
    await c.message.answer(
        f"✅ معامله #{d['id']} قبول شد.\n\n"
        f"💳 مبلغ واریزی: <b>{money(total)}</b>\n{esc(PAY_INFO)}\n\n"
        f"⚠️ در توضیحات واریز یا همراه رسید، کد معامله <b>#{d['id']}</b> رو بنویس.\n"
        "بعد از واریز دکمه زیر رو بزن و عکس رسید رو بفرست.",
        reply_markup=kb([("💳 واریز کردم (ارسال رسید)", f"paid:{d['id']}")]),
    )
    await notify(
        bot,
        d["seller_id"],
        f"🛒 خریدار معامله #{d['id']} رو قبول کرد: {await user_tag(c.from_user.id)}\n"
        "منتظر واریز او باش؛ هنوز چیزی تحویل نده.",
    )
    await c.answer()


@router.callback_query(F.data.startswith("paid:"))
async def paid(c: CallbackQuery, state: FSMContext):
    d = await get_deal(int(c.data.split(":")[1]))
    if not d or c.from_user.id != d["buyer_id"] or d["status"] not in ("accepted", "paying"):
        return await c.answer("امکان‌پذیر نیست.", show_alert=True)
    await state.set_state(Receipt.wait)
    await state.update_data(deal_id=d["id"])
    await c.message.answer("📸 عکس رسید واریز رو بفرست:")
    await c.answer()


@router.message(Receipt.wait, F.content_type.in_({ContentType.PHOTO, ContentType.DOCUMENT}))
async def got_receipt(m: Message, state: FSMContext, bot: Bot):
    deal_id = (await state.get_data())["deal_id"]
    await state.clear()
    await submit_receipt(m, bot, deal_id)


async def submit_receipt(m: Message, bot: Bot, deal_id: int):
    """ثبت رسید و ارسال برای ادمین‌ها. هم از مسیر دکمه و هم از مسیر ارسال مستقیم عکس استفاده می‌شه."""
    d = await get_deal(deal_id)
    if not d or m.from_user.id != d["buyer_id"]:
        return await m.answer("این معامله پیدا نشد یا مال شما نیست.")
    ok = await set_status(deal_id, ["accepted", "paying"], "paying")
    d = await get_deal(deal_id)
    if not ok:
        return await m.answer("وضعیت معامله اجازه نمی‌ده.")
    await m.answer("رسید دریافت شد. بعد از تأیید ادمین به هر دو طرف خبر می‌دیم ⏳")
    total = d["amount"] + d["fee"]
    markup = kb([("✅ واریز تأیید شد", f"adm_ok:{deal_id}"), ("❌ رد رسید", f"adm_no:{deal_id}")])
    text = f"رسید معامله #{deal_id}\nمبلغ مورد انتظار: <b>{money(total)}</b>\n\n{await deal_text(d, True)}"
    delivered = 0
    for aid in ADMIN_IDS:
        try:
            await m.copy_to(aid)
        except Exception as e:
            logging.warning("copy to admin failed: %s", e)
        if await notify(bot, aid, text, markup):
            delivered += 1
    if not delivered:
        logging.error("receipt of deal %s reached NO admin; every admin must /start the bot once", deal_id)


@router.message(Receipt.wait)
async def receipt_wrong(m: Message):
    await m.answer("لطفا فقط عکس رسید رو بفرست.")


# ------------------------------ ادمین ------------------------------
@router.callback_query(F.data.startswith("adm_ok:"))
async def adm_ok(c: CallbackQuery, bot: Bot):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("فقط ادمین.", show_alert=True)
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    if not d or not await set_status(i, "paying", "funded"):
        return await c.answer("وضعیت معامله عوض شده.", show_alert=True)
    await c.message.answer(f"معامله #{i} → پول امانت گرفته شد ✅")
    await notify(bot, d["buyer_id"], f"✅ واریز معامله #{i} تأیید شد. منتظر تحویل فروشنده باش.")
    await notify(
        bot,
        d["seller_id"],
        f"✅ پول معامله #{i} پیش ما امانته. خریدار: {await user_tag(d['buyer_id'])}\n"
        "حالا جنس رو از داخل همین بات بفرست (هویت هر دو طرف مخفی می‌مونه) و آخرش «تحویل کامل شد» رو بزن.",
        kb([("📦 ارسال تحویل به خریدار", f"deliv:{i}")]),
    )
    await c.answer()


@router.callback_query(F.data.startswith("adm_no:"))
async def adm_no(c: CallbackQuery, bot: Bot):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("فقط ادمین.", show_alert=True)
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    if not d or not await set_status(i, "paying", "accepted"):
        return await c.answer("وضعیت معامله عوض شده.", show_alert=True)
    await c.message.answer(f"رسید معامله #{i} رد شد.")
    await notify(
        bot,
        d["buyer_id"],
        f"❌ رسید معامله #{i} تأیید نشد. دوباره واریز/رسید بفرست.",
        kb([("💳 ارسال رسید", f"paid:{i}")]),
    )
    await c.answer()


async def apply_resolution(m: Message, bot: Bot, i: int, who: str):
    """اعمال تصمیم اختلاف (buyer | seller | split). m پیامیه که جواب ادمین بهش داده می‌شه."""
    d = await get_deal(i)
    if not d:
        return await m.answer("پیدا نشد.")
    mapping = {"buyer": "refunded", "seller": "completed", "split": "split"}
    extra = {"completed_at": int(time.time())} if who == "seller" else {}
    if who not in mapping or not await set_status(i, "disputed", mapping[who], **extra):
        return await m.answer("وضعیت معامله disputed نیست یا گزینه اشتباهه.")
    if who == "buyer":
        await notify(bot, d["buyer_id"], f"⚖️ اختلاف معامله #{i} به نفع شما تمام شد. مبلغ {money(d['amount'] + d['fee'])} برمی‌گرده.")
        await notify(bot, d["seller_id"], f"⚖️ اختلاف معامله #{i} به نفع خریدار تمام شد.")
        await m.answer(f"باید {money(d['amount'] + d['fee'])} رو به خریدار برگردونی.")
    elif who == "seller":
        await execute("UPDATE users SET deals_done=deals_done+1 WHERE id=$1", d["seller_id"])
        await notify(bot, d["seller_id"], f"⚖️ اختلاف معامله #{i} به نفع شما تمام شد. پول به‌زودی واریز می‌شه.")
        await notify(bot, d["buyer_id"], f"⚖️ اختلاف معامله #{i} به نفع فروشنده تمام شد.")
        await m.answer(f"باید {money(d['amount'])} رو به فروشنده بدی:\n{esc(d['payout_info'])}")
    else:
        half = d["amount"] // 2
        await notify(bot, d["buyer_id"], f"⚖️ معامله #{i} نصف‌نصف تسویه شد.")
        await notify(bot, d["seller_id"], f"⚖️ معامله #{i} نصف‌نصف تسویه شد.")
        await m.answer(f"فروشنده: {money(half)} ({esc(d['payout_info'])})\nخریدار: {money(d['amount'] - half + d['fee'])}")


WHO_FA = {"buyer": "به نفع خریدار", "seller": "به نفع فروشنده", "split": "نصف‌نصف"}


@router.message(Command("resolve"))
async def resolve(m: Message, command: CommandObject, bot: Bot):
    """/resolve → لیست اختلاف‌های باز با دکمه | /resolve <id> buyer|seller|split → مستقیم"""
    if m.from_user.id not in ADMIN_IDS:
        return
    args = (command.args or "").split()
    if len(args) == 2 and args[0].isdigit():
        return await apply_resolution(m, bot, int(args[0]), args[1])
    rows = await fetch("SELECT * FROM deals WHERE status='disputed' ORDER BY id LIMIT 20")
    if not rows:
        return await m.answer("اختلاف بازی نداریم ✅")
    for d in rows:
        i = d["id"]
        await m.answer(
            f"{await deal_text(d, True)}\n\nدلیل اختلاف: {esc(d['dispute_reason'])}",
            reply_markup=kb(
                [("🛒 به نفع خریدار", f"res:{i}:buyer"), ("👤 به نفع فروشنده", f"res:{i}:seller")],
                [("⚖️ نصف‌نصف", f"res:{i}:split")],
            ),
        )


@router.callback_query(F.data.startswith("res:"))
async def resolve_ask(c: CallbackQuery):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("فقط ادمین.", show_alert=True)
    try:
        _, i, who = c.data.split(":")
        int(i)
    except ValueError:
        return await c.answer()
    if who not in WHO_FA:
        return await c.answer()
    await c.answer()
    await c.message.answer(
        f"مطمئنی معامله #{i} رو «{WHO_FA[who]}» ببندی؟ این کار برگشت‌پذیر نیست.",
        reply_markup=kb([("✅ بله، اعمال کن", f"resy:{i}:{who}"), ("❌ انصراف", "resn")]),
    )


@router.callback_query(F.data.startswith("resy:"))
async def resolve_do(c: CallbackQuery, bot: Bot):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("فقط ادمین.", show_alert=True)
    try:
        _, i, who = c.data.split(":")
        i = int(i)
    except ValueError:
        return await c.answer()
    await c.answer()
    await apply_resolution(c.message, bot, i, who)


@router.callback_query(F.data == "resn")
async def resolve_cancel(c: CallbackQuery):
    await c.answer("لغو شد")


@router.message(Command("deal"))
async def admin_deal(m: Message, command: CommandObject):
    if m.from_user.id not in ADMIN_IDS:
        return
    if not (command.args or "").isdigit():
        return await m.answer("فرمت: /deal شماره‌ی معامله")
    d = await get_deal(int(command.args))
    if not d:
        return await m.answer("پیدا نشد.")
    extra = f"\n\nدلیل اختلاف: {esc(d['dispute_reason'])}" if d["dispute_reason"] else ""
    await m.answer(await deal_text(d, True) + extra)


# ------------------------------ پنل مدیریت ------------------------------
admin_router = Router()
admin_router.message.filter(F.from_user.id.in_(ADMIN_IDS))  # برای غیرادمین کلا ساکت می‌مونه

HELP_ADMIN = (
    "🛠 <b>دستورات مدیریت</b>\n\n"
    "/stats — آمار کلی\n"
    "/queue — رسیدهای منتظر تأیید و اختلاف‌های باز\n"
    "/deal <code>id</code> — جزئیات یک معامله\n"
    "/resolve <code>id</code> buyer|seller|split — حل اختلاف\n"
    "/user <code>id یا @username</code> — اطلاعات کاربر و معامله‌هاش\n"
    "/ban — مسدود کردن (فوروارد پیام، آیدی، @یوزرنیم یا کد فروشنده)\n"
    "/unban — رفع مسدودی (همون روش‌ها)\n"
    "/banned — لیست مسدودها\n"
    "/setvip <code>id یا @username</code> <code>روز</code> — ویژه کردن دستی (۰ = برداشتن)\n"
    "/export — خروجی CSV همین الان\n"
    "/prechat — پیام‌های ناشناس قبل از معامله‌ی یک کاربر (برای شکایت)\n"
    "/broadcast — پیام همگانی (اطلاعیه یا تبلیغ با درصد مخاطب)\n"
    "/channels — اضافه/حذف کانال‌های عضویت اجباری\n"
    "/wipedb — پاک‌کردن کامل دیتابیس (با تأیید دو مرحله‌ای)\n\n"
    f"خروجی خودکار هر روز ساعت {EXPORT_HOUR:02d}:00 به وقت ایران ارسال می‌شه."
)


class BanMiddleware(BaseMiddleware):
    """کاربر مسدود هیچ پیام یا دکمه‌ای رو نمی‌تونه استفاده کنه (ادمین‌ها مستثنی)."""

    async def __call__(self, handler, event, data):
        u = data.get("event_from_user")
        if u and u.id not in ADMIN_IDS and await is_banned(u.id):
            if isinstance(event, CallbackQuery):
                await event.answer("دسترسی شما مسدود شده.", show_alert=True)
            return None
        return await handler(event, data)


router.message.outer_middleware(BanMiddleware())
router.callback_query.outer_middleware(BanMiddleware())


# ---- عضویت اجباری کانال (چند کانال، قابل مدیریت توسط ادمین با /channels) ----
_member_cache: dict = {}  # uid -> زمان انقضای تأیید عضویت (کش ۱۰ دقیقه‌ای تا برای هر پیام از تلگرام نپرسیم)
_channels: list = []      # [{"chat": "@name" یا "-100...", "url": "...", "title": "..."}]


def parse_channel_ref(raw: str):
    """@name، t.me/name، https://t.me/name یا آیدی عددی -100... رو به چیزی که get_chat بفهمه تبدیل می‌کنه."""
    t = (raw or "").strip()
    m = re.match(r"^(?:https?://)?(?:t\.me|telegram\.me)/([A-Za-z0-9_]{4,})/?$", t)
    if m:
        return "@" + m.group(1)
    if re.fullmatch(r"@[A-Za-z0-9_]{4,}", t):
        return t
    if re.fullmatch(r"-100\d{5,}", t):
        return t
    return None


async def load_channels():
    global _channels
    # بار اول، کانال env به‌عنوان اولین کانال ثبت می‌شه؛ بعدش فقط خود ادمین با /channels مدیریتش می‌کنه
    if not await fetchval("SELECT value FROM meta WHERE key='channels_seeded'"):
        if CHANNEL:
            await execute(
                "INSERT INTO req_channels(chat, url, title, added_at) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
                CHANNEL, CHANNEL_URL, CHANNEL, int(time.time()),
            )
        await execute(
            "INSERT INTO meta(key, value) VALUES('channels_seeded','1') ON CONFLICT (key) DO UPDATE SET value='1'"
        )
    rows = await fetch("SELECT chat, url, title FROM req_channels ORDER BY added_at, chat")
    _channels = [dict(r) for r in rows]
    _member_cache.clear()


async def missing_channels(bot: Bot, uid: int) -> list:
    """کانال‌هایی که کاربر هنوز عضوشون نیست (لیست خالی = همه‌چی اوکیه)."""
    if not _channels:
        return []
    now = time.time()
    if _member_cache.get(uid, 0) > now:
        return []
    missing = []
    for ch in _channels:
        try:
            cm = await bot.get_chat_member(ch["chat"], uid)
        except Exception as e:
            # اگه بات ادمین اون کانال نباشه، به‌جای بستن کل بات اجازه می‌دیم و خطا رو لاگ می‌کنیم
            logging.error("join check failed (is the bot an admin of %s?): %s", ch["chat"], e)
            continue
        ok = cm.status in ("member", "administrator", "creator") or (
            cm.status == "restricted" and getattr(cm, "is_member", False)
        )
        if not ok:
            missing.append(ch)
    if not missing:
        _member_cache[uid] = now + 600
    return missing


def join_kb(missing: list, arg: str = ""):
    b = InlineKeyboardBuilder()
    for ch in missing:
        b.row(InlineKeyboardButton(text=f"📢 عضویت در {ch['title']}"[:60], url=ch["url"]))
    b.row(InlineKeyboardButton(text="✅ عضو شدم", callback_data=f"chkjoin:{arg}" if arg else "chkjoin"))
    return b.as_markup()


class JoinMiddleware(BaseMiddleware):
    """تا کاربر عضو کانال‌های اجباری نشده فقط پیام عضویت می‌بینه (ادمین‌ها مستثنی)."""

    async def __call__(self, handler, event, data):
        u = data.get("event_from_user")
        if not _channels or not u or u.id in ADMIN_IDS:
            return await handler(event, data)
        if isinstance(event, CallbackQuery) and (event.data or "").startswith("chkjoin"):
            return await handler(event, data)
        if isinstance(event, Message) and event.chat.type != "private":
            return await handler(event, data)
        bot = data["bot"]
        missing = await missing_channels(bot, u.id)
        if not missing:
            return await handler(event, data)
        text = "📢 برای استفاده از بات اول عضو کانال‌های زیر شو، بعد دکمه‌ی «عضو شدم» رو بزن."
        if isinstance(event, CallbackQuery):
            await event.answer()
            await bot.send_message(u.id, text, reply_markup=join_kb(missing))
        else:
            arg = ""
            parts = (event.text or "").split(maxsplit=1)
            if len(parts) == 2 and parts[0].startswith("/start") and valid_start_arg(parts[1]):
                arg = parts[1]  # لینک معامله حفظ می‌شه تا بعد از عضویت ادامه پیدا کنه
            await event.answer(text, reply_markup=join_kb(missing, arg))
        return None


router.message.outer_middleware(JoinMiddleware())
router.callback_query.outer_middleware(JoinMiddleware())


@router.callback_query(F.data.startswith("chkjoin"))
async def check_join(c: CallbackQuery, bot: Bot):
    missing = await missing_channels(bot, c.from_user.id)
    if missing:
        return await c.answer("هنوز عضو همه‌ی کانال‌ها نشدی ❗️ اول عضو شو، بعد دوباره بزن.", show_alert=True)
    await c.answer("✅ عضویتت تأیید شد")
    arg = c.data.partition(":")[2]
    if valid_start_arg(arg):
        me = await bot.get_me()
        b = InlineKeyboardBuilder()
        b.row(InlineKeyboardButton(text="➡️ ادامه‌ی معامله", url=f"https://t.me/{me.username}?start={arg}"))
        await bot.send_message(
            c.from_user.id, "✅ عضویتت تأیید شد. برای ادامه‌ی معامله دکمه‌ی زیر رو بزن:", reply_markup=b.as_markup()
        )
    else:
        await bot.send_message(c.from_user.id, "✅ عضویتت تأیید شد.", reply_markup=main_menu())


async def check_channel(bot: Bot):
    """موقع استارت چک می‌کنه بات ادمین همه‌ی کانال‌های اجباری هست؛ وگرنه به ادمین‌ها هشدار می‌ده."""
    if not _channels:
        return
    me = await bot.get_me()
    for ch in _channels:
        try:
            cm = await bot.get_chat_member(ch["chat"], me.id)
            if cm.status not in ("administrator", "creator"):
                raise RuntimeError(f"وضعیت بات در کانال: {cm.status}")
        except Exception as e:
            logging.error("channel check failed: %s", e)
            await notify_admins(
                bot,
                f"⚠️ عضویت اجباری درست کار نمی‌کنه: بات باید <b>ادمین</b> کانال {esc(ch['chat'])} باشه.\n{esc(e)}",
            )


async def announce_deploy(bot: Bot):
    """بعد از هر دیپلوی جدید به ادمین‌ها خبر می‌ده (ری‌استارت معمولی همون دیپلوی پیام نمی‌ده)."""
    ver = os.getenv("RAILWAY_DEPLOYMENT_ID") or os.getenv("RAILWAY_GIT_COMMIT_SHA") or ""
    if ver:
        last = await fetchval("SELECT value FROM meta WHERE key='deploy_id'")
        if last == ver:
            return
        await execute(
            "INSERT INTO meta(key, value) VALUES('deploy_id', $1) "
            "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
            ver,
        )
    sha = os.getenv("RAILWAY_GIT_COMMIT_SHA", "")[:7]
    await notify_admins(bot, "✅ آپدیت انجام شد." + (f"\nنسخه: <code>{sha}</code>" if sha else ""))


def fmt_ts(ts) -> str:
    if not ts:
        return "-"
    return datetime.fromtimestamp(ts, TZ).strftime("%Y-%m-%d %H:%M")


def day_start_ts(days_back: int = 0) -> int:
    """شروع روز (۰۰:۰۰ به وقت ایران)، days_back روز قبل."""
    d = datetime.now(TZ).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=days_back)
    return int(d.timestamp())


async def find_user(arg: str):
    a = (arg or "").strip().lstrip("@")
    if not a:
        return None
    if a.isdigit():
        return await get_user(int(a))
    return await fetchrow("SELECT * FROM users WHERE lower(username)=lower($1)", a)


@admin_router.message(Command("admin", "help"))
async def admin_help(m: Message):
    await m.answer(HELP_ADMIN)


async def completed_summary(ts=None) -> str:
    if ts is None:
        r = await fetchrow(
            "SELECT COUNT(*) AS c, COALESCE(SUM(amount),0)::bigint AS v, COALESCE(SUM(fee),0)::bigint AS f "
            "FROM deals WHERE status='completed'"
        )
    else:
        r = await fetchrow(
            "SELECT COUNT(*) AS c, COALESCE(SUM(amount),0)::bigint AS v, COALESCE(SUM(fee),0)::bigint AS f "
            "FROM deals WHERE status='completed' AND completed_at>=$1",
            ts,
        )
    return f"{r['c']} معامله | حجم {money(r['v'])} | کارمزد {money(r['f'])}"


@admin_router.message(Command("stats"))
async def stats(m: Message):
    t0, t7, t30 = day_start_ts(0), day_start_ts(6), day_start_ts(29)
    users_total = await fetchval("SELECT COUNT(*) FROM users")
    banned = await fetchval("SELECT COUNT(*) FROM users WHERE banned=1")
    new_u1 = await fetchval("SELECT COUNT(*) FROM users WHERE joined_at>=$1", t0)
    new_u7 = await fetchval("SELECT COUNT(*) FROM users WHERE joined_at>=$1", t7)
    new_d1 = await fetchval("SELECT COUNT(*) FROM deals WHERE created_at>=$1", t0)
    new_d7 = await fetchval("SELECT COUNT(*) FROM deals WHERE created_at>=$1", t7)
    rows = await fetch(
        "SELECT status, COUNT(*) AS c, COALESCE(SUM(amount+fee),0)::bigint AS total FROM deals GROUP BY status"
    )
    by = {r["status"]: r for r in rows}

    def cnt(s: str) -> int:
        return by[s]["c"] if s in by else 0

    held = sum(by[s]["total"] for s in ("funded", "delivered", "disputed") if s in by)
    status_lines = "\n".join(f"• {STATUS_FA[s]}: {by[s]['c']}" for s in STATUS_FA if s in by) or "—"
    await m.answer(
        "📊 <b>آمار</b> (روز از ۰۰:۰۰ به وقت ایران)\n\n"
        f"👥 کاربران: {users_total} (امروز +{new_u1} | ۷ روز اخیر +{new_u7}) | مسدود: {banned}\n"
        f"🧾 معامله‌ی جدید: امروز {new_d1} | ۷ روز اخیر {new_d7}\n\n"
        f"🔒 پول در امانت (الان): <b>{money(held)}</b>\n"
        f"⏳ رسید منتظر تأیید: {cnt('paying')}\n"
        f"📦 تحویل‌شده، منتظر تأیید خریدار: {cnt('delivered')}\n"
        f"⚠️ اختلاف باز: {cnt('disputed')}\n\n"
        "✅ <b>تکمیل‌شده</b>\n"
        f"امروز: {await completed_summary(t0)}\n"
        f"۷ روز اخیر: {await completed_summary(t7)}\n"
        f"۳۰ روز اخیر: {await completed_summary(t30)}\n"
        f"کل: {await completed_summary()}\n\n"
        f"<b>وضعیت معامله‌ها</b>\n{status_lines}"
    )


@admin_router.message(Command("queue"))
async def queue(m: Message):
    rows = await fetch("SELECT * FROM deals WHERE status IN ('paying','disputed') ORDER BY id LIMIT 20")
    if not rows:
        return await m.answer("صف خالیه ✅")
    for d in rows:
        if d["status"] == "paying":
            markup = kb([("✅ واریز تأیید شد", f"adm_ok:{d['id']}"), ("❌ رد رسید", f"adm_no:{d['id']}")])
            text = f"{await deal_text(d, True)}\n💳 مبلغ مورد انتظار: <b>{money(d['amount'] + d['fee'])}</b>"
        else:
            markup = kb(
                [("🛒 به نفع خریدار", f"res:{d['id']}:buyer"), ("👤 به نفع فروشنده", f"res:{d['id']}:seller")],
                [("⚖️ نصف‌نصف", f"res:{d['id']}:split")],
            )
            text = (
                f"{await deal_text(d, True)}\n\nدلیل اختلاف: {esc(d['dispute_reason'])}\n"
                f"/resolve {d['id']} buyer|seller|split"
            )
        await m.answer(text, reply_markup=markup)


@admin_router.message(Command("user"))
async def user_info(m: Message, command: CommandObject):
    u = await find_user(command.args)
    if not u:
        return await m.answer("کاربر پیدا نشد. (باید حداقل یک بار بات رو استارت کرده باشه)\nفرمت: /user id یا @username")
    deals = await fetch(
        "SELECT * FROM deals WHERE seller_id=$1 OR buyer_id=$1 ORDER BY id DESC LIMIT 10", u["id"]
    )
    rating = (
        f"{u['rating_sum'] / u['rating_count']:.1f} از {u['rating_count']} رأی" if u["rating_count"] else "بدون امتیاز"
    )
    uname = f"@{esc(u['username'])}" if u["username"] else "—"
    lines = [
        "👤 <b>کاربر</b>",
        f"نام: <a href=\"tg://user?id={u['id']}\">{esc(u['name'])}</a>",
        f"یوزرنیم: {uname}",
        f"آیدی: <code>{u['id']}</code>",
        f"عضویت: {fmt_ts(u['joined_at'])}",
        f"معامله موفق: {u['deals_done']} | امتیاز: {rating}",
        f"وضعیت: {'🚫 مسدود' if u['banned'] else 'عادی'}",
    ]
    if deals:
        lines.append("\n<b>آخرین معامله‌ها</b>")
        for d in deals:
            role = "فروشنده" if d["seller_id"] == u["id"] else "خریدار"
            lines.append(f"#{d['id']} | {role} | {money(d['amount'])} | {STATUS_FA.get(d['status'], d['status'])}")
    await m.answer("\n".join(lines))


OPEN_STATUSES = ("created", "accepted", "paying", "funded", "delivered", "disputed")


admin_router.callback_query.filter(F.from_user.id.in_(ADMIN_IDS))


class AdminFlow(StatesGroup):
    ban = State()
    unban = State()
    bc_wait = State()
    ch_add = State()
    prechat = State()


# ---- پیدا کردن کاربر به هر روشی که ادمین راحت‌تره ----
TARGET_HELP = (
    "هر کدوم از اینا رو بفرست:\n"
    "• یه پیام از اون کاربر رو فوروارد کن (راحت‌ترین راه)\n"
    "• آیدی عددی\n"
    "• @یوزرنیم\n"
    "• کد ۶ حرفی فروشنده (مثل K7M2QX)\n\n"
    "لغو: /cancel"
)


async def resolve_target(m: Message, raw: str):
    """برمی‌گردونه (uid یا None). فوروارد، آیدی عددی، @یوزرنیم، لینک t.me یا کد فروشنده."""
    fo = getattr(m, "forward_origin", None)
    su = getattr(fo, "sender_user", None) if fo else None
    if su:
        return su.id
    a = (raw or "").strip()
    a = re.sub(r"^(?:https?://)?(?:t\.me|telegram\.me)/", "", a).strip().lstrip("@").strip()
    if not a:
        return None
    if a.isdigit():
        return int(a)
    row = await fetchrow("SELECT id FROM users WHERE lower(username)=lower($1)", a)
    if row:
        return row["id"]
    if re.fullmatch(r"[A-Za-z2-9]{6}", a):
        row = await fetchrow("SELECT id FROM users WHERE public_code=$1", a.upper())
        if row:
            return row["id"]
    return None


async def do_ban(m: Message, uid: int):
    if uid in ADMIN_IDS:
        return await m.answer("نمی‌شه ادمین رو بن کرد.")
    await execute(
        "INSERT INTO users(id, banned, joined_at) VALUES($1,1,$2) ON CONFLICT (id) DO UPDATE SET banned=1",
        uid,
        int(time.time()),
    )
    u = await get_user(uid)
    who = f"@{esc(u['username'])}" if u and u["username"] else (esc(u["name"]) if u and u["name"] else "")
    active = await fetch(
        "SELECT id, status FROM deals WHERE (seller_id=$1 OR buyer_id=$1) AND status = ANY($2::text[]) ORDER BY id",
        uid,
        list(OPEN_STATUSES),
    )
    text = f"🚫 کاربر <code>{uid}</code> {who} مسدود شد."
    if active:
        items = "، ".join(f"#{d['id']} ({d['status']})" for d in active)
        text += (
            f"\n\n⚠️ این کاربر معامله‌ی باز داره: {items}\n"
            "مسدودها دیگه هیچ دکمه‌ای رو نمی‌تونن بزنن؛ تکلیف این معامله‌ها (به‌خصوص اگه پول در امانته) "
            "رو باید خودت دستی مشخص کنی."
        )
    await m.answer(text)


@admin_router.message(Command("ban"))
async def ban_cmd(m: Message, command: CommandObject, state: FSMContext):
    arg = (command.args or "").strip()
    if not arg:
        await state.set_state(AdminFlow.ban)
        return await m.answer("🚫 <b>کی رو مسدود کنم؟</b>\n\n" + TARGET_HELP)
    uid = await resolve_target(m, arg)
    if not uid:
        await state.set_state(AdminFlow.ban)
        return await m.answer("کاربر پیدا نشد.\n\n" + TARGET_HELP)
    await state.clear()
    await do_ban(m, uid)


@admin_router.message(AdminFlow.ban, NOT_CMD)
async def ban_target(m: Message, state: FSMContext):
    uid = await resolve_target(m, m.text or "")
    if not uid:
        return await m.answer("کاربر پیدا نشد (اگه فوروارد کردی، ممکنه کاربر اکانتش رو مخفی کرده باشه).\n\n" + TARGET_HELP)
    await state.clear()
    await do_ban(m, uid)


@admin_router.message(Command("unban"))
async def unban_cmd(m: Message, command: CommandObject, state: FSMContext):
    arg = (command.args or "").strip()
    uid = await resolve_target(m, arg) if arg else None
    if not uid:
        await state.set_state(AdminFlow.unban)
        return await m.answer("✅ <b>مسدودی کی برداشته بشه؟</b>\n\n" + TARGET_HELP)
    await state.clear()
    await execute("UPDATE users SET banned=0 WHERE id=$1", uid)
    await m.answer(f"✅ مسدودی کاربر <code>{uid}</code> برداشته شد.")


@admin_router.message(AdminFlow.unban, NOT_CMD)
async def unban_target(m: Message, state: FSMContext):
    uid = await resolve_target(m, m.text or "")
    if not uid:
        return await m.answer("کاربر پیدا نشد.\n\n" + TARGET_HELP)
    await state.clear()
    await execute("UPDATE users SET banned=0 WHERE id=$1", uid)
    await m.answer(f"✅ مسدودی کاربر <code>{uid}</code> برداشته شد.")


# ---- گزارش پیام‌های ناشناس قبل از معامله (برای رسیدگی به شکایت) ----
async def show_prechat(m: Message, uid: int):
    rows = await fetch(
        "SELECT * FROM deal_msgs WHERE kind='prechat' AND (from_id=$1 OR to_id=$1) ORDER BY id DESC LIMIT 40", uid
    )
    if not rows:
        return await m.answer("پیام ناشناسی برای این کاربر ثبت نشده.")
    lines = [f"📩 آخرین پیام‌های ناشناس کاربر <code>{uid}</code> ({len(rows)} مورد، قدیمی به جدید):\n"]
    for r in reversed(rows):
        a = await user_tag(r["from_id"], True)
        b = await user_tag(r["to_id"], True) if r["to_id"] else "?"
        lines.append(f"{fmt_ts(r['created_at'])}\n{a} ➜ {b}\n{esc(r['text'])}\n")
    text = "\n".join(lines)
    for i in range(0, len(text), 3800):
        await m.answer(text[i:i + 3800])


@admin_router.message(Command("prechat"))
async def prechat_cmd(m: Message, command: CommandObject, state: FSMContext):
    arg = (command.args or "").strip()
    uid = await resolve_target(m, arg) if arg else None
    if not uid:
        await state.set_state(AdminFlow.prechat)
        return await m.answer("📩 <b>پیام‌های ناشناس کدوم کاربر؟</b>\n\n" + TARGET_HELP)
    await state.clear()
    await show_prechat(m, uid)


@admin_router.message(AdminFlow.prechat, NOT_CMD)
async def prechat_target(m: Message, state: FSMContext):
    uid = await resolve_target(m, m.text or "")
    if not uid:
        return await m.answer("کاربر پیدا نشد.\n\n" + TARGET_HELP)
    await state.clear()
    await show_prechat(m, uid)


# ---- پیام همگانی: اطلاعیه و تبلیغ (با درصد مخاطب) ----
_bc_pending: dict = {}  # admin_id -> {"chat_id", "msg_id", "html", "has_media", "can_caption", "kind", "pct"}
AD_PREFIX = "📢 <b>تبلیغ</b>\n\n"
AD_FOOTER = "\n\n— برای قطع تبلیغ‌ها: /ads"


async def bc_recipients(kind: str, pct: int) -> list:
    sql = "SELECT id FROM users WHERE banned=0"
    if kind == "ad":
        sql += " AND ads_off=0"
    ids = [r["id"] for r in await fetch(sql)]
    if pct >= 100 or not ids:
        return ids
    k = max(1, math.ceil(len(ids) * pct / 100))
    return random.sample(ids, min(k, len(ids)))


@admin_router.message(Command("broadcast"))
async def broadcast_cmd(m: Message, state: FSMContext):
    await state.set_state(AdminFlow.bc_wait)
    await m.answer(
        "📣 <b>پیام همگانی</b>\n\nپیامی که می‌خوای برای کاربرها بره رو همین‌جا بفرست "
        "(متن، یا عکس/ویدیو با کپشن؛ فرمت و لینک‌ها حفظ می‌شه).\n\nلغو: /cancel"
    )


@admin_router.message(AdminFlow.bc_wait, NOT_CMD)
async def broadcast_msg(m: Message, state: FSMContext):
    await state.clear()
    ct = m.content_type
    _bc_pending[m.from_user.id] = {
        "chat_id": m.chat.id,
        "msg_id": m.message_id,
        "html": m.html_text if (m.text or m.caption) else "",
        "is_text": ct == ContentType.TEXT,
        "can_caption": ct in (ContentType.PHOTO, ContentType.VIDEO, ContentType.DOCUMENT, ContentType.ANIMATION),
        "kind": None,
        "pct": 100,
    }
    n_all = len(await bc_recipients("ann", 100))
    await m.answer(
        f"این پیام برای چه کاری هست؟ (کل کاربرها: {n_all})",
        reply_markup=kb(
            [("📣 اطلاعیه (به همه)", "bck:ann")],
            [("💰 تبلیغ (با درصد مخاطب)", "bck:ad")],
            [("❌ لغو", "bcx")],
        ),
    )


async def bc_confirm_card(c: CallbackQuery, p: dict):
    ids = await bc_recipients(p["kind"], p["pct"])
    p["count"] = len(ids)
    label = "اطلاعیه" if p["kind"] == "ann" else f"تبلیغ — {p['pct']}٪ از کاربرها"
    await c.message.answer(
        f"🔎 <b>{label}</b>\nحدود <b>{len(ids)}</b> نفر دریافت می‌کنن (مسدودها"
        + ("، و کسانی که تبلیغ رو قطع کردن" if p["kind"] == "ad" else "")
        + " حساب نمی‌شن).\nارسال کنم؟",
        reply_markup=kb([("✅ ارسال", "bcgo")], [("❌ لغو", "bcx")]),
    )


@admin_router.callback_query(F.data.startswith("bck:"))
async def bc_kind(c: CallbackQuery):
    await c.answer()
    p = _bc_pending.get(c.from_user.id)
    if not p:
        return await c.message.answer("پیامی برای ارسال نیست؛ دوباره /broadcast بزن.")
    p["kind"] = c.data.split(":")[1]
    if p["kind"] == "ann":
        p["pct"] = 100
        return await bc_confirm_card(c, p)
    await c.message.answer(
        "تبلیغ برای چند درصد از کاربرها بره؟ (هر بار به‌صورت تصادفی انتخاب می‌شن)",
        reply_markup=kb(
            [("۱۰٪", "bcp:10"), ("۲۵٪", "bcp:25")],
            [("۵۰٪", "bcp:50"), ("۱۰۰٪", "bcp:100")],
            [("❌ لغو", "bcx")],
        ),
    )


@admin_router.callback_query(F.data.startswith("bcp:"))
async def bc_pct(c: CallbackQuery):
    await c.answer()
    p = _bc_pending.get(c.from_user.id)
    if not p or p.get("kind") != "ad":
        return await c.message.answer("پیامی برای ارسال نیست؛ دوباره /broadcast بزن.")
    p["pct"] = max(1, min(100, int(c.data.split(":")[1])))
    await bc_confirm_card(c, p)


@admin_router.callback_query(F.data == "bcx")
async def bc_cancel(c: CallbackQuery):
    await c.answer()
    _bc_pending.pop(c.from_user.id, None)
    await c.message.answer("ارسال لغو شد.")


@admin_router.callback_query(F.data == "bcgo")
async def bc_go(c: CallbackQuery, bot: Bot):
    p = _bc_pending.pop(c.from_user.id, None)
    if not p or not p.get("kind"):
        await c.answer("پیامی برای ارسال نیست.", show_alert=True)
        return
    await c.answer("ارسال شروع شد")
    ids = await bc_recipients(p["kind"], p["pct"])
    await c.message.answer(f"⏳ ارسال برای {len(ids)} نفر شروع شد؛ وقتی تموم شد گزارش می‌دم.")
    asyncio.create_task(run_broadcast(bot, c.from_user.id, p, ids))


async def send_one(bot: Bot, uid: int, p: dict) -> bool:
    ad = p["kind"] == "ad"
    for _ in range(2):
        try:
            if p["is_text"]:
                body = (AD_PREFIX + p["html"] + AD_FOOTER) if ad else p["html"]
                await bot.send_message(uid, body)
            elif p["can_caption"] and ad:
                await bot.copy_message(uid, p["chat_id"], p["msg_id"], caption=AD_PREFIX + p["html"] + AD_FOOTER)
            else:
                await bot.copy_message(uid, p["chat_id"], p["msg_id"])
            return True
        except TelegramRetryAfter as e:  # محدودیت سرعت تلگرام: صبر می‌کنیم و یک بار دیگه تلاش می‌کنیم
            await asyncio.sleep(e.retry_after + 1)
        except Exception:
            return False
    return False


async def run_broadcast(bot: Bot, admin_id: int, p: dict, ids: list):
    ok = fail = 0
    for uid in ids:
        if await send_one(bot, uid, p):
            ok += 1
        else:
            fail += 1
        await asyncio.sleep(0.06)  # حدود ۱۶ پیام در ثانیه، زیر سقف تلگرام
    await execute(
        "INSERT INTO broadcasts(kind, pct, targeted, sent, failed, created_at) VALUES($1,$2,$3,$4,$5,$6)",
        p["kind"], p["pct"], len(ids), ok, fail, int(time.time()),
    )
    await notify(
        bot, admin_id,
        f"✅ ارسال تموم شد\nنوع: {'اطلاعیه' if p['kind'] == 'ann' else 'تبلیغ ' + str(p['pct']) + '٪'}\n"
        f"موفق: {ok} | ناموفق (بات رو بلاک کردن و ...): {fail}",
    )


@router.message(Command("ads"))
async def ads_toggle(m: Message):
    await upsert_user(m.from_user)
    off = await fetchval("SELECT ads_off FROM users WHERE id=$1", m.from_user.id)
    await execute("UPDATE users SET ads_off=$2 WHERE id=$1", m.from_user.id, 0 if off else 1)
    await m.answer(
        "✅ تبلیغ‌ها دوباره برات فعال شد. برای قطع: /ads" if off
        else "🔕 دیگه تبلیغ برات نمی‌فرستیم. (اطلاعیه‌های مهم بات و پیام‌های معامله همچنان می‌رسه.) برای فعال‌سازی دوباره: /ads"
    )


# ---- مدیریت کانال‌های عضویت اجباری ----
MAX_CHANNELS = 5


def channels_view():
    if not _channels:
        text = "📢 <b>عضویت اجباری</b>\nالان هیچ کانالی ثبت نیست؛ یعنی عضویت اجباری خاموشه."
    else:
        text = "📢 <b>کانال‌های عضویت اجباری</b>\n" + "\n".join(
            f"{i}. {esc(ch['title'])} — <code>{esc(ch['chat'])}</code>" for i, ch in enumerate(_channels, 1)
        )
    rows = [[(f"❌ حذف {ch['title']}"[:40], f"chdel:{ch['chat']}")] for ch in _channels]
    if len(_channels) < MAX_CHANNELS:
        rows.append([("➕ افزودن کانال", "chadd")])
    return text, kb(*rows)


@admin_router.message(Command("channels"))
async def channels_cmd(m: Message):
    text, markup = channels_view()
    await m.answer(text, reply_markup=markup)


@admin_router.callback_query(F.data.startswith("chdel:"))
async def channel_del(c: CallbackQuery):
    chat = c.data.split(":", 1)[1]
    await execute("DELETE FROM req_channels WHERE chat=$1", chat)
    await load_channels()
    await c.answer("حذف شد")
    text, markup = channels_view()
    await c.message.answer(text, reply_markup=markup)


@admin_router.callback_query(F.data == "chadd")
async def channel_add_start(c: CallbackQuery, state: FSMContext):
    await c.answer()
    if len(_channels) >= MAX_CHANNELS:
        return await c.message.answer(f"حداکثر {MAX_CHANNELS} کانال می‌شه گذاشت (بیشتر از این کاربر رو فراری می‌ده).")
    await state.set_state(AdminFlow.ch_add)
    await c.message.answer(
        "آیدی یا لینک کانال رو بفرست (مثل <code>@mychannel</code> یا <code>https://t.me/mychannel</code>).\n"
        "برای کانال خصوصی، آیدی عددی‌ش رو بفرست (مثل <code>-1001234567890</code>).\n"
        "⚠️ اول بات رو توی اون کانال <b>ادمین</b> کن.\n\nلغو: /cancel"
    )


@admin_router.message(AdminFlow.ch_add, F.text, NOT_CMD)
async def channel_add(m: Message, state: FSMContext, bot: Bot):
    ref = parse_channel_ref(m.text)
    if not ref:
        return await m.answer("فرمت درست نیست. مثال: @mychannel یا https://t.me/mychannel یا -1001234567890")
    try:
        chat = await bot.get_chat(ref)
        me = await bot.get_me()
        cm = await bot.get_chat_member(chat.id, me.id)
    except Exception as e:
        return await m.answer(f"به این کانال دسترسی ندارم: {esc(e)}\nمطمئن شو آیدی درسته و بات توش ادمینه.")
    if cm.status not in ("administrator", "creator"):
        return await m.answer("بات توی این کانال ادمین نیست؛ اول ادمینش کن و دوباره بفرست.")
    key = f"@{chat.username}" if chat.username else str(chat.id)
    if any(ch["chat"] == key for ch in _channels):
        await state.clear()
        return await m.answer("این کانال از قبل توی لیسته.")
    url = f"https://t.me/{chat.username}" if chat.username else (chat.invite_link or "")
    if not url:
        try:
            url = await bot.export_chat_invite_link(chat.id)
        except Exception as e:
            return await m.answer(f"نتونستم لینک دعوت بسازم: {esc(e)}\nبات باید اجازه‌ی «دعوت از طریق لینک» داشته باشه.")
    await state.clear()
    await execute(
        "INSERT INTO req_channels(chat, url, title, added_at) VALUES($1,$2,$3,$4) "
        "ON CONFLICT (chat) DO UPDATE SET url=EXCLUDED.url, title=EXCLUDED.title",
        key, url, chat.title or key, int(time.time()),
    )
    await load_channels()
    text, markup = channels_view()
    await m.answer("✅ اضافه شد.\n\n" + text, reply_markup=markup)


@admin_router.message(Command("setvip"))
async def setvip_cmd(m: Message, command: CommandObject, bot: Bot):
    parts = (command.args or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        return await m.answer("فرمت: /setvip id یا @username روز\nمثال: /setvip @ali 30  |  برای برداشتن: /setvip @ali 0")
    u = await find_user(parts[0])
    if not u:
        return await m.answer("کاربر پیدا نشد.")
    days = int(parts[1])
    if days == 0:
        await execute("UPDATE users SET featured_until=NULL WHERE id=$1", u["id"])
        return await m.answer("جایگاه ویژه برداشته شد.")
    until = await fetchval(
        "UPDATE users SET featured_until = GREATEST(COALESCE(featured_until,0), $2::bigint) + $3::bigint * 86400 "
        "WHERE id=$1 RETURNING featured_until",
        u["id"],
        int(time.time()),
        days,
    )
    await m.answer(f"✅ کاربر <code>{u['id']}</code> تا {fmt_ts(until)} ویژه شد.")
    await notify(bot, u["id"], f"👑 جایگاه ویژه‌ات فعال شد! تا {fmt_ts(until)} بالای ویترین هستی.")


_wipe_tokens: dict = {}  # admin_id -> (کد تأیید، زمان انقضا)


@admin_router.message(Command("wipedb"))
async def wipedb_cmd(m: Message, command: CommandObject, bot: Bot):
    """پاک‌کردن کامل دیتابیس. دو مرحله‌ایه: اول کد تأیید می‌گیری، بعد با همون کد دوباره می‌فرستی."""
    parts = (command.args or "").split()
    held = await fetchval("SELECT COUNT(*) FROM deals WHERE status IN ('paying','funded','delivered','disputed')")
    tok = _wipe_tokens.get(m.from_user.id)
    if parts and tok and parts[0] == tok[0] and time.time() < tok[1] and (held == 0 or parts[1:] == ["force"]):
        _wipe_tokens.pop(m.from_user.id, None)
        await send_export(bot, [m.from_user.id])  # آخرین نسخه‌ی پشتیبان قبل از پاک‌شدن
        await execute("TRUNCATE TABLE ratings, deals, deal_msgs, vip_orders, users RESTART IDENTITY")
        _member_cache.clear()
        return await m.answer("🗑 دیتابیس کامل پاک شد. (خروجی CSV قبل از پاک‌شدن برات فرستاده شد.)")
    users_n = await fetchval("SELECT COUNT(*) FROM users")
    deals_n = await fetchval("SELECT COUNT(*) FROM deals")
    code = str(secrets.randbelow(9000) + 1000)
    _wipe_tokens[m.from_user.id] = (code, time.time() + 90)
    cmd = f"/wipedb {code}" + (" force" if held else "")
    warn = (
        f"⚠️ <b>پاک‌کردن کامل دیتابیس</b>\n"
        f"{users_n} کاربر و {deals_n} معامله (به‌همراه امتیازها و سفارش‌های ویژه) برای همیشه پاک می‌شن و برگشت نداره. "
        "قبلش یه خروجی CSV برات فرستاده می‌شه.\n"
    )
    if held:
        warn += (
            f"\n🚨 <b>{held} معامله‌ی باز</b> (واریز، امانت، تحویل یا اختلاف) داریم که ممکنه پول مردم توشون باشه. "
            "اگه پاک بشن، سابقه‌شون رو از دست می‌دی. اول تکلیفشون رو مشخص کن.\n"
        )
    await m.answer(warn + f"\nبرای تأیید، ظرف ۹۰ ثانیه دقیقاً این رو بفرست:\n<code>{cmd}</code>")


@admin_router.message(Command("banned"))
async def banned_list(m: Message):
    rows = await fetch("SELECT id, username, name FROM users WHERE banned=1 ORDER BY id LIMIT 100")
    if not rows:
        return await m.answer("کسی مسدود نیست.")
    await m.answer(
        "🚫 <b>مسدودها</b>\n"
        + "\n".join(f"<code>{r['id']}</code> | {('@' + esc(r['username'])) if r['username'] else esc(r['name'])}" for r in rows)
    )


# ---- خروجی CSV ----
DEAL_COLS = [
    "id", "seller_id", "buyer_id", "title", "amount", "fee", "payout_info", "status",
    "dispute_reason", "created_at", "delivered_at", "completed_at", "reminded",
]
USER_COLS = ["id", "username", "name", "deals_done", "rating_sum", "rating_count", "banned", "joined_at"]
RATING_COLS = ["deal_id", "rater_id", "target_id", "score"]
TS_COLS = {"created_at", "delivered_at", "completed_at", "joined_at"}


def csv_cell(col: str, v):
    if v is None:
        return ""
    if col in TS_COLS:
        return fmt_ts(v)
    if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + v  # جلوگیری از اجرای فرمول وقتی فایل توی Excel باز می‌شه
    return v


def to_csv(rows, cols) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(cols)
    for r in rows:
        w.writerow([csv_cell(c, r[c]) for c in cols])
    return buf.getvalue().encode("utf-8-sig")  # BOM تا Excel فارسی رو درست نشون بده


async def send_export(bot: Bot, chat_ids=None):
    stamp = datetime.now(TZ).strftime("%Y-%m-%d_%H%M")
    deals = await fetch("SELECT * FROM deals ORDER BY id")
    users = await fetch("SELECT * FROM users ORDER BY id")
    ratings = await fetch("SELECT * FROM ratings ORDER BY deal_id, rater_id")
    files = [
        (f"deals_{stamp}.csv", to_csv(deals, DEAL_COLS)),
        (f"users_{stamp}.csv", to_csv(users, USER_COLS)),
        (f"ratings_{stamp}.csv", to_csv(ratings, RATING_COLS)),
    ]
    caption = f"📦 خروجی {stamp} (وقت ایران)\n{len(deals)} معامله | {len(users)} کاربر | {len(ratings)} امتیاز"
    for aid in chat_ids or ADMIN_IDS:
        for n, (name, data) in enumerate(files):
            try:
                await bot.send_document(
                    aid, BufferedInputFile(data, filename=name), caption=caption if n == 0 else None
                )
            except Exception as e:
                logging.warning("export to %s failed: %s", aid, e)


@admin_router.message(Command("export"))
async def export_now(m: Message, bot: Bot):
    await send_export(bot, [m.from_user.id])


async def export_loop(bot: Bot):
    """هر روز ساعت EXPORT_HOUR به وقت ایران خروجی رو برای ادمین‌ها می‌فرسته."""
    while True:
        now = datetime.now(TZ)
        nxt = now.replace(hour=EXPORT_HOUR, minute=0, second=0, microsecond=0)
        if nxt <= now:
            nxt += timedelta(days=1)
        await asyncio.sleep((nxt - now).total_seconds())
        try:
            await send_export(bot)
        except Exception as e:
            logging.exception("daily export failed: %s", e)
        await asyncio.sleep(60)  # جلوگیری از ارسال دوباره‌ی همون دقیقه


# ------------------------------ تحویل / تأیید / اختلاف ------------------------------
@router.callback_query(F.data.startswith("rel:"))
async def release(c: CallbackQuery, bot: Bot):
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    if not d or c.from_user.id != d["buyer_id"]:
        return await c.answer("اجازه نداری.", show_alert=True)
    if not await set_status(i, "delivered", "completed", completed_at=int(time.time())):
        return await c.answer("وضعیت معامله اجازه نمی‌ده.", show_alert=True)
    await execute("UPDATE users SET deals_done=deals_done+1 WHERE id IN ($1,$2)", d["seller_id"], d["buyer_id"])

    def rate_kb():
        return kb([(f"{n}⭐", f"rate:{i}:{n}") for n in range(1, 6)])

    await c.message.answer("معامله تکمیل شد ✅ به طرف مقابل امتیاز بده:", reply_markup=rate_kb())
    await notify(bot, d["seller_id"], f"🎉 خریدار معامله #{i} رو تأیید کرد. پول به‌زودی واریز می‌شه.\nبه خریدار امتیاز بده:", rate_kb())
    await notify_admins(
        bot,
        f"💸 <b>تسویه لازم:</b> معامله #{i}\nمبلغ به فروشنده: <b>{money(d['amount'])}</b>\n"
        f"مقصد: {esc(d['payout_info'])}\nکارمزد شما: {money(d['fee'])}",
    )
    await c.answer()


@router.callback_query(F.data.startswith("dis:"))
async def dispute_start(c: CallbackQuery, state: FSMContext):
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    if not d or c.from_user.id != d["buyer_id"] or d["status"] != "delivered":
        return await c.answer("امکان‌پذیر نیست.", show_alert=True)
    await state.set_state(Dispute.reason)
    await state.update_data(deal_id=i)
    await c.message.answer("مشکل رو دقیق بنویس (می‌تونی بعدش مدارک رو به پشتیبانی بدی):")
    await c.answer()


@router.message(Dispute.reason, F.text)
async def dispute_reason(m: Message, state: FSMContext, bot: Bot):
    i = (await state.get_data())["deal_id"]
    await state.clear()
    d = await get_deal(i)
    if not d or not await set_status(i, "delivered", "disputed", dispute_reason=m.text[:1000]):
        return await m.answer("وضعیت معامله اجازه نمی‌ده.")
    await m.answer("اختلاف ثبت شد. پول قفل می‌مونه تا بررسی بشه ⚖️")
    await notify(bot, d["seller_id"], f"⚠️ خریدار برای معامله #{i} اختلاف ثبت کرد:\n{esc(m.text[:1000])}\nتوضیحاتت رو برای پشتیبانی بفرست.")
    await notify_admins(bot, f"⚠️ اختلاف جدید #{i}\n{await deal_text(d, True)}\n\nدلیل: {esc(m.text[:1000])}\n\n/resolve {i} buyer|seller|split",
        kb(
            [("🛒 به نفع خریدار", f"res:{i}:buyer"), ("👤 به نفع فروشنده", f"res:{i}:seller")],
            [("⚖️ نصف‌نصف", f"res:{i}:split")],
            [("📎 مشاهده پیام‌ها و تحویل", f"dlog:{i}")],
        ),
    )


@router.callback_query(F.data.startswith("rate:"))
async def rate(c: CallbackQuery):
    _, i_s, n_s = c.data.split(":")
    i, n = int(i_s), int(n_s)
    d = await get_deal(i)
    if not d or d["status"] != "completed" or c.from_user.id not in (d["seller_id"], d["buyer_id"]) or not 1 <= n <= 5:
        return await c.answer("امکان‌پذیر نیست.", show_alert=True)
    target = d["buyer_id"] if c.from_user.id == d["seller_id"] else d["seller_id"]
    res = await execute(
        "INSERT INTO ratings(deal_id, rater_id, target_id, score) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
        i,
        c.from_user.id,
        target,
        n,
    )
    if res.endswith(" 1"):
        await execute("UPDATE users SET rating_sum=rating_sum+$1, rating_count=rating_count+1 WHERE id=$2", n, target)
        await c.message.answer("ممنون از امتیازت 🙏")
        await c.answer()
    else:
        await c.answer("قبلا امتیاز دادی.", show_alert=True)


# ------------------------------ معامله‌ی خریدارساخته ------------------------------
@router.callback_query(F.data == "newbuy")
@router.message(Command("buy"))
async def new_buy(x, state: FSMContext):
    msg = x.message if isinstance(x, CallbackQuery) else x
    if isinstance(x, CallbackQuery):
        await x.answer()
    await upsert_user(x.from_user)
    if await is_banned(x.from_user.id):
        return
    await state.set_state(BuyDeal.title)
    await state.update_data(seller_id=None)
    await msg.answer(
        "🛒 <b>خرید امن</b>\nاگه به فروشنده اعتماد نداری، تو معامله رو بساز؛ پولت پیش ما امانت می‌مونه "
        "و تا خودت تأیید نکنی به فروشنده نمی‌رسه.\n\n"
        "📌 چی می‌خوای بخری؟ (مثلا: اکانت COD Mobile لول ۱۵۰، ۴ اسکین Legendary)"
    )


@router.message(BuyDeal.title, F.text, NOT_CMD)
async def bd_title(m: Message, state: FSMContext):
    if len(m.text) < 5 or len(m.text) > 500:
        return await m.answer("شرح باید بین ۵ تا ۵۰۰ کاراکتر باشه.")
    await state.update_data(title=m.text.strip())
    await state.set_state(BuyDeal.amount)
    await m.answer("💰 مبلغی که با فروشنده توافق کردی (تومان، فقط عدد):")


@router.message(BuyDeal.amount, F.text, NOT_CMD)
async def bd_amount(m: Message, state: FSMContext, bot: Bot):
    amount = parse_amount(m.text)
    if not amount or amount < MIN_AMOUNT:
        return await m.answer(f"مبلغ معتبر وارد کن (حداقل {money(MIN_AMOUNT)}).")
    data = await state.get_data()
    sid = data.get("seller_id")
    if sid:
        su = await get_user(sid)
        if not su or su["banned"] or sid == m.from_user.id:
            await state.clear()
            return await m.answer("این فروشنده در دسترس نیست.")
        if su["deals_done"] < NEW_SELLER_DEALS and amount > NEW_SELLER_LIMIT:
            return await m.answer(
                f"این فروشنده تازه‌کاره و تا {NEW_SELLER_DEALS} معامله‌ی موفق سقف معامله‌اش {money(NEW_SELLER_LIMIT)} است. "
                "مبلغ کمتری وارد کن."
            )
    await state.clear()
    fee = round(amount * FEE_PERCENT / 100)
    row = await fetchrow(
        "INSERT INTO deals(seller_id,buyer_id,title,amount,fee,status,created_at) "
        "VALUES($1,$2,$3,$4,$5,'created',$6) RETURNING id",
        sid, m.from_user.id, data["title"], amount, fee, int(time.time()),
    )
    deal_id = row["id"]
    d = await get_deal(deal_id)
    if sid:  # خریدار از روی پروفایل یه فروشنده‌ی مشخص معامله ساخته
        await m.answer(
            await deal_text(d)
            + "\n\n✅ معامله برای فروشنده فرستاده شد. بعد از قبول کردنش، دستور واریز برات می‌آد.\n"
            f"💳 مبلغ قابل پرداخت تو: <b>{money(amount + fee)}</b>",
            reply_markup=kb([("❌ لغو معامله", f"cancel:{deal_id}")]),
        )
        await notify(
            bot, sid,
            f"🛒 یه خریدار برات معامله ساخته:\n\n{await deal_text(d)}\n\n"
            f"💰 مبلغی که بعد از تکمیل دریافت می‌کنی: <b>{money(amount)}</b>\n"
            "پول خریدار پیش ما امانته و بعد از تأیید خریدار به تو می‌رسه.",
            kb([("✅ قبول می‌کنم", f"sacc:{deal_id}", "success")], [("❌ رد می‌کنم", f"cancel:{deal_id}")]),
        )
        return
    me = await bot.get_me()
    link = f"https://t.me/{me.username}?start=deal_{deal_id}"
    await m.answer(
        await deal_text(d)
        + f"\n\n🔗 این لینک رو برای فروشنده بفرست تا قبول کنه:\n{link}\n\n"
        f"💳 مبلغ قابل پرداخت تو بعد از قبول فروشنده: <b>{money(amount + fee)}</b>",
        reply_markup=kb([("❌ لغو معامله", f"cancel:{deal_id}")]),
    )


@router.callback_query(F.data.startswith("sacc:"))
async def seller_accept(c: CallbackQuery, state: FSMContext):
    await upsert_user(c.from_user)
    uid = c.from_user.id
    if await is_banned(uid):
        return await c.answer()
    d = await get_deal(int(c.data.split(":")[1]))
    if not d or d["status"] != "created" or d["seller_id"] not in (None, uid) or d["buyer_id"] == uid:
        return await c.answer("این معامله دیگه در دسترس نیست.", show_alert=True)
    if await is_banned(d["buyer_id"]):
        return await c.answer("این معامله دیگه فعال نیست.", show_alert=True)
    u = await get_user(uid)
    if u["deals_done"] < NEW_SELLER_DEALS and d["amount"] > NEW_SELLER_LIMIT:
        return await c.answer(
            f"تا {NEW_SELLER_DEALS} معامله‌ی موفق، سقف هر معامله برای فروشنده {money(NEW_SELLER_LIMIT)} است.",
            show_alert=True,
        )
    await c.answer()
    await state.set_state(SellerJoin.payout)
    await state.update_data(deal_id=d["id"])
    await c.message.answer("🏦 شماره کارت (یا آدرس کیف پول) برای دریافت پول بعد از تکمیل معامله:")


@router.message(SellerJoin.payout, F.text, NOT_CMD)
async def seller_payout(m: Message, state: FSMContext, bot: Bot):
    i = (await state.get_data())["deal_id"]
    await state.clear()
    res = await execute(
        "UPDATE deals SET seller_id=$2, payout_info=$3, status='accepted' "
        "WHERE id=$1 AND status='created' AND (seller_id IS NULL OR seller_id=$2)",
        i, m.from_user.id, m.text.strip(),
    )
    if res != "UPDATE 1":
        return await m.answer("این معامله دیگه در دسترس نیست.")
    d = await get_deal(i)
    await ensure_code(m.from_user.id)
    await m.answer(
        f"✅ معامله #{i} رو قبول کردی. منتظر واریز خریدار باش؛ تا خبر ندادیم چیزی تحویل نده.\n\n" + await deal_text(d),
        reply_markup=deal_actions(d, m.from_user.id),
    )
    total = d["amount"] + d["fee"]
    await notify(
        bot,
        d["buyer_id"],
        f"✅ فروشنده معامله #{i} رو قبول کرد ({await user_tag(m.from_user.id)}).\n\n"
        f"💳 مبلغ واریزی: <b>{money(total)}</b>\n{esc(PAY_INFO)}\n\n"
        f"⚠️ در توضیحات واریز یا همراه رسید، کد معامله <b>#{i}</b> رو بنویس.\n"
        "بعد از واریز دکمه زیر رو بزن و عکس رسید رو بفرست.",
        kb([("💳 واریز کردم (ارسال رسید)", f"paid:{i}")]),
    )


# ------------------------------ تحویل و گفتگو از داخل بات (بدون افشای یوزرنیم) ------------------------------
async def log_msg(deal_id: int, from_id: int, kind: str, m: Message, text: str = None):
    await execute(
        "INSERT INTO deal_msgs(deal_id, from_id, kind, chat_id, msg_id, text, created_at) VALUES($1,$2,$3,$4,$5,$6,$7)",
        deal_id, from_id, kind, m.chat.id, m.message_id, text, int(time.time()),
    )


def role_of(d, uid: int) -> str:
    return "فروشنده" if uid == d["seller_id"] else "خریدار"


@router.callback_query(F.data.startswith("deliv:"))
async def deliver(c: CallbackQuery, state: FSMContext):
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    if not d or c.from_user.id != d["seller_id"]:
        return await c.answer("اجازه نداری.", show_alert=True)
    if d["status"] != "funded":
        return await c.answer("وضعیت معامله اجازه نمی‌ده.", show_alert=True)
    await c.answer()
    await state.set_state(Deliver.items)
    await state.update_data(deal_id=i)
    await c.message.answer(
        f"📦 <b>تحویل معامله #{i}</b>\n"
        "جنس رو همین‌جا بفرست (متن، عکس، فایل)؛ هر پیامی که بفرستی مستقیم برای خریدار می‌ره و "
        "<b>هویتت برای خریدار مخفی می‌مونه</b>. چند پیام می‌تونی بفرستی.\n"
        "وقتی همه‌چیز رو فرستادی، دکمه‌ی «تحویل کامل شد» رو بزن.\n"
        "⚠️ آیدی تلگرام، لینک پیام‌رسان و شماره‌ی تماس ارسال نمی‌شه.",
        reply_markup=kb([("✅ تحویل کامل شد", f"dlvdone:{i}")], [("↩️ فعلاً انصراف", "dlvx")]),
    )


@router.callback_query(F.data == "dlvx")
async def deliver_x(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await c.answer("لغو شد")
    await c.message.answer("از حالت تحویل خارج شدی. هر وقت آماده بودی از «معامله‌های من» دوباره بزن.")


@router.message(Deliver.items, NOT_CMD)
async def deliver_item(m: Message, state: FSMContext, bot: Bot):
    i = (await state.get_data())["deal_id"]
    d = await get_deal(i)
    if not d or d["seller_id"] != m.from_user.id or d["status"] != "funded":
        await state.clear()
        return await m.answer("وضعیت معامله اجازه‌ی ارسال نمی‌ده.")
    txt = m.text or m.caption or ""
    if has_contact(txt):
        return await m.answer("⛔️ توی پیام‌ها آیدی تلگرام، لینک پیام‌رسان یا شماره‌ی تماس مجاز نیست. بدون اون‌ها دوباره بفرست.")
    first = not await fetchval("SELECT 1 FROM deal_msgs WHERE deal_id=$1 AND kind='delivery' LIMIT 1", i)
    if first:
        await notify(bot, d["buyer_id"], f"📦 فروشنده در حال ارسال تحویل معامله #{i} هست؛ پیام‌ها پایین میان.")
    try:
        await m.copy_to(d["buyer_id"])
    except Exception as e:
        logging.warning("delivery copy failed: %s", e)
        return await m.answer("⚠️ این پیام برای خریدار نرفت (شاید بات رو بلاک کرده). دوباره امتحان کن.")
    await log_msg(i, m.from_user.id, "delivery", m, txt or None)
    n = await fetchval("SELECT COUNT(*) FROM deal_msgs WHERE deal_id=$1 AND kind='delivery'", i)
    await m.answer(
        f"✅ برای خریدار رفت ({n} پیام). بیشتر بفرست، یا اگه تموم شد:",
        reply_markup=kb([("✅ تحویل کامل شد", f"dlvdone:{i}")]),
    )


@router.callback_query(F.data.startswith("dlvdone:"))
async def deliver_done(c: CallbackQuery, state: FSMContext, bot: Bot):
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    if not d or c.from_user.id != d["seller_id"]:
        return await c.answer("اجازه نداری.", show_alert=True)
    if not await fetchval("SELECT 1 FROM deal_msgs WHERE deal_id=$1 AND kind='delivery' LIMIT 1", i):
        return await c.answer("هنوز چیزی برای خریدار نفرستادی؛ اول جنس رو همین‌جا بفرست.", show_alert=True)
    if not await set_status(i, "funded", "delivered", delivered_at=int(time.time())):
        return await c.answer("وضعیت معامله اجازه نمی‌ده.", show_alert=True)
    await state.clear()
    await c.message.answer("ثبت شد ✅ منتظر تأیید خریدار باش.")
    await notify(
        bot,
        d["buyer_id"],
        f"📦 فروشنده معامله #{i} اعلام کرد تحویل کامل شد (پیام‌ها بالاست).\n"
        f"تا {REVIEW_HOURS} ساعت وقت داری بررسی کنی.\n"
        "اگه اکانت/کالا ساخته شده، قبل از تأیید ایمیل و پسورد رو عوض کن و لینک‌ها رو جدا کن.",
        kb([("✅ تأیید می‌کنم", f"rel:{i}")], [("⚠️ مشکل دارم", f"dis:{i}"), ("💬 پیام به فروشنده", f"msg:{i}")]),
    )
    await c.answer()


@router.callback_query(F.data.startswith("msg:"))
async def relay_start(c: CallbackQuery, state: FSMContext):
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    uid = c.from_user.id
    if not d or uid not in (d["seller_id"], d["buyer_id"]) or d["status"] not in RELAY_STATUSES:
        return await c.answer("الان امکان پیام دادن نیست.", show_alert=True)
    await c.answer()
    await state.set_state(Relay.text)
    await state.update_data(deal_id=i)
    other = "خریدار" if uid == d["seller_id"] else "فروشنده"
    await c.message.answer(
        f"💬 پیامت رو برای {other} معامله #{i} بنویس. از طریق بات می‌رسه و هویتت مخفی می‌مونه.\n"
        "(آیدی تلگرام، لینک پیام‌رسان و شماره‌ی تماس مجاز نیست.) لغو: /cancel"
    )


@router.message(Relay.text, F.text, NOT_CMD)
async def relay_text(m: Message, state: FSMContext, bot: Bot):
    i = (await state.get_data())["deal_id"]
    d = await get_deal(i)
    uid = m.from_user.id
    if not d or uid not in (d["seller_id"], d["buyer_id"]) or d["status"] not in RELAY_STATUSES:
        await state.clear()
        return await m.answer("الان امکان پیام دادن نیست.")
    text = m.text.strip()[:1500]
    if has_contact(text):
        return await m.answer("⛔️ آیدی تلگرام، لینک پیام‌رسان و شماره‌ی تماس مجاز نیست. بدون اون‌ها دوباره بنویس.")
    other = d["buyer_id"] if uid == d["seller_id"] else d["seller_id"]
    ok = await notify(
        bot, other,
        f"💬 پیام از {role_of(d, uid)} (🆔 <code>{await ensure_code(uid)}</code>) درباره معامله #{i}:\n\n{esc(text)}",
        kb([("↩️ پاسخ", f"msg:{i}")]),
    )
    await state.clear()
    if not ok:
        return await m.answer("⚠️ پیام نرسید (طرف مقابل بات رو بلاک کرده).")
    await log_msg(i, uid, "relay", m, text)
    await m.answer("✅ پیامت رسید.")


@router.callback_query(F.data.startswith("dlog:"))
async def deal_log(c: CallbackQuery, bot: Bot):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("فقط ادمین.", show_alert=True)
    i = int(c.data.split(":")[1])
    d = await get_deal(i)
    rows = await fetch("SELECT * FROM deal_msgs WHERE deal_id=$1 ORDER BY id LIMIT 60", i)
    await c.answer()
    if not d or not rows:
        return await c.message.answer("برای این معامله پیام یا تحویلی ثبت نشده.")
    await c.message.answer(f"📎 پیام‌ها و تحویل معامله #{i} ({len(rows)} مورد):")
    for r in rows:
        who = role_of(d, r["from_id"])
        if r["kind"] == "relay":
            await c.message.answer(f"💬 {who}: {esc(r['text'])}")
        else:
            await c.message.answer(f"📦 تحویل از {who}:")
            try:
                await bot.copy_message(c.from_user.id, r["chat_id"], r["msg_id"])
            except Exception as e:
                await c.message.answer(f"(پیام قابل نمایش نیست: {esc(e)})")
        await asyncio.sleep(0.05)


# ------------------------------ خرید از روی پروفایل و پیام ناشناس قبل از معامله ------------------------------
class PreChat(StatesGroup):
    text = State()


_last_pre: dict = {}  # uid -> زمان آخرین پیام (ضدِ اسپم)


@router.callback_query(F.data.startswith("buyfrom:"))
async def buy_from(c: CallbackQuery, state: FSMContext):
    sid = int(c.data.split(":")[1])
    su = await get_user(sid)
    if not su or su["banned"] or sid == c.from_user.id:
        return await c.answer("این فروشنده در دسترس نیست.", show_alert=True)
    await c.answer()
    await upsert_user(c.from_user)
    await state.set_state(BuyDeal.title)
    await state.update_data(seller_id=sid)
    shop = esc(su["shop_desc"]) if su["shop_desc"] else "—"
    await c.message.answer(
        f"🛒 <b>خرید امن از فروشنده‌ی {su['public_code']}</b> (می‌فروشه: {shop})\n"
        "پولت پیش ما امانت می‌مونه و تا خودت تأیید نکنی به فروشنده نمی‌رسه.\n\n"
        "📌 دقیقاً چی می‌خوای بخری؟ (مثلا: اکانت COD Mobile لول ۱۵۰، ۴ اسکین Legendary)"
    )


@router.callback_query(F.data.startswith("ask:"))
async def ask_seller(c: CallbackQuery, state: FSMContext):
    sid = int(c.data.split(":")[1])
    su = await get_user(sid)
    if not su or su["banned"] or sid == c.from_user.id:
        return await c.answer("این فروشنده در دسترس نیست.", show_alert=True)
    await c.answer()
    await upsert_user(c.from_user)
    await state.set_state(PreChat.text)
    await state.update_data(to=sid)
    await c.message.answer(
        "📩 سؤالت رو بنویس؛ ناشناس برای فروشنده می‌رسه و جوابش هم همین‌جا برات می‌آد.\n"
        "(آیدی تلگرام، لینک پیام‌رسان و شماره‌ی تماس مجاز نیست.) لغو: /cancel"
    )


@router.callback_query(F.data.startswith("preply:"))
async def pre_reply(c: CallbackQuery, state: FSMContext):
    to = int(c.data.split(":")[1])
    tu = await get_user(to)
    if not tu or tu["banned"]:
        return await c.answer("این کاربر در دسترس نیست.", show_alert=True)
    await c.answer()
    await state.set_state(PreChat.text)
    await state.update_data(to=to)
    await c.message.answer("↩️ جوابت رو بنویس؛ ناشناس می‌رسه. لغو: /cancel")


@router.message(PreChat.text, F.text, NOT_CMD)
async def pre_text(m: Message, state: FSMContext, bot: Bot):
    to = (await state.get_data()).get("to")
    tu = await get_user(to) if to else None
    if not tu or tu["banned"]:
        await state.clear()
        return await m.answer("این کاربر در دسترس نیست.")
    now = time.time()
    if now - _last_pre.get(m.from_user.id, 0) < 8:
        return await m.answer("یه کم صبر کن و دوباره بفرست.")
    text = m.text.strip()[:1000]
    if has_contact(text):
        return await m.answer("⛔️ آیدی تلگرام، لینک پیام‌رسان و شماره‌ی تماس مجاز نیست. بدون اون‌ها دوباره بنویس.")
    _last_pre[m.from_user.id] = now
    await execute(
        "INSERT INTO deal_msgs(deal_id, from_id, to_id, kind, chat_id, msg_id, text, created_at) VALUES(0,$1,$2,'prechat',$3,$4,$5,$6)",
        m.from_user.id, to, m.chat.id, m.message_id, text, int(now),
    )
    code = await ensure_code(m.from_user.id)
    ok = await notify(
        bot, to,
        f"📩 پیام ناشناس از 🆔 <code>{code}</code>:\n\n{esc(text)}",
        kb([("↩️ پاسخ", f"preply:{m.from_user.id}")]),
    )
    await state.clear()
    await m.answer("✅ پیامت رسید؛ جواب همین‌جا برات می‌آد." if ok else "⚠️ پیام نرسید (طرف مقابل بات رو بلاک کرده).")


# ------------------------------ هندلرهای جانبی (حتماً آخر از همه ثبت بشن) ------------------------------
@router.message(F.chat.type == "private", F.content_type.in_({ContentType.PHOTO, ContentType.DOCUMENT}))
async def receipt_without_state(m: Message, bot: Bot):
    """رسید بدون زدن دکمه‌ی «واریز کردم» رسیده (یا وضعیت مکالمه بعد از ری‌استارت پاک شده)."""
    rows = await fetch(
        "SELECT * FROM deals WHERE buyer_id=$1 AND status IN ('accepted','paying') ORDER BY id DESC LIMIT 5",
        m.from_user.id,
    )
    if not rows:
        return await m.answer("معامله‌ای ندارم که منتظر رسید واریز شما باشه.", reply_markup=main_menu())
    if len(rows) == 1:
        return await submit_receipt(m, bot, rows[0]["id"])
    markup = kb(*[[(f"#{d['id']} | {money(d['amount'] + d['fee'])}", f"paid:{d['id']}")] for d in rows])
    await m.answer(
        "چند معامله‌ی منتظر واریز داری. اول معامله‌ی مربوط به این رسید رو انتخاب کن، بعد عکس رو دوباره بفرست:",
        reply_markup=markup,
    )


@router.message(F.chat.type == "private")
async def fallback_message(m: Message):
    await m.answer(
        "متوجه نشدم 🤔 از منوی زیر استفاده کن. اگه وسط یه مرحله‌ای، /cancel رو بزن.",
        reply_markup=main_menu(),
    )


@router.callback_query()
async def fallback_callback(c: CallbackQuery):
    await c.answer("این دکمه دیگه معتبر نیست؛ /start رو بزن.", show_alert=True)


# ------------------------------ یادآور مهلت بررسی ------------------------------
async def reminder_loop(bot: Bot):
    """اگه خریدار بعد از مهلت جوابی نداد، به ادمین خبر بده (تصمیم دست ادمینه)."""
    while True:
        try:
            limit = int(time.time()) - REVIEW_HOURS * 3600
            rows = await fetch(
                "SELECT * FROM deals WHERE status='delivered' AND reminded=0 AND delivered_at<$1",
                limit,
            )
            for d in rows:
                await execute("UPDATE deals SET reminded=1 WHERE id=$1", d["id"])
                await notify_admins(bot, f"⏰ مهلت بررسی معامله #{d['id']} تموم شده و خریدار جواب نداده.\n{await deal_text(d, True)}")
                await notify(bot, d["buyer_id"], f"⏰ مهلت بررسی معامله #{d['id']} تموم شده؛ لطفا تأیید یا اختلاف ثبت کن.")
        except Exception as e:
            logging.exception("reminder error: %s", e)
        await asyncio.sleep(1800)


# ------------------------------ اجرا ------------------------------
# ---- منوی همبرگری (لیست دستورهای تلگرام) ----
USER_COMMANDS = [
    ("start", "شروع / منوی اصلی"),
    ("card", "کارت اعتبار من"),
    ("sellers", "ویترین فروشنده‌ها"),
    ("buy", "خرید امن (من خریدارم)"),
    ("new", "ساخت معامله (من فروشنده‌ام)"),
    ("mydeals", "معامله‌های من"),
    ("ads", "قطع/وصل تبلیغ‌ها"),
    ("cancel", "لغو مرحله‌ی جاری"),
]
ADMIN_COMMANDS = [
    ("stats", "آمار کلی"),
    ("queue", "رسیدهای منتظر تأیید و اختلاف‌ها"),
    ("deal", "جزئیات یک معامله"),
    ("resolve", "حل اختلاف معامله"),
    ("user", "اطلاعات کاربر"),
    ("ban", "مسدود کردن کاربر"),
    ("unban", "رفع مسدودی کاربر"),
    ("banned", "لیست مسدودها"),
    ("setvip", "ویژه کردن یا برداشتن ویژه"),
    ("export", "خروجی CSV همین الان"),
    ("prechat", "پیام‌های ناشناس یک کاربر"),
    ("broadcast", "پیام همگانی: اطلاعیه یا تبلیغ"),
    ("channels", "مدیریت کانال‌های عضویت اجباری"),
    ("wipedb", "پاک کردن دیتابیس (دو مرحله‌ای)"),
    ("admin", "راهنمای دستورهای مدیریت"),
]


async def set_admin_menu(bot: Bot, admin_id: int):
    # /start همیشه بالای منوی همبرگری باشه، بعد دستورهای مدیریت، بعد بقیه‌ی دستورهای کاربر
    rest = [x for x in USER_COMMANDS if x[0] != "start"]
    cmds = [BotCommand(command=c, description=d) for c, d in [USER_COMMANDS[0]] + ADMIN_COMMANDS + rest]
    try:
        await bot.set_my_commands(cmds, scope=BotCommandScopeChat(chat_id=admin_id))
    except Exception as e:  # تا ادمین یک بار بات رو /start نکرده باشه تلگرام خطا می‌ده
        logging.warning("admin menu for %s not set yet: %s", admin_id, e)


async def set_menus(bot: Bot):
    await bot.set_my_commands(
        [BotCommand(command=c, description=d) for c, d in USER_COMMANDS], scope=BotCommandScopeDefault()
    )
    await bot.set_chat_menu_button(menu_button=MenuButtonCommands())
    for aid in ADMIN_IDS:
        await set_admin_menu(bot, aid)


async def init_db():
    global pool
    last_err = None
    for attempt in range(1, 6):  # Neon بعد از بیکاری ممکنه چند ثانیه طول بکشه تا بیدار شه
        try:
            pool = await asyncpg.create_pool(
                clean_dsn(DATABASE_URL),
                ssl="require",
                min_size=1,
                max_size=5,
                max_inactive_connection_lifetime=30,  # قبل از اینکه Neon کانکشن بیکار رو ببنده، خودمون می‌بندیم
                command_timeout=30,
                statement_cache_size=0,               # سازگار با pooler (pgbouncer) نیون
            )
            await execute(SCHEMA)
            return
        except Exception as e:
            last_err = e
            logging.warning("DB connect attempt %s failed: %s", attempt, e)
            await asyncio.sleep(2 * attempt)
    raise SystemExit(f"اتصال به دیتابیس ممکن نشد: {last_err}")


async def main():
    if not BOT_TOKEN or not ADMIN_IDS or not DATABASE_URL:
        raise SystemExit("BOT_TOKEN و ADMIN_IDS و DATABASE_URL رو تنظیم کن (فایل .env.example رو ببین).")
    await init_db()
    await backfill_codes()
    await load_channels()
    session = AiohttpSession(proxy=PROXY) if PROXY else None
    bot = Bot(BOT_TOKEN, session=session, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    try:
        await set_menus(bot)
    except Exception as e:
        logging.warning("set menus failed: %s", e)
    await check_channel(bot)
    try:
        await announce_deploy(bot)
    except Exception as e:
        logging.warning("deploy announce failed: %s", e)
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(admin_router)  # قبل از router تا دستورهای ادمین همیشه اولویت داشته باشن
    dp.include_router(router)
    tasks = [
        asyncio.create_task(reminder_loop(bot)),
        asyncio.create_task(export_loop(bot)),
    ]
    try:
        await bot.delete_webhook(drop_pending_updates=True)
        await dp.start_polling(bot)
    finally:
        for t in tasks:
            t.cancel()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
