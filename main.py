import os
import logging
import html
from datetime import datetime, timezone
from typing import Any, Optional, Dict, List, Tuple
from urllib.parse import urlparse
import asyncio
import sys
from dotenv import load_dotenv
import pg8000

from telegram import Update, ReplyKeyboardMarkup, KeyboardButton
from telegram.constants import ChatType, ParseMode
from telegram.error import Forbidden, BadRequest, TimedOut, NetworkError
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    ContextTypes,
    filters,
)

# =========================
# CONFIG
# =========================
load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN topilmadi. .env ga BOT_TOKEN yozing.")

ADMIN_ID = int(os.getenv("ADMIN_ID", "0").strip() or "0")
if not ADMIN_ID:
    raise RuntimeError("ADMIN_ID topilmadi. .env ga ADMIN_ID yozing.")

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL topilmadi. .env ga DATABASE_URL yozing.")

# Admin menu
BTN_UNANSWERED = "🟡 Javob berilmagan savollar"
BTN_ALL = "📚 Barcha savollar"
BTN_BROADCAST = "📣 Broadcast"
BTN_STATS = "📊 Statistika"
BTN_HELP = "ℹ️ Yordam"

ADMIN_MENU_TEXTS = {BTN_UNANSWERED, BTN_ALL, BTN_BROADCAST, BTN_STATS, BTN_HELP}

ADMIN_KEYBOARD = ReplyKeyboardMarkup(
    keyboard=[
        [KeyboardButton(BTN_UNANSWERED), KeyboardButton(BTN_ALL)],
        [KeyboardButton(BTN_BROADCAST), KeyboardButton(BTN_STATS)],
        [KeyboardButton(BTN_HELP)],
    ],
    resize_keyboard=True
)

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO
)
logger = logging.getLogger("QnA-Bot")


# =========================
# Helpers
# =========================
def is_private(update: Update) -> bool:
    return bool(update.effective_chat and update.effective_chat.type == ChatType.PRIVATE)


def is_admin(update: Update) -> bool:
    return bool(update.effective_user and update.effective_user.id == ADMIN_ID)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def fmt_dt(dt: Any) -> str:
    if isinstance(dt, datetime):
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    if dt is None:
        return "-"
    return str(dt)


def short_preview(text: str | None, max_len: int = 70) -> str:
    if not text:
        return ""
    t = text.replace("\n", " ").strip()
    return (t[: max_len - 1] + "…") if len(t) > max_len else t




async def send_long(chat_id: int, text: str, context: ContextTypes.DEFAULT_TYPE, chunk: int = 3500) -> None:
    for i in range(0, len(text), chunk):
        await context.bot.send_message(chat_id=chat_id, text=text[i:i + chunk])


def build_user_link(user_id: int, label: str) -> str:
    safe_label = html.escape(label)
    return f'<a href="tg://user?id={user_id}">{safe_label}</a>'


def parse_database_url(dsn: str) -> dict:
    """
    postgresql://user:pass@host:5432/dbname
    """
    u = urlparse(dsn)
    if u.scheme not in ("postgresql", "postgres"):
        raise RuntimeError("DATABASE_URL noto‘g‘ri. Masalan: postgresql://user:pass@localhost:5432/qna_bot")

    db = (u.path or "").lstrip("/")
    if not db:
        raise RuntimeError("DATABASE_URL da db nomi yo‘q. Masalan: .../qna_bot")

    return {
        "user": u.username or "",
        "password": u.password or "",
        "host": u.hostname or "localhost",
        "port": u.port or 5432,
        "database": db,
    }


# =========================
# DB (pg8000, sync -> async via to_thread)
# =========================
class Database:
    def __init__(self, dsn: str):
        self.cfg = parse_database_url(dsn)

    def _connect(self):
        return pg8000.connect(
            user=self.cfg["user"],
            password=self.cfg["password"],
            host=self.cfg["host"],
            port=self.cfg["port"],
            database=self.cfg["database"],
            timeout=20,
        )

    async def _run(self, fn, *args, **kwargs):
        # DB ishlarini alohida thread’da bajarib beramiz (bot async bo'lib qoladi)
        return await asyncio.to_thread(fn, *args, **kwargs)

    async def init(self) -> None:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id       BIGINT PRIMARY KEY,
                    username      TEXT,
                    first_name    TEXT,
                    last_name     TEXT,
                    joined_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    is_active     BOOLEAN NOT NULL DEFAULT TRUE
                );
                """)
                cur.execute("""
                CREATE TABLE IF NOT EXISTS xabars (
                    id               BIGSERIAL PRIMARY KEY,
                    user_id          BIGINT NOT NULL REFERENCES users(user_id),

                    question_type    TEXT NOT NULL,
                    question_text    TEXT,
                    question_file_id TEXT,
                    question_caption TEXT,

                    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    admin_msg_id     BIGINT,

                    answer_type      TEXT,
                    answer_text      TEXT,
                    answer_file_id   TEXT,
                    answer_caption   TEXT,
                    answered_at      TIMESTAMPTZ,

                    status           TEXT NOT NULL DEFAULT 'open'
                );
                """)
                cur.execute("CREATE INDEX IF NOT EXISTS idx_xabars_status ON xabars(status);")
                cur.execute("CREATE INDEX IF NOT EXISTS idx_xabars_admin_msg_id ON xabars(admin_msg_id);")
                cur.execute("CREATE INDEX IF NOT EXISTS idx_xabars_created_at ON xabars(created_at);")
                conn.commit()

        await self._run(work)

    async def upsert_user(self, user) -> None:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("""
                INSERT INTO users (user_id, username, first_name, last_name, joined_at, last_seen_at, is_active)
                VALUES (%s, %s, %s, %s, NOW(), NOW(), TRUE)
                ON CONFLICT (user_id) DO UPDATE SET
                    username = EXCLUDED.username,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    last_seen_at = NOW(),
                    is_active = TRUE;
                """, (user.id, user.username, user.first_name, user.last_name))
                conn.commit()

        await self._run(work)

    async def mark_user_inactive(self, user_id: int) -> None:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("UPDATE users SET is_active=FALSE WHERE user_id=%s;", (user_id,))
                conn.commit()

        await self._run(work)

    async def create_xabar(self, user_id: int, q_type: str, q_text: str | None, q_file_id: str | None, q_caption: str | None) -> int:
        def work() -> int:
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("""
                INSERT INTO xabars (user_id, question_type, question_text, question_file_id, question_caption, created_at, status)
                VALUES (%s, %s, %s, %s, %s, NOW(), 'open')
                RETURNING id;
                """, (user_id, q_type, q_text, q_file_id, q_caption))
                xabar_id = cur.fetchone()[0]
                conn.commit()
                return int(xabar_id)

        return await self._run(work)

    async def set_admin_msg_id(self, xabar_id: int, admin_msg_id: int) -> None:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("UPDATE xabars SET admin_msg_id=%s WHERE id=%s;", (admin_msg_id, xabar_id))
                conn.commit()

        await self._run(work)

    async def get_xabar_by_admin_msg_id(self, admin_msg_id: int) -> Optional[Dict[str, Any]]:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("""
                SELECT t.*, u.username, u.first_name, u.last_name
                FROM xabars t
                LEFT JOIN users u ON u.user_id = t.user_id
                WHERE t.admin_msg_id = %s
                LIMIT 1;
                """, (admin_msg_id,))
                row = cur.fetchone()
                if not row:
                    return None
                cols = [d[0] for d in cur.description]
                return dict(zip(cols, row))

        return await self._run(work)

    async def save_answer(self, xabar_id: int, a_type: str, a_text: str | None, a_file_id: str | None, a_caption: str | None) -> None:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("""
                UPDATE xabars
                SET answer_type=%s,
                    answer_text=%s,
                    answer_file_id=%s,
                    answer_caption=%s,
                    answered_at=NOW(),
                    status='answered'
                WHERE id=%s;
                """, (a_type, a_text, a_file_id, a_caption, xabar_id))
                conn.commit()

        await self._run(work)

    async def list_xabars(self, only_open: bool, limit: int = 50) -> List[Dict[str, Any]]:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                if only_open:
                    cur.execute("""
                    SELECT t.*, u.username, u.first_name, u.last_name
                    FROM xabars t
                    LEFT JOIN users u ON u.user_id = t.user_id
                    WHERE t.status='open'
                    ORDER BY t.id DESC
                    LIMIT %s;
                    """, (limit,))
                else:
                    cur.execute("""
                    SELECT t.*, u.username, u.first_name, u.last_name
                    FROM xabars t
                    LEFT JOIN users u ON u.user_id = t.user_id
                    ORDER BY t.id DESC
                    LIMIT %s;
                    """, (limit,))
                rows = cur.fetchall()
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r)) for r in rows]

        return await self._run(work)

    async def get_active_user_ids(self) -> List[int]:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()
                cur.execute("""
                SELECT user_id FROM users
                WHERE is_active=TRUE AND user_id != %s;
                """, (ADMIN_ID,))
                return [int(r[0]) for r in cur.fetchall()]

        return await self._run(work)

    async def stats(self) -> Dict[str, Any]:
        def work():
            with self._connect() as conn:
                cur = conn.cursor()

                cur.execute("""
                SELECT
                  COUNT(*)::int AS total_users,
                  COUNT(*) FILTER (WHERE is_active=TRUE)::int AS active_users,
                  COUNT(*) FILTER (WHERE is_active=FALSE)::int AS inactive_users
                FROM users;
                """)
                users_row = cur.fetchone()
                users_cols = [d[0] for d in cur.description]
                users = dict(zip(users_cols, users_row))

                cur.execute("""
                SELECT
                  COUNT(*)::int AS total_xabars,
                  COUNT(*) FILTER (WHERE status='open')::int AS open_xabars,
                  COUNT(*) FILTER (WHERE status='answered')::int AS answered_xabars
                FROM xabars;
                """)
                xabars_row = cur.fetchone()
                xabars_cols = [d[0] for d in cur.description]
                xabars = dict(zip(xabars_cols, xabars_row))

                cur.execute("""
                SELECT
                  COUNT(*) FILTER (WHERE created_at::date = CURRENT_DATE)::int AS today_created,
                  COUNT(*) FILTER (WHERE answered_at IS NOT NULL AND answered_at::date = CURRENT_DATE)::int AS today_answered
                FROM xabars;
                """)
                today_row = cur.fetchone()
                today_cols = [d[0] for d in cur.description]
                today = dict(zip(today_cols, today_row))

                # last 7 days response time
                cur.execute("""
                SELECT
                  AVG(EXTRACT(EPOCH FROM (answered_at - created_at))) AS avg_sec,
                  PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (answered_at - created_at))) AS p50_sec,
                  PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (answered_at - created_at))) AS p90_sec
                FROM xabars
                WHERE status='answered'
                  AND answered_at >= NOW() - INTERVAL '7 days';
                """)
                rt_row = cur.fetchone()
                rt_cols = [d[0] for d in cur.description]
                rt = dict(zip(rt_cols, rt_row))

                return {"users": users, "xabars": xabars, "today": today, "rt": rt}

        return await self._run(work)


# =========================
# Bot core
# =========================
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private(update):
        return

    db: Database = context.application.bot_data["db"]
    user = update.effective_user
    await db.upsert_user(user)

    if is_admin(update):
        context.user_data["broadcast_mode"] = False
        text = (
            "🛠 <b>Admin panel</b>\n\n"
            "✅ <b>Xabarga javob</b>: adminga kelgan xabar xabariga <b>Reply</b> qiling.\n"
            "🟡 <b>Javob berilmagan savollar</b>: hali yopilmagan xabarlar.\n"
            "📣 <b>Broadcast</b>: menyudan tanlang.\n"
        )
        await update.message.reply_text(text, reply_markup=ADMIN_KEYBOARD, parse_mode=ParseMode.HTML)
        return

    text = (
        "👋 <b>Assalomu alaykum!</b>\n\n"
        "Savolingizni yuboring:\n"
        "✅ Matn\n"
        "✅ Rasm\n"
        "✅ Video\n\n"
        "❌ Voice va ❌ video_note qabul qilinmaydi.\n\n"
        "📩 Javob shu bot orqali keladi."
    )
    await update.message.reply_text(text, parse_mode=ParseMode.HTML)


async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private(update):
        return

    if is_admin(update):
        context.user_data["broadcast_mode"] = False
        await update.message.reply_text("✅ Bekor qilindi.", reply_markup=ADMIN_KEYBOARD)
    else:
        await update.message.reply_text("✅ Bekor qilindi.")


async def admin_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private(update) or not is_admin(update):
        return
    text = (
        "ℹ️ <b>Admin yordam</b>\n\n"
        "1) User savol yuborsa sizga <b>xabar</b> keladi.\n"
        "2) Javob berish: xabar xabariga <b>REPLY</b> qiling.\n"
        "3) 🟡 “Javob berilmagan savollar” — hali yopilmagan xabarlar.\n"
        "4) 📚 “Barcha savollar” — oxirgi 50 xabar.\n"
        "5) 📣 Broadcast: tugma → keyin bitta xabar yuboring.\n\n"
        "Bekor qilish: /cancel"
    )
    await update.message.reply_text(text, reply_markup=ADMIN_KEYBOARD, parse_mode=ParseMode.HTML)


async def notify_admin_about_xabar(update: Update, context: ContextTypes.DEFAULT_TYPE, xabar_id: int) -> None:
    db: Database = context.application.bot_data["db"]
    msg = update.message
    user = update.effective_user

    full_name = (user.full_name or user.first_name or "User").strip()
    user_link = build_user_link(user.id, full_name)
    user_tag = f"@{user.username}" if user.username else ""

    header = (
        f"🆕 <b>Xabar #{xabar_id}</b>\n"
        f"👤 {user_link} {html.escape(user_tag)}  |  ID: <code>{user.id}</code>\n"
        f"🕒 <i>{utc_now().strftime('%Y-%m-%d %H:%M:%S UTC')}</i>\n"
        f"➡️ Javob berish: <b>shu xabarga Reply qiling</b>.\n\n"
    )

    admin_sent_msg = None

    if msg.text:
        admin_sent_msg = await context.bot.send_message(
            chat_id=ADMIN_ID,
            text=header + "📝 <b>Savol</b>:\n" + html.escape(msg.text),
            parse_mode=ParseMode.HTML
        )
    elif msg.photo:
        file_id = msg.photo[-1].file_id
        cap = (header + "🖼 <b>Rasm savoli</b>:\n" + html.escape(msg.caption or "")).strip()
        if len(cap) > 1000:
            cap = cap[:999] + "…"
        admin_sent_msg = await context.bot.send_photo(
            chat_id=ADMIN_ID, photo=file_id, caption=cap, parse_mode=ParseMode.HTML
        )
    elif msg.video:
        file_id = msg.video.file_id
        cap = (header + "🎥 <b>Video savoli</b>:\n" + html.escape(msg.caption or "")).strip()
        if len(cap) > 1000:
            cap = cap[:999] + "…"
        admin_sent_msg = await context.bot.send_video(
            chat_id=ADMIN_ID, video=file_id, caption=cap, parse_mode=ParseMode.HTML
        )
    else:
        admin_sent_msg = await context.bot.send_message(
            chat_id=ADMIN_ID, text=header + "⚠️ Noma’lum formatdagi xabar keldi.", parse_mode=ParseMode.HTML
        )

    if admin_sent_msg:
        await db.set_admin_msg_id(xabar_id, admin_sent_msg.message_id)


def extract_answer_payload(msg) -> tuple[str, str | None, str | None, str | None]:
    if msg.text:
        return "text", msg.text, None, None
    if msg.photo:
        return "photo", None, msg.photo[-1].file_id, (msg.caption or "")
    if msg.video:
        return "video", None, msg.video.file_id, (msg.caption or "")
    if msg.voice:
        return "voice", None, msg.voice.file_id, None
    if msg.video_note:
        return "video_note", None, msg.video_note.file_id, None
    if msg.document:
        return "document", None, msg.document.file_id, (msg.caption or "")
    if msg.audio:
        return "audio", None, msg.audio.file_id, (msg.caption or "")
    return "unknown", (msg.text or msg.caption or ""), None, (msg.caption or "")


async def handle_admin_reply(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    msg = update.message

    if not msg.reply_to_message:
        return

    xabar = await db.get_xabar_by_admin_msg_id(msg.reply_to_message.message_id)
    if not xabar:
        await msg.reply_text("⚠️ Xabar topilmadi. Xabar xabariga reply qiling.", reply_markup=ADMIN_KEYBOARD)
        return

    xabar_id = int(xabar["id"])
    user_id = int(xabar["user_id"])

    a_type, a_text, a_file_id, a_caption = extract_answer_payload(msg)

    try:
        if msg.text:
            await context.bot.send_message(
                chat_id=user_id,
                text=f"✅ Admin javobi (Xabar #{xabar_id}):\n\n{msg.text}"
            )
        else:
            await context.bot.send_message(chat_id=user_id, text=f"✅ Admin javobi (Xabar #{xabar_id}):")
            await context.bot.copy_message(chat_id=user_id, from_chat_id=ADMIN_ID, message_id=msg.message_id)

        await db.save_answer(xabar_id, a_type, a_text, a_file_id, a_caption)
        await msg.reply_text(f"✅ Yuborildi. Xabar #{xabar_id} yopildi.", reply_markup=ADMIN_KEYBOARD)

    except Forbidden:
        await msg.reply_text("❌ User botni bloklagan. Javob yuborib bo‘lmadi.", reply_markup=ADMIN_KEYBOARD)
        await db.mark_user_inactive(user_id)
    except (BadRequest, TimedOut, NetworkError) as e:
        await msg.reply_text(f"❌ Xatolik: {e}", reply_markup=ADMIN_KEYBOARD)


async def handle_user_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    msg = update.message
    user = update.effective_user
    await db.upsert_user(user)

    if msg.voice or msg.video_note:
        await msg.reply_text("❌ Voice va video_note taqiqlangan.\n✅ Matn/rasm/video yuboring.")
        return

    if msg.text:
        xabar_id = await db.create_xabar(user.id, "text", msg.text, None, None)
        await notify_admin_about_xabar(update, context, xabar_id)
        await msg.reply_text(f"✅ Qabul qilindi!\n🧾 Xabar: #{xabar_id}\n⏳ Javob shu yerga keladi.")
        return

    if msg.photo:
        xabar_id = await db.create_xabar(user.id, "photo", None, msg.photo[-1].file_id, msg.caption or "")
        await notify_admin_about_xabar(update, context, xabar_id)
        await msg.reply_text(f"✅ Qabul qilindi!\n🧾 Xabar: #{xabar_id}\n⏳ Javob shu yerga keladi.")
        return

    if msg.video:
        xabar_id = await db.create_xabar(user.id, "video", None, msg.video.file_id, msg.caption or "")
        await notify_admin_about_xabar(update, context, xabar_id)
        await msg.reply_text(f"✅ Qabul qilindi!\n🧾 Xabar: #{xabar_id}\n⏳ Javob shu yerga keladi.")
        return

    await msg.reply_text("⚠️ Faqat ✅ matn / ✅ rasm / ✅ video qabul qilinadi.")


async def show_xabars(update: Update, context: ContextTypes.DEFAULT_TYPE, only_open: bool) -> None:
    db: Database = context.application.bot_data["db"]
    rows = await db.list_xabars(only_open=only_open, limit=50)

    if not rows:
        await update.message.reply_text("📭 Hozircha savollar yo‘q.")
        return

    title = "🟡 Javob berilmagan savollar (oxirgi 50)" if only_open else "📚 Barcha savollar (oxirgi 50)"
    lines = [title, ""]

    for r in rows:
        q_type = r["question_type"]
        preview = r.get("question_text") or r.get("question_caption") or f"[{q_type}]"
        status = "✅ javob berilgan" if r["status"] == "answered" else "🟡 javob berilmagan"
        username = r.get("username") or ""
        first_name = r.get("first_name") or ""
        last_name = r.get("last_name") or ""
        user_label = f"@{username}" if username else (f"{first_name} {last_name}".strip() or "User")

        lines.append(
            f"#{r['id']} | {status}\n"
            f"👤 {user_label} (ID: {r['user_id']})\n"
            f"📎 {q_type}\n"
            f"📝 {short_preview(preview)}\n"
            f"⏱ created: {fmt_dt(r.get('created_at'))}"
        )
        if r["status"] == "answered":
            lines.append(f"✅ answered: {fmt_dt(r.get('answered_at'))}")
        lines.append("")

    await send_long(chat_id=update.effective_chat.id, text="\n".join(lines), context=context)


async def start_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data["broadcast_mode"] = True
    await update.message.reply_text(
        "📣 <b>Broadcast rejimi yoqildi</b>\n\n"
        "Endi <b>bitta</b> xabar yuboring.\n"
        "Bekor qilish: /cancel",
        reply_markup=ADMIN_KEYBOARD,
        parse_mode=ParseMode.HTML
    )


async def do_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    admin_msg = update.message
    user_ids = await db.get_active_user_ids()

    sent = 0
    failed = 0
    deactivated = 0

    for uid in user_ids:
        try:
            await context.bot.copy_message(chat_id=uid, from_chat_id=ADMIN_ID, message_id=admin_msg.message_id)
            sent += 1
            await asyncio.sleep(0.06)
        except Forbidden:
            failed += 1
            deactivated += 1
            await db.mark_user_inactive(uid)
        except (BadRequest, TimedOut, NetworkError):
            failed += 1

    context.user_data["broadcast_mode"] = False
    await update.message.reply_text(
        "✅ <b>Broadcast tugadi</b>\n\n"
        f"📤 Yuborildi: <b>{sent}</b>\n"
        f"⚠️ Xatolik: <b>{failed}</b>\n"
        f"🚫 Deaktiv: <b>{deactivated}</b>",
        reply_markup=ADMIN_KEYBOARD,
        parse_mode=ParseMode.HTML
    )


async def show_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    s = await db.stats()

    users = s.get("users", {})
    xabars = s.get("xabars", {})
    today = s.get("today", {})
    rt = s.get("rt", {})

    text = (
        "📊 <b>Statistika</b>\n\n"
        "👥 <b>Foydalanuvchilar</b>\n"
        f"• Jami: <b>{users.get('total_users', 0)}</b>\n"
        f"• Aktiv: <b>{users.get('active_users', 0)}</b>\n"
        f"• Deaktiv: <b>{users.get('inactive_users', 0)}</b>\n\n"
        "📩 <b>Xabarlar</b>\n"
        f"• Jami: <b>{xabars.get('total_xabars', 0)}</b>\n"
        f"• Javob berilmagan: <b>{xabars.get('open_xabars', 0)}</b>\n"
        f"• Javob berilgan: <b>{xabars.get('answered_xabars', 0)}</b>\n\n"
        "📅 <b>Bugun</b>\n"
        f"• Yangi xabar: <b>{today.get('today_created', 0)}</b>\n"
        f"• Javob berilgan: <b>{today.get('today_answered', 0)}</b>\n\n"

    )
    await update.message.reply_text(text, reply_markup=ADMIN_KEYBOARD, parse_mode=ParseMode.HTML)


async def handle_admin_menu(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = (update.message.text or "").strip()

    # 1) Agar broadcast rejimi yoqilgan bo'lsa:
    #    - Admin menyu tugmalarini bossa: broadcastni avtomatik o'chiramiz va menyuni ishlatamiz
    #    - Oddiy xabar yuborsa: broadcast qilamiz
    if context.user_data.get("broadcast_mode"):
        if text in ADMIN_MENU_TEXTS:
            # broadcastni o'chirib, menyuni normal ishlatamiz
            context.user_data["broadcast_mode"] = False
            await update.message.reply_text("✅ Broadcast bekor qilindi.", reply_markup=ADMIN_KEYBOARD)
            # endi pastdagi menyu logikasi davom etadi
        else:
            await do_broadcast(update, context)
            return

    # 2) Oddiy menyu handler
    if text == BTN_HELP:
        await admin_help(update, context)
    elif text == BTN_UNANSWERED:
        await show_xabars(update, context, only_open=True)
    elif text == BTN_ALL:
        await show_xabars(update, context, only_open=False)
    elif text == BTN_BROADCAST:
        await start_broadcast(update, context)
    elif text == BTN_STATS:
        await show_stats(update, context)
    else:
        await update.message.reply_text("🛠 Admin rejimi. Menyudan tanlang.", reply_markup=ADMIN_KEYBOARD)

async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message or not is_private(update):
        return

    if is_admin(update):
        if update.message.reply_to_message:
            await handle_admin_reply(update, context)
        else:
            await handle_admin_menu(update, context)
    else:
        await handle_user_message(update, context)


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.exception("Unhandled error: %s", context.error)


async def post_init(app: Application) -> None:
    db = Database(DATABASE_URL)
    await db.init()
    app.bot_data["db"] = db
    logger.info("DB ready (pg8000).")


def main() -> None:
    # Python 3.14 + Windows uchun event loop fix
    if sys.platform.startswith("win"):
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.set_event_loop(asyncio.new_event_loop())

    app = Application.builder().token(BOT_TOKEN).post_init(post_init).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("cancel", cancel))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, on_message))
    app.add_error_handler(error_handler)

    logger.info("Bot ishga tushdi...")
    app.run_polling()
if __name__ == "__main__":
    main()
