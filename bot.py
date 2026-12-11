import asyncio
import io
import logging
import os
import random
import re
import signal
import string
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

try:
    from aiohttp_socks import ProxyConnector

    SOCKS_AVAILABLE = True
except ImportError:
    SOCKS_AVAILABLE = False

try:
    from telethon import TelegramClient
    from telethon.errors import (
        ChannelsAdminPublicTooMuchError,
        FloodWaitError,
        PhoneCodeExpiredError,
        PhoneCodeInvalidError,
        SessionPasswordNeededError,
        UsernameInvalidError,
        UsernameOccupiedError,
    )
    from telethon.sessions import StringSession
    from telethon.tl.functions.account import CheckUsernameRequest, UpdateUsernameRequest
    from telethon.tl.functions.channels import (
        CreateChannelRequest,
        UpdateUsernameRequest as UpdateChannelUsernameRequest,
    )

    TELETHON_AVAILABLE = True
except ImportError:
    TELETHON_AVAILABLE = False

# =====================================================================
# CONFIGURATION (ONLY BOT_TOKEN, API_ID & API_HASH NEEDED ON RAILWAY)
# =====================================================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "9190735470:AAHYshFtbyUL6FEKVdaPtBAqzf0P_ql8l-g").strip()
ADMIN_ID = int(os.getenv("ADMIN_ID", "8836650508").strip() or "0")


def resolve_db_path() -> str:
    requested = os.getenv("DB_PATH", "/data/hunter_data.db").strip() or "hunter_data.db"
    parent = os.path.dirname(requested)
    if parent:
        try:
            os.makedirs(parent, exist_ok=True)
            return requested
        except OSError:
            return "hunter_data.db"
    return requested


DB_PATH = resolve_db_path()

API_ID = int(os.getenv("API_ID", "34308628").strip() or "0")
API_HASH = os.getenv("API_HASH", "d99006bc3ac1a2cf7e9c164c0d22e3fc").strip()
ENV_SESSION_STRING = os.getenv("SESSION_STRING", "").strip()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("RareHunterPro")

router = Router()

# =====================================================================
# CONSTANTS & STATE MODELS
# =====================================================================
PATTERNS = {
    "5L_CVCVC": "5-Letter Pronounceable (e.g. vexoq)",
    "5L_REPEAT": "5-Letter Aesthetic Repeat (e.g. xyyxx)",
    "5L_UNDER": "5-Char Structured (e.g. v_x_z)",
    "4L_FRAG": "4-Letter Fragment Check (e.g. zylo)",
    "AFFIX": "Prefix / Suffix Generator",
    "WORDLIST": "Custom Wordlist Queue (SQLite)",
}

DELAY_OPTIONS = [0.5, 1.0, 2.0, 3.5]
USERNAME_REGEX = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]{3,30}[a-zA-Z0-9]$")
MAX_PROXY_FAILS = 5


@dataclass
class HunterConfig:
    pattern: str = "5L_CVCVC"
    delay: float = 1.0
    prefix: str = ""
    suffix: str = ""
    use_fragment: bool = True
    use_proxies: bool = False
    auto_pin: bool = True
    auto_claim: bool = False
    claim_target: str = "CHANNEL"
    session_string: str = ""


@dataclass
class HunterStats:
    running: bool = False
    session_start: float = 0.0
    total_checked: int = 0
    taken_count: int = 0
    fragment_filtered: int = 0
    rate_limits: int = 0
    proxy_errors: int = 0
    claimed_count: int = 0
    last_checked: str = "None"
    active_proxy: str = "Direct IP"


config = HunterConfig()
stats = HunterStats()
hunter_task: Optional[asyncio.Task] = None
tg_client: Optional["TelegramClient"] = None
login_state: Dict[str, Any] = {}
proxy_index: int = 0

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/128.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Version/17.5 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/127.0.0.0 Safari/537.36",
]


def is_mtproto_ready() -> bool:
    return bool(TELETHON_AVAILABLE and tg_client and tg_client.is_connected())


# =====================================================================
# SQLITE PERSISTENCE LAYER
# =====================================================================
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS stats (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                total_checked INTEGER DEFAULT 0,
                taken_count INTEGER DEFAULT 0,
                fragment_filtered INTEGER DEFAULT 0,
                rate_limits INTEGER DEFAULT 0,
                claimed_count INTEGER DEFAULT 0
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS found_usernames (
                username TEXT PRIMARY KEY,
                pattern TEXT NOT NULL,
                status TEXT NOT NULL,
                claimed_to TEXT DEFAULT '',
                found_at REAL NOT NULL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS wordlist (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT UNIQUE NOT NULL,
                checked INTEGER DEFAULT 0
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS proxies (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT UNIQUE NOT NULL,
                fails INTEGER DEFAULT 0,
                active INTEGER DEFAULT 1
            )
            """
        )
        await db.execute("INSERT OR IGNORE INTO stats (id) VALUES (1)")
        await db.commit()

    await load_state_from_db()


async def load_state_from_db():
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT key, value FROM config") as cursor:
            rows = dict(await cursor.fetchall())
            if "pattern" in rows and rows["pattern"] in PATTERNS:
                config.pattern = rows["pattern"]
            if "delay" in rows:
                config.delay = float(rows["delay"])
            if "prefix" in rows:
                config.prefix = rows["prefix"]
            if "suffix" in rows:
                config.suffix = rows["suffix"]
            if "use_fragment" in rows:
                config.use_fragment = rows["use_fragment"] == "1"
            if "use_proxies" in rows:
                config.use_proxies = rows["use_proxies"] == "1"
            if "auto_pin" in rows:
                config.auto_pin = rows["auto_pin"] == "1"
            if "auto_claim" in rows:
                config.auto_claim = rows["auto_claim"] == "1"
            if "claim_target" in rows and rows["claim_target"] in ("CHANNEL", "ACCOUNT"):
                config.claim_target = rows["claim_target"]
            if "session_string" in rows:
                config.session_string = rows["session_string"]

        async with db.execute(
            "SELECT total_checked, taken_count, fragment_filtered, rate_limits, claimed_count FROM stats WHERE id = 1"
        ) as cursor:
            row = await cursor.fetchone()
            if row:
                (
                    stats.total_checked,
                    stats.taken_count,
                    stats.fragment_filtered,
                    stats.rate_limits,
                    stats.claimed_count,
                ) = row


async def save_config_to_db():
    pairs = [
        ("pattern", config.pattern),
        ("delay", str(config.delay)),
        ("prefix", config.prefix),
        ("suffix", config.suffix),
        ("use_fragment", "1" if config.use_fragment else "0"),
        ("use_proxies", "1" if config.use_proxies else "0"),
        ("auto_pin", "1" if config.auto_pin else "0"),
        ("auto_claim", "1" if config.auto_claim else "0"),
        ("claim_target", config.claim_target),
        ("session_string", config.session_string),
    ]
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executemany("INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)", pairs)
        await db.commit()


async def sync_stats_to_db():
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                UPDATE stats
                SET total_checked = ?, taken_count = ?, fragment_filtered = ?, rate_limits = ?, claimed_count = ?
                WHERE id = 1
                """,
                (
                    stats.total_checked,
                    stats.taken_count,
                    stats.fragment_filtered,
                    stats.rate_limits,
                    stats.claimed_count,
                ),
            )
            await db.commit()
    except Exception as e:
        logger.error(f"Failed to sync stats to SQLite: {e}")


async def save_found_username(username: str, pattern: str, status: str, claimed_to: str = ""):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT OR REPLACE INTO found_usernames (username, pattern, status, claimed_to, found_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (username, pattern, status, claimed_to, time.time()),
        )
        await db.commit()


async def get_recent_found(limit: int = 15) -> List[Tuple[str, str, str]]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT username, status, claimed_to FROM found_usernames ORDER BY found_at DESC LIMIT ?",
            (limit,),
        ) as cursor:
            return await cursor.fetchall()


async def get_found_count() -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM found_usernames") as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0


# =====================================================================
# PROXY ROTATION POOL (SQLITE + ROUND-ROBIN)
# =====================================================================
def normalize_proxy_line(raw: str) -> Optional[str]:
    line = raw.strip()
    if not line or line.startswith("#"):
        return None
    if line.startswith(("http://", "https://", "socks4://", "socks5://")):
        return line
    parts = line.split(":")
    if len(parts) == 2 and parts[1].isdigit():
        return f"http://{parts[0]}:{parts[1]}"
    if len(parts) == 4 and parts[1].isdigit():
        return f"http://{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}"
    return None


def mask_proxy(proxy_url: str) -> str:
    if "@" in proxy_url:
        scheme, rest = proxy_url.split("://", 1)
        _, host_port = rest.rsplit("@", 1)
        return f"{scheme}://***@{host_port}"
    return proxy_url


async def add_proxies(raw_text: str) -> int:
    normalized = []
    seen = set()
    for line in re.split(r"[\r\n,;]+", raw_text):
        p = normalize_proxy_line(line)
        if p and p not in seen:
            seen.add(p)
            normalized.append(p)
    if not normalized:
        return 0
    async with aiosqlite.connect(DB_PATH) as db:
        before = db.total_changes
        await db.executemany(
            "INSERT OR REPLACE INTO proxies (url, fails, active) VALUES (?, 0, 1)",
            [(p,) for p in normalized],
        )
        await db.commit()
        return db.total_changes - before


async def get_active_proxies() -> List[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT url FROM proxies WHERE active = 1 ORDER BY id ASC") as cursor:
            rows = await cursor.fetchall()
            return [r[0] for r in rows]


async def get_proxy_counts() -> Tuple[int, int]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM proxies WHERE active = 1") as c1:
            active = (await c1.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM proxies WHERE active = 0") as c2:
            dead = (await c2.fetchone())[0]
        return active, dead


async def record_proxy_failure(proxy_url: str):
    stats.proxy_errors += 1
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE proxies SET fails = fails + 1 WHERE url = ?", (proxy_url,))
        await db.execute(
            "UPDATE proxies SET active = 0 WHERE url = ? AND fails >= ?",
            (proxy_url, MAX_PROXY_FAILS),
        )
        await db.commit()


async def reset_dead_proxies():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE proxies SET fails = 0, active = 1")
        await db.commit()


async def clear_all_proxies():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM proxies")
        await db.commit()


# =====================================================================
# CUSTOM WORDLIST QUEUE HELPERS
# =====================================================================
def extract_valid_usernames(raw_text: str) -> List[str]:
    tokens = re.split(r"[\s,;]+", raw_text)
    valid = []
    seen = set()
    for token in tokens:
        clean = token.strip().lstrip("@").lower()
        if not clean or clean in seen:
            continue
        if "__" not in clean and USERNAME_REGEX.match(clean):
            seen.add(clean)
            valid.append(clean)
    return valid


async def add_wordlist_items(usernames: List[str]) -> int:
    if not usernames:
        return 0
    async with aiosqlite.connect(DB_PATH) as db:
        before = db.total_changes
        await db.executemany(
            "INSERT OR IGNORE INTO wordlist (username, checked) VALUES (?, 0)",
            [(u,) for u in usernames],
        )
        await db.commit()
        return db.total_changes - before


async def pop_next_wordlist_item() -> Optional[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT id, username FROM wordlist WHERE checked = 0 ORDER BY id ASC LIMIT 1") as cursor:
            row = await cursor.fetchone()
            if not row:
                return None
            row_id, username = row
        await db.execute("UPDATE wordlist SET checked = 1 WHERE id = ?", (row_id,))
        await db.commit()
        return username


async def get_wordlist_stats() -> Tuple[int, int]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM wordlist WHERE checked = 0") as c1:
            pending = (await c1.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM wordlist WHERE checked = 1") as c2:
            done = (await c2.fetchone())[0]
        return pending, done


async def clear_wordlist():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM wordlist")
        await db.commit()


# =====================================================================
# RARE USERNAME & PREFIX/SUFFIX GENERATOR ENGINE
# =====================================================================
VOWELS = "aeiou"
CONSONANTS = "bcdfghjklmnpqrstvwxyz"
RARE_LETTERS = "vwxzqjk"


def sanitize_affix(raw: str, is_prefix: bool) -> str:
    clean = re.sub(r"[^a-zA-Z0-9_]", "", raw.strip().lstrip("@").lower())
    clean = re.sub(r"_+", "_", clean)
    if is_prefix:
        clean = clean.lstrip("_0123456789")
    else:
        clean = clean.rstrip("_")
    return clean[:12]


def generate_affix_username(prefix: str, suffix: str) -> str:
    fixed_len = len(prefix) + len(suffix)
    min_filler = max(1, 5 - fixed_len)
    max_filler = max(min_filler, min(4, 7 - fixed_len))
    filler_len = random.randint(min_filler, max_filler)

    chars: List[str] = []
    for i in range(filler_len):
        pool = CONSONANTS if i % 2 == 0 else VOWELS
        chars.append(random.choice(pool))

    if not prefix and chars[0] not in string.ascii_lowercase:
        chars[0] = random.choice(string.ascii_lowercase)
    if not suffix and chars[-1] == "_":
        chars[-1] = random.choice(string.ascii_lowercase)

    candidate = f"{prefix}{''.join(chars)}{suffix}"
    candidate = re.sub(r"_+", "_", candidate)

    while len(candidate) < 5:
        candidate = (
            f"{candidate[:-1]}{random.choice(CONSONANTS)}{candidate[-1]}"
            if suffix
            else f"{candidate}{random.choice(VOWELS)}"
        )

    return candidate[:32]


def generate_pattern_username(pattern: str) -> str:
    if pattern == "AFFIX":
        return generate_affix_username(config.prefix, config.suffix)
    elif pattern == "5L_CVCVC":
        return (
            random.choice(CONSONANTS)
            + random.choice(VOWELS)
            + random.choice(CONSONANTS)
            + random.choice(VOWELS)
            + random.choice(CONSONANTS)
        )
    elif pattern == "5L_REPEAT":
        a = random.choice(string.ascii_lowercase)
        b = random.choice([c for c in string.ascii_lowercase if c != a])
        templates = [f"{a}{a}{b}{b}{a}", f"{a}{b}{a}{b}{a}", f"{a}{a}{a}{b}{b}", f"{a}{b}{b}{b}{a}"]
        return random.choice(templates)
    elif pattern == "5L_UNDER":
        c1 = random.choice(RARE_LETTERS)
        c2 = random.choice(string.ascii_lowercase)
        c3 = random.choice(RARE_LETTERS)
        return f"{c1}_{c2}_{c3}"
    elif pattern == "4L_FRAG":
        return (
            random.choice(CONSONANTS)
            + random.choice(VOWELS)
            + random.choice(CONSONANTS)
            + random.choice(VOWELS)
        )
    return "".join(random.choices(string.ascii_lowercase, k=5))


# =====================================================================
# 3-LAYER VERIFICATION & MTPROTO AUTO-CLAIM ENGINE
# =====================================================================
def build_session_for_proxy(proxy_url: Optional[str]) -> aiohttp.ClientSession:
    if proxy_url and SOCKS_AVAILABLE:
        try:
            connector = ProxyConnector.from_url(proxy_url, ssl=False)
        except TypeError:
            connector = ProxyConnector.from_url(proxy_url)
        return aiohttp.ClientSession(connector=connector)
    connector = aiohttp.TCPConnector(limit=10, ssl=False)
    return aiohttp.ClientSession(connector=connector)


async def check_tme_web(
    session: aiohttp.ClientSession,
    username: str,
    proxy_url: Optional[str],
) -> Tuple[bool, str]:
    url = f"https://t.me/{username}"
    headers = {"User-Agent": random.choice(USER_AGENTS)}
    http_proxy_arg = proxy_url if (proxy_url and not SOCKS_AVAILABLE and proxy_url.startswith("http")) else None

    try:
        async with session.get(
            url,
            headers=headers,
            proxy=http_proxy_arg,
            timeout=aiohttp.ClientTimeout(total=8),
        ) as resp:
            if resp.status == 429:
                stats.rate_limits += 1
                return False, "RATE_LIMITED"
            if resp.status >= 500:
                if proxy_url:
                    await record_proxy_failure(proxy_url)
                return False, "PROXY_ERROR"
            html = await resp.text()
            if "tgme_page_extra" in html or "tgme_page_title" in html:
                return False, "TAKEN_TME"
            return True, "FREE_TME"
    except Exception as e:
        logger.debug(f"t.me check error for {username} via {proxy_url}: {e}")
        if proxy_url:
            await record_proxy_failure(proxy_url)
            return False, "PROXY_ERROR"
        return False, "NETWORK_ERROR"


async def check_fragment_web(
    session: aiohttp.ClientSession,
    username: str,
    proxy_url: Optional[str],
) -> Tuple[bool, str]:
    url = f"https://fragment.com/username/{username}"
    headers = {"User-Agent": random.choice(USER_AGENTS)}
    http_proxy_arg = proxy_url if (proxy_url and not SOCKS_AVAILABLE and proxy_url.startswith("http")) else None

    try:
        async with session.get(
            url,
            headers=headers,
            proxy=http_proxy_arg,
            timeout=aiohttp.ClientTimeout(total=8),
        ) as resp:
            if resp.status == 429:
                stats.rate_limits += 1
                return False, "RATE_LIMITED"
            html = await resp.text()
            locked_markers = ["tm-status-unavail", "tm-status-avail", "On auction", "Sold", "Unavailable"]
            if any(marker in html for marker in locked_markers):
                return False, "FRAGMENT_LOCKED"
            return True, "CLEAR_FRAGMENT"
    except Exception as e:
        logger.debug(f"Fragment check error for {username}: {e}")
        if proxy_url:
            await record_proxy_failure(proxy_url)
        return True, "FRAGMENT_SKIPPED"


async def check_mtproto_api(username: str) -> Tuple[bool, str]:
    if not is_mtproto_ready():
        return False, "MTPROTO_NOT_CONNECTED"

    try:
        is_available = await tg_client(CheckUsernameRequest(username=username))
        return (True, "AVAILABLE_MTPROTO") if is_available else (False, "TAKEN_MTPROTO")
    except UsernameOccupiedError:
        return False, "OCCUPIED_MTPROTO"
    except UsernameInvalidError:
        return False, "INVALID_OR_RESERVED"
    except FloodWaitError as e:
        stats.rate_limits += 1
        logger.warning(f"MTProto FloodWait: sleeping {e.seconds}s")
        await asyncio.sleep(e.seconds + 1)
        return False, "FLOOD_WAIT"
    except Exception as e:
        logger.debug(f"MTProto check error: {e}")
        return False, "MTPROTO_ERROR"


async def claim_username_mtproto(username: str) -> Tuple[bool, str]:
    if not is_mtproto_ready():
        return False, "MTProto client not connected"

    try:
        if config.claim_target == "CHANNEL":
            created = await tg_client(
                CreateChannelRequest(
                    title=f"@{username}",
                    about="Reserved rare handle",
                    megagroup=False,
                )
            )
            channel_entity = created.chats[0]
            await tg_client(UpdateChannelUsernameRequest(channel=channel_entity, username=username))
            stats.claimed_count += 1
            return True, "New Public Channel"

        elif config.claim_target == "ACCOUNT":
            await tg_client(UpdateUsernameRequest(username=username))
            stats.claimed_count += 1
            config.auto_claim = False
            await save_config_to_db()
            return True, "Profile Account (Auto-Claim paused)"

    except ChannelsAdminPublicTooMuchError:
        config.auto_claim = False
        await save_config_to_db()
        return False, "Max public channels reached on account (Auto-Claim disabled)"
    except UsernameOccupiedError:
        return False, "Claimed by another user milliseconds earlier"
    except UsernameInvalidError:
        return False, "Handle reserved or restricted by Telegram"
    except FloodWaitError as e:
        stats.rate_limits += 1
        return False, f"FloodWait ({e.seconds}s) during claim"
    except Exception as e:
        logger.error(f"Auto-claim error for @{username}: {e}")
        return False, f"Error: {type(e).__name__}"

    return False, "Unknown claim target"


async def verify_username(
    session: aiohttp.ClientSession,
    username: str,
    proxy_url: Optional[str],
) -> Tuple[bool, str]:
    tme_free, tme_reason = await check_tme_web(session, username, proxy_url)
    if tme_reason in ("RATE_LIMITED", "PROXY_ERROR", "NETWORK_ERROR"):
        return False, tme_reason
    if not tme_free:
        stats.taken_count += 1
        return False, tme_reason

    if config.use_fragment:
        frag_clear, frag_reason = await check_fragment_web(session, username, proxy_url)
        if frag_reason == "RATE_LIMITED":
            return False, "RATE_LIMITED"
        if not frag_clear:
            stats.fragment_filtered += 1
            return False, frag_reason

    mtp_free, mtp_reason = await check_mtproto_api(username)
    if not mtp_free:
        if mtp_reason in ("TAKEN_MTPROTO", "OCCUPIED_MTPROTO", "INVALID_OR_RESERVED"):
            stats.taken_count += 1
        return False, mtp_reason

    return True, "RARE_AVAILABLE"


# =====================================================================
# CONTINUOUS BACKGROUND HUNTER WORKER
# =====================================================================
async def hunter_worker(bot: Bot, chat_id: int):
    global proxy_index
    stats.running = True
    if stats.session_start == 0.0:
        stats.session_start = time.time()

    checks_since_sync = 0
    session_pool: Dict[str, aiohttp.ClientSession] = {}

    try:
        while stats.running:
            if not is_mtproto_ready():
                stats.running = False
                await sync_stats_to_db()
                await bot.send_message(
                    chat_id,
                    "⚠️ **Hunter Paused — MTProto Disconnected!**\n\n"
                    "Send `/login +91XXXXXXXXXX` to connect a Telegram account directly.",
                    reply_markup=main_keyboard(),
                    parse_mode="Markdown",
                )
                return

            current_pattern = config.pattern

            if current_pattern == "WORDLIST":
                username = await pop_next_wordlist_item()
                if not username:
                    stats.running = False
                    await sync_stats_to_db()
                    await bot.send_message(
                        chat_id,
                        "📭 **Custom Wordlist Completed!**\nAll queued handles have been checked. Hunter paused.",
                        reply_markup=main_keyboard(),
                        parse_mode="Markdown",
                    )
                    return
            else:
                username = generate_pattern_username(current_pattern)

            selected_proxy: Optional[str] = None
            if config.use_proxies:
                active_proxies = await get_active_proxies()
                if active_proxies:
                    selected_proxy = active_proxies[proxy_index % len(active_proxies)]
                    proxy_index += 1
                    stats.active_proxy = mask_proxy(selected_proxy)
                else:
                    stats.active_proxy = "Direct IP (No active proxies)"
            else:
                stats.active_proxy = "Direct IP"

            pool_key = selected_proxy or "DIRECT"
            if pool_key not in session_pool or session_pool[pool_key].closed:
                session_pool[pool_key] = build_session_for_proxy(selected_proxy)

            stats.last_checked = f"@{username}"
            is_available, reason = await verify_username(session_pool[pool_key], username, selected_proxy)
            stats.total_checked += 1
            checks_since_sync += 1

            if checks_since_sync >= 15:
                await sync_stats_to_db()
                checks_since_sync = 0

            if reason == "PROXY_ERROR":
                bad_session = session_pool.pop(pool_key, None)
                if bad_session and not bad_session.closed:
                    await bad_session.close()
                await asyncio.sleep(0.2)
                continue

            if reason == "RATE_LIMITED":
                await asyncio.sleep(2.0 if config.use_proxies else 5.0)
                continue

            if is_available:
                claim_status_line = "⚡ *Claim it immediately in Telegram Settings!*"
                db_status = "FOUND"
                claimed_to = ""

                if config.auto_claim:
                    claimed_ok, claim_msg = await claim_username_mtproto(username)
                    if claimed_ok:
                        db_status = "CLAIMED"
                        claimed_to = claim_msg
                        claim_status_line = f"🤖 **AUTO-CLAIMED TO:** `{claim_msg}`"
                    else:
                        db_status = "CLAIM_FAILED"
                        claim_status_line = f"⚠️ **Auto-Claim Failed:** `{claim_msg}`"

                await save_found_username(username, current_pattern, db_status, claimed_to)
                await sync_stats_to_db()

                layer_info = "Web" + (" + Fragment" if config.use_fragment else "") + " + MTProto"
                alert_text = (
                    f"🔥 **RARE USERNAME FOUND!**\n\n"
                    f"▸ **Handle:** `@{username}`\n"
                    f"▸ **Source:** `{current_pattern}`\n"
                    f"▸ **Verified By:** `{layer_info}`\n"
                    f"▸ **Total Checked:** `{stats.total_checked:,}`\n\n"
                    f"{claim_status_line}"
                )
                try:
                    sent_msg = await bot.send_message(chat_id, alert_text, parse_mode="Markdown")
                    if config.auto_pin:
                        await bot.pin_chat_message(chat_id, sent_msg.message_id, disable_notification=False)
                except Exception as e:
                    logger.error(f"Failed to send alert: {e}")

            await asyncio.sleep(config.delay)

    finally:
        stats.running = False
        for sess in session_pool.values():
            if not sess.closed:
                await sess.close()
        await sync_stats_to_db()


# =====================================================================
# INLINE KEYBOARDS & DASHBOARD RENDERERS
# =====================================================================
def main_keyboard() -> InlineKeyboardMarkup:
    toggle_btn = (
        InlineKeyboardButton(text="⏹ Stop Hunter", callback_data="cmd_stop")
        if stats.running
        else InlineKeyboardButton(text="▶️ Start /chk", callback_data="cmd_start")
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [toggle_btn, InlineKeyboardButton(text="📊 Live Stats", callback_data="cmd_stats")],
            [
                InlineKeyboardButton(text="⚙️ Settings", callback_data="cmd_settings"),
                InlineKeyboardButton(text="🔤 Affix Mode", callback_data="cmd_affix"),
            ],
            [
                InlineKeyboardButton(text="📝 Wordlist", callback_data="cmd_wordlist"),
                InlineKeyboardButton(text="🌐 Proxies", callback_data="cmd_proxies"),
            ],
            [InlineKeyboardButton(text="🏆 Saved Finds (SQLite)", callback_data="cmd_hits")],
        ]
    )


def settings_keyboard() -> InlineKeyboardMarkup:
    frag_status = "ON ✅" if config.use_fragment else "OFF ❌"
    mtp_status = "CONNECTED ✅" if is_mtproto_ready() else "DISCONNECTED ❌"
    proxy_status = "ON ✅" if config.use_proxies else "OFF ❌"
    claim_status = "ON ✅" if config.auto_claim else "OFF ❌"
    pin_status = "ON ✅" if config.auto_pin else "OFF ❌"
    target_label = "New Channel 📢" if config.claim_target == "CHANNEL" else "Profile Account 👤"

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"🎯 Mode: {config.pattern}", callback_data="set_pattern")],
            [InlineKeyboardButton(text=f"⏱ Delay: {config.delay}s", callback_data="set_delay")],
            [InlineKeyboardButton(text=f"🛰 MTProto Layer 3: {mtp_status}", callback_data="set_mtp_info")],
            [InlineKeyboardButton(text=f"🌐 Proxy Rotation: {proxy_status}", callback_data="set_proxies")],
            [InlineKeyboardButton(text=f"💎 Fragment Filter: {frag_status}", callback_data="set_frag")],
            [InlineKeyboardButton(text=f"🤖 Auto-Claim MTProto: {claim_status}", callback_data="set_autoclaim")],
            [InlineKeyboardButton(text=f"📌 Claim Target: {target_label}", callback_data="set_target")],
            [InlineKeyboardButton(text=f"📍 Auto-Pin Finds: {pin_status}", callback_data="set_pin")],
            [InlineKeyboardButton(text="⬅️ Back to Dashboard", callback_data="cmd_home")],
        ]
    )


def affix_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="▶️ Hunt Affix Pattern Now", callback_data="affix_use")],
            [InlineKeyboardButton(text="🧹 Clear Prefix & Suffix", callback_data="affix_clear")],
            [InlineKeyboardButton(text="⬅️ Back to Dashboard", callback_data="cmd_home")],
        ]
    )


def proxy_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔄 Toggle Proxy Rotation", callback_data="set_proxies")],
            [InlineKeyboardButton(text="♻️ Revive Dead Proxies", callback_data="px_revive")],
            [InlineKeyboardButton(text="🗑 Clear All Proxies", callback_data="px_clear")],
            [InlineKeyboardButton(text="⬅️ Back to Dashboard", callback_data="cmd_home")],
        ]
    )


def wordlist_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="▶️ Hunt Custom Wordlist Now", callback_data="wl_use")],
            [InlineKeyboardButton(text="🗑 Clear Wordlist Queue", callback_data="wl_clear")],
            [InlineKeyboardButton(text="⬅️ Back to Dashboard", callback_data="cmd_home")],
        ]
    )


async def format_stats_text() -> str:
    elapsed = int(time.time() - stats.session_start) if stats.session_start else 0
    mins, secs = divmod(elapsed, 60)
    hours, mins = divmod(mins, 60)
    cpm = round((stats.total_checked / (elapsed / 60)), 1) if (stats.running and elapsed > 5) else 0.0

    found_total = await get_found_count()
    wl_pending, wl_done = await get_wordlist_stats()
    px_active, px_dead = await get_proxy_counts()
    recent = await get_recent_found(5)
    recent_str = ", ".join([f"`@{u}`" for u, _, _ in recent]) or "`None yet`"

    status_badge = "🟢 RUNNING" if stats.running else "🔴 STOPPED"
    mtp_badge = "CONNECTED ✅" if is_mtproto_ready() else "DISCONNECTED ❌"
    affix_preview = f"`{config.prefix or 'none'}` + `[rand]` + `{config.suffix or 'none'}`"

    return (
        f"📊 **RARE USERNAME HUNTER — PERSISTENT STATS**\n\n"
        f"▸ **Status:** {status_badge}\n"
        f"▸ **MTProto Layer 3:** `{mtp_badge}`\n"
        f"▸ **Active Mode:** `{config.pattern}`\n"
        f"▸ **Affix Config:** {affix_preview}\n"
        f"▸ **Last Checked:** `{stats.last_checked}`\n"
        f"▸ **Active Route:** `{stats.active_proxy}`\n"
        f"▸ **Proxies Pool:** `{px_active}` active / `{px_dead}` dead\n"
        f"▸ **Total Checked (All-Time):** `{stats.total_checked:,}`\n"
        f"▸ **Verified Rare Finds:** `{found_total}`\n"
        f"▸ **Auto-Claimed via MTProto:** `{stats.claimed_count}`\n"
        f"▸ **Taken (Web/MTProto):** `{stats.taken_count:,}`\n"
        f"▸ **Fragment Filtered:** `{stats.fragment_filtered:,}`\n"
        f"▸ **Rate Limits / Proxy Errs:** `{stats.rate_limits}` / `{stats.proxy_errors}`\n"
        f"▸ **Wordlist Queue:** `{wl_pending:,}` pending / `{wl_done:,}` checked\n"
        f"▸ **Session Uptime:** `{hours:02d}h {mins:02d}m {secs:02d}s` (`{cpm}`/min)\n\n"
        f"🏆 **Latest Finds:** {recent_str}"
    )


# =====================================================================
# IN-BOT MTPROTO LOGIN HANDLERS (/login, /code, /2fa, /logout)
# =====================================================================
def is_authorized(user_id: int) -> bool:
    return ADMIN_ID == 0 or user_id == ADMIN_ID


@router.message(Command("login"))
async def handle_login(message: Message):
    if not is_authorized(message.from_user.id):
        return
    if not (TELETHON_AVAILABLE and API_ID and API_HASH):
        await message.answer(
            "❌ Set `API_ID` and `API_HASH` in Railway **Variables** first.",
            parse_mode="Markdown",
        )
        return

    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer(
            "📲 **Connect Telegram Account for MTProto Verification**\n\n"
            "Send your spare account's phone number with country code:\n"
            "`/login +919876543210`",
            parse_mode="Markdown",
        )
        return

    phone = re.sub(r"[^\d+]", "", parts[1].strip())
    if not phone.startswith("+"):
        phone = "+" + phone

    # Clean up any stale login client
    old_client = login_state.get("client")
    if old_client and old_client.is_connected():
        await old_client.disconnect()
    login_state.clear()

    client = TelegramClient(StringSession(), API_ID, API_HASH)
    await client.connect()
    try:
        sent = await client.send_code_request(phone)
        login_state["client"] = client
        login_state["phone"] = phone
        login_state["phone_code_hash"] = sent.phone_code_hash
        await message.answer(
            f"📩 **OTP Sent to `{phone}`!**\n\n"
            f"⚠️ **Important:** Telegram invalidates login codes if pasted directly into chat. "
            f"Send the code with a space or dash in the middle:\n"
            f"`/code 123-45`",
            parse_mode="Markdown",
        )
    except Exception as e:
        await client.disconnect()
        await message.answer(f"❌ Failed to send OTP: `{e}`", parse_mode="Markdown")


@router.message(Command("code"))
async def handle_code(message: Message):
    if not is_authorized(message.from_user.id):
        return
    global tg_client

    client: Optional["TelegramClient"] = login_state.get("client")
    phone: Optional[str] = login_state.get("phone")
    phone_code_hash: Optional[str] = login_state.get("phone_code_hash")

    if not (client and phone and phone_code_hash):
        await message.answer("⚠️ No active login request. Send `/login +91XXXXXXXXXX` first.", parse_mode="Markdown")
        return

    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Send `/code 123-45` (with a dash or space).", parse_mode="Markdown")
        return

    clean_code = re.sub(r"\D", "", parts[1])
    try:
        await client.sign_in(phone=phone, code=clean_code, phone_code_hash=phone_code_hash)
    except SessionPasswordNeededError:
        await message.answer(
            "🔐 **2-Step Verification Enabled**\nSend your Telegram cloud password:\n`/2fa your_password`",
            parse_mode="Markdown",
        )
        return
    except (PhoneCodeInvalidError, PhoneCodeExpiredError):
        await message.answer(
            "❌ Invalid or expired code. Run `/login +91XXXXXXXXXX` again and send `/code` with a dash.",
            parse_mode="Markdown",
        )
        return
    except Exception as e:
        await message.answer(f"❌ Sign-in error: `{e}`", parse_mode="Markdown")
        return

    # Login succeeded without 2FA
    if tg_client and tg_client.is_connected():
        await tg_client.disconnect()
    tg_client = client
    config.session_string = tg_client.session.save()
    await save_config_to_db()
    login_state.clear()

    await message.answer(
        "✅ **MTProto Connected & Saved to SQLite!**\n"
        "Layer 3 server verification is now active. Press **Start /chk** to hunt with zero false positives.",
        reply_markup=main_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("2fa"))
async def handle_2fa(message: Message):
    if not is_authorized(message.from_user.id):
        return
    global tg_client

    client: Optional["TelegramClient"] = login_state.get("client")
    if not client:
        await message.answer("⚠️ No pending 2FA login. Start with `/login +91XXXXXXXXXX`.", parse_mode="Markdown")
        return

    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Send `/2fa your_password`.", parse_mode="Markdown")
        return

    try:
        await client.sign_in(password=parts[1].strip())
    except Exception as e:
        await message.answer(f"❌ 2FA sign-in failed: `{e}`", parse_mode="Markdown")
        return

    if tg_client and tg_client.is_connected():
        await tg_client.disconnect()
    tg_client = client
    config.session_string = tg_client.session.save()
    await save_config_to_db()
    login_state.clear()

    await message.answer(
        "✅ **2FA Verified & MTProto Saved to SQLite!**\n"
        "Layer 3 verification is active. Press **Start /chk** to begin.",
        reply_markup=main_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("logout"))
async def handle_logout(message: Message):
    if not is_authorized(message.from_user.id):
        return
    global tg_client
    stats.running = False
    if tg_client and tg_client.is_connected():
        await tg_client.disconnect()
    tg_client = None
    config.session_string = ""
    await save_config_to_db()
    await message.answer("🔌 **MTProto Session Disconnected & Cleared from SQLite.**", parse_mode="Markdown")


# =====================================================================
# STANDARD COMMAND, FILE UPLOAD & CALLBACK HANDLERS
# =====================================================================
@router.message(Command("start", "help"))
async def handle_start(message: Message):
    if not is_authorized(message.from_user.id):
        return
    mtp_note = (
        "🛰 **MTProto Layer 3:** `CONNECTED ✅` (Zero false positives)"
        if is_mtproto_ready()
        else "⚠️ **MTProto Layer 3:** `DISCONNECTED ❌` — Send `/login +91XXXXXXXXXX` to connect"
    )
    await message.answer(
        f"⚡ **Rare Telegram Username Hunter Pro**\n"
        f"{mtp_note}\n\n"
        "• `/login +91...` — Connect Telegram account in-chat (no script needed)\n"
        "• `/chk` — Start continuous scanning\n"
        "• `/stop` — Pause scanner & save progress\n"
        "• `/stats` — Live counters, proxy status & claim stats\n"
        "• `/settings` — Patterns, delay, proxies & MTProto Auto-Claim\n"
        "• `/prefix <text>` & `/suffix <text>` — Configure affix generator\n"
        "• `/proxies` — Add HTTP/SOCKS5 proxies or upload `proxies.txt`\n"
        "• `/wordlist` — Add custom handles or upload `wordlist.txt`",
        reply_markup=main_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("chk"))
async def handle_chk(message: Message, bot: Bot):
    if not is_authorized(message.from_user.id):
        return
    global hunter_task

    if not is_mtproto_ready():
        await message.answer(
            "❌ **MTProto Not Connected Yet!**\n\n"
            "Send `/login +91XXXXXXXXXX` right here in chat to connect a spare Telegram account "
            "(uses your `API_ID` and `API_HASH` automatically).",
            parse_mode="Markdown",
        )
        return

    if stats.running and hunter_task and not hunter_task.done():
        await message.answer("⚠️ Hunter is already running! Check `/stats`.", parse_mode="Markdown")
        return

    hunter_task = asyncio.create_task(hunter_worker(bot, message.chat.id))
    claim_note = (
        f"🤖 Auto-Claim **ENABLED** (`{config.claim_target}`)"
        if config.auto_claim
        else "🔔 Instant alert & pin mode"
    )
    await message.answer(
        f"🚀 **Continuous Hunter Started!**\n"
        f"▸ **Mode:** `{PATTERNS[config.pattern]}`\n"
        f"▸ **Verification:** `Web + Fragment + MTProto`\n"
        f"▸ **Delay:** `{config.delay}s`\n"
        f"▸ **Proxy Rotation:** `{'ON' if config.use_proxies else 'OFF'}`\n"
        f"▸ **Action:** {claim_note}",
        reply_markup=main_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("stop"))
async def handle_stop(message: Message):
    if not is_authorized(message.from_user.id):
        return
    stats.running = False
    if hunter_task and not hunter_task.done():
        hunter_task.cancel()
    await sync_stats_to_db()
    await message.answer("⏹ **Hunter Stopped & Saved to SQLite.**", reply_markup=main_keyboard(), parse_mode="Markdown")


@router.message(Command("stats"))
async def handle_stats(message: Message):
    if not is_authorized(message.from_user.id):
        return
    await message.answer(await format_stats_text(), reply_markup=main_keyboard(), parse_mode="Markdown")


@router.message(Command("settings"))
async def handle_settings(message: Message):
    if not is_authorized(message.from_user.id):
        return
    await message.answer(
        f"⚙️ **Hunter Settings, Proxies & MTProto Auto-Claim**\n\nCurrent Mode: **{PATTERNS[config.pattern]}**",
        reply_markup=settings_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("prefix"))
async def handle_prefix(message: Message):
    if not is_authorized(message.from_user.id):
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or parts[1].strip().lower() in ("none", "clear", "-"):
        config.prefix = ""
    else:
        config.prefix = sanitize_affix(parts[1], is_prefix=True)
    config.pattern = "AFFIX"
    await save_config_to_db()
    sample = generate_affix_username(config.prefix, config.suffix)
    await message.answer(
        f"🔤 **Prefix Updated & Affix Mode Activated!**\n"
        f"▸ **Prefix:** `{config.prefix or 'None'}`\n"
        f"▸ **Suffix:** `{config.suffix or 'None'}`\n"
        f"▸ **Sample Output:** `@{sample}`",
        reply_markup=affix_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("suffix"))
async def handle_suffix(message: Message):
    if not is_authorized(message.from_user.id):
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or parts[1].strip().lower() in ("none", "clear", "-"):
        config.suffix = ""
    else:
        config.suffix = sanitize_affix(parts[1], is_prefix=False)
    config.pattern = "AFFIX"
    await save_config_to_db()
    sample = generate_affix_username(config.prefix, config.suffix)
    await message.answer(
        f"🔤 **Suffix Updated & Affix Mode Activated!**\n"
        f"▸ **Prefix:** `{config.prefix or 'None'}`\n"
        f"▸ **Suffix:** `{config.suffix or 'None'}`\n"
        f"▸ **Sample Output:** `@{sample}`",
        reply_markup=affix_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("proxies"))
async def handle_proxies_cmd(message: Message):
    if not is_authorized(message.from_user.id):
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) > 1:
        added = await add_proxies(parts[1])
        config.use_proxies = True
        await save_config_to_db()
        active, dead = await get_proxy_counts()
        await message.answer(
            f"🌐 **Added `{added}` Proxies & Enabled Rotation!**\n"
            f"▸ **Active Pool:** `{active}` | **Dead:** `{dead}`",
            reply_markup=proxy_keyboard(),
            parse_mode="Markdown",
        )
        return

    active, dead = await get_proxy_counts()
    await message.answer(
        f"🌐 **HTTP / SOCKS5 Proxy Rotation Manager**\n\n"
        f"▸ **Rotation:** `{'ON ✅' if config.use_proxies else 'OFF ❌'}`\n"
        f"▸ **Active Pool:** `{active}` | **Dead:** `{dead}`\n\n"
        f"Upload a `.txt` proxy list or send `/proxies ip:port` directly.",
        reply_markup=proxy_keyboard(),
        parse_mode="Markdown",
    )


@router.message(Command("wordlist"))
async def handle_wordlist_cmd(message: Message):
    if not is_authorized(message.from_user.id):
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) > 1:
        candidates = extract_valid_usernames(parts[1])
        added = await add_wordlist_items(candidates)
        pending, done = await get_wordlist_stats()
        await message.answer(
            f"✅ **Added `{added}` new valid usernames to SQLite queue.**\n"
            f"▸ **Pending:** `{pending:,}` | **Checked:** `{done:,}`",
            reply_markup=wordlist_keyboard(),
            parse_mode="Markdown",
        )
        return

    pending, done = await get_wordlist_stats()
    await message.answer(
        f"📝 **Custom Wordlist Manager**\n\n"
        f"▸ **Pending in Queue:** `{pending:,}`\n"
        f"▸ **Already Checked:** `{done:,}`\n\n"
        f"Upload any `.txt` file containing usernames or send `/wordlist user1, user2`.",
        reply_markup=wordlist_keyboard(),
        parse_mode="Markdown",
    )


@router.message(F.document)
async def handle_txt_upload(message: Message, bot: Bot):
    if not is_authorized(message.from_user.id):
        return

    doc = message.document
    if not doc.file_name or not doc.file_name.lower().endswith(".txt"):
        await message.answer("⚠️ Please upload a plain `.txt` file (wordlist or proxy list).", parse_mode="Markdown")
        return

    buffer = io.BytesIO()
    await bot.download(doc, destination=buffer)
    raw_text = buffer.getvalue().decode("utf-8", errors="ignore")

    sample_lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()][:10]
    is_proxy_file = "prox" in doc.file_name.lower() or any(":" in ln for ln in sample_lines)

    if is_proxy_file:
        added = await add_proxies(raw_text)
        if added == 0:
            await message.answer("❌ No valid proxies found in file.", parse_mode="Markdown")
            return
        config.use_proxies = True
        await save_config_to_db()
        active, dead = await get_proxy_counts()
        await message.answer(
            f"🌐 **Imported `{added}` Proxies to SQLite!**\n"
            f"▸ **Rotation:** `ON ✅`\n"
            f"▸ **Active Pool:** `{active}` | **Dead:** `{dead}`",
            reply_markup=proxy_keyboard(),
            parse_mode="Markdown",
        )
        return

    candidates = extract_valid_usernames(raw_text)
    if not candidates:
        await message.answer(
            "❌ No valid Telegram usernames found in that file (5–32 chars, letters/numbers/underscores).",
            parse_mode="Markdown",
        )
        return

    added = await add_wordlist_items(candidates)
    pending, done = await get_wordlist_stats()
    await message.answer(
        f"📂 **Wordlist Imported to SQLite!**\n\n"
        f"▸ **Valid Parsed:** `{len(candidates):,}`\n"
        f"▸ **Newly Added:** `{added:,}`\n"
        f"▸ **Total Pending Queue:** `{pending:,}` (`{done:,}` done)",
        reply_markup=wordlist_keyboard(),
        parse_mode="Markdown",
    )


@router.callback_query(F.data.startswith(("cmd_", "set_", "wl_", "affix_", "px_")))
async def handle_callbacks(callback: CallbackQuery, bot: Bot):
    if not is_authorized(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return

    global hunter_task
    action = callback.data

    if action == "cmd_start":
        if not is_mtproto_ready():
            await callback.answer("Send /login +91XXXXXXXXXX in chat first to connect MTProto!", show_alert=True)
            return
        if not stats.running:
            hunter_task = asyncio.create_task(hunter_worker(bot, callback.message.chat.id))
            await callback.answer("Hunter started!")
        await callback.message.edit_text(
            "🚀 **Continuous Hunter Active (3-Layer MTProto Verified)**\n"
            "Scanning in background and saving progress to SQLite...",
            reply_markup=main_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "cmd_stop":
        stats.running = False
        if hunter_task and not hunter_task.done():
            hunter_task.cancel()
        await sync_stats_to_db()
        await callback.answer("Hunter stopped.")
        await callback.message.edit_text(
            "⏹ **Hunter Paused & Saved.**",
            reply_markup=main_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "cmd_stats":
        await callback.answer("Refreshed from SQLite")
        await callback.message.edit_text(
            await format_stats_text(),
            reply_markup=main_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "cmd_hits":
        recent = await get_recent_found(25)
        if recent:
            lines = []
            for uname, status, target in recent:
                badge = f"✅ Claimed (`{target}`)" if status == "CLAIMED" else f"• `{status}`"
                lines.append(f"`@{uname}` — {badge}")
            hits_text = "\n".join(lines)
        else:
            hits_text = "_No MTProto-verified rare usernames recorded yet._"

        await callback.answer()
        await callback.message.edit_text(
            f"🏆 **Saved Rare Usernames (Latest 25):**\n\n{hits_text}",
            reply_markup=main_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "cmd_settings":
        await callback.answer()
        await callback.message.edit_text(
            f"⚙️ **Hunter Settings, Proxies & MTProto Auto-Claim**\n\nCurrent Mode: **{PATTERNS[config.pattern]}**",
            reply_markup=settings_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "set_mtp_info":
        if is_mtproto_ready():
            await callback.answer("Layer 3 MTProto is active! Send /logout to switch accounts.", show_alert=True)
        else:
            await callback.answer("Send /login +91XXXXXXXXXX in chat to connect your account.", show_alert=True)

    elif action == "cmd_affix":
        sample = generate_affix_username(config.prefix, config.suffix)
        await callback.answer()
        await callback.message.edit_text(
            f"🔤 **Prefix / Suffix Generator**\n\n"
            f"▸ **Current Prefix:** `{config.prefix or 'None'}`\n"
            f"▸ **Current Suffix:** `{config.suffix or 'None'}`\n"
            f"▸ **Live Sample:** `@{sample}`\n\n"
            f"Use `/prefix <text>` or `/suffix <text>` (e.g. `/prefix dev` and `/suffix _hq`) to customize.",
            reply_markup=affix_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "affix_use":
        if not is_mtproto_ready():
            await callback.answer("Send /login +91XXXXXXXXXX first!", show_alert=True)
            return
        config.pattern = "AFFIX"
        await save_config_to_db()
        if not stats.running:
            hunter_task = asyncio.create_task(hunter_worker(bot, callback.message.chat.id))
        await callback.answer("Switched to Prefix/Suffix Generator!")
        await callback.message.edit_text(
            f"🚀 **Hunting Prefix/Suffix Handles (`{config.prefix}`...`{config.suffix}`)...**",
            reply_markup=main_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "affix_clear":
        config.prefix = ""
        config.suffix = ""
        await save_config_to_db()
        await callback.answer("Prefix and suffix cleared.")
        await callback.message.edit_text(
            "🧹 **Prefix and Suffix Cleared.**\nSend `/prefix <text>` or `/suffix <text>` anytime.",
            reply_markup=affix_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "cmd_proxies":
        active, dead = await get_proxy_counts()
        await callback.answer()
        await callback.message.edit_text(
            f"🌐 **HTTP / SOCKS5 Proxy Rotation Manager**\n\n"
            f"▸ **Rotation:** `{'ON ✅' if config.use_proxies else 'OFF ❌'}`\n"
            f"▸ **Active Proxies:** `{active}`\n"
            f"▸ **Dead Proxies:** `{dead}`\n\n"
            f"Send `/proxies ip:port` or upload a `proxies.txt` file to add more.",
            reply_markup=proxy_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "px_revive":
        await reset_dead_proxies()
        active, dead = await get_proxy_counts()
        await callback.answer("Dead proxies reset to active!")
        await callback.message.edit_text(
            f"♻️ **Proxy Pool Reset!**\n▸ **Active:** `{active}` | **Dead:** `{dead}`",
            reply_markup=proxy_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "px_clear":
        await clear_all_proxies()
        config.use_proxies = False
        await save_config_to_db()
        await callback.answer("All proxies deleted.")
        await callback.message.edit_text(
            "🗑 **All Proxies Cleared & Rotation Turned OFF.**",
            reply_markup=proxy_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "cmd_wordlist":
        pending, done = await get_wordlist_stats()
        await callback.answer()
        await callback.message.edit_text(
            f"📝 **Custom Wordlist Manager**\n\n"
            f"▸ **Pending Queue:** `{pending:,}`\n"
            f"▸ **Already Checked:** `{done:,}`\n\n"
            f"Send a `.txt` file or `/wordlist user1, user2` to add handles.",
            reply_markup=wordlist_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "wl_use":
        if not is_mtproto_ready():
            await callback.answer("Send /login +91XXXXXXXXXX first!", show_alert=True)
            return
        pending, _ = await get_wordlist_stats()
        if pending == 0:
            await callback.answer("Wordlist queue is empty! Upload a .txt file first.", show_alert=True)
            return
        config.pattern = "WORDLIST"
        await save_config_to_db()
        if not stats.running:
            hunter_task = asyncio.create_task(hunter_worker(bot, callback.message.chat.id))
        await callback.answer("Switched to Custom Wordlist!")
        await callback.message.edit_text(
            f"🚀 **Hunting Custom Wordlist (`{pending:,}` pending)...**",
            reply_markup=main_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "wl_clear":
        await clear_wordlist()
        await callback.answer("Wordlist cleared from SQLite.")
        await callback.message.edit_text(
            "🗑 **Custom Wordlist Queue Cleared.**",
            reply_markup=wordlist_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "cmd_home":
        await callback.answer()
        await callback.message.edit_text(
            "⚡ **Rare Telegram Username Hunter Dashboard**",
            reply_markup=main_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "set_pattern":
        keys = list(PATTERNS.keys())
        config.pattern = keys[(keys.index(config.pattern) + 1) % len(keys)]
        await save_config_to_db()
        await callback.answer(f"Mode: {config.pattern}")
        await callback.message.edit_text(
            f"⚙️ **Hunter Settings, Proxies & MTProto Auto-Claim**\n\nCurrent Mode: **{PATTERNS[config.pattern]}**",
            reply_markup=settings_keyboard(),
            parse_mode="Markdown",
        )

    elif action == "set_delay":
        config.delay = DELAY_OPTIONS[(DELAY_OPTIONS.index(config.delay) + 1) % len(DELAY_OPTIONS)]
        await save_config_to_db()
        await callback.answer(f"Delay: {config.delay}s")
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())

    elif action == "set_proxies":
        active, _ = await get_proxy_counts()
        if not config.use_proxies and active == 0:
            await callback.answer("Add proxies via /proxies or proxies.txt first!", show_alert=True)
            return
        config.use_proxies = not config.use_proxies
        await save_config_to_db()
        await callback.answer(f"Proxy Rotation: {'ON' if config.use_proxies else 'OFF'}")
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())

    elif action == "set_frag":
        config.use_fragment = not config.use_fragment
        await save_config_to_db()
        await callback.answer(f"Fragment Filter: {'ON' if config.use_fragment else 'OFF'}")
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())

    elif action == "set_autoclaim":
        if not is_mtproto_ready():
            await callback.answer("Send /login +91XXXXXXXXXX first!", show_alert=True)
            return
        config.auto_claim = not config.auto_claim
        await save_config_to_db()
        await callback.answer(f"Auto-Claim: {'ON' if config.auto_claim else 'OFF'}")
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())

    elif action == "set_target":
        config.claim_target = "ACCOUNT" if config.claim_target == "CHANNEL" else "CHANNEL"
        await save_config_to_db()
        await callback.answer(f"Claim Target: {config.claim_target}")
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())

    elif action == "set_pin":
        config.auto_pin = not config.auto_pin
        await save_config_to_db()
        await callback.answer(f"Auto-Pin: {'ON' if config.auto_pin else 'OFF'}")
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())


# =====================================================================
# ENTRYPOINT & GRACEFUL SHUTDOWN
# =====================================================================
async def shutdown_cleanup():
    stats.running = False
    if hunter_task and not hunter_task.done():
        hunter_task.cancel()
        try:
            await hunter_task
        except asyncio.CancelledError:
            pass
    await sync_stats_to_db()
    if tg_client and tg_client.is_connected():
        await tg_client.disconnect()
    logger.info("SQLite stats flushed and clients disconnected cleanly.")


async def main():
    global tg_client
    await init_db()

    active_session = ENV_SESSION_STRING or config.session_string
    if TELETHON_AVAILABLE and API_ID and API_HASH and active_session:
        tg_client = TelegramClient(StringSession(active_session), API_ID, API_HASH)
        await tg_client.connect()
        if await tg_client.is_user_authorized():
            logger.info("Telethon MTProto client connected & authorized.")
        else:
            logger.warning("Stored session expired. Send /login in Telegram to reconnect.")
            await tg_client.disconnect()
            tg_client = None
    else:
        logger.info("Waiting for /login in Telegram chat to bind MTProto session.")

    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, lambda: asyncio.create_task(shutdown_cleanup()))
        except NotImplementedError:
            pass

    try:
        logger.info(f"Rare Username Hunter Pro started (DB: {DB_PATH}).")
        await dp.start_polling(bot)
    finally:
        await shutdown_cleanup()


if __name__ == "__main__":
    asyncio.run(main())
