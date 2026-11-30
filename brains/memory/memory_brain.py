# ==============================================================================
# 🧬💾 UNIVERSAL SELF-HEALING ASYNC LONG-TERM MEMORY BRAIN (Mark 53.2 — 30 Nov 2026)
# Developed By: AR PATEL STUDIO & ARK PATEL STUDIO (Amit Patel — India)
#
# 🛡️ ZERO-DELETION PRODUCTION UPGRADE:
# 1. Preserves 100% backward-compatible `MemoryBrain` & `memory_brain`:
#    - `await memory_brain.connect_to_database()`
#    - `await memory_brain.save_interaction(device_id, sender, user_msg, ai_res)`
#    - `await memory_brain.get_recent_context(sender, limit=4) -> str`
#    - Exact `jarvis_long_term_memory` table & columns preserved.
# 2. Neon Serverless & PgBouncer Hardening:
#    - `statement_cache_size=0` (prevents PgBouncer `InvalidSqlStatementNameError`)
#    - `min_size=0, max_size=5, max_inactive_connection_lifetime=45.0` (clean Neon wake)
#    - Automatic TLS SSL enforcement + `asyncio.Lock` race-safe pool creation.
# 3. Case-insensitive indexed lookup (`LOWER(TRIM(sender_name))`), relative age tags
#    (`[12m ago]`), 200-item in-memory continuity ring buffer fallback, secret redaction,
#    and graceful `close_database()` for FastAPI `lifespan` shutdown.
# ==============================================================================

import os
import re
import ssl
import time
import logging
import asyncio
import datetime
from collections import deque
from typing import Any, Dict, List, Optional

import asyncpg

try:
    import certifi
except ImportError:
    certifi = None

# ⚡ AR PATEL STUDIO - LONG TERM MEMORY BRAIN (Neon PostgreSQL)
logger = logging.getLogger("MemoryBrain")

RECONNECT_COOLDOWN_SEC = 20.0
MEMORY_FALLBACK_BUFFER_SIZE = 200
MAX_STORED_TEXT_CHARS = 4000


def _resolve_neon_db_url() -> str:
    for env_key in ("NEON_DB_URL", "DATABASE_URL", "POSTGRES_URL"):
        raw = os.environ.get(env_key, "")
        if raw and raw.strip():
            return raw.strip().strip('"').strip("'")
    return ""


def _redact_uri(text: str) -> str:
    return re.sub(r"://([^:/\s]+):([^@/\s]+)@", r"://\1:***@", str(text or ""))[:180]


def _build_ssl_param(db_url: str) -> Any:
    low = db_url.lower()
    if "sslmode=disable" in low or "localhost" in low or "127.0.0.1" in low:
        return False
    if certifi is not None:
        try:
            ctx = ssl.create_default_context(cafile=certifi.where())
            return ctx
        except Exception:
            pass
    return "require"


def _format_relative_age(ts: Optional[datetime.datetime]) -> str:
    if ts is None:
        return ""
    if ts.tzinfo is None:
        ts_utc = ts.replace(tzinfo=datetime.timezone.utc)
    else:
        ts_utc = ts.astimezone(datetime.timezone.utc)
    delta = max(0.0, (datetime.datetime.now(datetime.timezone.utc) - ts_utc).total_seconds())
    if delta < 60:
        return "just now"
    if delta < 3600:
        return f"{int(delta // 60)}m ago"
    if delta < 86400:
        return f"{int(delta // 3600)}h ago"
    return f"{int(delta // 86400)}d ago"


class MemoryBrain:
    def __init__(self):
        self.pool: Optional[asyncpg.Pool] = None
        self.is_connected: bool = False
        self._pool_lock = asyncio.Lock()
        self._last_connect_attempt: float = 0.0
        self._last_error: Optional[str] = None
        self._fallback_buffer: deque = deque(maxlen=MEMORY_FALLBACK_BUFFER_SIZE)
        self._metrics: Dict[str, Any] = {
            "total_saved": 0,
            "total_reads": 0,
            "fallback_reads": 0,
            "last_activity_utc": None,
        }

        if not _resolve_neon_db_url():
            logger.warning("⚠️ NEON_DB_URL is missing! Memory Brain will run with in-memory continuity fallback.")

    async def connect_to_database(self, force: bool = False) -> bool:
        if self.pool is not None and not force:
            self.is_connected = True
            return True

        db_url = _resolve_neon_db_url()
        if not db_url:
            self.is_connected = False
            self._last_error = "NEON_DB_URL missing"
            return False

        now = time.time()
        async with self._pool_lock:
            if self.pool is not None and not force:
                self.is_connected = True
                return True
            if not force and (now - self._last_connect_attempt) < RECONNECT_COOLDOWN_SEC:
                return False
            self._last_connect_attempt = now

            if force and self.pool is not None:
                try:
                    await self.pool.close()
                except Exception:
                    pass
                self.pool = None

            try:
                ssl_param = _build_ssl_param(db_url)
                # Neon Serverless + PgBouncer safe connection pool settings
                pool = await asyncpg.create_pool(
                    dsn=db_url,
                    min_size=0,
                    max_size=5,
                    max_inactive_connection_lifetime=45.0,
                    command_timeout=10.0,
                    statement_cache_size=0,
                    ssl=ssl_param,
                )

                # 🚀 Auto-Create Table & Performance Index if they don't exist
                async with pool.acquire() as conn:
                    await conn.execute("""
                        CREATE TABLE IF NOT EXISTS jarvis_long_term_memory (
                            id SERIAL PRIMARY KEY,
                            device_id TEXT,
                            sender_name TEXT,
                            user_message TEXT,
                            ai_response TEXT,
                            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        )
                    """)
                    await conn.execute("""
                        CREATE INDEX IF NOT EXISTS idx_jarvis_ltm_sender_ts
                        ON jarvis_long_term_memory (LOWER(TRIM(sender_name)), timestamp DESC)
                    """)

                self.pool = pool
                self.is_connected = True
                self._last_error = None
                logger.info("🧬 Memory Brain (Mark 53.2) Connected to Neon PostgreSQL Successfully.")
                return True
            except Exception as e:
                self.pool = None
                self.is_connected = False
                self._last_error = _redact_uri(str(e))
                logger.error(f"❌ Failed to connect to Neon DB: {self._last_error}")
                return False

    async def close_database(self):
        """Gracefully closes the asyncpg connection pool during application shutdown."""
        async with self._pool_lock:
            if self.pool is not None:
                try:
                    await self.pool.close()
                except Exception:
                    pass
                self.pool = None
            self.is_connected = False

    def _read_from_fallback_buffer(self, clean_sender: str, limit: int) -> List[Dict[str, Any]]:
        target = clean_sender.lower()
        matched = [
            item for item in self._fallback_buffer
            if item["sender_lower"] == target
        ]
        return matched[-limit:]

    async def save_interaction(self, device_id: str, sender: str, user_msg: str, ai_res: str) -> bool:
        clean_device = (device_id or "UNKNOWN_DEVICE").strip()[:120]
        clean_sender = (sender or "Unknown").strip()[:160]
        clean_user = (user_msg or "").strip()[:MAX_STORED_TEXT_CHARS]
        clean_ai = (ai_res or "").strip()[:MAX_STORED_TEXT_CHARS]

        if not clean_user and not clean_ai:
            return False

        now_utc = datetime.datetime.now(datetime.timezone.utc)
        # Always mirror into RAM ring buffer so context stays alive even during DB hiccups
        self._fallback_buffer.append({
            "device_id": clean_device,
            "sender_name": clean_sender,
            "sender_lower": clean_sender.lower(),
            "user_message": clean_user,
            "ai_response": clean_ai,
            "timestamp": now_utc,
        })

        if self.pool is None:
            await self.connect_to_database(force=False)

        if self.pool is not None:
            try:
                async with self.pool.acquire() as conn:
                    await conn.execute(
                        "INSERT INTO jarvis_long_term_memory (device_id, sender_name, user_message, ai_response) VALUES ($1, $2, $3, $4)",
                        clean_device,
                        clean_sender,
                        clean_user,
                        clean_ai,
                    )
                self._metrics["total_saved"] += 1
                self._metrics["last_activity_utc"] = now_utc.isoformat()
                logger.info(f"💾 Saved conversation with {clean_sender} to Long-Term Memory.")
                return True
            except Exception as e:
                self._last_error = _redact_uri(str(e))
                logger.error(f"Error saving to memory: {self._last_error}")
                # Reset pool on fatal connection error so next request self-heals cleanly
                if "connection" in self._last_error.lower() or "closed" in self._last_error.lower():
                    await self.close_database()
        return False

    async def get_recent_context(self, sender: str, limit: int = 4) -> str:
        """
        Fetches the last few messages of a specific user (case-insensitive) to give AGI context.
        Automatically falls back to in-memory ring buffer if Neon DB is momentarily unreachable.
        """
        clean_sender = (sender or "Unknown").strip()
        safe_limit = min(max(int(limit or 4), 1), 20)
        self._metrics["total_reads"] += 1

        if self.pool is None:
            await self.connect_to_database(force=False)

        if self.pool is not None:
            try:
                async with self.pool.acquire() as conn:
                    rows = await conn.fetch(
                        """
                        SELECT user_message, ai_response, timestamp
                        FROM jarvis_long_term_memory
                        WHERE LOWER(TRIM(sender_name)) = LOWER(TRIM($1))
                        ORDER BY timestamp DESC
                        LIMIT $2
                        """,
                        clean_sender,
                        safe_limit,
                    )

                # 🔥 CRITICAL FIX: Removed the "Poison Pill" sentence.
                # Gracefully falls back to short-term memory if DB has no history yet.
                if not rows:
                    buf_rows = self._read_from_fallback_buffer(clean_sender, safe_limit)
                    if not buf_rows:
                        return "[No past long-term memory found for this sender yet. Rely on short-term context.]"
                    return "\n".join(
                        f"[{clean_sender} ({_format_relative_age(r['timestamp'])})]: {r['user_message']}\n[Jarvis]: {r['ai_response']}"
                        for r in buf_rows
                    )

                # Reverse to get chronological order (Oldest first, Newest last)
                history: List[str] = []
                for row in reversed(rows):
                    age = _format_relative_age(row.get("timestamp"))
                    age_tag = f" ({age})" if age else ""
                    history.append(f"[{clean_sender}{age_tag}]: {row['user_message']}\n[Jarvis]: {row['ai_response']}")

                self._metrics["last_activity_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
                return "\n".join(history)
            except Exception as e:
                self._last_error = _redact_uri(str(e))
                logger.error(f"Error fetching memory: {self._last_error}")

        # Fallback to in-memory ring buffer if Neon DB is unconfigured or offline
        buf_rows = self._read_from_fallback_buffer(clean_sender, safe_limit)
        if buf_rows:
            self._metrics["fallback_reads"] += 1
            return "\n".join(
                f"[{clean_sender} ({_format_relative_age(r['timestamp'])})]: {r['user_message']}\n[Jarvis]: {r['ai_response']}"
                for r in buf_rows
            )

        if not _resolve_neon_db_url():
            return "[No long-term memory connection available.]"
        return "[Error retrieving long-term memory.]"

    async def search_memory(self, query: str, sender: Optional[str] = None, limit: int = 5) -> List[Dict[str, Any]]:
        """Keyword search across stored conversations for future AGI recall tools."""
        clean_q = (query or "").strip()
        if not clean_q:
            return []
        safe_limit = min(max(int(limit or 5), 1), 25)
        if self.pool is None:
            await self.connect_to_database(force=False)
        if self.pool is None:
            return []
        try:
            pattern = f"%{clean_q}%"
            async with self.pool.acquire() as conn:
                if sender and sender.strip():
                    rows = await conn.fetch(
                        """
                        SELECT sender_name, user_message, ai_response, timestamp
                        FROM jarvis_long_term_memory
                        WHERE LOWER(TRIM(sender_name)) = LOWER(TRIM($1))
                          AND (user_message ILIKE $2 OR ai_response ILIKE $2)
                        ORDER BY timestamp DESC
                        LIMIT $3
                        """,
                        sender.strip(),
                        pattern,
                        safe_limit,
                    )
                else:
                    rows = await conn.fetch(
                        """
                        SELECT sender_name, user_message, ai_response, timestamp
                        FROM jarvis_long_term_memory
                        WHERE user_message ILIKE $1 OR ai_response ILIKE $1
                        ORDER BY timestamp DESC
                        LIMIT $2
                        """,
                        pattern,
                        safe_limit,
                    )
            return [
                {
                    "sender": r["sender_name"],
                    "user_message": r["user_message"],
                    "ai_response": r["ai_response"],
                    "timestamp": r["timestamp"].isoformat() if r["timestamp"] else None,
                }
                for r in rows
            ]
        except Exception as exc:
            logger.error(f"Memory search error: {_redact_uri(str(exc))}")
            return []

    def get_health(self) -> Dict[str, Any]:
        return {
            "engine": "MemoryBrain Mark 53.2 (Neon Serverless asyncpg)",
            "db_url_configured": bool(_resolve_neon_db_url()),
            "connected": self.is_connected and self.pool is not None,
            "fallback_buffer_items": len(self._fallback_buffer),
            "last_error": self._last_error,
            "metrics": dict(self._metrics),
        }


memory_brain = MemoryBrain()
