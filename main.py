# ==============================================================================
# ⚡ JARVIS-MASTER-ROUTER — Mark 53.2 (Universal Cloud Gateway & WSS Nervous System)
# Developed By: AR PATEL STUDIO & ARK PATEL STUDIO (Amit Patel — India)
#
# 🛡️ ZERO-DELETION PRODUCTION UPGRADE:
# 1. Preserves 100% original contracts: `GET /`, `/ws/jarvis/{device_id}`,
#    `ConnectionManager`, `PROCESS_WHATSAPP` response schema, and `GENERATE_IMAGE`.
# 2. Replaces mockups with real Async Multi-Provider Self-Healing LLM Orchestrator
#    (Groq -> Gemini -> DeepSeek -> OpenRouter -> OpenAI with live `/models` sync,
#    Pendulum key cycling, 402 guard, 503 quarantine, and `:batch` filtering).
# 3. Real End-to-End `GENERATE_IMAGE` & `TRIGGER_N8N` (HMAC-SHA256 signed webhooks
#    + Render 1 / HuggingFace Router fallback) + n8n Inbound Callback (`/api/webhook/n8n`).
# 4. Race-Safe Multi-Device Registry (Phone <-> PC <-> TV <-> IoT), Offline Command
#    Queue with auto-flush on reconnect, Constant-Time Auth, & Render `HEAD`/`/health` probes.
# 5. Security Patch: Official `x-goog-api-key` Header Auth for Gemini (zero URL key
#    exposure), silenced `httpx`/`httpcore` INFO logs, & defensive exception redaction.
# ==============================================================================

import os
import re
import hmac
import json
import time
import uuid
import base64
import hashlib
import logging
import asyncio
import datetime
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Tuple

import httpx
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

try:
    from groq import AsyncGroq
except ImportError:
    AsyncGroq = None

# ==============================================================================
# 🪵 PRODUCTION LOGGER & ENVIRONMENT CONFIG
# ==============================================================================
logging.basicConfig(level=logging.INFO, format="%(asctime)s - [%(levelname)s] [%(name)s] %(message)s")
logger = logging.getLogger("Jarvis-Master-Router")

# Prevent httpx/httpcore from logging verbose outbound HTTP request URLs
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

load_dotenv()

START_TIME = time.time()

# Multi-Env Auth Keys (Matches Render 1 & Render 2 seamlessly)
VALID_AUTH_KEYS: List[str] = [
    k for k in dict.fromkeys((
        (os.getenv("ROUTER_API_KEY") or "").strip(),
        (os.getenv("SAARTHI_API_KEY") or "").strip(),
        (os.getenv("SAARTHI_SERVER_KEY") or "").strip(),
    ))
    if k
]
AUTH_ENABLED = bool(VALID_AUTH_KEYS)

N8N_WEBHOOK_URL = (os.getenv("N8N_WEBHOOK_URL") or "").strip()
N8N_IMAGE_WEBHOOK_URL = (os.getenv("N8N_IMAGE_WEBHOOK_URL") or N8N_WEBHOOK_URL).strip()
SAARTHI_CORE_URL = (os.getenv("SAARTHI_CORE_URL") or "").strip().rstrip("/")
WEBHOOK_SECRET = (os.getenv("WEBHOOK_SECRET") or os.getenv("IOT_WEBHOOK_SECRET") or "").strip()
HF_TOKEN = (os.getenv("HF_TOKEN") or os.getenv("HUGGINGFACE_API_KEY") or "").strip()

RATE_LIMIT_WINDOW = 60
RATE_LIMIT_MAX_REQUESTS = 60
RATE_LIMIT_EXEMPT_PATHS = {"/", "/health"}
_request_log = defaultdict(deque)

LLM_CALL_TIMEOUT = 22.0
OFFLINE_QUEUE_MAX_PER_DEVICE = 25
OFFLINE_QUEUE_TTL_SEC = 60 * 60  # 1 hour
WS_AUTH_TIMEOUT_SEC = 10.0

TRIVIAL_WHATSAPP_ACKS = {
    "ok", "okay", "k", "kk", "hmm", "hmmm", "hm", "acha", "achha", "thik",
    "theek", "ha", "haan", "han", "yes", "no", "np", "ty", "thx", "thanks",
    "👍", "🙏", "👌", "✅", "❤️",
}


def _sign_hmac(body_bytes: bytes, secret: str) -> str:
    return hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()


def _redact_secrets(text: str) -> str:
    """Masks any accidental query-string keys or Bearer tokens before writing logs."""
    cleaned = re.sub(r"([?&](?:key|api_key|token)=)[^&\s'\"]+", r"\1***", str(text or ""), flags=re.IGNORECASE)
    cleaned = re.sub(r"(Bearer\s+)[A-Za-z0-9._\-]+", r"\1***", cleaned, flags=re.IGNORECASE)
    return cleaned


def _verify_token_constant_time(candidate: str) -> bool:
    if not AUTH_ENABLED:
        return True
    clean = (candidate or "").strip()
    if not clean:
        return False
    return any(hmac.compare_digest(clean, valid) for valid in VALID_AUTH_KEYS)


def _create_async_http_client() -> httpx.AsyncClient:
    try:
        return httpx.AsyncClient(
            timeout=httpx.Timeout(LLM_CALL_TIMEOUT, connect=10.0),
            http2=True,
            follow_redirects=True,
            headers={"User-Agent": "Jarvis-Master-Router/53.2"},
        )
    except Exception:
        return httpx.AsyncClient(
            timeout=httpx.Timeout(LLM_CALL_TIMEOUT, connect=10.0),
            follow_redirects=True,
            headers={"User-Agent": "Jarvis-Master-Router/53.2"},
        )


# ==============================================================================
# 🧠⚡ SELF-HEALING ASYNC MULTI-PROVIDER LLM ROUTER (Mark 53.2 — Nov 2026)
# - Live `/models` auto-discovery (6h TTL + failure auto-heal + `:batch` filter)
# - Multi-Key Pendulum Cycling (`GROQ_API_KEYS`, `GEMINI_API_KEYS`, etc.)
# - 402 Billing Session-Skip + 429 RPM Cooldown + 503 5-Min Overload Quarantine
# ==============================================================================
class RouterLLMOrchestrator:
    AUTO_SYNC_TTL_SEC = 6 * 60 * 60
    HEAL_COOLDOWN_SEC = 60
    SHORT_RPM_COOLDOWN_SEC = 120
    DAILY_QUOTA_COOLDOWN_SEC = 25 * 60
    BROKEN_MODEL_TTL_SEC = 60 * 60
    OVERLOADED_503_TTL_SEC = 5 * 60

    DECOMMISSIONED_MODELS = {
        "meta-llama/llama-4-maverick-17b-128e-instruct",
        "meta-llama/llama-4-scout-17b-16e-instruct",
        "qwen/qwen3.6-27b",
        "llama-3.3-70b-versatile",
        "llama-3.1-8b-instant",
        "gemma2-9b-it",
        "llama3-70b-8192",
        "llama3-8b-8192",
        "mixtral-8x7b-32768",
        "deepseek-v4-flash",
        "deepseek-chat",
        "deepseek-reasoner",
        "gemini-1.5-flash",
        "gemini-1.5-pro",
        "gemini-1.0-pro",
        "claude-3-7-sonnet-latest",
        "claude-3-5-sonnet-latest",
    }

    NON_CHAT_KEYWORDS = (
        "embedding", "embed", "whisper", "tts", "audio", "speech", "transcribe",
        "orpheus", "canopylabs", "playai", "kokoro", "prompt-guard", "safeguard",
        "dall-e", "imagen", "veo", "flux", "stable-diffusion", "moderation",
        "guard", "rerank", "bge-", "aqa", "bison", "gecko", "realtime", "sora",
        "lyria", "allam-2-7b", ":batch"
    )

    PROVIDER_SPECS: List[Dict[str, Any]] = [
        {
            "id": "GROQ",
            "env_keys": ("GROQ_API_KEYS", "GROQ_API_KEY"),
            "chat_url": "https://api.groq.com/openai/v1/chat/completions",
            "discovery_url": "https://api.groq.com/openai/v1/models",
            "auth_type": "BEARER",
            "default_models": [
                "openai/gpt-oss-120b",
                "qwen/qwen3.8-27b",
                "openai/gpt-oss-20b",
                "qwen/qwen3-32b",
            ],
        },
        {
            "id": "GEMINI",
            "env_keys": ("GEMINI_API_KEYS", "GEMINI_API_KEY", "GOOGLE_API_KEY"),
            "chat_url": "https://generativelanguage.googleapis.com/v1beta/models",
            "discovery_url": "https://generativelanguage.googleapis.com/v1beta/models",
            "auth_type": "GEMINI_HEADER",
            "default_models": [
                "gemini-3.8-flash",
                "gemini-3.6-flash",
                "gemini-3.5-flash-lite",
                "gemini-2.5-flash-lite",
                "gemini-2.5-flash",
            ],
        },
        {
            "id": "DEEPSEEK",
            "env_keys": ("DEEPSEEK_API_KEYS", "DEEPSEEK_API_KEY"),
            "chat_url": "https://api.deepseek.com/chat/completions",
            "discovery_url": "https://api.deepseek.com/models",
            "auth_type": "BEARER",
            "default_models": ["deepseek-flash", "deepseek-v4-pro"],
        },
        {
            "id": "OPENROUTER",
            "env_keys": ("OPENROUTER_API_KEYS", "OPENROUTER_API_KEY"),
            "chat_url": "https://openrouter.ai/api/v1/chat/completions",
            "discovery_url": "https://openrouter.ai/api/v1/models",
            "auth_type": "BEARER",
            "default_models": [
                "openrouter/auto",
                "google/gemini-3.6-flash",
                "deepseek/deepseek-flash",
                "openai/gpt-6.2-sol",
            ],
        },
        {
            "id": "OPENAI",
            "env_keys": ("OPENAI_API_KEYS", "OPENAI_API_KEY"),
            "chat_url": "https://api.openai.com/v1/chat/completions",
            "discovery_url": "https://api.openai.com/v1/models",
            "auth_type": "BEARER",
            "default_models": ["gpt-6.2-sol", "gpt-6.1-terra", "gpt-6-luna", "o4-mini"],
        },
    ]

    def __init__(self):
        self.specs_by_id = {s["id"]: s for s in self.PROVIDER_SPECS}
        self.api_keys: Dict[str, List[str]] = {}
        self.key_index: Dict[str, int] = defaultdict(int)
        self.key_dir: Dict[str, int] = defaultdict(lambda: 1)
        self.key_cooldown_until: Dict[str, float] = {}
        self.billing_dead_keys: set = set()
        self.models_catalog: Dict[str, List[str]] = {}
        self.permanently_dead_models: set = set()
        self.temp_broken_until: Dict[str, float] = {}
        self.last_heal_sync: Dict[str, float] = {}
        self.last_global_sync: float = 0.0
        self.sync_lock = asyncio.Lock()
        self.http_client: Optional[httpx.AsyncClient] = None
        self._load_keys_and_seeds()

    @staticmethod
    def _is_placeholder(key: str) -> bool:
        k = (key or "").strip()
        if len(k) < 8:
            return True
        u = k.upper()
        return u.startswith("PASTE_") or u.startswith("YOUR_") or "_HERE" in u

    def _load_keys_and_seeds(self):
        for spec in self.PROVIDER_SPECS:
            pid = spec["id"]
            collected: List[str] = []
            for env_name in spec["env_keys"]:
                raw = os.getenv(env_name, "")
                if raw:
                    for part in raw.split(","):
                        clean = part.strip().strip('"').strip("'")
                        if clean and not self._is_placeholder(clean) and clean not in collected:
                            collected.append(clean)
            self.api_keys[pid] = collected
            self.models_catalog[pid] = list(spec["default_models"])

    def _ensure_http(self) -> httpx.AsyncClient:
        if self.http_client is None or self.http_client.is_closed:
            self.http_client = _create_async_http_client()
        return self.http_client

    async def close(self):
        if self.http_client is not None and not self.http_client.is_closed:
            await self.http_client.aclose()

    def get_usable_keys(self, pid: str) -> List[str]:
        return [k for k in self.api_keys.get(pid, []) if f"{pid}::{k}" not in self.billing_dead_keys]

    def _step_pendulum(self, pos: int, direction: int, size: int) -> Tuple[int, int]:
        if size <= 1:
            return 0, 1
        nxt = pos + direction
        ndir = direction
        if nxt >= size:
            nxt, ndir = max(0, size - 2), -1
        elif nxt < 0:
            nxt, ndir = min(size - 1, 1), 1
        return nxt, ndir

    def get_current_key(self, pid: str) -> str:
        usable = self.get_usable_keys(pid)
        if not usable:
            return ""
        now = time.time()
        pos = self.key_index[pid] % len(usable)
        direction = self.key_dir[pid]
        for _ in range(len(usable) * 2):
            cand = usable[pos]
            until = self.key_cooldown_until.get(f"{pid}::{cand}", 0.0)
            if now >= until:
                self.key_cooldown_until.pop(f"{pid}::{cand}", None)
                self.key_index[pid] = pos
                self.key_dir[pid] = direction
                return cand
            pos, direction = self._step_pendulum(pos, direction, len(usable))
        soonest = min(range(len(usable)), key=lambda i: self.key_cooldown_until.get(f"{pid}::{usable[i]}", 0.0))
        self.key_index[pid] = soonest
        return usable[soonest]

    def _cycle_key(self, pid: str):
        usable = self.get_usable_keys(pid)
        if len(usable) <= 1:
            self.key_index[pid] = 0
            return
        pos = self.key_index[pid] % len(usable)
        direction = self.key_dir[pid]
        pos, direction = self._step_pendulum(pos, direction, len(usable))
        self.key_index[pid] = pos
        self.key_dir[pid] = direction

    @staticmethod
    def _is_billing_error(code: int, text: str) -> bool:
        if code == 402:
            return True
        low = (text or "").lower()
        return any(k in low for k in (
            "payment required", "insufficient balance", "credit balance is too low",
            "out of credits", "billing_not_active", "account_deactivated"
        ))

    @staticmethod
    def _is_quota_or_auth(code: int, text: str) -> bool:
        if code in (401, 402, 403, 429):
            return True
        low = (text or "").lower()
        return any(k in low for k in ("resource_exhausted", "rate_limit", "quota", "api_key_invalid", "invalid api key"))

    @staticmethod
    def _is_model_deprecated_or_404(code: int, text: str) -> bool:
        if code == 404:
            return True
        low = (text or "").lower()
        return any(k in low for k in ("decommissioned", "deprecated", "model_not_found", "does not exist", "not found for api"))

    def _is_model_failure(self, code: int, text: str) -> bool:
        if self._is_model_deprecated_or_404(code, text):
            return True
        low = (text or "").lower()
        return ("model" in low and code in (400, 403)) or any(k in low for k in (
            "unsupported model", "invalid model", "model is not supported", "limit: 0"
        ))

    @staticmethod
    def _score_gemini(model_id: str) -> int:
        low = model_id.lower()
        score = 0
        m = re.search(r"gemini-(\d+)(?:\.(\d+))?", low)
        if m:
            score += int(m.group(1)) * 1000 + int(m.group(2) or 0) * 100
        if "flash" in low and "lite" not in low:
            score += 80
        elif "flash-lite" in low:
            score += 65
        elif "pro" in low:
            score += 55
        if any(t in low for t in ("hydrogen", "alpha", "exp", "preview")):
            score -= 1500
        return score

    @staticmethod
    def _score_generic(model_id: str) -> int:
        low = model_id.lower()
        score = 0
        if "gpt-oss-120b" in low:
            score += 860
        elif "gpt-oss-20b" in low:
            score += 780
        if "deepseek-flash" in low:
            score += 920
        elif "deepseek-v4-pro" in low:
            score += 890
        m = re.search(r"(?:gpt|llama|qwen|deepseek|o)[-\s_v]*(\d+)(?:[.p-](\d+))?", low)
        if m:
            score += min(int(m.group(1)), 20) * 200 + min(int(m.group(2) or 0), 9) * 25
        if any(t in low for t in ("sol", "terra", "astra", "luna")):
            score += 85
        if any(t in low for t in ("preview", "exp")):
            score -= 15
        return score

    def get_healthy_models(self, pid: str) -> List[str]:
        now = time.time()
        healthy = []
        for m in self.models_catalog.get(pid, []):
            low = m.lower()
            if low in self.DECOMMISSIONED_MODELS or f"{pid}::{low}" in self.permanently_dead_models:
                continue
            until = self.temp_broken_until.get(f"{pid}::{m}", 0.0)
            if until and now < until:
                continue
            if until:
                self.temp_broken_until.pop(f"{pid}::{m}", None)
            healthy.append(m)
        return healthy

    async def sync_provider_live(self, pid: str, override_key: Optional[str] = None) -> int:
        spec = self.specs_by_id.get(pid)
        if not spec or not spec.get("discovery_url"):
            return 0
        key = override_key or self.get_current_key(pid)
        if not key and pid != "OPENROUTER":
            return 0

        url = spec["discovery_url"]
        headers: Dict[str, str] = {}
        if spec["auth_type"] in ("GEMINI_HEADER", "GEMINI_QUERY"):
            headers["x-goog-api-key"] = key
        elif key:
            headers["Authorization"] = f"Bearer {key}"

        try:
            resp = await self._ensure_http().get(url, headers=headers, timeout=12.0)
            if resp.status_code < 200 or resp.status_code >= 300:
                return 0
            parsed = resp.json()
        except Exception as exc:
            logger.debug(f"Live model sync warning for {pid}: {_redact_secrets(str(exc))}")
            return 0

        discovered: List[str] = []
        if pid == "GEMINI":
            for obj in parsed.get("models", []):
                name = str(obj.get("name", "")).removeprefix("models/").strip()
                low = name.lower()
                if not low.startswith("gemini-") or low in self.DECOMMISSIONED_MODELS:
                    continue
                if any(kw in low for kw in self.NON_CHAT_KEYWORDS):
                    continue
                if any(skip in low for skip in ("-001", "exp-0", "tuning")):
                    continue
                if "generateContent" in (obj.get("supportedGenerationMethods") or []):
                    discovered.append(name)
            discovered = sorted(dict.fromkeys(discovered), key=self._score_gemini, reverse=True)[:15]
        elif pid == "OPENROUTER":
            free_m, prem_m = [], []
            for obj in parsed.get("data", []):
                mid = str(obj.get("id", "")).strip()
                low = mid.lower()
                if not mid or low in self.DECOMMISSIONED_MODELS or any(kw in low for kw in self.NON_CHAT_KEYWORDS):
                    continue
                if low.endswith(":free"):
                    free_m.append(mid)
                elif any(t in low for t in ("gemini", "gpt-", "deepseek", "claude")):
                    prem_m.append(mid)
            discovered = (
                ["openrouter/auto"]
                + sorted(dict.fromkeys(free_m), key=self._score_generic, reverse=True)[:6]
                + sorted(dict.fromkeys(prem_m), key=self._score_generic, reverse=True)[:6]
            )
        else:
            arr = parsed if isinstance(parsed, list) else (parsed.get("data") or parsed.get("models") or [])
            for obj in arr:
                if not isinstance(obj, dict) or obj.get("active") is False:
                    continue
                mid = str(obj.get("id") or obj.get("name") or "").strip()
                low = mid.lower()
                if not mid or low in self.DECOMMISSIONED_MODELS or any(kw in low for kw in self.NON_CHAT_KEYWORDS):
                    continue
                if pid == "OPENAI" and not any(low.startswith(p) for p in ("gpt-", "o1", "o3", "o4", "o5", "o6")):
                    continue
                discovered.append(mid)
            discovered = sorted(dict.fromkeys(discovered), key=self._score_generic, reverse=True)[:15]

        if discovered:
            for m in discovered:
                self.permanently_dead_models.discard(f"{pid}::{m.lower()}")
            self.models_catalog[pid] = discovered
            logger.info(f"🆕 [ROUTER AUTO-SYNC] {pid} ({len(discovered)} LIVE) -> Top: {discovered[:3]}")
            return len(discovered)
        return 0

    async def sync_all_live(self, force: bool = False) -> Dict[str, int]:
        now = time.time()
        if not force and (now - self.last_global_sync) < self.AUTO_SYNC_TTL_SEC:
            return {}
        async with self.sync_lock:
            now = time.time()
            if not force and (now - self.last_global_sync) < self.AUTO_SYNC_TTL_SEC:
                return {}
            summary: Dict[str, int] = {}
            for spec in self.PROVIDER_SPECS:
                pid = spec["id"]
                if not self.get_usable_keys(pid) and pid != "OPENROUTER":
                    continue
                cnt = await self.sync_provider_live(pid)
                if cnt:
                    summary[pid] = cnt
            self.last_global_sync = time.time()
            logger.info(f"✅ [ROUTER LLM AUTO-UPDATER Mark 53.2] Active providers synced: {summary}")
            return summary

    async def _heal_model(self, pid: str, model_id: str, key: str, code: int, err_text: str):
        now = time.time()
        self.temp_broken_until[f"{pid}::{model_id}"] = now + self.BROKEN_MODEL_TTL_SEC
        if self._is_model_deprecated_or_404(code, err_text):
            self.permanently_dead_models.add(f"{pid}::{model_id.lower()}")
            self.models_catalog[pid] = [m for m in self.models_catalog.get(pid, []) if m.lower() != model_id.lower()]
        if (now - self.last_heal_sync.get(pid, 0.0)) >= self.HEAL_COOLDOWN_SEC:
            self.last_heal_sync[pid] = now
            await self.sync_provider_live(pid, override_key=key)

    async def chat_completion(
        self,
        system_prompt: str,
        user_prompt: str,
        history: Optional[List[dict]] = None,
        max_tokens: int = 350,
        temperature: float = 0.6,
    ) -> Tuple[Optional[str], str, str]:
        """Returns (reply_text, provider_id, model_id) using full async multi-provider failover."""
        messages: List[dict] = []
        if system_prompt.strip():
            messages.append({"role": "system", "content": system_prompt.strip()})
        for item in (history or [])[-8:]:
            role = item.get("role", "user")
            content = str(item.get("content", "")).strip()
            if content and role in ("user", "assistant"):
                messages.append({"role": role, "content": content})
        messages.append({"role": "user", "content": user_prompt.strip()})

        for spec in self.PROVIDER_SPECS:
            pid = spec["id"]
            if not self.get_usable_keys(pid):
                continue
            models = self.get_healthy_models(pid)
            if not models:
                continue

            for model_id in models[:3]:
                attempts = max(1, len(self.get_usable_keys(pid)))
                for _ in range(attempts):
                    key = self.get_current_key(pid)
                    if not key:
                        break
                    try:
                        # 1. Native AsyncGroq SDK Path
                        if pid == "GROQ" and AsyncGroq is not None:
                            async with AsyncGroq(api_key=key) as groq_client:
                                resp = await asyncio.wait_for(
                                    groq_client.chat.completions.create(
                                        model=model_id,
                                        messages=messages,
                                        max_tokens=max_tokens,
                                        temperature=temperature,
                                    ),
                                    timeout=LLM_CALL_TIMEOUT,
                                )
                            txt = (resp.choices[0].message.content or "").strip()
                            if txt:
                                return txt, pid, model_id
                            break

                        # 2. Google Gemini Async REST Path (Official x-goog-api-key Header)
                        if pid == "GEMINI":
                            url = f"{spec['chat_url']}/{model_id}:generateContent"
                            headers = {
                                "x-goog-api-key": key,
                                "Content-Type": "application/json",
                            }
                            contents = [
                                {
                                    "role": "model" if m["role"] == "assistant" else "user",
                                    "parts": [{"text": m["content"]}],
                                }
                                for m in messages if m["role"] != "system"
                            ]
                            payload: Dict[str, Any] = {
                                "contents": contents,
                                "generationConfig": {"temperature": temperature, "maxOutputTokens": max_tokens},
                            }
                            if system_prompt.strip():
                                payload["systemInstruction"] = {"parts": [{"text": system_prompt.strip()}]}
                            resp = await self._ensure_http().post(url, headers=headers, json=payload)
                            if 200 <= resp.status_code < 300:
                                parsed = resp.json()
                                cands = parsed.get("candidates") or []
                                parts = (cands[0].get("content") or {}).get("parts") if cands else []
                                txt = str((parts or [{}])[0].get("text") or "").strip()
                                if txt:
                                    return txt, pid, model_id
                                break
                            code, body = resp.status_code, resp.text or ""
                        else:
                            # 3. OpenAI-Compatible Async REST (DeepSeek, OpenRouter, OpenAI, or Groq fallback)
                            headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
                            if pid == "OPENROUTER":
                                headers["HTTP-Referer"] = "https://arpatelstudio.com"
                                headers["X-Title"] = "Jarvis-Master-Router"
                            payload = {
                                "model": model_id,
                                "messages": messages,
                                "max_tokens": max_tokens,
                                "temperature": temperature,
                            }
                            resp = await self._ensure_http().post(spec["chat_url"], headers=headers, json=payload)
                            if 200 <= resp.status_code < 300:
                                choices = resp.json().get("choices") or []
                                txt = str((choices[0].get("message") or {}).get("content") or "").strip() if choices else ""
                                if txt:
                                    return txt, pid, model_id
                                break
                            code, body = resp.status_code, resp.text or ""

                        if self._is_billing_error(code, body):
                            self.billing_dead_keys.add(f"{pid}::{key}")
                            self._cycle_key(pid)
                            continue
                        if self._is_model_failure(code, body):
                            await self._heal_model(pid, model_id, key, code, body)
                            break
                        if self._is_quota_or_auth(code, body):
                            is_daily = any(t in body.lower() for t in ("per day", "daily", "invalid api key", "api_key_invalid"))
                            self.key_cooldown_until[f"{pid}::{key}"] = time.time() + (
                                self.DAILY_QUOTA_COOLDOWN_SEC if is_daily else self.SHORT_RPM_COOLDOWN_SEC
                            )
                            self._cycle_key(pid)
                            continue
                        if code == 503:
                            self.temp_broken_until[f"{pid}::{model_id}"] = time.time() + self.OVERLOADED_503_TTL_SEC
                        break
                    except Exception as exc:
                        code = getattr(exc, "status_code", 0) or 0
                        err_text = _redact_secrets(str(exc))
                        logger.warning(f"⚠️ [{pid}] Model '{model_id}' failed ({code}): {err_text[:130]}")
                        if self._is_billing_error(code, err_text):
                            self.billing_dead_keys.add(f"{pid}::{key}")
                            self._cycle_key(pid)
                            continue
                        if self._is_model_failure(code, err_text):
                            await self._heal_model(pid, model_id, key, code, err_text)
                            break
                        if self._is_quota_or_auth(code, err_text):
                            self.key_cooldown_until[f"{pid}::{key}"] = time.time() + self.SHORT_RPM_COOLDOWN_SEC
                            self._cycle_key(pid)
                            continue
                        if code == 503:
                            self.temp_broken_until[f"{pid}::{model_id}"] = time.time() + self.OVERLOADED_503_TTL_SEC
                        break
        return None, "NONE", "NONE"

    def get_telemetry(self) -> Dict[str, Any]:
        return {
            "version": "Mark 53.2 Router Auto-Updater",
            "last_global_sync_epoch": self.last_global_sync,
            "active_providers": {
                spec["id"]: {
                    "usable_keys": len(self.get_usable_keys(spec["id"])),
                    "healthy_models": self.get_healthy_models(spec["id"])[:4],
                }
                for spec in self.PROVIDER_SPECS
                if self.get_usable_keys(spec["id"])
            },
        }


llm_router = RouterLLMOrchestrator()


# ==============================================================================
# 🧠 DEVICE REGISTRY & CONNECTION MANAGER (Multi-Device + Offline Queue + Race-Safe)
# ==============================================================================
class ConnectionManager:
    def __init__(self):
        # Active WebSockets mapped by device_id (e.g., {"PHONE-001": <WebSocket>})
        self.active_connections: Dict[str, WebSocket] = {}
        self.device_metadata: Dict[str, Dict[str, Any]] = {}
        self.offline_queues: Dict[str, deque] = defaultdict(lambda: deque(maxlen=OFFLINE_QUEUE_MAX_PER_DEVICE))
        self.total_messages_routed: int = 0

    async def connect(
        self,
        device_id: str,
        websocket: WebSocket,
        already_accepted: bool = False,
        device_meta: Optional[Dict[str, Any]] = None,
    ):
        if not already_accepted:
            await websocket.accept()

        # Gracefully close superseded stale socket for the same device_id
        old_ws = self.active_connections.get(device_id)
        if old_ws is not None and old_ws is not websocket:
            try:
                await old_ws.close(code=1000, reason="Superseded by newer session")
            except Exception:
                pass

        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        self.active_connections[device_id] = websocket
        meta = dict(self.device_metadata.get(device_id) or {})
        meta.update({
            "device_id": device_id,
            "connected_at_utc": now_iso,
            "last_seen_utc": now_iso,
            "online": True,
        })
        if device_meta:
            meta.update(device_meta)
        self.device_metadata[device_id] = meta

        logger.info(f"🟢 Device Connected: {device_id} | Total Active: {len(self.active_connections)}")
        await self._flush_offline_queue(device_id)

    def disconnect(self, device_id: str, websocket: Optional[WebSocket] = None):
        current = self.active_connections.get(device_id)
        if current is None:
            return
        # Race-safety: never evict a newer reconnected WebSocket when an old socket closes
        if websocket is not None and current is not websocket:
            return
        del self.active_connections[device_id]
        if device_id in self.device_metadata:
            self.device_metadata[device_id]["online"] = False
            self.device_metadata[device_id]["disconnected_at_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        logger.warning(f"🔴 Device Disconnected: {device_id} | Total Active: {len(self.active_connections)}")

    def touch(self, device_id: str, updates: Optional[Dict[str, Any]] = None):
        meta = self.device_metadata.setdefault(device_id, {"device_id": device_id, "online": True})
        meta["last_seen_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        if updates:
            meta.update(updates)

    async def send_personal_message(self, message: dict, device_id: str, queue_if_offline: bool = False) -> bool:
        websocket = self.active_connections.get(device_id)
        if websocket is not None:
            try:
                await websocket.send_json(message)
                self.total_messages_routed += 1
                return True
            except Exception as exc:
                logger.warning(f"⚠️ Send failed to '{device_id}', removing stale socket: {exc}")
                self.disconnect(device_id, websocket=websocket)

        if queue_if_offline:
            self.offline_queues[device_id].append({
                "queued_at_epoch": time.time(),
                "payload": message,
            })
            logger.info(f"📦 Queued offline command for '{device_id}' (queue_size={len(self.offline_queues[device_id])})")
        return False

    async def _flush_offline_queue(self, device_id: str):
        q = self.offline_queues.get(device_id)
        if not q:
            return
        now = time.time()
        flushed = 0
        while q:
            entry = q.popleft()
            if (now - entry["queued_at_epoch"]) > OFFLINE_QUEUE_TTL_SEC:
                continue
            ok = await self.send_personal_message(entry["payload"], device_id, queue_if_offline=False)
            if ok:
                flushed += 1
            else:
                q.appendleft(entry)
                break
        if flushed:
            logger.info(f"📬 Flushed {flushed} queued offline command(s) to '{device_id}'.")

    async def broadcast(self, message: dict, exclude_device_id: Optional[str] = None) -> List[str]:
        delivered: List[str] = []
        for dev_id in list(self.active_connections.keys()):
            if exclude_device_id and dev_id == exclude_device_id:
                continue
            if await self.send_personal_message(message, dev_id, queue_if_offline=False):
                delivered.append(dev_id)
        return delivered

    def list_devices(self) -> Dict[str, Any]:
        return {
            "active_count": len(self.active_connections),
            "active_device_ids": list(self.active_connections.keys()),
            "total_messages_routed": self.total_messages_routed,
            "offline_queues": {k: len(v) for k, v in self.offline_queues.items() if len(v) > 0},
            "devices": dict(self.device_metadata),
        }


manager = ConnectionManager()


# ==============================================================================
# ⚙️ END-TO-END ACTION EXECUTORS (WhatsApp LLM, Image Pipeline, n8n Bridge)
# ==============================================================================
async def execute_whatsapp_pipeline(sender_name: str, message: str) -> Dict[str, Any]:
    clean_sender = (sender_name or "Unknown").strip()
    clean_msg = (message or "").strip()

    if len(clean_msg) < 2 or clean_msg.lower() in TRIVIAL_WHATSAPP_ACKS:
        return {
            "status": "IGNORED",
            "action": "IGNORE",
            "target_app": "com.whatsapp",
            "contact_name": clean_sender,
            "reply_text": "",
            "reason": "Trivial acknowledgment skipped",
        }

    system_prompt = (
        "You are Jarvis (Saarthi), Amit Patel's personal AI assistant (ARK PATEL STUDIO, India). "
        f"Boss is currently busy. Contact '{clean_sender}' sent a WhatsApp message. "
        "Write a polite, natural, short reply in conversational Hinglish (1-2 sentences, no Markdown, no quotes) "
        "on behalf of Boss letting them know Boss will respond soon or answering simple questions politely. "
        "If the message is spam, advertisement, OTP, or automated promotional alert, output ONLY the single word: IGNORE"
    )

    ai_reply, provider, model_id = await llm_router.chat_completion(
        system_prompt=system_prompt,
        user_prompt=clean_msg,
        max_tokens=120,
        temperature=0.55,
    )

    if not ai_reply:
        return {
            "status": "DEGRADED",
            "action": "SEND_WHATSAPP_REPLY",
            "target_app": "com.whatsapp",
            "contact_name": clean_sender,
            "reply_text": "Abhi thoda busy hoon, thodi der mein call ya reply karta hoon.",
            "provider": "FALLBACK",
            "model": "static-safe",
        }

    if ai_reply.strip().upper() == "IGNORE" or "IGNORE" in ai_reply.strip().upper().split():
        return {
            "status": "IGNORED",
            "action": "IGNORE",
            "target_app": "com.whatsapp",
            "contact_name": clean_sender,
            "reply_text": "",
            "provider": provider,
            "model": model_id,
            "reason": "Classified as spam/promo/non-reply",
        }

    return {
        "status": "SUCCESS",
        "action": "SEND_WHATSAPP_REPLY",
        "target_app": "com.whatsapp",
        "contact_name": clean_sender,
        "reply_text": ai_reply.strip(),
        "provider": provider,
        "model": model_id,
    }


async def dispatch_n8n_event(
    workflow_name: str,
    data: Dict[str, Any],
    override_url: str = "",
) -> Tuple[bool, str, Optional[dict]]:
    target_url = (override_url or N8N_WEBHOOK_URL).strip()
    if not target_url.startswith(("http://", "https://")):
        return False, "N8N_WEBHOOK_URL not configured", None

    envelope = {
        "workflow": workflow_name,
        "source": "Jarvis-Master-Router",
        "data": data,
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    body_bytes = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    headers = {"Content-Type": "application/json", "User-Agent": "Jarvis-Master-Router/53.2"}
    if WEBHOOK_SECRET:
        headers["X-Saarthi-Signature"] = f"sha256={_sign_hmac(body_bytes, WEBHOOK_SECRET)}"

    try:
        resp = await llm_router._ensure_http().post(target_url, content=body_bytes, headers=headers, timeout=15.0)
        if 200 <= resp.status_code < 300:
            parsed_body = None
            try:
                parsed_body = resp.json()
            except Exception:
                pass
            return True, f"HTTP {resp.status_code}", parsed_body
        return False, f"HTTP {resp.status_code}: {(resp.text or '')[:120]}", None
    except Exception as exc:
        return False, _redact_secrets(str(exc))[:140], None


async def execute_generate_image_pipeline(
    device_id: str,
    prompt: str,
    aspect_ratio: str = "1:1",
    request_id: str = "",
) -> Dict[str, Any]:
    clean_prompt = re.sub(r"\s+", " ", (prompt or "").strip())[:1000]
    req_id = request_id or f"img_{uuid.uuid4().hex[:10]}"
    if not clean_prompt:
        return {
            "status": "ERROR",
            "action": "IMAGE_RESULT",
            "request_id": req_id,
            "error": "Prompt is empty",
        }

    # Tier 1: Trigger n8n Cloud Image Automation Workflow (async callback via /api/webhook/n8n)
    if N8N_IMAGE_WEBHOOK_URL:
        ok, detail, n8n_resp = await dispatch_n8n_event(
            workflow_name="GENERATE_IMAGE",
            data={
                "request_id": req_id,
                "device_id": device_id,
                "prompt": clean_prompt,
                "aspect_ratio": aspect_ratio,
            },
            override_url=N8N_IMAGE_WEBHOOK_URL,
        )
        if ok:
            image_url = ""
            if isinstance(n8n_resp, dict):
                image_url = str(n8n_resp.get("image_url") or n8n_resp.get("url") or "").strip()
            return {
                "status": "SUCCESS" if image_url else "QUEUED",
                "action": "IMAGE_RESULT" if image_url else "IMAGE_GENERATION_QUEUED",
                "request_id": req_id,
                "image_url": image_url,
                "via": "N8N_WEBHOOK",
                "detail": detail,
                "message": "Boss, image ready hai!" if image_url else "Boss, n8n cloud image pipeline trigger ho gaya hai.",
            }

    # Tier 2: Direct HuggingFace Inference Router (`FLUX.1-schnell`) if `HF_TOKEN` is configured
    if HF_TOKEN:
        hf_url = "https://router.huggingface.co/hf-inference/models/black-forest-labs/FLUX.1-schnell"
        try:
            resp = await llm_router._ensure_http().post(
                hf_url,
                headers={"Authorization": f"Bearer {HF_TOKEN}", "Accept": "image/png, image/jpeg, */*"},
                json={"inputs": clean_prompt},
                timeout=35.0,
            )
            if resp.status_code == 200 and len(resp.content) > 1000:
                mime = "image/png" if resp.content.startswith(b"\x89PNG") else "image/jpeg"
                b64 = base64.b64encode(resp.content).decode("utf-8")
                return {
                    "status": "SUCCESS",
                    "action": "IMAGE_RESULT",
                    "request_id": req_id,
                    "via": "HUGGINGFACE_ROUTER",
                    "image_data_uri": f"data:{mime};base64,{b64}",
                    "message": "Boss, image FLUX.1-schnell se generate ho gayi hai!",
                }
        except Exception as exc:
            logger.warning(f"⚠️ Direct HF Router image fallback failed: {_redact_secrets(str(exc))}")

    return {
        "status": "UNCONFIGURED",
        "action": "IMAGE_RESULT",
        "request_id": req_id,
        "error": "Neither N8N_IMAGE_WEBHOOK_URL/N8N_WEBHOOK_URL nor HF_TOKEN is configured",
        "message": "Boss, image generation ke liye N8N_WEBHOOK_URL ya HF_TOKEN configure karein.",
    }


# ==============================================================================
# 🔄 LIFESPAN & BACKGROUND MAINTENANCE
# ==============================================================================
async def _cleanup_rate_limiter_loop():
    while True:
        await asyncio.sleep(300)
        try:
            now = time.time()
            dead_ips = [ip for ip, dq in list(_request_log.items()) if not dq or now - dq[-1] > RATE_LIMIT_WINDOW * 2]
            for ip in dead_ips:
                _request_log.pop(ip, None)
        except Exception:
            pass


async def _background_llm_sync_loop():
    try:
        await llm_router.sync_all_live(force=True)
    except Exception as exc:
        logger.warning(f"Initial LLM model sync warning: {_redact_secrets(str(exc))}")
    while True:
        await asyncio.sleep(llm_router.AUTO_SYNC_TTL_SEC)
        try:
            await llm_router.sync_all_live(force=True)
        except Exception as exc:
            logger.warning(f"Scheduled LLM model sync warning: {_redact_secrets(str(exc))}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info(
        f"🚀 Jarvis-Master-Router (Mark 53.2 • AR PATEL STUDIO) booting up... "
        f"(AuthEnabled={AUTH_ENABLED}, n8nLinked={bool(N8N_WEBHOOK_URL)})"
    )
    if not AUTH_ENABLED:
        logger.warning("⚠️ No SAARTHI_API_KEY / ROUTER_API_KEY configured — running in open dev mode!")
    rate_task = asyncio.create_task(_cleanup_rate_limiter_loop())
    sync_task = asyncio.create_task(_background_llm_sync_loop())
    try:
        yield
    finally:
        rate_task.cancel()
        sync_task.cancel()
        await llm_router.close()


# 🚀 FastAPI Initialization
app = FastAPI(
    title="Jarvis-Master-Router",
    description="Universal Cloud Brain & Multi-Device WSS Nervous System for AR PATEL STUDIO Ecosystem",
    version="53.2.0",
    lifespan=lifespan,
)

# Spec-Compliant CORS Setup (Fixes wildcard + credentials browser violation)
ALLOWED_ORIGINS_ENV = (os.getenv("ALLOWED_ORIGINS") or "*").strip()
if ALLOWED_ORIGINS_ENV == "*":
    cors_origins, cors_creds = ["*"], False
else:
    cors_origins = [o.strip() for o in ALLOWED_ORIGINS_ENV.split(",") if o.strip()]
    cors_creds = True

app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=cors_creds,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def rate_limiter(request: Request, call_next):
    if request.url.path in RATE_LIMIT_EXEMPT_PATHS:
        return await call_next(request)
    forwarded = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip()
    client_ip = forwarded or (request.client.host if request.client else "unknown")
    now = time.time()
    dq = _request_log[client_ip]
    while dq and now - dq[0] > RATE_LIMIT_WINDOW:
        dq.popleft()
    if len(dq) >= RATE_LIMIT_MAX_REQUESTS:
        return JSONResponse(status_code=429, content={"error": "Router rate limit exceeded."})
    dq.append(now)
    return await call_next(request)


async def verify_api_key(
    x_api_key: Optional[str] = Header(default=None),
    authorization: Optional[str] = Header(default=None),
):
    candidate = (x_api_key or "").strip()
    if not candidate and authorization and authorization.lower().startswith("bearer "):
        candidate = authorization[7:].strip()
    if not _verify_token_constant_time(candidate):
        raise HTTPException(status_code=401, detail="Unauthorized Access")
    return True


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error(f"💀 Unhandled Router Exception: {_redact_secrets(str(exc))}")
    return JSONResponse(status_code=500, content={"error": "Master Router internal error boss."})


# ==============================================================================
# 📦 PYDANTIC MODELS FOR REST BRIDGES
# ==============================================================================
class DispatchRequest(BaseModel):
    target_device_id: str = Field(..., min_length=1, description="Specific device_id or 'ALL'")
    payload: Dict[str, Any] = Field(default_factory=dict)
    queue_if_offline: bool = Field(default=True)


class WhatsAppProcessRequest(BaseModel):
    sender_name: str = Field(..., min_length=1)
    message: str = Field(..., min_length=1)


class N8NCallbackRequest(BaseModel):
    target_device_id: str = Field(default="ALL")
    event: str = Field(default="N8N_CALLBACK")
    data: Dict[str, Any] = Field(default_factory=dict)
    queue_if_offline: bool = Field(default=True)


# ==============================================================================
# 🌐 REST API ENDPOINTS (Render Liveness Probes, Device Dispatch & n8n Callbacks)
# ==============================================================================
@app.api_route("/", methods=["GET", "HEAD"])
async def root():
    return {
        "status": "Online",
        "system": "Jarvis-Master-Router",
        "version": "53.2.0",
        "developer": "AR PATEL STUDIO",
        "message": "Cloud Brain is Active and Listening.",
        "active_devices": len(manager.active_connections),
        "uptime_sec": int(time.time() - START_TIME),
    }


@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check():
    return {
        "status": "ok",
        "system": "Jarvis-Master-Router",
        "version": "53.2.0",
        "uptime_sec": int(time.time() - START_TIME),
        "active_devices": len(manager.active_connections),
        "auth_enabled": AUTH_ENABLED,
        "n8n_linked": bool(N8N_WEBHOOK_URL),
        "llm_router": llm_router.get_telemetry(),
    }


@app.get("/api/devices", dependencies=[Depends(verify_api_key)])
async def get_connected_devices():
    return manager.list_devices()


@app.post("/api/dispatch", dependencies=[Depends(verify_api_key)])
async def dispatch_to_device(req: DispatchRequest):
    """Allows Render 1, n8n, or PC scripts to push real-time commands to Android/PC/TV over WSS."""
    target = req.target_device_id.strip()
    envelope = {
        "status": "DISPATCHED",
        "source": "REST_DISPATCH",
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        **req.payload,
    }
    if target.upper() == "ALL":
        delivered = await manager.broadcast(envelope)
        return {"success": True, "mode": "BROADCAST", "delivered_to": delivered, "count": len(delivered)}

    sent = await manager.send_personal_message(envelope, target, queue_if_offline=req.queue_if_offline)
    return {
        "success": sent or req.queue_if_offline,
        "delivered_live": sent,
        "queued_offline": (not sent and req.queue_if_offline),
        "target_device_id": target,
    }


@app.post("/api/whatsapp/process", dependencies=[Depends(verify_api_key)])
async def rest_process_whatsapp(req: WhatsAppProcessRequest):
    """REST endpoint for MacroDroid / n8n WhatsApp auto-reply routing."""
    return await execute_whatsapp_pipeline(req.sender_name, req.message)


@app.post("/api/webhook/n8n", dependencies=[Depends(verify_api_key)])
async def inbound_n8n_callback(req: N8NCallbackRequest):
    """Receives async results from Render n8n (generated images, alerts, renders) and pushes to device WSS."""
    envelope = {
        "status": "SUCCESS",
        "action": req.event,
        "source": "N8N_CLOUD",
        "data": req.data,
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    target = req.target_device_id.strip()
    if target.upper() == "ALL":
        delivered = await manager.broadcast(envelope)
        return {"success": True, "delivered_to": delivered}
    sent = await manager.send_personal_message(envelope, target, queue_if_offline=req.queue_if_offline)
    return {"success": True, "delivered_live": sent, "queued_offline": (not sent and req.queue_if_offline)}


@app.get("/api/llm/models", dependencies=[Depends(verify_api_key)])
async def get_router_llm_models():
    return llm_router.get_telemetry()


@app.post("/api/llm/sync", dependencies=[Depends(verify_api_key)])
async def force_sync_router_models():
    synced = await llm_router.sync_all_live(force=True)
    return {"success": True, "synced": synced, "catalog": llm_router.get_telemetry()}


# ==============================================================================
# ⚡ WEBSOCKET ENDPOINT (The Real-Time Multi-Device Nervous System)
# ==============================================================================
@app.websocket("/ws/jarvis/{device_id}")
async def websocket_endpoint(websocket: WebSocket, device_id: str):
    clean_device_id = re.sub(r"[^a-zA-Z0-9_.:-]", "", (device_id or "").strip())[:64]
    if not clean_device_id:
        await websocket.close(code=1008, reason="Invalid device_id")
        return

    # 1. Authenticate via Query Param (`?token=...`) or Headers (`x-api-key` / `Authorization: Bearer`)
    query_token = (websocket.query_params.get("token") or "").strip()
    header_key = (websocket.headers.get("x-api-key") or "").strip()
    auth_hdr = (websocket.headers.get("authorization") or "").strip()
    if not header_key and auth_hdr.lower().startswith("bearer "):
        header_key = auth_hdr[7:].strip()

    provided_token = query_token or header_key
    authenticated = not AUTH_ENABLED

    if AUTH_ENABLED and provided_token:
        if _verify_token_constant_time(provided_token):
            authenticated = True
        else:
            await websocket.close(code=1008, reason="Unauthorized token")
            return

    await websocket.accept()

    # If auth is enabled and no token was passed in URL/headers, allow a 10s first-frame AUTH/init handshake
    if AUTH_ENABLED and not authenticated:
        try:
            raw_auth = await asyncio.wait_for(websocket.receive_text(), timeout=WS_AUTH_TIMEOUT_SEC)
            auth_payload = json.loads(raw_auth)
            frame_token = str(auth_payload.get("token") or auth_payload.get("api_key") or "").strip()
            if _verify_token_constant_time(frame_token):
                authenticated = True
                await websocket.send_json({"status": "AUTHENTICATED", "device_id": clean_device_id})
            else:
                await websocket.close(code=1008, reason="Invalid AUTH frame token")
                return
        except Exception:
            await websocket.close(code=1008, reason="Authentication required")
            return

    client_ip = (
        (websocket.headers.get("x-forwarded-for") or "").split(",")[0].strip()
        or (websocket.client.host if websocket.client else "unknown")
    )
    await manager.connect(
        clean_device_id,
        websocket,
        already_accepted=True,
        device_meta={"ip": client_ip, "device_type": websocket.query_params.get("type", "UNKNOWN")},
    )

    session_history: List[dict] = []

    try:
        while True:
            raw_data = await websocket.receive_text()
            try:
                payload = json.loads(raw_data)
                if not isinstance(payload, dict):
                    raise ValueError("Payload must be a JSON object")
            except Exception:
                await manager.send_personal_message(
                    {"status": "ERROR", "action": "PARSE_ERROR", "message": "Invalid JSON payload"},
                    clean_device_id,
                )
                continue

            manager.touch(clean_device_id)
            action_type = str(payload.get("action_type") or payload.get("type") or "UNKNOWN").strip().upper()

            if action_type in ("HEARTBEAT", "PING"):
                await manager.send_personal_message(
                    {"status": "ALIVE", "action": "PONG", "server_time_utc": datetime.datetime.now(datetime.timezone.utc).isoformat()},
                    clean_device_id,
                )
                continue

            logger.info(f"📩 [{clean_device_id}] action_type={action_type}")

            if action_type in ("AUTH", "INIT", "REGISTER_DEVICE"):
                manager.touch(clean_device_id, updates={
                    "device_type": str(payload.get("device_type") or payload.get("platform") or "ANDROID"),
                    "app_version": str(payload.get("app_version") or ""),
                    "capabilities": payload.get("capabilities") if isinstance(payload.get("capabilities"), list) else [],
                })
                await manager.send_personal_message(
                    {"status": "SUCCESS", "action": "DEVICE_REGISTERED", "device_id": clean_device_id},
                    clean_device_id,
                )

            elif action_type == "PROCESS_WHATSAPP":
                sender = str(payload.get("sender_name") or "Unknown")
                msg = str(payload.get("message") or "")
                logger.info(f"💬 Routing WhatsApp message from '{sender}' to Universal LLM Engine...")
                response_payload = await execute_whatsapp_pipeline(sender, msg)
                await manager.send_personal_message(response_payload, clean_device_id)

            elif action_type == "GENERATE_IMAGE":
                prompt = str(payload.get("prompt") or payload.get("message") or "")
                aspect_ratio = str(payload.get("aspect_ratio") or "1:1")
                request_id = str(payload.get("request_id") or "")
                img_res = await execute_generate_image_pipeline(clean_device_id, prompt, aspect_ratio, request_id)
                await manager.send_personal_message(img_res, clean_device_id)

            elif action_type in ("AI_CHAT", "LLM_QUERY", "CHAT"):
                user_msg = str(payload.get("message") or payload.get("prompt") or "").strip()
                if not user_msg:
                    await manager.send_personal_message({"status": "ERROR", "action": "AI_RESPONSE", "reply_text": "Message khali hai boss."}, clean_device_id)
                    continue
                sys_prompt = str(payload.get("system_prompt") or (
                    "You are Saarthi (Jarvis), an ultra-intelligent AGI developed by Amit Patel (AR PATEL STUDIO, India). "
                    "Reply concisely in natural Hinglish with zero Markdown symbols."
                ))
                reply_txt, provider, model_id = await llm_router.chat_completion(
                    system_prompt=sys_prompt,
                    user_prompt=user_msg,
                    history=session_history,
                    max_tokens=450,
                    temperature=0.7,
                )
                final_reply = reply_txt or "Boss, abhi sabhi AI providers busy hain. Thodi der baad try karein."
                session_history = (session_history + [{"role": "user", "content": user_msg}, {"role": "assistant", "content": final_reply}])[-10:]
                await manager.send_personal_message({
                    "status": "SUCCESS" if reply_txt else "DEGRADED",
                    "action": "AI_RESPONSE",
                    "reply_text": final_reply,
                    "provider": provider,
                    "model": model_id,
                }, clean_device_id)

            elif action_type == "TRIGGER_N8N":
                workflow_name = str(payload.get("workflow_name") or payload.get("workflow") or "JARVIS_EVENT")
                wf_data = payload.get("data") if isinstance(payload.get("data"), dict) else {"raw": payload.get("data")}
                wf_data["source_device_id"] = clean_device_id
                ok, detail, n8n_resp = await dispatch_n8n_event(workflow_name, wf_data)
                await manager.send_personal_message({
                    "status": "SUCCESS" if ok else "ERROR",
                    "action": "N8N_RESULT",
                    "workflow_name": workflow_name,
                    "detail": detail,
                    "response": n8n_resp,
                }, clean_device_id)

            elif action_type == "ROUTE_TO_DEVICE":
                target_id = str(payload.get("target_device_id") or "").strip()
                command_body = payload.get("command") or payload.get("data") or {}
                queue_offline = bool(payload.get("queue_if_offline", True))
                if not target_id:
                    await manager.send_personal_message({"status": "ERROR", "action": "ROUTE_RESULT", "error": "target_device_id missing"}, clean_device_id)
                    continue
                relay_frame = {
                    "status": "ROUTED",
                    "action": str(payload.get("target_action") or "REMOTE_COMMAND"),
                    "from_device_id": clean_device_id,
                    "data": command_body,
                    "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                }
                sent = await manager.send_personal_message(relay_frame, target_id, queue_if_offline=queue_offline)
                await manager.send_personal_message({
                    "status": "SUCCESS" if (sent or queue_offline) else "OFFLINE",
                    "action": "ROUTE_RESULT",
                    "target_device_id": target_id,
                    "delivered_live": sent,
                    "queued_offline": (not sent and queue_offline),
                }, clean_device_id)

            elif action_type == "BROADCAST":
                b_frame = {
                    "status": "BROADCAST",
                    "action": str(payload.get("target_action") or "SYSTEM_BROADCAST"),
                    "from_device_id": clean_device_id,
                    "data": payload.get("data") or {},
                    "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                }
                delivered = await manager.broadcast(b_frame, exclude_device_id=clean_device_id)
                await manager.send_personal_message({
                    "status": "SUCCESS",
                    "action": "BROADCAST_RESULT",
                    "delivered_to": delivered,
                }, clean_device_id)

            elif action_type == "DEVICE_TELEMETRY":
                telemetry = payload.get("telemetry") if isinstance(payload.get("telemetry"), dict) else {}
                manager.touch(clean_device_id, updates={"telemetry": telemetry})
                await manager.send_personal_message({"status": "OK", "action": "TELEMETRY_ACK"}, clean_device_id)

            else:
                logger.warning(f"⚠️ Unknown action_type from {clean_device_id}: {action_type}")
                await manager.send_personal_message({
                    "status": "ERROR",
                    "action": "UNKNOWN_ACTION",
                    "received_action": action_type,
                    "supported_actions": [
                        "HEARTBEAT", "REGISTER_DEVICE", "PROCESS_WHATSAPP", "GENERATE_IMAGE",
                        "AI_CHAT", "TRIGGER_N8N", "ROUTE_TO_DEVICE", "BROADCAST", "DEVICE_TELEMETRY",
                    ],
                }, clean_device_id)

    except WebSocketDisconnect:
        manager.disconnect(clean_device_id, websocket=websocket)
    except Exception as e:
        logger.error(f"🔴 WebSocket Error ({clean_device_id}): {_redact_secrets(str(e))}")
        manager.disconnect(clean_device_id, websocket=websocket)


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run(app, host="0.0.0.0", port=port)
