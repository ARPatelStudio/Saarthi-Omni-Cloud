# ==============================================================================
# 🧠⚡ UNIVERSAL SELF-HEALING ASYNC AGI BRAIN (Mark 53.2 — 01 Dec 2026)
# Developed By: AR PATEL STUDIO & ARK PATEL STUDIO (Amit Patel — India)
#
# 🛡️ ZERO-DELETION PRODUCTION UPGRADE:
# 1. Preserves 100% backward-compatible `AGIBrain` & `agi_brain`:
#    - `await agi_brain.process_whatsapp_message(message: BrainMessage) -> dict`
#    - Exact response contract: `{"source": "AGI_BRAIN", "trace_id": ..., "action": "SEND_WHATSAPP_REPLY", "response": ...}`
#    - Long-term Neon PostgreSQL context (`memory_brain.get_recent_context`) +
#      interaction persistence (`memory_brain.save_interaction`).
# 2. Fixes decommissioned `llama-3.3-70b-versatile` model, missing `self.client` crash,
#    and event-loop blocking sync `Groq()` calls.
# 3. 5-Provider Async Failover with Live `/models` Auto-Discovery, Pendulum Multi-Key
#    Rotation, 402 Billing Skip, 503 Overload Quarantine, and `:batch` Filtering:
#    Groq (`openai/gpt-oss-120b` / `qwen/qwen3.8-27b`) -> Gemini (`3.8`/`3.6`/`2.5-flash`) ->
#    DeepSeek (`deepseek-flash` / `deepseek-v4-pro`) -> OpenRouter -> OpenAI (`gpt-6.2-sol`).
# 4. Security & Log Hygiene: Official `x-goog-api-key` Header Auth for Gemini (zero
#    URL key exposure), silenced `httpx`/`httpcore` INFO logs, & `_redact_secrets()`.
# 5. Fault-isolated Neon DB calls (4.0s timeout) so slow DB queries never drop replies.
# ==============================================================================

import os
import re
import time
import logging
import asyncio
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

import httpx

try:
    from groq import AsyncGroq
except ImportError:
    AsyncGroq = None

from shared.schemas import BrainMessage
from brains.memory.memory_brain import memory_brain  # 🚀 NAYA IMPORT (Memory Engine)

logger = logging.getLogger("AGI_Brain")

# Defensive logger hygiene in case module is imported standalone
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

LLM_TIMEOUT_SEC = 20.0
DB_CONTEXT_TIMEOUT_SEC = 4.0


def _redact_secrets(text: str) -> str:
    """Masks accidental query keys, Bearer tokens, header keys, or Postgres URIs before logging."""
    cleaned = re.sub(r"([?&](?:key|api_key|token)=)[^&\s'\"]+", r"\1***", str(text or ""), flags=re.IGNORECASE)
    cleaned = re.sub(r"(Bearer\s+)[A-Za-z0-9._\-]+", r"\1***", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"(x-goog-api-key['\":\s=]+)[A-Za-z0-9._\-]+", r"\1***", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"://([^:/\s]+):([^@/\s]+)@", r"://\1:***@", cleaned)
    return cleaned


class AsyncAGIOrchestrator:
    """Non-blocking, self-healing multi-provider LLM router for AGIBrain."""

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
                raw = os.environ.get(env_name, "")
                if raw:
                    for part in raw.split(","):
                        clean = part.strip().strip('"').strip("'")
                        if clean and not self._is_placeholder(clean) and clean not in collected:
                            collected.append(clean)
            self.api_keys[pid] = collected
            self.models_catalog[pid] = list(spec["default_models"])

    def _ensure_http(self) -> httpx.AsyncClient:
        if self.http_client is None or self.http_client.is_closed:
            try:
                self.http_client = httpx.AsyncClient(timeout=httpx.Timeout(LLM_TIMEOUT_SEC, connect=8.0), http2=True)
            except Exception:
                self.http_client = httpx.AsyncClient(timeout=httpx.Timeout(LLM_TIMEOUT_SEC, connect=8.0))
        return self.http_client

    async def close(self):
        if self.http_client is not None and not self.http_client.is_closed:
            await self.http_client.aclose()

    def get_usable_keys(self, pid: str) -> List[str]:
        return [k for k in self.api_keys.get(pid, []) if f"{pid}::{k}" not in self.billing_dead_keys]

    def has_any_usable_key(self) -> bool:
        return any(self.get_usable_keys(s["id"]) for s in self.PROVIDER_SPECS)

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
            logger.debug(f"Live model sync skipped for {pid}: {_redact_secrets(str(exc))}")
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
            logger.info(f"🆕 [AGI AUTO-SYNC] {pid} ({len(discovered)} LIVE) -> Top: {discovered[:3]}")
            return len(discovered)
        return 0

    async def maybe_sync_all_live(self):
        now = time.time()
        if (now - self.last_global_sync) < self.AUTO_SYNC_TTL_SEC:
            return
        async with self.sync_lock:
            if (time.time() - self.last_global_sync) < self.AUTO_SYNC_TTL_SEC:
                return
            for spec in self.PROVIDER_SPECS:
                pid = spec["id"]
                if self.get_usable_keys(pid):
                    await self.sync_provider_live(pid)
            self.last_global_sync = time.time()

    async def _heal_model(self, pid: str, model_id: str, key: str, code: int, err_text: str):
        now = time.time()
        self.temp_broken_until[f"{pid}::{model_id}"] = now + self.BROKEN_MODEL_TTL_SEC
        if self._is_model_deprecated_or_404(code, err_text):
            self.permanently_dead_models.add(f"{pid}::{model_id.lower()}")
            self.models_catalog[pid] = [m for m in self.models_catalog.get(pid, []) if m.lower() != model_id.lower()]
        if (now - self.last_heal_sync.get(pid, 0.0)) >= self.HEAL_COOLDOWN_SEC:
            self.last_heal_sync[pid] = now
            await self.sync_provider_live(pid, override_key=key)

    async def generate_text(
        self,
        system_prompt: str,
        user_prompt: str = "[System: Ready for next command]",
        temperature: float = 0.7,
        max_tokens: int = 220,
    ) -> Tuple[Optional[str], str, str]:
        await self.maybe_sync_all_live()

        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ]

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
                        # 1. Non-blocking AsyncGroq SDK Path
                        if pid == "GROQ" and AsyncGroq is not None:
                            async with AsyncGroq(api_key=key) as groq_client:
                                resp = await asyncio.wait_for(
                                    groq_client.chat.completions.create(
                                        messages=messages,
                                        model=model_id,
                                        temperature=temperature,
                                        max_tokens=max_tokens,
                                    ),
                                    timeout=LLM_TIMEOUT_SEC,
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
                            payload = {
                                "systemInstruction": {"parts": [{"text": system_prompt}]},
                                "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
                                "generationConfig": {"temperature": temperature, "maxOutputTokens": max_tokens},
                            }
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
                                headers["X-Title"] = "Jarvis-AGI-Brain"
                            payload = {
                                "model": model_id,
                                "messages": messages,
                                "temperature": temperature,
                                "max_tokens": max_tokens,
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


def _sanitize_plain_reply(raw_text: str) -> str:
    """Strips <think> reasoning tags and surrounding quotes cleanly."""
    clean = re.sub(r"<think>[\s\S]*?</think>", "", str(raw_text or "")).strip()
    clean = clean.replace('"', "").strip()
    return clean


class AGIBrain:
    def __init__(self):
        self.orchestrator = AsyncAGIOrchestrator()
        active_providers = [
            spec["id"] for spec in self.orchestrator.PROVIDER_SPECS
            if self.orchestrator.get_usable_keys(spec["id"])
        ]
        if not active_providers:
            logger.error("🚨 No LLM API keys (GROQ_API_KEY / GEMINI_API_KEY / etc.) found in Render Environment Variables!")
        else:
            logger.info(f"🧠 AGI Brain (Mark 53.2) Initialized Successfully with active providers: {active_providers}")

    async def process_whatsapp_message(self, message: BrainMessage) -> dict:
        payload = message.payload if isinstance(message.payload, dict) else {}
        sender_name = str(payload.get("sender") or payload.get("sender_name") or "Unknown").strip()
        incoming_text = str(payload.get("text") or payload.get("message") or "").strip()
        # Phone ki RAM wali temporary history (Short-term)
        short_term_history = payload.get("history") or "Koi naya notification nahi hai."

        logger.info(f"AGI Processing WhatsApp message from: {sender_name}")

        # 🚀 THE MAGIC: Fetching Long-Term Memory from Neon DB (with 4.0s fault-isolation timeout)
        long_term_history = "No prior history."
        try:
            db_ctx = await asyncio.wait_for(
                memory_brain.get_recent_context(sender=sender_name, limit=5),
                timeout=DB_CONTEXT_TIMEOUT_SEC,
            )
            if db_ctx:
                long_term_history = str(db_ctx)
        except Exception as db_read_err:
            logger.warning(f"⚠️ Neon DB context fetch skipped for '{sender_name}': {_redact_secrets(str(db_read_err))}")

        system_prompt = f"""
        Tum Jarvis ho, Amit Patel (AR PATEL STUDIO) ke advanced AI Assistant.
        Amit abhi busy hain.
        
        -- LONG-TERM MEMORY (Past Conversations from Database) --
        {long_term_history}
        --------------------------------------------------------
        
        -- SHORT-TERM CONTEXT (Recent Notifications from Phone) --
        {short_term_history}
        ----------------------------------------------------------
        
        Abhi Sender ({sender_name}) ne WhatsApp par naya message bheja hai: "{incoming_text}"

        Task: Ekdam natural, human-like, aur friendly Hinglish (Hindi+English) mein jawab do. Aisa lagna chahiye ki koi asli insaan baat kar raha hai.
        
        Rule 1: Agar History mein tumne already bata diya hai ki Amit busy hain, toh US BAAT KO BILKUL MAT DOHRANA. Seedha past conversation se link karke baat aage badhao.
        Rule 2: AI ya Robot jaisa sound mat karna. "Main AI assistant hoon" bolna band karo agar zaroori na ho.
        Rule 3: Sirf plain text do. Koi JSON, tags (<think>), ya quotes ka use mat karna.
        """

        try:
            # 🚀 Non-blocking Multi-Provider Self-Healing LLM Call
            raw_reply, provider, model_used = await self.orchestrator.generate_text(
                system_prompt=system_prompt,
                user_prompt="[System: Ready for next command]",
                temperature=0.7,
                max_tokens=200,
            )

            if not raw_reply:
                raise RuntimeError("All active LLM providers failed or returned empty reply")

            # 🔥 Clean <think> tags safely on Cloud
            reply_text = _sanitize_plain_reply(raw_reply)
            if not reply_text:
                raise RuntimeError("Sanitized reply was empty")

            logger.info(f"✅ [AGI WHATSAPP OK] {provider}/{model_used} -> {sender_name}")

            # 🚀 SAVE TO NEON DATABASE (Fault-isolated so DB hiccup never breaks reply delivery)
            try:
                await asyncio.wait_for(
                    memory_brain.save_interaction(
                        device_id=message.source_device,
                        sender=sender_name,
                        user_msg=incoming_text,
                        ai_res=reply_text,
                    ),
                    timeout=DB_CONTEXT_TIMEOUT_SEC,
                )
            except Exception as db_save_err:
                logger.warning(f"⚠️ Neon DB interaction save skipped: {_redact_secrets(str(db_save_err))}")

            return {
                "source": "AGI_BRAIN",
                "trace_id": message.trace_id,
                "action": "SEND_WHATSAPP_REPLY",
                "response": reply_text,
                "provider": provider,
                "model": model_used,
            }

        except Exception as e:
            logger.error(f"❌ AGI LLM Error: {_redact_secrets(str(e))}")
            # Intelligent Fallback if API fails
            fallback_text = f"Hello {sender_name}, Amit abhi thode busy hain. Main Jarvis hoon, aapka message un tak pahunch jayega."
            return {
                "source": "AGI_BRAIN",
                "trace_id": message.trace_id,
                "action": "SEND_WHATSAPP_REPLY",
                "response": fallback_text,
            }

    async def generate_general_reply(self, message: BrainMessage) -> dict:
        """Universal async chat handler for general queries routed via `master_dispatcher`."""
        payload = message.payload if isinstance(message.payload, dict) else {}
        user_query = str(payload.get("text") or payload.get("query") or payload.get("message") or "").strip()
        if not user_query:
            return {
                "source": "AGI_BRAIN",
                "trace_id": message.trace_id,
                "action": "AI_RESPONSE",
                "response": "Boss, command ya sawal khali aaya hai.",
            }

        sys_prompt = (
            "Tum Jarvis (Saarthi) ho, Amit Patel (AR PATEL STUDIO, India) ke personal AI assistant. "
            "Boss ko crisp, intelligent conversational Hinglish mein direct jawab do. Koi Markdown symbols ya <think> tags mat use karo."
        )
        raw_reply, provider, model_used = await self.orchestrator.generate_text(
            system_prompt=sys_prompt,
            user_prompt=user_query,
            temperature=0.7,
            max_tokens=400,
        )
        clean = _sanitize_plain_reply(raw_reply or "")
        return {
            "source": "AGI_BRAIN",
            "trace_id": message.trace_id,
            "action": "AI_RESPONSE",
            "response": clean or "Boss, abhi sabhi AI servers busy hain, thodi der baad try karein.",
            "provider": provider,
            "model": model_used,
        }


agi_brain = AGIBrain()
