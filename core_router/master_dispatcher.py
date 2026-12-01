# ==============================================================================
# 🧠⚡ UNIVERSAL MASTER EVENT & MULTIMODAL DISPATCHER (Mark 53.2 — 01 Dec 2026)
# Developed By: AR PATEL STUDIO & ARK PATEL STUDIO (Amit Patel — India)
#
# 🛡️ ZERO-DELETION PRODUCTION UPGRADE:
# 1. Preserves 100% backward-compatible `MasterDispatcher` & `master_dispatcher`:
#    - Exact imports (`brains.cognition.agi_brain`, `brains.perception.voice_brain`)
#    - Exact routes (`WHATSAPP_MESSAGE`, `CALL_AUDIO_RECEIVED`, `HEARTBEAT`,
#      `TEXT_COMMAND`, `VISION_FRAME`) + case-insensitive alias normalization.
# 2. Upgrades `TEXT_COMMAND` from static stub to real `agi_brain.generate_general_reply()`
#    execution (with safe fallback if legacy `AGIBrain` is loaded).
# 3. Upgrades `VISION_FRAME` to 3-Tier Multimodal Vision Failover:
#    Groq (`qwen/qwen3.8-27b`) -> Gemini (`x-goog-api-key` Header Auth: 3.8/3.6/2.5)
#    -> OpenRouter Vision + Neon DB `memory_brain` logging.
# 4. Security & Log Hygiene: Silences `httpx`/`httpcore` INFO logs, applies
#    `_redact_secrets()` across all route/vision logs, and adds per-route latency telemetry.
# ==============================================================================

import os
import re
import time
import logging
import asyncio
from collections import defaultdict
from typing import Any, Dict, List, Optional

import httpx

from shared.schemas import BrainMessage
from brains.cognition.agi_brain import agi_brain
from brains.perception.voice_brain import voice_brain  # 🚀 IMPORT NEW VOICE BRAIN

try:
    from brains.memory.memory_brain import memory_brain
except ImportError:
    memory_brain = None

# ⚡ AR PATEL STUDIO - MASTER UNDERSTANDING ROUTER
logger = logging.getLogger("MasterRouter")

# Defensive logger hygiene in case module is imported standalone
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

MAX_VISION_B64_CHARS = 6_000_000
VISION_TIMEOUT_SEC = 22.0

EVENT_ALIASES: Dict[str, str] = {
    "WHATSAPP_MESSAGE": "WHATSAPP_MESSAGE",
    "PROCESS_WHATSAPP": "WHATSAPP_MESSAGE",
    "WHATSAPP": "WHATSAPP_MESSAGE",
    "CALL_AUDIO_RECEIVED": "CALL_AUDIO_RECEIVED",
    "VOICE_CALL": "CALL_AUDIO_RECEIVED",
    "CALL_AUDIO": "CALL_AUDIO_RECEIVED",
    "HEARTBEAT": "HEARTBEAT",
    "PING": "HEARTBEAT",
    "TEXT_COMMAND": "TEXT_COMMAND",
    "AI_CHAT": "TEXT_COMMAND",
    "CHAT": "TEXT_COMMAND",
    "COMMAND": "TEXT_COMMAND",
    "VISION_FRAME": "VISION_FRAME",
    "VISION": "VISION_FRAME",
    "ANALYZE_IMAGE": "VISION_FRAME",
}


def _redact_secrets(text: str) -> str:
    """Masks accidental query keys, Bearer tokens, header keys, or Postgres URIs before logging."""
    cleaned = re.sub(r"([?&](?:key|api_key|token)=)[^&\s'\"]+", r"\1***", str(text or ""), flags=re.IGNORECASE)
    cleaned = re.sub(r"(Bearer\s+)[A-Za-z0-9._\-]+", r"\1***", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"(x-goog-api-key['\":\s=]+)[A-Za-z0-9._\-]+", r"\1***", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"://([^:/\s]+):([^@/\s]+)@", r"://\1:***@", cleaned)
    return cleaned


def _extract_valid_keys(*env_names: str) -> List[str]:
    collected: List[str] = []
    for name in env_names:
        raw = os.environ.get(name, "")
        if not raw:
            continue
        for part in raw.split(","):
            clean = part.strip().strip('"').strip("'")
            upper = clean.upper()
            if len(clean) >= 8 and not upper.startswith(("PASTE_", "YOUR_")) and "_HERE" not in upper:
                if clean not in collected:
                    collected.append(clean)
    return collected


class MasterDispatcher:
    def __init__(self):
        self._metrics: Dict[str, Any] = {
            "total_routed": 0,
            "by_event": defaultdict(int),
            "errors": 0,
            "last_event_type": None,
            "last_latency_ms": 0.0,
        }
        logger.info("🟢 Master Dispatcher (Mark 53.2) Initialized.")

    async def route_event(self, message: BrainMessage) -> dict:
        """
        Receives validated Pydantic model and routes to the appropriate Brain.
        """
        t0 = time.perf_counter()
        raw_type = str(getattr(message, "event_type", "") or "").strip().upper()
        canonical_type = EVENT_ALIASES.get(raw_type, raw_type)

        self._metrics["total_routed"] += 1
        self._metrics["by_event"][canonical_type] += 1
        self._metrics["last_event_type"] = canonical_type

        logger.info(f"🧠 Routing Event [{canonical_type}] from {message.source_device}")

        try:
            # 🚀 1. Route WhatsApp Messages to AGI Brain
            if canonical_type == "WHATSAPP_MESSAGE":
                result = await agi_brain.process_whatsapp_message(message)

            # 🚀 2. Route Live Calls to Voice Brain (Perception)
            elif canonical_type == "CALL_AUDIO_RECEIVED":
                result = await voice_brain.process_call_audio(message)

            # 🫀 3. Keeps the connection alive
            elif canonical_type == "HEARTBEAT":
                result = {
                    "source": "MASTER_ROUTER",
                    "trace_id": message.trace_id,
                    "action": "ACK",
                    "response": "Heartbeat received. Engine Online.",
                }

            # 🛡️ 4. LEGACY/PURANA CODE ZINDA HAI + Upgraded Real AI Execution
            elif canonical_type == "TEXT_COMMAND":
                result = await self._route_to_agi_brain(message)

            elif canonical_type == "VISION_FRAME":
                result = await self._route_to_vision_brain(message)

            else:
                result = {
                    "status": "error",
                    "source": "MASTER_ROUTER",
                    "trace_id": getattr(message, "trace_id", ""),
                    "message": f"Unknown event type: {raw_type}",
                }

            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
            self._metrics["last_latency_ms"] = elapsed_ms
            if isinstance(result, dict):
                result.setdefault("trace_id", getattr(message, "trace_id", ""))
                result["latency_ms"] = elapsed_ms
            return result

        except Exception as exc:
            self._metrics["errors"] += 1
            logger.error(f"🔴 MasterDispatcher route error [{canonical_type}]: {_redact_secrets(str(exc))}")
            return {
                "status": "error",
                "source": "MASTER_ROUTER",
                "trace_id": getattr(message, "trace_id", ""),
                "message": "Internal routing error boss.",
            }

    # ==========================================
    # 🛡️ LEGACY/OLD BRAIN ROUTING (PRESERVED & UPGRADED)
    # ==========================================
    async def _route_to_agi_brain(self, message: BrainMessage) -> dict:
        logger.info("Forwarding to AGI Brain...")
        payload = message.payload if isinstance(message.payload, dict) else {}
        user_text = str(payload.get("text") or payload.get("query") or payload.get("message") or "").strip()

        if hasattr(agi_brain, "generate_general_reply") and user_text:
            ai_res = await agi_brain.generate_general_reply(message)
            if isinstance(ai_res, dict) and ai_res.get("response"):
                ai_res["action"] = "SPEAK"
                return ai_res

        return {
            "source": "AGI_BRAIN",
            "trace_id": message.trace_id,
            "response": f"Boss, I received your command: '{user_text}'. AGI is ready.",
            "action": "SPEAK",
        }

    async def _analyze_vision_multimodal(self, image_input: str, prompt_text: str) -> Optional[str]:
        clean_img = re.sub(r"\s+", "", image_input or "").strip()
        if not clean_img or len(clean_img) > MAX_VISION_B64_CHARS:
            return None

        is_remote_url = clean_img.startswith(("http://", "https://"))
        data_url = clean_img if (is_remote_url or clean_img.startswith("data:image")) else f"data:image/jpeg;base64,{clean_img}"
        sys_prompt = (
            "You are Saarthi (E.D.I.T.H. / Jarvis), Amit Patel's multimodal AI assistant. "
            "Analyze the live camera image directly and concisely in 2 conversational Hinglish sentences without Markdown symbols."
        )

        # Tier 1: Groq Cloud Vision (`qwen/qwen3.8-27b`)
        groq_keys = _extract_valid_keys("GROQ_API_KEYS", "GROQ_API_KEY")
        for g_key in groq_keys[:2]:
            try:
                async with httpx.AsyncClient(timeout=VISION_TIMEOUT_SEC) as client:
                    resp = await client.post(
                        "https://api.groq.com/openai/v1/chat/completions",
                        headers={"Authorization": f"Bearer {g_key}", "Content-Type": "application/json"},
                        json={
                            "model": "qwen/qwen3.8-27b",
                            "messages": [
                                {"role": "system", "content": sys_prompt},
                                {
                                    "role": "user",
                                    "content": [
                                        {"type": "text", "text": prompt_text},
                                        {"type": "image_url", "image_url": {"url": data_url}},
                                    ],
                                },
                            ],
                            "max_tokens": 250,
                            "temperature": 0.5,
                        },
                    )
                if resp.status_code == 200:
                    choices = resp.json().get("choices") or []
                    txt = str((choices[0].get("message") or {}).get("content") or "").strip() if choices else ""
                    if txt:
                        return re.sub(r"<think>[\s\S]*?</think>", "", txt).strip()
            except Exception as exc:
                logger.warning(f"⚠️ Groq Vision fallback note: {_redact_secrets(str(exc))}")

        # Tier 2: Google Gemini Vision REST (Official x-goog-api-key Header Auth — Base64 Frames)
        if not is_remote_url:
            gemini_keys = _extract_valid_keys("GEMINI_API_KEYS", "GEMINI_API_KEY", "GOOGLE_API_KEY")
            raw_b64 = data_url.split("base64,", 1)[-1]
            for gem_key in gemini_keys[:2]:
                for gem_model in ("gemini-3.8-flash", "gemini-3.6-flash", "gemini-2.5-flash"):
                    try:
                        url = f"https://generativelanguage.googleapis.com/v1beta/models/{gem_model}:generateContent"
                        headers = {
                            "x-goog-api-key": gem_key,
                            "Content-Type": "application/json",
                        }
                        async with httpx.AsyncClient(timeout=VISION_TIMEOUT_SEC) as client:
                            resp = await client.post(
                                url,
                                headers=headers,
                                json={
                                    "systemInstruction": {"parts": [{"text": sys_prompt}]},
                                    "contents": [
                                        {
                                            "role": "user",
                                            "parts": [
                                                {"text": prompt_text},
                                                {"inline_data": {"mime_type": "image/jpeg", "data": raw_b64}},
                                            ],
                                        }
                                    ],
                                    "generationConfig": {"maxOutputTokens": 250, "temperature": 0.5},
                                },
                            )
                        if resp.status_code == 200:
                            cands = resp.json().get("candidates") or []
                            parts = (cands[0].get("content") or {}).get("parts") if cands else []
                            txt = str((parts or [{}])[0].get("text") or "").strip()
                            if txt:
                                return txt
                    except Exception as exc:
                        logger.warning(f"⚠️ Gemini Vision ({gem_model}) note: {_redact_secrets(str(exc))}")

        # Tier 3: OpenRouter Vision Failover (supports both base64 & remote URLs)
        or_keys = _extract_valid_keys("OPENROUTER_API_KEYS", "OPENROUTER_API_KEY")
        for or_key in or_keys[:1]:
            try:
                async with httpx.AsyncClient(timeout=VISION_TIMEOUT_SEC) as client:
                    resp = await client.post(
                        "https://openrouter.ai/api/v1/chat/completions",
                        headers={
                            "Authorization": f"Bearer {or_key}",
                            "Content-Type": "application/json",
                            "HTTP-Referer": "https://arpatelstudio.com",
                            "X-Title": "Jarvis-Master-Dispatcher",
                        },
                        json={
                            "model": "google/gemini-3.6-flash",
                            "messages": [
                                {"role": "system", "content": sys_prompt},
                                {
                                    "role": "user",
                                    "content": [
                                        {"type": "text", "text": prompt_text},
                                        {"type": "image_url", "image_url": {"url": data_url}},
                                    ],
                                },
                            ],
                            "max_tokens": 250,
                            "temperature": 0.5,
                        },
                    )
                if resp.status_code == 200:
                    choices = resp.json().get("choices") or []
                    txt = str((choices[0].get("message") or {}).get("content") or "").strip() if choices else ""
                    if txt:
                        return re.sub(r"<think>[\s\S]*?</think>", "", txt).strip()
            except Exception as exc:
                logger.warning(f"⚠️ OpenRouter Vision fallback note: {_redact_secrets(str(exc))}")

        return None

    async def _route_to_vision_brain(self, message: BrainMessage) -> dict:
        logger.info("Forwarding to Vision Brain...")
        payload = message.payload if isinstance(message.payload, dict) else {}
        image_b64 = str(payload.get("image_base64") or payload.get("image_data") or payload.get("frame") or "").strip()
        prompt = str(payload.get("prompt") or payload.get("text") or "Is image mein kya dikh raha hai? Crisp Hinglish mein batao.").strip()

        if image_b64:
            vision_reply = await self._analyze_vision_multimodal(image_b64, prompt)
            if vision_reply:
                if memory_brain is not None:
                    try:
                        await asyncio.wait_for(
                            memory_brain.save_interaction(
                                device_id=message.source_device,
                                sender="E.D.I.T.H. Vision",
                                user_msg=f"[VISION] {prompt[:300]}",
                                ai_res=vision_reply,
                            ),
                            timeout=4.0,
                        )
                    except Exception:
                        pass
                return {
                    "source": "VISION_BRAIN",
                    "trace_id": message.trace_id,
                    "response": vision_reply,
                    "action": "SPEAK",
                }

        return {
            "source": "VISION_BRAIN",
            "trace_id": message.trace_id,
            "response": "Vision processed.",
            "action": "LOG",
        }

    def get_telemetry(self) -> Dict[str, Any]:
        return {
            "engine": "MasterDispatcher Mark 53.2",
            "total_routed": self._metrics["total_routed"],
            "by_event": dict(self._metrics["by_event"]),
            "errors": self._metrics["errors"],
            "last_event_type": self._metrics["last_event_type"],
            "last_latency_ms": self._metrics["last_latency_ms"],
        }


# Instantiate the Master Dispatcher
master_dispatcher = MasterDispatcher()
