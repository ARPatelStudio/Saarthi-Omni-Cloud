# ==============================================================================
# 📦🔗 UNIVERSAL MULTI-DEVICE & AGI PROTOCOL SCHEMAS (Mark 53.2 — 30 Nov 2026)
# Developed By: AR PATEL STUDIO & ARK PATEL STUDIO (Amit Patel — India)
#
# 🛡️ ZERO-DELETION PRODUCTION UPGRADE:
# 1. Preserves 100% backward-compatible `DeviceAuth` & `BrainMessage` fields:
#    - `DeviceAuth`: `device_id`, `auth_token` (log-masked via `repr=False`), `device_type`
#    - `BrainMessage`: `trace_id`, `source_device`, `target_brain`, `event_type`,
#      `payload`, `urgency` (+ optional `target_device` & `timestamp_utc`).
# 2. Auto-generates `trace_id` (`tr_<hex>`) if omitted by Android/PC/n8n callers.
# 3. Normalizes legacy aliases (`action_type`/`type` -> `event_type`, `data` -> `payload`)
#    and uppercases `event_type`, `target_brain`, `device_type`, and `urgency`.
# 4. Adds standardized `BrainResponse` & `DeviceTelemetry` schemas for cross-device sync.
# ==============================================================================

import uuid
import datetime
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def _generate_trace_id() -> str:
    return f"tr_{uuid.uuid4().hex[:12]}"


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


class DeviceAuth(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="allow")

    device_id: str = Field(..., min_length=1, max_length=128, description="Unique ID of the device (e.g., PHONE_AMIT_001)")
    auth_token: str = Field(..., min_length=1, repr=False, description="Secure JWT or API Key for validation")
    device_type: str = Field(default="ANDROID_PHONE", description="E.g., ANDROID_PHONE, PC, TV, IOT_NODE")
    app_version: Optional[str] = Field(default=None, description="Optional client build/version tag")
    capabilities: List[str] = Field(default_factory=list, description="Supported device capabilities (TTS, CAMERA, ACCESSIBILITY)")

    @field_validator("device_type", mode="before")
    @classmethod
    def _normalize_device_type(cls, v: Any) -> str:
        clean = str(v or "ANDROID_PHONE").strip().upper()
        return clean or "ANDROID_PHONE"


class BrainMessage(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="allow")

    trace_id: str = Field(default_factory=_generate_trace_id, description="Unique ID for tracking the request")
    source_device: str = Field(default="UNKNOWN_DEVICE", min_length=1, description="Which device sent this")
    target_device: Optional[str] = Field(default=None, description="Optional target device ID for cross-device routing")
    target_brain: str = Field(default="MASTER_ROUTER", description="Which brain should process this")
    event_type: str = Field(..., min_length=1, description="E.g., TEXT_COMMAND, VISION_FRAME, WHATSAPP_MESSAGE, CALL_AUDIO_RECEIVED")
    payload: Dict[str, Any] = Field(default_factory=dict, description="The actual data/message")
    urgency: str = Field(default="NORMAL", description="LOW, NORMAL, HIGH, CRITICAL")
    timestamp_utc: str = Field(default_factory=_utc_now_iso, description="ISO-8601 UTC creation timestamp")

    @model_validator(mode="before")
    @classmethod
    def _normalize_incoming_aliases(cls, raw: Any) -> Any:
        if not isinstance(raw, dict):
            return raw
        data = dict(raw)

        # Support legacy `action_type` or `type` keys seamlessly when `event_type` is omitted
        if not data.get("event_type"):
            alias_evt = data.get("action_type") or data.get("type")
            if alias_evt:
                data["event_type"] = str(alias_evt).strip()

        # Support `data` alias when `payload` is omitted
        if "payload" not in data or data["payload"] is None:
            if isinstance(data.get("data"), dict):
                data["payload"] = data["data"]
            elif data.get("data") is not None:
                data["payload"] = {"value": data["data"]}
            else:
                data["payload"] = {}

        # Auto-fill trace_id if empty/None
        if not str(data.get("trace_id") or "").strip():
            data["trace_id"] = _generate_trace_id()

        if not str(data.get("source_device") or "").strip():
            data["source_device"] = "UNKNOWN_DEVICE"

        return data

    @field_validator("event_type", "target_brain", mode="before")
    @classmethod
    def _uppercase_routing_fields(cls, v: Any) -> str:
        return str(v or "").strip().upper()

    @field_validator("urgency", mode="before")
    @classmethod
    def _normalize_urgency(cls, v: Any) -> str:
        clean = str(v or "NORMAL").strip().upper()
        return clean if clean in ("LOW", "NORMAL", "HIGH", "CRITICAL") else "NORMAL"


class BrainResponse(BaseModel):
    """Standardized response envelope returned across WSS and REST endpoints."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="allow")

    status: str = Field(default="SUCCESS", description="SUCCESS, DEGRADED, IGNORED, or ERROR")
    source: str = Field(default="MASTER_ROUTER", description="Originating brain identifier")
    trace_id: str = Field(default_factory=_generate_trace_id, description="Correlated request trace ID")
    action: str = Field(default="NONE", description="Target device action (SPEAK, SEND_WHATSAPP_REPLY, LOG, etc.)")
    response: str = Field(default="", description="Human-readable or TTS-ready response text")
    data: Dict[str, Any] = Field(default_factory=dict, description="Optional structured metadata")
    timestamp_utc: str = Field(default_factory=_utc_now_iso)


class DeviceTelemetry(BaseModel):
    """Unified hardware & security telemetry model for Android Phone, PC, and OmniView TV."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="allow")

    device_id: str = Field(..., min_length=1)
    battery_pct: Optional[int] = Field(default=None, ge=0, le=100)
    ram_used_pct: Optional[int] = Field(default=None, ge=0, le=100)
    cpu_temp_c: Optional[float] = Field(default=None)
    is_locked: bool = Field(default=False)
    network_type: Optional[str] = Field(default=None)
    timestamp_utc: str = Field(default_factory=_utc_now_iso)
