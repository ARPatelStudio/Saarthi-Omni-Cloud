# ==============================================================================
# ⚡🌐 UNIVERSAL MULTI-DEVICE WSS GATEWAY & NERVOUS SYSTEM (Mark 53.2 — 30 Nov 2026)
# Developed By: AR PATEL STUDIO & ARK PATEL STUDIO (Amit Patel — India)
#
# 🛡️ ZERO-DELETION PRODUCTION UPGRADE:
# 1. Preserves 100% backward-compatible `ConnectionManager` & `gateway_manager`:
#    - `await gateway_manager.connect(websocket, device_id)`
#    - `gateway_manager.disconnect(device_id, websocket=None)`
#    - `await gateway_manager.send_personal_message(message, device_id, queue_if_offline=True)`
#    - `await gateway_manager.handle_incoming(device_id, text_data)`
# 2. Fixes reconnect disconnect race condition via socket-identity verification.
# 3. Implements real TTL-bounded `offline_queues` so messages to temporarily offline
#    devices (Phone/PC/TV) auto-deliver the instant the device reconnects.
# 4. Handles `HEARTBEAT`/`PING`, `REGISTER_DEVICE`, `ROUTE_TO_DEVICE`, and `BROADCAST`
#    control frames natively while routing `BrainMessage` events to `master_dispatcher`.
# ==============================================================================

import time
import json
import inspect
import logging
import datetime
from collections import defaultdict, deque
from typing import Any, Dict, List, Optional

from fastapi import WebSocket, WebSocketDisconnect

from shared.schemas import BrainMessage
from core_router.master_dispatcher import master_dispatcher

logger = logging.getLogger("WSS_Gateway")

OFFLINE_QUEUE_MAX_PER_DEVICE = 30
OFFLINE_QUEUE_TTL_SEC = 60 * 60  # 1 hour


def _to_serializable_dict(obj: Any, fallback_trace_id: str = "") -> Dict[str, Any]:
    """Converts Pydantic v2/v1 models, dicts, or strings into a JSON-safe dictionary."""
    if obj is None:
        return {"status": "ok", "trace_id": fallback_trace_id}
    if isinstance(obj, dict):
        return obj
    if hasattr(obj, "model_dump"):
        return obj.model_dump()
    if hasattr(obj, "dict"):
        return obj.dict()
    return {"status": "ok", "trace_id": fallback_trace_id, "response": str(obj)}


class ConnectionManager:
    def __init__(self):
        # Stores active connections: {"PHONE_AMIT_001": websocket}
        self.active_connections: Dict[str, WebSocket] = {}
        self.device_registry: Dict[str, Dict[str, Any]] = {}
        self.offline_queues: Dict[str, deque] = defaultdict(lambda: deque(maxlen=OFFLINE_QUEUE_MAX_PER_DEVICE))
        self.total_routed_messages: int = 0

    async def connect(self, websocket: WebSocket, device_id: str, already_accepted: bool = False):
        if not already_accepted:
            await websocket.accept()

        # Gracefully close superseded stale socket for the exact same device_id
        old_ws = self.active_connections.get(device_id)
        if old_ws is not None and old_ws is not websocket:
            try:
                await old_ws.close(code=1000, reason="Superseded by newer connection")
            except Exception:
                pass

        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        self.active_connections[device_id] = websocket
        meta = dict(self.device_registry.get(device_id) or {})
        meta.update({
            "device_id": device_id,
            "online": True,
            "connected_at_utc": now_iso,
            "last_seen_utc": now_iso,
        })
        self.device_registry[device_id] = meta

        logger.info(f"🔗 Device Connected: {device_id} | Total Active: {len(self.active_connections)}")
        await self._flush_offline_queue(device_id)

    def disconnect(self, device_id: str, websocket: Optional[WebSocket] = None):
        current = self.active_connections.get(device_id)
        if current is None:
            return
        # Race-condition guard: never remove a newer reconnected socket when an old socket closes
        if websocket is not None and current is not websocket:
            return

        del self.active_connections[device_id]
        if device_id in self.device_registry:
            self.device_registry[device_id]["online"] = False
            self.device_registry[device_id]["disconnected_at_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        logger.warning(f"🔴 Device Disconnected: {device_id} | Total Active: {len(self.active_connections)}")

    def touch(self, device_id: str, extra_meta: Optional[Dict[str, Any]] = None):
        meta = self.device_registry.setdefault(device_id, {"device_id": device_id, "online": True})
        meta["last_seen_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        if extra_meta:
            meta.update(extra_meta)

    async def send_personal_message(
        self,
        message: Dict[str, Any],
        device_id: str,
        queue_if_offline: bool = True,
    ) -> bool:
        ws = self.active_connections.get(device_id)
        if ws is not None:
            try:
                await ws.send_json(message)
                self.total_routed_messages += 1
                return True
            except Exception as exc:
                logger.warning(f"⚠️ Send failed to '{device_id}', evicting stale socket: {exc}")
                self.disconnect(device_id, websocket=ws)

        if queue_if_offline:
            self.offline_queues[device_id].append({
                "queued_at_epoch": time.time(),
                "payload": message,
            })
            logger.info(
                f"📦 Device '{device_id}' is offline. Message queued "
                f"(queue_size={len(self.offline_queues[device_id])})."
            )
        else:
            logger.warning(f"📭 Device '{device_id}' is offline. Message skipped (queue_if_offline=False).")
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
            delivered = await self.send_personal_message(entry["payload"], device_id, queue_if_offline=False)
            if delivered:
                flushed += 1
            else:
                q.appendleft(entry)
                break
        if flushed:
            logger.info(f"📬 Delivered {flushed} queued offline message(s) to '{device_id}'.")

    async def broadcast(self, message: Dict[str, Any], exclude_device_id: Optional[str] = None) -> List[str]:
        delivered_to: List[str] = []
        for dev_id in list(self.active_connections.keys()):
            if exclude_device_id and dev_id == exclude_device_id:
                continue
            if await self.send_personal_message(message, dev_id, queue_if_offline=False):
                delivered_to.append(dev_id)
        return delivered_to

    async def handle_incoming(self, device_id: str, text_data: str):
        try:
            raw_dict = json.loads(text_data)
            if not isinstance(raw_dict, dict):
                raise ValueError("Payload must be a JSON object")
        except Exception as parse_err:
            logger.error(f"Invalid JSON format from {device_id}: {parse_err}")
            await self.send_personal_message(
                {"status": "error", "reason": "Invalid JSON format"},
                device_id,
                queue_if_offline=False,
            )
            return

        self.touch(device_id)

        # 1. Intercept lightweight Gateway Control Frames before strict BrainMessage validation
        ctrl_type = str(raw_dict.get("type") or raw_dict.get("action_type") or "").strip().upper()
        if ctrl_type in ("HEARTBEAT", "PING"):
            await self.send_personal_message(
                {
                    "status": "ALIVE",
                    "action": "PONG",
                    "device_id": device_id,
                    "server_time_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                },
                device_id,
                queue_if_offline=False,
            )
            return

        if ctrl_type in ("REGISTER_DEVICE", "INIT"):
            self.touch(device_id, extra_meta={
                "device_type": str(raw_dict.get("device_type") or raw_dict.get("platform") or "ANDROID"),
                "app_version": str(raw_dict.get("app_version") or ""),
            })
            await self.send_personal_message(
                {"status": "SUCCESS", "action": "DEVICE_REGISTERED", "device_id": device_id},
                device_id,
                queue_if_offline=False,
            )
            return

        if ctrl_type == "ROUTE_TO_DEVICE":
            target_id = str(raw_dict.get("target_device_id") or raw_dict.get("target_device") or "").strip()
            if not target_id:
                await self.send_personal_message(
                    {"status": "error", "reason": "target_device_id missing"},
                    device_id,
                    queue_if_offline=False,
                )
                return
            relay_payload = {
                "source": "DEVICE_RELAY",
                "from_device": device_id,
                "action": str(raw_dict.get("target_action") or "REMOTE_COMMAND"),
                "payload": raw_dict.get("payload") or raw_dict.get("data") or {},
                "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            }
            sent = await self.send_personal_message(
                relay_payload,
                target_id,
                queue_if_offline=bool(raw_dict.get("queue_if_offline", True)),
            )
            await self.send_personal_message(
                {"status": "SUCCESS", "action": "ROUTE_ACK", "target_device": target_id, "delivered_live": sent},
                device_id,
                queue_if_offline=False,
            )
            return

        if ctrl_type == "BROADCAST":
            b_payload = {
                "source": "DEVICE_BROADCAST",
                "from_device": device_id,
                "action": str(raw_dict.get("target_action") or "SYSTEM_BROADCAST"),
                "payload": raw_dict.get("payload") or raw_dict.get("data") or {},
                "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            }
            delivered = await self.broadcast(b_payload, exclude_device_id=device_id)
            await self.send_personal_message(
                {"status": "SUCCESS", "action": "BROADCAST_ACK", "delivered_to": delivered},
                device_id,
                queue_if_offline=False,
            )
            return

        # 2. Auto-fill `source_device` if omitted by client so BrainMessage validation succeeds cleanly
        raw_dict.setdefault("source_device", device_id)

        try:
            # Parse and Validate JSON using Pydantic BrainMessage Schema
            brain_msg = BrainMessage(**raw_dict)

            # Send to Master Router
            route_call = master_dispatcher.route_event(brain_msg)
            router_response = await route_call if inspect.isawaitable(route_call) else route_call
            response_dict = _to_serializable_dict(router_response, fallback_trace_id=getattr(brain_msg, "trace_id", ""))

            # Send result back to target_device (if specified and different) or originating device
            target_dev = str(getattr(brain_msg, "target_device", "") or "").strip()
            recipient_id = target_dev if (target_dev and target_dev.upper() not in ("CLOUD", "ROUTER", "SERVER")) else device_id
            await self.send_personal_message(response_dict, recipient_id, queue_if_offline=True)

        except Exception as e:
            logger.error(f"Invalid message format or routing error from {device_id}: {str(e)}")
            await self.send_personal_message(
                {"status": "error", "reason": "Invalid JSON or Schema mismatch", "detail": str(e)[:160]},
                device_id,
                queue_if_offline=False,
            )

    def get_telemetry(self) -> Dict[str, Any]:
        return {
            "active_count": len(self.active_connections),
            "active_devices": list(self.active_connections.keys()),
            "total_routed_messages": self.total_routed_messages,
            "queued_offline_counts": {k: len(v) for k, v in self.offline_queues.items() if len(v) > 0},
        }


gateway_manager = ConnectionManager()
