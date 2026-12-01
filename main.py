# ==============================================================================
# ⚡ JARVIS OMNI-CLOUD MASTER ROUTER — Mark 53.2 (01 Dec 2026)
# Developed By: AR PATEL STUDIO From India (Amit Patel)
#
# 🛡️ ZERO-DELETION PRODUCTION UPGRADE:
# 1. Preserves 100% original modular architecture:
#    - `api.gateway_wss.gateway_manager` (`.connect`, `.handle_incoming`, `.disconnect`)
#    - `brains.memory.memory_brain.memory_brain` (`.connect_to_database()`)
#    - `GET /` & `/ws/jarvis/{device_id}` endpoints + "AR PATEL STUDIO From India" identity.
# 2. Replaces deprecated `@app.on_event("startup")` with modern FastAPI `lifespan`
#    (fault-isolated DB boot + verified status log + graceful pool shutdown).
# 3. Adds Render `HEAD /` & `GET`/`HEAD /health` probes, proxy-aware rate limiter,
#    spec-compliant CORS, constant-time API key auth, and socket-identity race-safe WSS cleanup.
# 4. Security & Log Hygiene: Silences `httpx`/`httpcore`/`urllib3` INFO logs and
#    redacts accidental query keys, Bearer tokens, and Postgres URIs from error logs.
# ==============================================================================

import os
import re
import hmac
import time
import inspect
import logging
import asyncio
import datetime
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from api.gateway_wss import gateway_manager
from brains.memory.memory_brain import memory_brain  # 🚀 NAYA IMPORT

# ⚡ AR PATEL STUDIO - LOGGING CONFIGURATION (Zero-Leak Production Hygiene)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("JarvisOmniCloud")

# Silence verbose outbound HTTP loggers across all loaded brain modules
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)

load_dotenv()

START_TIME = time.time()

# Multi-Env Master Auth Keys (Matches Render 1, Render 2, Render 3 & Android seamlessly)
VALID_AUTH_KEYS: List[str] = [
    k for k in dict.fromkeys((
        (os.getenv("ROUTER_API_KEY") or "").strip(),
        (os.getenv("SAARTHI_API_KEY") or "").strip(),
        (os.getenv("SAARTHI_SERVER_KEY") or "").strip(),
    ))
    if k
]
AUTH_ENABLED = bool(VALID_AUTH_KEYS)

RATE_LIMIT_WINDOW = 60
RATE_LIMIT_MAX_REQUESTS = 60
RATE_LIMIT_EXEMPT_PATHS = {"/", "/health"}
_request_log = defaultdict(deque)


def _redact_secrets(text: str) -> str:
    """Masks accidental query keys, Bearer tokens, or Postgres URI credentials before logging."""
    cleaned = re.sub(r"([?&](?:key|api_key|token)=)[^&\s'\"]+", r"\1***", str(text or ""), flags=re.IGNORECASE)
    cleaned = re.sub(r"(Bearer\s+)[A-Za-z0-9._\-]+", r"\1***", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"://([^:/\s]+):([^@/\s]+)@", r"://\1:***@", cleaned)
    cleaned = re.sub(r"\b(pcsk_[A-Za-z0-9_\-]+)\b", "pcsk_***", cleaned)
    return cleaned


def _verify_token_constant_time(candidate: str) -> bool:
    if not AUTH_ENABLED:
        return True
    clean = (candidate or "").strip()
    if not clean:
        return False
    return any(hmac.compare_digest(clean, valid) for valid in VALID_AUTH_KEYS)


async def _maybe_await(result: Any) -> Any:
    if inspect.isawaitable(result):
        return await result
    return result


# ==============================================================================
# 🔄 LIFESPAN & BACKGROUND MAINTENANCE (Replaces Deprecated @app.on_event)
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


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info(
        f"🚀 Jarvis Omni-Cloud Engine (Mark 53.2 • AR PATEL STUDIO From India) Starting... "
        f"(AuthEnabled={AUTH_ENABLED})"
    )
    if not AUTH_ENABLED:
        logger.warning("⚠️ No SAARTHI_API_KEY / ROUTER_API_KEY set — running in open dev mode.")

    # 🚀 CONNECT TO NEON POSTGRESQL ON BOOT (Fault-isolated so server always binds $PORT)
    try:
        conn_result = await _maybe_await(memory_brain.connect_to_database())
        db_ready = bool(
            conn_result is True
            or getattr(memory_brain, "pool", None) is not None
            or getattr(memory_brain, "is_connected", False)
        )
        if db_ready:
            logger.info("🟢 Neon PostgreSQL Memory Brain Connected!")
        else:
            logger.warning("⚠️ Neon PostgreSQL not connected at boot — Memory Brain running in fallback mode.")
    except Exception as db_err:
        logger.error(f"🔴 Neon PostgreSQL Boot Connection Warning: {_redact_secrets(str(db_err))}")

    rate_task = asyncio.create_task(_cleanup_rate_limiter_loop())
    try:
        yield
    finally:
        rate_task.cancel()
        for close_method in ("close_database", "disconnect", "close"):
            fn = getattr(memory_brain, close_method, None)
            if callable(fn):
                try:
                    await _maybe_await(fn())
                    logger.info("🔴 Neon PostgreSQL Memory Brain pool closed cleanly.")
                except Exception:
                    pass
                break


app = FastAPI(
    title="Jarvis Omni-Cloud API",
    description="Universal Cloud Brain & Multi-Device WSS Gateway — AR PATEL STUDIO From India",
    version="53.2.0",
    lifespan=lifespan,
)

# Spec-Compliant CORS Setup (Preserves "*" default safely without invalid credentials flag)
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
        return JSONResponse(status_code=429, content={"error": "Rate limit exceeded."})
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
    logger.error(f"💀 Unhandled Omni-Cloud Exception: {_redact_secrets(str(exc))}")
    return JSONResponse(status_code=500, content={"error": "Internal server error boss."})


# ==============================================================================
# 📦 PYDANTIC MODELS FOR REST DISPATCH BRIDGE
# ==============================================================================
class RestDispatchReq(BaseModel):
    target_device_id: str = Field(..., min_length=1)
    payload: Dict[str, Any] = Field(default_factory=dict)


# ==============================================================================
# 🟢 RENDER HEALTH CHECK & DIAGNOSTIC ENDPOINTS (Supports GET & HEAD)
# ==============================================================================
@app.api_route("/", methods=["GET", "HEAD"])
async def health_check():
    return {
        "status": "ONLINE",
        "engine": "Jarvis Omni-Cloud Master Router",
        "version": "53.2.0",
        "developer": "AR PATEL STUDIO From India",
        "uptime_sec": int(time.time() - START_TIME),
    }


@app.api_route("/health", methods=["GET", "HEAD"])
async def detailed_health_check():
    db_connected = bool(getattr(memory_brain, "pool", None) or getattr(memory_brain, "conn", None) or getattr(memory_brain, "is_connected", False))
    active_map = getattr(gateway_manager, "active_connections", {})
    active_count = len(active_map) if isinstance(active_map, dict) else 0
    return {
        "status": "ok",
        "engine": "Jarvis Omni-Cloud Master Router",
        "version": "53.2.0",
        "developer": "AR PATEL STUDIO From India",
        "uptime_sec": int(time.time() - START_TIME),
        "neon_db_connected": db_connected,
        "active_devices": active_count,
        "auth_enabled": AUTH_ENABLED,
    }


@app.get("/api/devices", dependencies=[Depends(verify_api_key)])
async def list_connected_devices():
    active_map = getattr(gateway_manager, "active_connections", {})
    device_ids = list(active_map.keys()) if isinstance(active_map, dict) else []
    return {"active_count": len(device_ids), "devices": device_ids}


@app.post("/api/dispatch", dependencies=[Depends(verify_api_key)])
async def dispatch_to_gateway_device(req: RestDispatchReq):
    target = req.target_device_id.strip()
    envelope = {
        "status": "DISPATCHED",
        "source": "REST_API",
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        **req.payload,
    }
    if target.upper() == "ALL" and hasattr(gateway_manager, "broadcast"):
        await _maybe_await(gateway_manager.broadcast(envelope))
        return {"success": True, "mode": "BROADCAST"}

    for send_fn_name in ("send_to_device", "send_personal_message", "send_json"):
        send_fn = getattr(gateway_manager, send_fn_name, None)
        if callable(send_fn):
            await _maybe_await(send_fn(envelope, target))
            return {"success": True, "target_device_id": target}

    raise HTTPException(status_code=501, detail="Gateway manager does not expose a direct send method")


# ==============================================================================
# ⚡ THE REAL-TIME WEBSOCKET GATEWAY (100% Preserved Signature + Auth & Crash Guard)
# ==============================================================================
@app.websocket("/ws/jarvis/{device_id}")
async def websocket_endpoint(websocket: WebSocket, device_id: str):
    clean_device_id = re.sub(r"[^a-zA-Z0-9_.:-]", "", (device_id or "").strip())[:64]
    if not clean_device_id:
        await websocket.close(code=1008, reason="Invalid device_id")
        return

    # Verify token via `?token=...`, `x-api-key`, or `Authorization: Bearer` before accepting socket
    if AUTH_ENABLED:
        query_token = (websocket.query_params.get("token") or "").strip()
        header_key = (websocket.headers.get("x-api-key") or "").strip()
        auth_hdr = (websocket.headers.get("authorization") or "").strip()
        if not header_key and auth_hdr.lower().startswith("bearer "):
            header_key = auth_hdr[7:].strip()

        if not _verify_token_constant_time(query_token or header_key):
            await websocket.close(code=1008, reason="Unauthorized token")
            return

    connected = False
    try:
        await gateway_manager.connect(websocket, clean_device_id)
        connected = True
        while True:
            # Wait for message from Device (Phone/PC/TV)
            data = await websocket.receive_text()
            # Send to Gateway Manager
            await gateway_manager.handle_incoming(clean_device_id, data)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        logger.error(f"🔴 WebSocket Error ({clean_device_id}): {_redact_secrets(str(exc))}")
    finally:
        if connected:
            try:
                sig = inspect.signature(gateway_manager.disconnect)
                if "websocket" in sig.parameters:
                    await _maybe_await(gateway_manager.disconnect(clean_device_id, websocket=websocket))
                else:
                    await _maybe_await(gateway_manager.disconnect(clean_device_id))
            except Exception:
                pass


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run(app, host="0.0.0.0", port=port)
