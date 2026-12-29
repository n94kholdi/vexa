"""Medical integration bridge for Vexa bots.

When ``POST /bots`` carries ``medical_bridge: {consultation_id, generation}``, this module asks the
deployment's Medical Relay (a separate service with its own durable encrypted spool and the stable
Medical credential) for a single-use capability URL.  Only that capability URL is placed into the
bot's per-spawn workload environment (``VEXA_MEDICAL_BRIDGE``); the bot never receives Medical's
API key or a Vexa admin key.  The relay completion is tied to a signed webhook from Vexa to Medical
(configured by the operator environment, never by the caller body).
"""
from __future__ import annotations

import json
import logging
import os
import re
from urllib.parse import urlsplit

import httpx

log = logging.getLogger(__name__)

CID_RE = re.compile(r"^[0-9]{8}-[0-9]{6}(?:-\d+)?$")
GEN_RE = re.compile(r"^[a-f0-9]{32}$")
TIMEOUT = 10.0


class MedicalBridgeRefused(RuntimeError):
    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def validate_request(raw) -> dict | None:
    """Validate and copy the caller's medical_bridge block.  None -> absent."""
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("medical_bridge must be an object")
    unknown = sorted(set(raw) - {"consultation_id", "generation"})
    if unknown:
        raise ValueError(f"medical_bridge has unknown field(s): {', '.join(unknown)}")
    cid = raw.get("consultation_id")
    gen = raw.get("generation")
    if not isinstance(cid, str) or not CID_RE.match(cid):
        raise ValueError("medical_bridge.consultation_id is invalid")
    if not isinstance(gen, str) or not GEN_RE.match(gen):
        raise ValueError("medical_bridge.generation must be 32 lowercase hex digits")
    return {"consultation_id": cid, "generation": gen}


def _env_url(name: str, schemes: set[str], allow_http_env: str) -> str:
    raw = (os.getenv(name) or "").strip().rstrip("/")
    if not raw:
        return ""
    u = urlsplit(raw)
    if not u.hostname or u.username or u.password:
        raise ValueError(f"{name} is not a valid URL")
    local = u.hostname in ("localhost", "127.0.0.1", "::1")
    plain = {"https": "http", "wss": "ws"}
    allowed = set(schemes)
    if local or os.getenv(allow_http_env, "").strip().lower() in ("1", "true", "yes", "on"):
        allowed |= {plain.get(s, s) for s in schemes}
    if u.scheme not in allowed:
        raise ValueError(f"{name} must use {', '.join(sorted(schemes))}")
    return raw


def relay_config() -> dict | None:
    url = _env_url("VEXA_MEDICAL_RELAY_URL", {"https"}, "VEXA_MEDICAL_ALLOW_HTTP")
    key = (os.getenv("VEXA_MEDICAL_RELAY_ADMIN_KEY") or "").strip()
    if not url and not key:
        return None
    if not url or not key:
        raise ValueError("both VEXA_MEDICAL_RELAY_URL and VEXA_MEDICAL_RELAY_ADMIN_KEY are required")
    return {"url": url, "key": key}


def webhook_config() -> dict | None:
    url = _env_url("VEXA_MEDICAL_WEBHOOK_URL", {"https"}, "VEXA_MEDICAL_ALLOW_HTTP")
    secret = (os.getenv("VEXA_MEDICAL_WEBHOOK_SECRET") or "").strip()
    if not url and not secret:
        return None
    if not url or len(secret) < 16:
        raise ValueError("VEXA_MEDICAL_WEBHOOK_URL and VEXA_MEDICAL_WEBHOOK_SECRET (>=16 chars) are required")
    return {
        "url": url,
        "secret": secret,
        "events": {"meeting.status_change": True, "meeting.started": True,
                   "meeting.completed": True, "bot.failed": True},
    }


def enabled() -> bool:
    try:
        return relay_config() is not None
    except ValueError:
        return False


async def issue_binding(bridge: dict, *, transport: httpx.AsyncBaseTransport | None = None) -> dict:
    """Reserve one single-use relay capability for this consultation/generation."""
    cfg = relay_config()
    if cfg is None:
        raise MedicalBridgeRefused(503, "medical bridge relay is not configured on this deployment")
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT, trust_env=False, transport=transport,
                                     headers={"Authorization": "Bearer " + cfg["key"]}) as http:
            r = await http.post(cfg["url"] + "/bindings", json={
                "consultation_id": bridge["consultation_id"], "generation": bridge["generation"]})
    except Exception as exc:  # noqa: BLE001
        raise MedicalBridgeRefused(503, "medical bridge relay is unavailable") from None
    if r.status_code == 201:
        try:
            data = r.json()
            binding_id = data["binding_id"]
            cap_url = data["capability_url"]
        except (ValueError, KeyError, TypeError):
            raise MedicalBridgeRefused(502, "medical bridge relay returned an invalid binding") from None
        if not isinstance(binding_id, str) or not isinstance(cap_url, str) or not cap_url.startswith(("ws://", "wss://")):
            raise MedicalBridgeRefused(502, "medical bridge relay returned an invalid capability")
        allow_plain = os.getenv("VEXA_MEDICAL_ALLOW_HTTP", "").strip().lower() in ("1", "true", "yes", "on")
        if (not cap_url.startswith("wss://") and not allow_plain
                and urlsplit(cap_url).hostname not in ("localhost", "127.0.0.1", "::1")):
            raise MedicalBridgeRefused(502, "medical bridge relay capability must use wss:// outside loopback")
        return {"binding_id": binding_id, "capability_url": cap_url}
    if r.status_code in (409, 429):
        raise MedicalBridgeRefused(r.status_code, "medical bridge relay refused the binding")
    raise MedicalBridgeRefused(503, "medical bridge relay is unavailable")


async def release_binding(binding_id: str | None, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
    if not binding_id:
        return
    try:
        cfg = relay_config()
        if cfg is None:
            return
        async with httpx.AsyncClient(timeout=5.0, trust_env=False, transport=transport,
                                     headers={"Authorization": "Bearer " + cfg["key"]}) as http:
            await http.delete(cfg["url"] + "/bindings/" + binding_id)
    except Exception:  # noqa: BLE001
        log.warning("medical bridge binding release failed binding=%s", binding_id)


def bot_env(binding: dict, bridge: dict, meeting_url: str) -> dict[str, str]:
    """The per-bot environment: only the capability URL and meeting URL, never a stable key."""
    payload = {"relayUrl": binding["capability_url"], "meetingUrl": meeting_url}
    try:
        max_seconds = int(os.getenv("VEXA_MEDICAL_MAX_BOT_SECONDS", "10800"))
    except ValueError:
        max_seconds = 10800
    if max_seconds > 0:
        payload["maxDurationSeconds"] = max_seconds
    return {"VEXA_MEDICAL_BRIDGE": json.dumps(payload, separators=(",", ":"))}
