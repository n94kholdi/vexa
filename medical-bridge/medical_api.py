"""Small server-side client for Medical's public API used by the manual smoke helper.

No Docker, no shared filesystem and no stable Vexa key: this calls Medical's API, which owns the
durable consultation/bot schedule and talks to Vexa with server-side credentials.  The bot receives
only the single-use relay capability issued by Vexa.
"""
from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from dotenv import dotenv_values

config = {**dotenv_values(Path(__file__).with_name(".env")), **os.environ}
BASE = config["MEDICAL_API_URL"].rstrip("/")
KEY = config["MEDICAL_API_KEY"]


def _check_base(value: str) -> str:
    parsed = urlsplit(value)
    local = parsed.hostname in ("localhost", "127.0.0.1", "host.docker.internal", "::1")
    if (not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment
            or not (parsed.scheme == "https" or (parsed.scheme == "http" and local))):
        raise ValueError("Remote Medical endpoint requires HTTPS (http is allowed only on loopback)")
    return value


_check_base(BASE)


def client() -> httpx.Client:
    return httpx.Client(headers={"Authorization": "Bearer " + KEY}, trust_env=False, timeout=30)


def request(http: httpx.Client, method: str, path: str, **kw):
    response = http.request(method, BASE + path, **kw)
    if not response.is_success:
        detail = ""
        try:
            detail = response.json().get("error", {}).get("message", "")
        except Exception:  # noqa: BLE001
            pass
        raise RuntimeError(f"Medical {method} failed ({response.status_code}){': ' + detail if detail else ''}")
    return response.json() if response.content else None


def capabilities(http: httpx.Client) -> dict:
    return request(http, "GET", "/capabilities")


def create_consultation(http: httpx.Client, generation: str, use_vexa_settings: bool = True) -> dict:
    body = {"record_generation": generation}
    if use_vexa_settings:
        body["use_vexa_settings"] = True
    else:
        body["settings"] = {"provider": "mock", "live": False, "rolling": True, "speakers": 2}
    return request(http, "POST", "/consultations", json=body)


def schedule_bot(http: httpx.Client, cid: str, generation: str, meeting_url: str, **extra) -> dict:
    return request(http, "POST", f"/consultations/{cid}/bot", json={
        "meeting_url": meeting_url, "record_generation": generation, **extra})


def get_bot(http: httpx.Client, cid: str) -> dict:
    return request(http, "GET", f"/consultations/{cid}/bot")


def cancel_bot(http: httpx.Client, cid: str) -> dict:
    return request(http, "DELETE", f"/consultations/{cid}/bot")


def get_consultation(http: httpx.Client, cid: str) -> dict:
    return request(http, "GET", f"/consultations/{cid}")
