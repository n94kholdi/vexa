"""Vexa-side client for the Medical public API. No local access to Medical data."""
from contextlib import contextmanager
import os
import json
import secrets
import subprocess
from pathlib import Path
import time
from urllib.parse import urlsplit

import httpx
from dotenv import dotenv_values

config = {**dotenv_values(Path(__file__).with_name(".env")), **os.environ}
BASE = config["MEDICAL_API_URL"].rstrip("/")
STREAM = config["MEDICAL_STREAM_BASE"].rstrip("/")
for value, secure, plain in [(BASE, "https", "http"), (STREAM, "wss", "ws")]:
    parsed = urlsplit(value)
    if not parsed.hostname or parsed.username or parsed.query or parsed.fragment or not (
        parsed.scheme == secure or
        (parsed.scheme == plain and parsed.hostname in {"localhost", "127.0.0.1", "host.docker.internal"})
    ):
        raise ValueError("Remote Medical endpoints require HTTPS and WSS")

def launch(cid, generation, recover=False):
    key = os.environ.get("VEXA_SPOOL_KEY", "")
    if len(bytes.fromhex(key)) != 32:
        raise RuntimeError("configure VEXA_SPOOL_KEY before recording")
    name = "medical-relay-"+generation
    cap = secrets.token_hex(32)
    cfg = dict(cid=cid, generation=generation, key=key, base=STREAM, api=config["MEDICAL_API_KEY"],
               cap=cap, recover=recover)
    command = ["docker","run","--rm","-i","--name",name,"--network","medvexadev_bots",
               "--mount","type=volume,source=vexa-private-spool,target=/spool",
               "--read-only","--cap-drop=ALL","medvexa-relay:medical"]
    # Detached lifetime from the bot. Only stdin receives secrets.
    proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    proc.stdin.write((json.dumps(cfg)+"\n").encode())
    proc.stdin.close()
    if recover:
        if proc.wait(timeout=300):
            raise RuntimeError("relay recovery failed")
        return
    if proc.stdout.readline().strip() != b"relay ready":
        raise RuntimeError("relay unavailable")
    print("Replay binding", cid, generation, flush=True)
    return "ws://"+name+":8765/spool/"+cap, proc


@contextmanager
def consultation(real):
    with httpx.Client(headers={"Authorization": "Bearer " + config["MEDICAL_API_KEY"]},
                      trust_env=False, timeout=30) as client:
        def request(method, path, **kw):
            response = client.request(method, BASE + path, **kw)
            if response.status_code == 409 and real and path == "/consultations":
                raise RuntimeError("Open Medical as admin and select Settings > Use these settings for Vexa.")
            if not response.is_success:
                raise RuntimeError(f"Medical {method} failed ({response.status_code})")
            return response.json() if response.content else None

        if 1 not in request("GET", "/capabilities").get("record_versions", []):
            raise RuntimeError("Medical recording protocol v1 is unavailable")
        generation = secrets.token_hex(16)
        body = ({"use_vexa_settings": True} if real else
                {"settings": dict(provider="mock", live=False, rolling=True, speakers=2)})
        body["record_generation"] = generation
        row = request("POST", "/consultations", json=body)
        path = "/consultations/" + row["id"]
        def state():
            if relay and relay.poll() not in (None, 0):
                raise RuntimeError("relay failed; check the private spool and replay binding")
            return request("GET", path)
        relay = None
        try:
            choices = row["settings"]
            if real and "auto_final" not in choices:
                raise RuntimeError("Medical must support saved Vexa settings. No bot was started.")
            print("Final", choices["models"]["final"], "cleanup", choices["models"]["cleanup"],
                  "rolling", choices["rolling"], "preview", choices["live"], flush=True)
            stream, relay = launch(row["id"], generation)
            print("Medical consultation", row["id"], flush=True)
            yield stream, state
        finally:
            # Only discard our synthetic checks or a newly created, unused consultation.
            result = request("GET", path)
            if relay is None and not result["has_audio"] and not result["integrity"].get("samples"):
                request("DELETE", path)
            elif not real and result["status"] == "transcribed" and relay and relay.poll() == 0:
                request("DELETE", path)

def finish(state):
    for _ in range(150):
        row = state()
        info = row.get("integrity") or {}
        if info.get("delivery") == "verified" and info.get("blocked") and row["status"] != "recording":
            print("Recording requires review:", info["source"], info["warnings"], flush=True)
        if row["status"] == "transcribed" and row["has_audio"] and row["transcript_ready"]:
            print("Medical Saved Sessions", row["id"], flush=True)
            return
        if row["has_audio"] and row["settings"].get("auto_final") is False and info.get("delivery") == "verified" and row["status"] != "recording":
            print("Recording saved without automatic final pass", row["id"], flush=True)
            return
        if row["status"] == "failed":
            raise RuntimeError("Medical did not produce a transcript: " + row["status"])
        time.sleep(2)
    raise TimeoutError("Check Medical for final status. No recording was resubmitted.")
