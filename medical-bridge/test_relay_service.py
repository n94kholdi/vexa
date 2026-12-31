"""Production relay: single-use capabilities, encrypted spool, ACK replay, retry/recovery."""
from __future__ import annotations

import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

import relay_service
from journal import Journal


CID = "20260101-100000"
GEN = "ab" * 16


def settings(tmp_path, **over):
    values = dict(
        spool=tmp_path / "spool", bindings_db=tmp_path / "spool" / "bindings.sqlite",
        master_key=os.urandom(32), admin_key="admin-secret-" + "x" * 12,
        medical_api_url="https://medical.test/v1", medical_stream_base="wss://medical.test/v1",
        medical_api_key="medical-stable-key", public_base_url="wss://relay.test",
        max_concurrency=4, binding_ttl_seconds=60, retention_hours=24, quota_bytes=100_000_000,
        retry_max_attempts=0, retry_base_seconds=0.02, retry_cap_seconds=0.05,
    )
    values.update(over)
    return relay_service.Settings(**values)


def auth(s):
    return {"Authorization": "Bearer " + s.admin_key}


def test_bindings_auth_concurrency_capability_and_single_use(tmp_path):
    s = settings(tmp_path, max_concurrency=1)
    delivered = []

    async def deliver(binding, path, key):
        delivered.append(dict(binding))
        return relay_service.DeliveryResult(True)

    app = relay_service.create_app(s, deliver_fn=deliver)
    with TestClient(app) as client:
        assert client.post("/bindings", json={"consultation_id": CID, "generation": GEN}).status_code == 401
        r = client.post("/bindings", headers=auth(s), json={"consultation_id": CID, "generation": GEN})
        assert r.status_code == 201, r.text
        row = r.json()
        cap = row["capability_url"].rsplit("/", 1)[-1]
        assert row["capability_url"].startswith("wss://relay.test/spool/")
        # capability is not stored in plaintext in the bindings db
        assert cap.encode() not in s.bindings_db.read_bytes()
        # concurrency cap: a second binding is refused
        other = client.post("/bindings", headers=auth(s),
                            json={"consultation_id": "20260101-100001", "generation": "cd" * 16})
        assert other.status_code == 429
        # bad ids refused
        assert client.post("/bindings", headers=auth(s),
                           json={"consultation_id": "../x", "generation": GEN}).status_code == 422
        # bot websocket: single use, encrypted capture, stop, delivery
        with client.websocket_connect("/spool/" + cap) as ws:
            ws.send_text('{"type":"start"}')
            assert json.loads(ws.receive_text()) == {"type": "started"}
            pcm = b"\x01\x02" * 16000
            for _ in range(100):          # 100 s > old 98 s pilot cap
                ws.send_bytes(pcm)
            ws.send_text(json.dumps({"type": "stop", "warnings": ["gap"],
                                     "observations": [["gap", 16000, 25]]}))
            assert json.loads(ws.receive_text()) == {"type": "committed"}
        # second use of the same capability is refused
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/spool/" + cap):
                pass
        # delivery worker removes the encrypted journal and binding after verified receipt
        deadline = time.time() + 5
        while time.time() < deadline and (s.spool / f"{CID}-{GEN}.sqlite").exists():
            time.sleep(0.05)
        assert delivered and delivered[0]["cid"] == CID
        assert not (s.spool / f"{CID}-{GEN}.sqlite").exists()
        assert client.get("/health").json()["ok"] is True


def test_retry_then_verified_removes_spool(tmp_path):
    s = settings(tmp_path)
    frames = []
    attempts = {"n": 0}

    async def deliver(binding, path, key):
        attempts["n"] += 1
        j = Journal(path, key, binding["cid"], binding["generation"])
        try:
            frames.append((j.end["samples"], j.chunk(0)["count"]))
        finally:
            j.db.close()
        if attempts["n"] < 3:
            return relay_service.DeliveryResult(False, False, "connection_down")
        return relay_service.DeliveryResult(True)

    app = relay_service.create_app(s, deliver_fn=deliver)
    with TestClient(app) as client:
        row = client.post("/bindings", headers=auth(s),
                          json={"consultation_id": CID, "generation": GEN}).json()
        cap = row["capability_url"].rsplit("/", 1)[-1]
        with client.websocket_connect("/spool/" + cap) as ws:
            ws.send_text('{"type":"start"}')
            ws.receive_text()
            ws.send_bytes(b"\x00\x01" * 8000)
            ws.send_text('{"type":"stop","warnings":[]}')
            ws.receive_text()
        deadline = time.time() + 5
        while time.time() < deadline and attempts["n"] < 3:
            time.sleep(0.05)
        assert attempts["n"] == 3
        assert frames[0] == (8000, 8000)
        assert not (s.spool / f"{CID}-{GEN}.sqlite").exists()


def test_delivery_replays_from_medical_acknowledged_position(tmp_path, monkeypatch):
    s = settings(tmp_path)
    relay = relay_service.Relay(s, deliver_fn=lambda *a: None)
    key = relay_service.derive_key(s.master_key, CID, GEN)
    path = s.spool / f"{CID}-{GEN}.sqlite"
    j = Journal(path, key, CID, GEN)
    a, b, c = b"\x01\x00" * 100, b"\x02\x00" * 50, b"\x03\x00" * 25
    j.append(a)
    j.append(b)
    j.append(c)
    j.stop(["unknown"])
    end = dict(j.end)
    j.db.close()
    # Medical already acknowledged chunk 0 (samples=100): replay must start at chunk index 1.
    received = []
    state = {"phase": 0}

    class FakeWS:
        async def send(self, text):
            msg = json.loads(text)
            received.append(msg)
        async def recv(self):
            if state["phase"] == 0:
                state["phase"] = 1
                return json.dumps({"type": "recording", "version": 1, "next": 1, "samples": 100, "sealed": False})
            last = received[-1]
            if last["type"] == "chunk":
                return json.dumps({"type": "ack", "next": last["index"] + 1,
                                   "samples": last["first"] + last["count"]})
            return json.dumps(dict(end, type="receipt"))

    @asynccontextmanager
    async def fake_connect(url, **kw):
        assert url == f"{s.medical_stream_base}/consultations/{CID}/stream"
        assert kw["additional_headers"]["Authorization"] == "Bearer medical-stable-key"
        yield FakeWS()

    monkeypatch.setattr("websockets.asyncio.client.connect", fake_connect)
    binding = {"cid": CID, "generation": GEN}
    import asyncio
    result = asyncio.run(relay.deliver_to_medical(binding, path, key))
    assert result.ok
    chunks = [m for m in received if m["type"] == "chunk"]
    assert [m["index"] for m in chunks] == [1, 2]
    assert [m["first"] for m in chunks] == [100, 150]
    assert received[0]["type"] == "record" and received[0]["generation"] == GEN
    assert received[-1]["type"] == "stop" and received[-1]["sha256"] == end["sha256"]
    # prefix mismatch is a permanent conflict and retains the spool
    state["phase"] = 0
    received.clear()
    async def bad_connect(url, **kw):
        class WS:
            async def send(self, text): pass
            async def recv(self): return json.dumps({"type": "recording", "version": 1, "next": 0, "samples": 7})
        @asynccontextmanager
        async def cm():
            yield WS()
        return cm()
    # patch connect directly with async generator contextmanager
    from contextlib import asynccontextmanager as acm
    @acm
    async def connect_bad(url, **kw):
        class WS:
            async def send(self, text): pass
            async def recv(self): return json.dumps({"type": "recording", "version": 1, "next": 0, "samples": 7})
        yield WS()
    monkeypatch.setattr("websockets.asyncio.client.connect", connect_bad)
    bad = asyncio.run(relay.deliver_to_medical(binding, path, key))
    assert not bad.ok and bad.permanent and bad.error == "prefix_mismatch"
    assert path.exists()


def test_startup_recovers_interrupted_encrypted_spool(tmp_path):
    s = settings(tmp_path)
    relay = relay_service.Relay(s, deliver_fn=lambda *a: None)
    row = relay.store.create(CID, GEN, "cap-secret", f"{CID}-{GEN}.sqlite", 4)
    key = relay_service.derive_key(s.master_key, CID, GEN)
    path = s.spool / f"{CID}-{GEN}.sqlite"
    j = Journal(path, key, CID, GEN)
    pcm = b"\x05\x00" * 4000
    j.append(pcm)
    j.db.close()
    relay.store.transition(row["id"], ("waiting",), "active")
    relay.store.close()
    seen = {}

    async def deliver(binding, p, k):
        jj = Journal(p, k, binding["cid"], binding["generation"])
        try:
            seen["warnings"] = jj.end["warnings"]
            seen["samples"] = jj.end["samples"]
            assert pcm not in p.read_bytes()
        finally:
            jj.db.close()
        return relay_service.DeliveryResult(True)

    app = relay_service.create_app(s, deliver_fn=deliver)
    with TestClient(app):
        deadline = time.time() + 5
        while time.time() < deadline and path.exists():
            time.sleep(0.05)
    assert seen == {"warnings": ["interrupted", "unknown"], "samples": 4000}
    assert not path.exists()


def test_expired_waiting_binding_is_pruned_before_concurrency_limit(tmp_path):
    from relay_service import BindingStore
    import time
    store = BindingStore(tmp_path / "bindings.sqlite", tmp_path)
    try:
        r1 = store.create("20261231-000001", "a" * 32, "cap1", "j1.sqlite", max_concurrency=1, ttl_seconds=10)
        # Age the waiting binding beyond TTL
        store.db.execute("UPDATE bindings SET created_at=? WHERE id=?", (time.time() - 30, r1["id"]))
        store.db.commit()
        r2 = store.create("20261231-000002", "b" * 32, "cap2", "j2.sqlite", max_concurrency=1, ttl_seconds=10)
        assert store.get(r1["id"]) is None
        assert store.get(r2["id"]) is not None
    finally:
        store.close()
