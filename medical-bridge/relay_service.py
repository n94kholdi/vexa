"""Production multi-bot Medical relay (Vexa side).

One service accepts many concurrent bot capture websockets.  Each bot gets a single-use, random
consultation-scoped capability URL; the capability only names a local relay binding, never Medical's
stable API key or Vexa's admin key.  PCM is written to an AES-GCM encrypted SQLite journal (one per
binding), then delivered to Medical's durable record-v1 websocket from Medical's acknowledged
``next`` sample position.  Delivery retries/reconnects indefinitely; a verified final receipt removes
the journal.  A failed permanent protocol conflict keeps the encrypted spool for operator recovery.

Run with uvicorn; configuration is server-side environment only.  Logs contain numeric ids and
status classes, never capabilities, keys, meeting links or audio.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, Optional
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response

from journal import Journal

log = logging.getLogger("medical_relay")


class _RedactCapabilities(logging.Filter):
    """Keep capabilities out of the ASGI server's access log too."""

    _pattern = re.compile(r"(/spool/)[^?\s\"']+")

    def filter(self, record):
        try:
            if isinstance(record.msg, str):
                record.msg = self._pattern.sub(r"\1[redacted]", record.msg)
            if isinstance(record.args, tuple):
                record.args = tuple(self._pattern.sub(r"\1[redacted]", a) if isinstance(a, str) else a
                                    for a in record.args)
            elif isinstance(record.args, dict):
                record.args = {k: (self._pattern.sub(r"\1[redacted]", v) if isinstance(v, str) else v)
                               for k, v in record.args.items()}
        except Exception:  # noqa: BLE001
            pass
        return True


for _name in ("uvicorn", "uvicorn.access", "uvicorn.error"):
    logging.getLogger(_name).addFilter(_RedactCapabilities())

CID_RE = re.compile(r"^[0-9]{8}-[0-9]{6}(?:-\d+)?$")
GEN_RE = re.compile(r"^[a-f0-9]{32}$")
WARNINGS = {"gap", "clock", "late", "worker", "track", "loss", "concealed", "unknown", "queue", "stall", "interrupted"}


@dataclass
class Settings:
    spool: Path
    bindings_db: Path
    master_key: bytes
    admin_key: str
    medical_api_url: str
    medical_stream_base: str
    medical_api_key: str
    public_base_url: str
    max_concurrency: int = 16
    binding_ttl_seconds: int = 600
    retention_hours: int = 24
    quota_bytes: int = 4 * 3600 * 32000
    retry_max_attempts: int = 0          # 0 = retry forever while the service runs
    retry_base_seconds: float = 0.5
    retry_cap_seconds: float = 30.0

    @classmethod
    def from_env(cls, overrides: dict | None = None) -> "Settings":
        env = os.environ
        raw_key = env.get("VEXA_SPOOL_KEY", "").strip()
        try:
            master = bytes.fromhex(raw_key)
        except ValueError:
            master = b""
        if len(master) != 32:
            raise ValueError("VEXA_SPOOL_KEY must be 32 random bytes encoded as hex (64 chars)")
        admin_key = env.get("VEXA_MEDICAL_RELAY_ADMIN_KEY", "").strip()
        if len(admin_key) < 16:
            raise ValueError("VEXA_MEDICAL_RELAY_ADMIN_KEY must be set (at least 16 characters)")
        api_url = _safe_url(env.get("MEDICAL_API_URL", ""), {"https"}, "MEDICAL_API_URL")
        stream = _safe_url(env.get("MEDICAL_STREAM_BASE", ""), {"wss"}, "MEDICAL_STREAM_BASE")
        api_key = env.get("MEDICAL_API_KEY", "").strip()
        if not api_key:
            raise ValueError("MEDICAL_API_KEY must be set")
        spool = Path(env.get("SPOOL_DIR", env.get("SPOOL", "/spool")))
        db = spool / "bindings.sqlite"
        public = env.get("VEXA_MEDICAL_RELAY_PUBLIC_URL", "").strip() or f"ws://{env.get('BIND', '127.0.0.1')}:{env.get('PORT', '8765')}"
        allow_plain = env.get("VEXA_MEDICAL_ALLOW_HTTP", "").strip().lower() in ("1", "true", "yes", "on")
        _safe_url(public, {"ws", "wss"}, "VEXA_MEDICAL_RELAY_PUBLIC_URL", allow_plain=allow_plain)
        values = dict(
            spool=spool, bindings_db=db, master_key=master, admin_key=admin_key,
            medical_api_url=api_url, medical_stream_base=stream, medical_api_key=api_key,
            public_base_url=public.rstrip("/"),
            max_concurrency=int(env.get("VEXA_MEDICAL_MAX_CONCURRENCY", "16")),
            binding_ttl_seconds=int(env.get("VEXA_MEDICAL_BINDING_TTL_SECONDS", "600")),
            retention_hours=int(env.get("VEXA_MEDICAL_SPOOL_RETENTION_HOURS", "24")),
            quota_bytes=int(env.get("VEXA_MEDICAL_SPOOL_QUOTA_BYTES", str(4 * 3600 * 32000))),
            retry_max_attempts=int(env.get("VEXA_MEDICAL_RETRY_MAX_ATTEMPTS", "0")),
            retry_base_seconds=float(env.get("VEXA_MEDICAL_RETRY_BASE_SECONDS", "0.5")),
            retry_cap_seconds=float(env.get("VEXA_MEDICAL_RETRY_CAP_SECONDS", "30")),
        )
        if overrides:
            values.update(overrides)
        return cls(**values)


def _safe_url(raw: str, schemes: set[str], what: str, allow_plain: bool = False) -> str:
    raw = (raw or "").strip().rstrip("/")
    if not raw:
        raise ValueError(f"{what} is not configured")
    u = urlsplit(raw)
    if not u.hostname or u.username or u.password:
        raise ValueError(f"{what} is not a valid URL")
    local = u.hostname in ("localhost", "127.0.0.1", "::1", "host.docker.internal")
    plain = {"https": "http", "wss": "ws"}
    allowed = set(schemes)
    if local or allow_plain:
        allowed |= {plain.get(s, s) for s in schemes}
    if u.scheme not in allowed:
        raise ValueError(f"{what} must use {', '.join(sorted(schemes))} outside loopback")
    return raw


def derive_key(master: bytes, cid: str, generation: str) -> bytes:
    return hmac.new(master, f"vexa-medical-spool-v1:{cid}:{generation}".encode("ascii"), hashlib.sha256).digest()


def _token_hash(cap: str) -> str:
    return hashlib.sha256(cap.encode("ascii")).hexdigest()


class BindingStore:
    def __init__(self, path: Path, spool: Path):
        self.path = path
        self.spool = spool
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=10000")
        with self.db:
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS bindings ("
                "id TEXT PRIMARY KEY, token_hash TEXT NOT NULL UNIQUE, cid TEXT NOT NULL, "
                "generation TEXT NOT NULL, journal TEXT NOT NULL, state TEXT NOT NULL, "
                "created_at REAL NOT NULL, updated_at REAL NOT NULL, last_error TEXT)")
            self.db.execute("CREATE INDEX IF NOT EXISTS bindings_cid ON bindings (cid, generation)")

    def close(self) -> None:
        self.db.close()

    def _row(self, row) -> dict | None:
        return dict(row) if row is not None else None

    def create(self, cid: str, generation: str, cap: str, journal: str, max_concurrency: int, ttl_seconds: int = 600) -> dict:
        now = time.time()
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            stale_rows = self.db.execute(
                "SELECT id, journal FROM bindings WHERE state='waiting' AND created_at < ?",
                (now - ttl_seconds,),
            ).fetchall()
            for srow in stale_rows:
                self.db.execute("DELETE FROM bindings WHERE id=?", (srow["id"],))
                try:
                    (self.spool / srow["journal"]).unlink(missing_ok=True)
                except OSError:
                    pass
            active = self.db.execute(
                "SELECT COUNT(*) FROM bindings WHERE state IN ('waiting','active','captured','delivering')").fetchone()[0]
            old = self.db.execute("SELECT * FROM bindings WHERE cid=? AND generation=?",
                                  (cid, generation)).fetchone()
            if old is not None:
                old = dict(old)
                if old["state"] == "waiting":
                    self.db.execute("DELETE FROM bindings WHERE id=?", (old["id"],))
                    try:
                        (self.spool / old["journal"]).unlink(missing_ok=True)
                    except OSError:
                        pass
                    active -= 1
                else:
                    self.db.rollback()
                    raise HTTPException(409, "a recording capability is already active for this consultation/generation")
            if active >= max_concurrency:
                self.db.rollback()
                raise HTTPException(429, "relay concurrency limit reached")
            bid = "b_" + secrets.token_hex(12)
            self.db.execute(
                "INSERT INTO bindings (id, token_hash, cid, generation, journal, state, created_at, updated_at, last_error) "
                "VALUES (?,?,?,?,?,?,?,?,NULL)",
                (bid, _token_hash(cap), cid, generation, journal, "waiting", now, now))
        return self.get(bid)

    def get(self, bid: str) -> dict | None:
        return self._row(self.db.execute("SELECT * FROM bindings WHERE id=?", (bid,)).fetchone())

    def by_cap(self, cap: str) -> dict | None:
        return self._row(self.db.execute("SELECT * FROM bindings WHERE token_hash=?",
                                         (_token_hash(cap),)).fetchone())

    def list(self) -> list[dict]:
        return [dict(r) for r in self.db.execute("SELECT * FROM bindings ORDER BY created_at")]

    def transition(self, bid: str, from_states: tuple[str, ...], to_state: str, error: str | None = None) -> bool:
        marks = ",".join("?" for _ in from_states)
        with self.db:
            updated = self.db.execute(
                f"UPDATE bindings SET state=?, updated_at=?, last_error=? WHERE id=? AND state IN ({marks})",
                (to_state, time.time(), error, bid, *from_states)).rowcount
        return updated == 1

    def set_error(self, bid: str, error: str | None) -> None:
        with self.db:
            self.db.execute("UPDATE bindings SET last_error=?, updated_at=? WHERE id=?",
                            (error, time.time(), bid))

    def remove(self, bid: str) -> None:
        with self.db:
            self.db.execute("DELETE FROM bindings WHERE id=?", (bid,))


@dataclass
class DeliveryResult:
    ok: bool
    permanent: bool = False
    error: str | None = None


class Relay:
    """Core relay logic, testable without the ASGI app."""

    def __init__(self, settings: Settings, deliver_fn: Optional[Callable[[dict, Path, bytes], Awaitable[DeliveryResult]]] = None):
        if os.name == "posix":
            os.umask(0o077)
        self.s = settings
        self.s.spool.mkdir(parents=True, exist_ok=True)
        if os.name == "posix":
            try:
                os.chmod(self.s.spool, 0o700)
            except OSError:
                pass
        self.store = BindingStore(self.s.bindings_db, self.s.spool)
        self.deliver_fn = deliver_fn or self.deliver_to_medical
        self.tasks: dict[str, asyncio.Task] = {}
        self._stop = asyncio.Event()
        self._locks: dict[str, asyncio.Lock] = {}

    def _lock(self, bid: str) -> asyncio.Lock:
        return self._locks.setdefault(bid, asyncio.Lock())

    def _derive(self, binding: dict) -> bytes:
        return derive_key(self.s.master_key, binding["cid"], binding["generation"])

    def _journal_path(self, binding: dict) -> Path:
        return self.s.spool / binding["journal"]

    def create_binding(self, cid: str, generation: str) -> dict:
        if not isinstance(cid, str) or not CID_RE.match(cid):
            raise HTTPException(422, "invalid consultation_id")
        if not isinstance(generation, str) or not GEN_RE.match(generation):
            raise HTTPException(422, "invalid generation")
        cap = secrets.token_urlsafe(32)
        journal = f"{cid}-{generation}.sqlite"
        row = self.store.create(cid, generation, cap, journal, self.s.max_concurrency, self.s.binding_ttl_seconds)
        return {"binding_id": row["id"], "capability_url": f"{self.s.public_base_url}/spool/{cap}",
                "consultation_id": cid, "generation": generation,
                "expires_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(row["created_at"] + self.s.binding_ttl_seconds))}

    def release_binding(self, bid: str) -> None:
        row = self.store.get(bid)
        if row is None:
            raise HTTPException(404, "binding not found")
        if row["state"] == "waiting":
            self.store.remove(bid)
            self._journal_path(row).unlink(missing_ok=True)
            return
        if row["state"] == "active":
            raise HTTPException(409, "binding is active")
        self.store.remove(bid)
        self._journal_path(row).unlink(missing_ok=True)

    def recover_binding(self, bid: str) -> None:
        row = self.store.get(bid)
        if row is None:
            raise HTTPException(404, "binding not found")
        if row["state"] not in ("captured", "delivering", "failed"):
            raise HTTPException(409, "binding is not recoverable")
        if row["state"] == "failed":
            self.store.transition(bid, ("failed",), "captured")
        self.schedule_delivery(bid)

    def schedule_delivery(self, bid: str) -> None:
        old = self.tasks.get(bid)
        if old is not None and not old.done():
            return
        task = asyncio.get_running_loop().create_task(self._deliver_loop(bid))
        self.tasks[bid] = task
        task.add_done_callback(lambda t: self.tasks.pop(bid, None) if self.tasks.get(bid) is t else None)

    async def accept_bot(self, ws: WebSocket, cap: str) -> None:
        binding = self.store.by_cap(cap)
        if binding is None:
            await ws.close(code=1008)
            return
        if not self.store.transition(binding["id"], ("waiting",), "active"):
            await ws.close(code=1008)
            return
        bid = binding["id"]
        path = self._journal_path(binding)
        journal = None
        try:
            if os.name == "posix":
                try:
                    os.chmod(path, 0o600)
                except OSError:
                    pass
            journal = Journal(path, self._derive(binding), binding["cid"], binding["generation"], quota=self.s.quota_bytes)
            await ws.accept()
            try:
                first = json.loads(await asyncio.wait_for(ws.receive_text(), 10))
            except Exception:
                await ws.close(code=1008)
                return
            if first != {"type": "start"}:
                await ws.close(code=1008)
                return
            await ws.send_text('{"type":"started"}')
            while True:
                frame = await asyncio.wait_for(ws.receive(), 40)
                if frame.get("type") == "websocket.disconnect":
                    raise ConnectionError("capture disconnected")
                if frame.get("bytes") is not None and frame.get("text") is None:
                    data = frame["bytes"]
                    journal.append(data)
                elif frame.get("text") is not None:
                    msg = json.loads(frame["text"])
                    if not isinstance(msg, dict) or msg.get("type") != "stop" or not journal.size:
                        raise ValueError("invalid stop")
                    warnings = msg.get("warnings")
                    if not isinstance(warnings, list) or not all(isinstance(w, str) and w in WARNINGS for w in warnings):
                        raise ValueError("invalid warnings")
                    if "unknown" not in warnings:
                        warnings = [*warnings, "unknown"]
                    journal.stop(warnings, msg.get("observations"))
                    await ws.send_text('{"type":"committed"}')
                    break
            self.store.transition(bid, ("active",), "captured")
        except Exception as exc:  # noqa: BLE001
            log.warning("capture interrupted binding=%s error=%s", bid, type(exc).__name__)
            try:
                if journal is not None and not journal.end and journal.size:
                    journal.stop(["interrupted", "unknown"])
                    self.store.transition(bid, ("active",), "captured")
                else:
                    self.store.transition(bid, ("active",), "failed", type(exc).__name__)
            except Exception:  # noqa: BLE001
                pass
            try:
                await ws.close(code=1011)
            except Exception:  # noqa: BLE001
                pass
        finally:
            if journal is not None:
                journal.db.close()
            if self.store.get(bid) and self.store.get(bid)["state"] == "captured":
                self.schedule_delivery(bid)
            elif self.store.get(bid) and self.store.get(bid)["state"] == "active":
                self.store.transition(bid, ("active",), "failed", "capture_failed")

    async def _deliver_loop(self, bid: str) -> None:
        binding = self.store.get(bid)
        if binding is None:
            return
        if not self.store.transition(bid, ("captured", "delivering", "failed"), "delivering"):
            return
        try:
            path = self._journal_path(binding)
            key = self._derive(binding)
            attempts = 0
            while not self._stop.is_set():
                attempts += 1
                try:
                    result = await self.deliver_fn(binding, path, key)
                except (OSError, ConnectionError, TimeoutError, asyncio.TimeoutError) as exc:
                    result = DeliveryResult(False, False, type(exc).__name__)
                except Exception as exc:  # noqa: BLE001
                    name = type(exc).__name__
                    if name in ("WebSocketException", "InvalidStatus", "ConnectionClosed"):
                        result = DeliveryResult(False, False, name)
                    else:
                        result = DeliveryResult(False, True, name)
                if result.ok:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        pass
                    self.store.remove(bid)
                    log.info("verified delivery binding=%s", bid)
                    return
                self.store.set_error(bid, (result.error or "unknown")[:120])
                if result.permanent:
                    self.store.transition(bid, ("delivering",), "failed", result.error)
                    log.warning("permanent delivery conflict binding=%s error=%s", bid, result.error)
                    return
                if self.s.retry_max_attempts and attempts >= self.s.retry_max_attempts:
                    self.store.transition(bid, ("delivering",), "failed", "retries_exhausted")
                    log.warning("delivery retries exhausted binding=%s", bid)
                    return
                delay = min(self.s.retry_cap_seconds, self.s.retry_base_seconds * (2 ** min(attempts - 1, 10)))
                log.info("delivery pending binding=%s attempt=%d", bid, attempts)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                    return
                except asyncio.TimeoutError:
                    pass
        finally:
            pass

    async def deliver_to_medical(self, binding: dict, path: Path, key: bytes) -> DeliveryResult:
        """Connect to Medical record-v1 and replay from its acknowledged ``next`` sample position."""
        from websockets.asyncio.client import connect
        from websockets.exceptions import WebSocketException

        journal = Journal(path, key, binding["cid"], binding["generation"], quota=self.s.quota_bytes)
        try:
            if not journal.end:
                if journal.size:
                    journal.stop(["interrupted", "unknown"])
                else:
                    return DeliveryResult(False, True, "empty_spool")
            url = f"{self.s.medical_stream_base}/consultations/{binding['cid']}/stream"
            try:
                async with connect(url, additional_headers={"Authorization": "Bearer " + self.s.medical_api_key},
                                   proxy=None, open_timeout=10, close_timeout=2, max_size=65536) as ws:
                    await ws.send(json.dumps({"type": "record", "version": 1,
                                              "generation": binding["generation"],
                                              "format": "s16le-16000-mono"}))
                    row = json.loads(await asyncio.wait_for(ws.recv(), 15))
                    if row.get("type") == "error":
                        code = str(row.get("code") or "refused")
                        permanent = code in ("conflict", "not_found", "invalid_request", "unauthorized")
                        return DeliveryResult(False, permanent, f"medical_{code}")
                    if row.get("type") != "recording" or row.get("version") != 1:
                        return DeliveryResult(False, True, "protocol")
                    try:
                        i = int(row["next"])
                        samples = int(row["samples"])
                    except (KeyError, TypeError, ValueError):
                        return DeliveryResult(False, True, "protocol")
                    if i < 0 or i > len(journal.parts):
                        return DeliveryResult(False, True, "prefix_mismatch")
                    expected = journal.parts[i][0] if i < len(journal.parts) else journal.size // 2
                    if samples != expected:
                        return DeliveryResult(False, True, "prefix_mismatch")
                    while i < len(journal.parts):
                        msg = journal.chunk(i)
                        await ws.send(json.dumps(msg))
                        ack = json.loads(await asyncio.wait_for(ws.recv(), 15))
                        if (ack.get("type") != "ack" or ack.get("next") != i + 1
                                or ack.get("samples") != msg["first"] + msg["count"]):
                            return DeliveryResult(False, False, "ack_mismatch")
                        i += 1
                    end = dict(journal.end)
                    stop = {"type": "stop", "samples": end["samples"], "sha256": end["sha256"],
                            "warnings": end["warnings"]}
                    if end.get("observations"):
                        stop["observations"] = end["observations"]
                    await ws.send(json.dumps(stop))
                    receipt = json.loads(await asyncio.wait_for(ws.recv(), 30))
                    if receipt != dict(end, type="receipt"):
                        return DeliveryResult(False, True, "receipt_mismatch")
                    return DeliveryResult(True)
            except (OSError, WebSocketException, asyncio.TimeoutError, ConnectionError) as exc:
                return DeliveryResult(False, False, type(exc).__name__)
            except (TimeoutError, json.JSONDecodeError) as exc:
                return DeliveryResult(False, False, type(exc).__name__)
        finally:
            journal.db.close()

    async def startup(self) -> None:
        now = time.time()
        for row in self.store.list():
            state = row["state"]
            if state == "waiting" and now - row["created_at"] > self.s.binding_ttl_seconds:
                self.store.remove(row["id"])
                self._journal_path(row).unlink(missing_ok=True)
                continue
            if state in ("active", "captured", "delivering", "failed"):
                path = self._journal_path(row)
                if not path.exists():
                    self.store.transition(row["id"], ("active",), "failed", "missing_spool")
                    continue
                if state == "active":
                    try:
                        journal = Journal(path, self._derive(row), row["cid"], row["generation"], quota=self.s.quota_bytes)
                        try:
                            if not journal.end:
                                if journal.size:
                                    journal.stop(["interrupted", "unknown"])
                                else:
                                    self.store.transition(row["id"], ("active",), "failed", "empty_spool")
                                    continue
                        finally:
                            journal.db.close()
                    except Exception as exc:  # noqa: BLE001
                        self.store.transition(row["id"], ("active",), "failed", type(exc).__name__)
                        continue
                    self.store.transition(row["id"], ("active",), "captured")
                    state = "captured"
                if state in ("captured", "delivering"):
                    self.store.transition(row["id"], ("captured", "delivering"), "captured")
                    self.schedule_delivery(row["id"])
        self._janitor_task = asyncio.create_task(self._janitor())

    async def shutdown(self) -> None:
        self._stop.set()
        tasks = list(self.tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if getattr(self, "_janitor_task", None):
            self._janitor_task.cancel()
            await asyncio.gather(self._janitor_task, return_exceptions=True)
        self.store.close()

    async def _janitor(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=3600)
                return
            except asyncio.TimeoutError:
                pass
            now = time.time()
            for row in self.store.list():
                age_h = (now - row["created_at"]) / 3600
                if row["state"] == "waiting" and now - row["created_at"] > self.s.binding_ttl_seconds:
                    self.store.remove(row["id"])
                    self._journal_path(row).unlink(missing_ok=True)
                elif row["state"] == "failed" and age_h > self.s.retention_hours:
                    # expired failed spool: remove after retention; operator recovery must happen before
                    self.store.remove(row["id"])
                    self._journal_path(row).unlink(missing_ok=True)


def create_app(settings: Optional[Settings] = None, deliver_fn=None) -> FastAPI:
    relay_holder: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        s = settings or Settings.from_env()
        relay = Relay(s, deliver_fn=deliver_fn)
        relay_holder["relay"] = relay
        app.state.relay = relay
        await relay.startup()
        try:
            yield
        finally:
            await relay.shutdown()

    app = FastAPI(title="Vexa Medical Relay", lifespan=lifespan)

    def auth(request: Request) -> None:
        relay = app.state.relay
        header = request.headers.get("authorization", "")
        scheme, _, token = header.partition(" ")
        if scheme.lower() != "bearer" or not hmac.compare_digest(token.strip(), relay.s.admin_key):
            raise HTTPException(401, "unauthorized")

    @app.get("/health")
    async def health():
        relay = app.state.relay
        rows = relay.store.list()
        counts = {}
        for r in rows:
            counts[r["state"]] = counts.get(r["state"], 0) + 1
        writable = os.access(relay.s.spool, os.W_OK)
        return {"ok": writable, "spool_writable": writable, "bindings": counts}

    @app.post("/bindings", status_code=201)
    async def create_binding(request: Request):
        auth(request)
        try:
            body = await request.json()
        except Exception:
            raise HTTPException(422, "invalid JSON")
        if not isinstance(body, dict):
            raise HTTPException(422, "body must be an object")
        data = app.state.relay.create_binding(body.get("consultation_id"), body.get("generation"))
        resp = JSONResponse(data, status_code=201)
        resp.headers["Cache-Control"] = "no-store"
        return resp

    @app.get("/bindings/{bid}")
    async def get_binding(bid: str, request: Request):
        auth(request)
        row = app.state.relay.store.get(bid)
        if row is None:
            raise HTTPException(404, "binding not found")
        return {k: row.get(k) for k in ("id", "cid", "generation", "state", "created_at", "updated_at", "last_error")}

    @app.delete("/bindings/{bid}", status_code=204)
    async def delete_binding(bid: str, request: Request):
        auth(request)
        app.state.relay.release_binding(bid)
        return Response(status_code=204)

    @app.post("/bindings/{bid}/recover")
    async def recover_binding(bid: str, request: Request):
        auth(request)
        app.state.relay.recover_binding(bid)
        return {"ok": True}

    @app.websocket("/spool/{cap}")
    async def spool(ws: WebSocket, cap: str):
        await app.state.relay.accept_bot(ws, cap)

    app.state.relay_holder = relay_holder
    return app


if __name__ == "__main__":  # pragma: no cover
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    uvicorn.run(create_app(), host=os.getenv("BIND", "127.0.0.1"), port=int(os.getenv("PORT", "8765")),
                log_level="info", access_log=False)
