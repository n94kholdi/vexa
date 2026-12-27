"""One private Vexa relay per bot. Read credentials once from stdin. Never log frames."""
import asyncio
import json
import logging
import os
from pathlib import Path
import re
import secrets
import sys
from urllib.parse import urlsplit

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import WebSocketException
from journal import Journal


async def exchange(ws, msg):
    await ws.send(json.dumps(msg))
    row = json.loads(await asyncio.wait_for(ws.recv(), 15))
    if row.get("type") == "error":
        raise RuntimeError(row.get("code", "refused"))
    return row


async def replay(j, url, key):
    # The stable service credential stays in this process. Reauthorize every socket.
    async with connect(url, additional_headers={"Authorization":"Bearer "+key}, proxy=None,
                       open_timeout=10, close_timeout=2) as ws:
        row = await exchange(ws, dict(type="record", version=1, generation=j.generation,
                                      format="s16le-16000-mono"))
        if row.get("type") != "recording" or row.get("version") != 1:
            raise ValueError("protocol")
        i = row["next"]
        if not 0 <= i <= len(j.parts) or row["samples"] != (j.size//2 if i == len(j.parts) else j.parts[i][0]):
            raise ValueError("prefix mismatch")
        while True:
            if i < len(j.parts):
                msg = j.chunk(i)
                row = await exchange(ws, msg)
                if row.get("type") != "ack" or row["next"] != i+1 or row["samples"] != msg["first"]+msg["count"]:
                    raise ValueError("ack mismatch")
                i += 1
            elif j.end:
                row = await exchange(ws, j.end)
                if row != dict(j.end, type="receipt"):
                    raise ValueError("receipt mismatch")
                return
            else:
                await asyncio.sleep(.05)


async def deliver(j, url, key):
    for attempt in range(12):
        try:
            return await replay(j, url, key)
        except (OSError, WebSocketException, RuntimeError) as e:
            print("delivery pending", type(e).__name__, flush=True)
            await asyncio.sleep(min(10, .25*2**attempt))
    raise RuntimeError("delivery retries exhausted")


async def run(cfg):
    os.umask(0o077)
    cid, gen = cfg["cid"], cfg["generation"]
    if not re.fullmatch(r"[0-9]{8}-[0-9]{6}(?:-\d+)?", cid) or not re.fullmatch("[a-f0-9]{32}", gen):
        raise ValueError("invalid binding")
    base = cfg["base"]
    parsed = urlsplit(base)
    if parsed.scheme != "wss" and not (parsed.scheme=="ws" and parsed.hostname in
                                      {"127.0.0.1","localhost","host.docker.internal"}):
        raise ValueError("unsafe destination")
    url = base+"/consultations/"+cid+"/stream"
    path = Path(os.environ.get("SPOOL", "/spool")) / (cid+"-"+gen+".sqlite")
    if os.name == "posix" and (path.parent.stat().st_uid != os.getuid() or path.parent.stat().st_mode & 0o077):
        raise PermissionError("spool must be private")
    if path.exists() != bool(cfg.get("recover")):
        raise ValueError("unexpected spool state")
    j = Journal(path, bytes.fromhex(cfg["key"]), cid, gen)
    started = asyncio.Event()
    closed = asyncio.Event()
    finished = asyncio.Event()

    async def accept(ws):
        if started.is_set() or not secrets.compare_digest(ws.request.path, "/spool/"+cfg["cap"]):
            await ws.close(1008)
            return
        started.set()
        try:
            if json.loads(await asyncio.wait_for(ws.recv(), 10)) != {"type":"start"}:
                raise ValueError("start")
            await ws.send('{"type":"started"}')
            while True:
                data = await asyncio.wait_for(ws.recv(), 40)
                if isinstance(data, bytes):
                    j.append(data)
                else:
                    msg = json.loads(data)
                    if msg["type"] != "stop" or not j.size:
                        raise ValueError("stop")
                    warnings = msg["warnings"]
                    if "unknown" not in warnings:
                        warnings.append("unknown")
                    j.stop(warnings, msg.get("observations"))
                    await ws.send('{"type":"committed"}')
                    break
        except Exception as exc:
            print("capture interrupted", type(exc).__name__, flush=True)
        finally:
            try:
                if not j.end and j.size:
                    j.stop(["interrupted", "unknown"])
            finally:
                closed.set()

    async def send():
        try:
            await deliver(j, url, cfg["api"])
            finished.set()
        except Exception as exc:
            print("spool retained", type(exc).__name__, flush=True)

    try:
        if cfg.get("recover"):
            if not j.end:
                if not j.size:
                    raise ValueError("empty spool")
                j.stop(["interrupted", "unknown"])
            await send()
        else:
            async with serve(accept, os.environ.get("BIND","127.0.0.1"), cfg.get("port",8765),
                             max_size=32768, compression=None):
                print("relay ready", flush=True)
                await asyncio.wait_for(started.wait(), 480)
                task = asyncio.create_task(send())
                await closed.wait()  # accept() enforces an idle timeout on every frame
                if not j.end:
                    task.cancel()
                    raise ValueError("missing stop")
                await task
    finally:
        j.db.close()
    if not finished.is_set():
        raise RuntimeError("delivery pending")
    path.unlink()
    print("verified delivery", flush=True)


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    try:
        asyncio.run(run(json.loads(sys.stdin.readline())))
    except Exception as exc:
        sys.exit("relay failed: "+type(exc).__name__)
