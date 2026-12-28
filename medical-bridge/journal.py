"""One encrypted SQLite journal per recording. Keys live outside the spool."""
import base64
import hashlib
import json
import os
import sqlite3
import time
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class Journal:
    def __init__(self, path, key, cid, generation, quota=None):
        if len(key) != 32:
            raise ValueError("missing spool key")
        self.key = AESGCM(key)
        self.binding = f"{cid}/{generation}/".encode()
        self.generation = generation
        self.quota = quota
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS frames (i INTEGER PRIMARY KEY, payload BLOB)")
        self.parts = []
        self.end = None
        self.size = 0
        self.hash = hashlib.sha256()
        try:
            self._read()
        except BaseException:
            self.db.close()
            raise

    def _read(self):
        for i, payload in self.db.execute("SELECT * FROM frames ORDER BY i"):
            if i != len(self.parts) or self.end:
                raise ValueError("journal discontinuity")
            data = self.key.decrypt(payload[:12], payload[12:], self.binding+str(i).encode())
            self._apply(data)

    def _apply(self, data):
        if data[:1] == b"s":
            self.end = json.loads(data[1:])
            if self.end["sha256"] != self.hash.hexdigest() or self.end["samples"]*2 != self.size:
                raise ValueError("invalid journal tail")
            return
        ms = int.from_bytes(data[1:9], "big")
        pcm = data[9:]
        self.parts.append((self.size//2, ms))
        self.hash.update(pcm)
        self.size += len(pcm)

    def _save(self, data):
        if self.end:
            raise ValueError("already stopped")
        i = len(self.parts)
        nonce = os.urandom(12)
        payload = nonce + self.key.encrypt(nonce, data, self.binding+str(i).encode())
        with self.db:
            self.db.execute("INSERT INTO frames VALUES (?,?)", (i, payload))
        self._apply(data)

    def append(self, pcm):
        if (not 0 < len(pcm) <= 32000 or len(pcm)%2
                or (self.quota is not None and self.size + len(pcm) > self.quota)):
            raise ValueError("invalid chunk or quota exceeded")
        self._save(b"p"+(time.monotonic_ns()//1000000).to_bytes(8, "big")+pcm)

    def stop(self, warnings, observations=None):
        allowed = {"gap","clock","late","worker","track","loss","concealed","unknown","queue","stall","interrupted"}
        if not isinstance(warnings,list) or not all(isinstance(w,str) and w in allowed for w in warnings):
            raise ValueError("invalid warning")
        if observations is not None:
            if not isinstance(observations,list) or len(observations)>128:
                raise ValueError("invalid observations")
            for event in observations:
                if not (isinstance(event,list) and len(event)==3 and event[0] in warnings
                        and type(event[1]) is int and 0 <= event[1] <= self.size//2
                        and type(event[2]) is int and 0 <= event[2] <= 2147483647):
                    raise ValueError("invalid observation")
        msg = dict(type="stop", samples=self.size//2, sha256=self.hash.hexdigest(), warnings=sorted(set(warnings)))
        if observations:
            msg["observations"] = observations
        self._save(b"s"+json.dumps(msg).encode())

    def chunk(self, i):
        # Read one authenticated block at a time instead of retaining the whole PCM in RAM.
        start, ms = self.parts[i]
        payload, = self.db.execute("SELECT payload FROM frames WHERE i=?", (i,)).fetchone()
        frame = self.key.decrypt(payload[:12], payload[12:], self.binding+str(i).encode())
        data = frame[9:]
        return dict(type="chunk", index=i, first=start, time_ms=ms, count=len(data)//2,
                    sha256=hashlib.sha256(data).hexdigest(), pcm=base64.b64encode(data).decode())
