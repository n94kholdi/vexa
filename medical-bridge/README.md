# Medical bridge for Google Meet (Vexa side)

Optional production integration that records a Google Meet through a Vexa bot and delivers the mixed
mono audio to a separately deployed Medical service through Medical's durable record-v1 WebSocket.
There is no shared database, data directory, volume, Docker socket or container namespace between
Vexa and Medical; integration is only APIs, WSS and signed webhooks.

## Components

- **`relay_service.py`** — production multi-bot relay (FastAPI + encrypted SQLite spool). It issues
  one single-use, consultation-scoped capability URL per bot (`POST /bindings` admin API), accepts
  the bot's WSS `/spool/{capability}` capture, encrypts frames with AES-GCM using a per-binding key
  derived from `VEXA_SPOOL_KEY`, replays to Medical from Medical's acknowledged `next` sample
  position, retries/reconnects indefinitely, verifies the final receipt, and removes the journal on
  verified delivery. Failed/permanent conflicts keep the encrypted journal for operator recovery.
  It handles concurrent bots/accounts and normal meeting durations (no 98-second cap).
- **`journal.py`** — encrypted per-recording SQLite journal (AAD binds consultation/generation/index).
- **`medical.mjs`** — bot capture bridge. Reads the single-use capability from `VEXA_MEDICAL_BRIDGE`
  injected into the bot's per-spawn workload environment; it receives no Medical key or Vexa admin
  key. The old `/tmp/medical-stream.json` Docker-exec injection and fixed 98-second cap are removed.
- **Bot image overlay (`Dockerfile`)** — builds the fork's bot image with the capture hook. The
  overlay is selected by the per-bot environment at runtime, not by swapping runtime images per bot.
- **`pilot.py` / `medical_api.py`** — thin manual smoke helper over Medical's public API only. It
  does not swap Docker images, use Docker exec, or inject stream files.

## Vexa configuration

Relay service (server-side only):

| Variable | Meaning |
|---|---|
| `VEXA_SPOOL_KEY` | 32 random bytes as 64 hex chars; encrypts journals. Back up separately; losing it prevents recovery. |
| `VEXA_MEDICAL_RELAY_ADMIN_KEY` | Shared admin key for `POST /bindings` / binding management (>= 16 chars). |
| `VEXA_MEDICAL_RELAY_PUBLIC_URL` | Bot-reachable relay base URL (`wss://relay.example` off loopback; `ws://` only on loopback). |
| `MEDICAL_API_URL` | Medical public API base URL (HTTPS; `http` only on loopback). |
| `MEDICAL_STREAM_BASE` | Medical WSS stream base URL including `/v1` (`wss://medical.example/v1`). |
| `MEDICAL_API_KEY` | Stable Medical API key held only by the relay service (never injected into the bot). |
| `SPOOL_DIR` / `PORT` / `BIND` | Private spool directory (default `/spool`, owner 10002, mode 0700), listen address/port (default `127.0.0.1:8765`; compose binds internally and puts TLS in front). |
| `VEXA_MEDICAL_MAX_CONCURRENCY` | Max concurrent active/capturing/delivering bindings (default 8). |
| `VEXA_MEDICAL_BINDING_TTL_SECONDS` | Unused waiting capability expiry (default 1800). |
| `VEXA_MEDICAL_SPOOL_RETENTION_HOURS` | Failed/expired journal retention (default 24). |
| `VEXA_MEDICAL_SPOOL_QUOTA_BYTES` | Per-recording spool quota (default 4 h of 16 kHz mono PCM). |
| `VEXA_MEDICAL_RETRY_BASE_SECONDS` / `VEXA_MEDICAL_RETRY_CAP_SECONDS` | Delivery retry backoff (default 0.5 s exponential cap 30 s). |

Meeting API (server-side only):

| Variable | Meaning |
|---|---|
| `VEXA_MEDICAL_RELAY_URL` | Internal relay base URL (HTTPS, or HTTP only with `VEXA_MEDICAL_ALLOW_HTTP=1` inside a private deployment network). |
| `VEXA_MEDICAL_RELAY_ADMIN_KEY` | Same admin key as the relay. |
| `VEXA_MEDICAL_WEBHOOK_URL` | Medical signed receiver URL, e.g. `https://medical.example/v1/vexa/webhook`. |
| `VEXA_MEDICAL_WEBHOOK_SECRET` | HMAC secret shared with Medical (>= 16 chars). |
| `VEXA_MEDICAL_MAX_BOT_SECONDS` | Self-stop duration cap passed to the bot via `VEXA_MEDICAL_BRIDGE` (default 10800 = 3 h). |
| `VEXA_MEDICAL_ALLOW_HTTP=1` | Explicitly allows HTTP/WSS-less internal relay URL (tests/private network only; off loopback prefer HTTPS). |

`POST /bots` accepts an optional `medical_bridge: {"consultation_id": "...", "generation": "32hex"}`
block. Meeting-api validates it, reserves a single-use binding from the relay, stores a non-secret
binding reference on the meeting row (`medical_consultation_id` is kept for webhook mapping; the
capability URL itself is never stored), injects `VEXA_MEDICAL_BRIDGE` into the workload spec env,
and wires the signed webhook callback from operator environment (never caller input). Bot-account
selection, lifecycle, cancellation (`DELETE /bots/...`), lobby/admission timeouts and
planned-meeting auto-join remain Vexa's existing flows. Auto-join also honours a per-row
`auto_join_lead_s` and passes `data.medical_bridge` through when present.

## Build and deploy

```sh
# from the Vexa repository root
docker build -f core/meetings/services/bot/Dockerfile -t vexaai/vexa-bot:v012 .
cd medical-bridge
docker build --build-arg BOT_BASE=vexaai/vexa-bot:v012 -t medvexa-bot:medical .
docker build -f Relay.Dockerfile -t medvexa-relay:medical .
```

Configure the runtime to use the bridge bot image, run `medvexa-relay:medical` with a private
persistent volume mounted at `/spool` (or Kubernetes PVC) and a TLS reverse proxy exposing the relay
admin API to meeting-api and `/spool/` to bots (or a private mTLS network), and point meeting-api at
the relay. Never publish the admin API or spool publicly. Health checks: relay `GET /health`
(`ok`, `spool_writable`, binding counts), meeting-api `/health`, and Medical `GET /v1/health`.
Concurrency is bounded by Vexa's max-bots policy and `VEXA_MEDICAL_MAX_CONCURRENCY`; each bot needs
its own account/profile when joining authenticated. Logs contain ids/status classes only — never
capabilities, keys, meeting links or audio.

## Verification and operation

Automated tests:

```sh
# Relay: auth, single-use capability, >98 s recording, retry/recovery, ACK replay, encryption
python -m pytest -q medical-bridge/test_relay_service.py
python test_journal.py  # from medical-bridge/
# Meeting-api integration
cd core/meetings/services/meeting-api && PYTHONPATH=src:tests pytest -q tests/test_medical_bridge.py
# Bot JS unit tests (Node required)
node --test medical.test.mjs   # from medical-bridge/ after building/copying dist as needed
```

Manual synthetic Google Meet validation (only with authorization and synthetic data; no patient
data or paid services without approval):

1. Deploy Medical with `VEXA_API_URL`/`VEXA_API_KEY`/`VEXA_WEBHOOK_SECRET`, and Vexa with the relay
   and webhook env above. Verify `GET /health` on both services and `POST /bindings` auth.
2. Create a synthetic Meet and synthetic Medical consultation with `record_generation`; schedule a
   bot with lead time via Medical (`POST /v1/consultations/{id}/bot`) or the helper
   `python pilot.py meet abc-defg-hij` (with `MEDICAL_API_URL`/`MEDICAL_API_KEY` in `.env`).
3. Admit the visible bot from the lobby. Check status transitions (`scheduled` → `queued` →
   `joining` → `waiting_admission` → `recording`), keep the meeting > 2 minutes, then stop via host
   stop, duration cap and Medical cancel in separate runs.
4. Verify Medical received a verified durable delivery and produced its transcript; verify a gap/flag
   run still blocks report/approval/export until the authorized doctor confirms.
5. Inspect relay `/health` (no lingering binding/journal after verified delivery). On failure,
   inspect encrypted spool metadata, restore `VEXA_SPOOL_KEY` from backup if needed, and retry via
   `POST /bindings/{id}/recover`; delete expired journals per retention policy. Never commit keys,
   capabilities, links, audio or session exports.

## Mono-audio limitation and integrity

The bot sends one mixed 16 kHz mono stream. Speaker roles are decided later by Medical's
diarization / Scribe / cleanup / per-sentence role model, not fixed dual channels. Receipt
verification proves received bytes, not complete speech: timing/gap warnings mark an incomplete
source, and report creation/approval/export/Sinava drafts remain blocked until the authorized doctor
confirms audio loss. Preserve the original and never claim clinical completeness from the receipt.
