# Medical bridge for Google Meet

Experimental branch. Read [the comparison plan and failure history](EXPERIMENTS.md) before testing. The bot uses a custom MediaStreamTrackProcessor worker with a flagged page-reader fallback. The launcher checks CPU capacity and raises the bot's relative scheduling weight. Active recording runs until stop, meeting end or failure. Medical's independent server policy still applies. Keep tests synthetic. Playback monitoring runs only in the synthetic harness.

## Setup

Build the fork's bot from the repository root with `docker build -f core/meetings/services/bot/Dockerfile -t vexaai/vexa-bot:v012 .` using the prerequisites in that Dockerfile. From this directory run

```sh
docker build --build-arg BOT_BASE=vexaai/vexa-bot:v012 -t medvexa-medical:continuous .
docker build -f Relay.Dockerfile -t medvexa-relay:medical .
python -m pip install -r requirements.txt
```

The overlay patches the compiled capture bridge in the image. Check the patch and browser tests on every base image update. Use a dedicated test Compose project named `medvexadev` from `deploy/compose` with its private `.env` containing ADMIN_TOKEN and the original BROWSER_IMAGE. The launcher expects the admin and gateway APIs on loopback ports 18057 and 18066, a private medvexadev_bots network, one usable signed-in bot account and no concurrent bots. It temporarily recreates the runtime with the selected image and restores the original on exit. Keep other launchers idle. Never publish the relay port.

Set VEXA_USER_EMAIL in the launcher environment. Provide MEDICAL_API_URL (including /v1), MEDICAL_STREAM_BASE (including /v1, reachable from the relay), and MEDICAL_API_KEY using environment variables or an untracked .env in this directory. Use HTTPS and WSS off machine. In Medical, register the key, set VEXA_API_CLIENT, select FAST_ROLLING_CLIENTS if needed and save the administrator's Vexa settings. The receiver must advertise record version 1. No Medical data directory is shared.

Use a private persistent Docker volume named vexa-private-spool with directory owner 10002 and mode 0700. A new empty volume can inherit permissions from the relay image's /spool. Supply VEXA_SPOOL_KEY as 32 random bytes encoded in hex via a protected environment variable. Retain the key separately for recovery. Never commit credentials, audio, journals, meeting links or session exports.

## Verification and operation

Run `node --test medical.test.mjs` and `python test_journal.py`. For the browser test use

```sh
docker run --rm -i --network none --workdir /app/core/meetings/services/bot --entrypoint node medvexa-medical:continuous --input-type=module - < clock.test.mjs
```

With disposable infrastructure, `python pilot.py check` checks accounts, and `python pilot.py mock` uses synthetic audio and mock providers. Only after participant consent and authorization for model costs, `python pilot.py meet MEETING-CODE` starts the bot with Medical's selected settings. The bot receives a single-use relay binding. The stable Medical API credential stays outside the bot.

The relay encrypts blocks in SQLite with AES-GCM. It retries delivery from Medical's acknowledged sample count, compares the final receipt and removes the journal after verified delivery. After a failure inspect the private spool and launcher's replay binding. Once the previous relay has exited, run `python pilot.py recover ID GENERATION` with the original key and endpoint. Review retained journals promptly. There is no automatic expiration. Losing the key prevents recovery.

Delivery verification covers only received bytes. Track drift, queue discontinuity, stall, network loss and concealment are monitored separately. Numeric timing logs include per-track sample increments and drift, cumulative WebRTC counters, unsent samples and CPU throttling. Source coverage remains unknown even without detected gaps. A committed recording can still have missing speech. Do not rely on the pilot for clinical completeness.
