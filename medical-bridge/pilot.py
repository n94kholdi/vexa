"""Manual synthetic-meeting smoke helper for the production Medical/Vexa integration.

This is intentionally a thin client over the public APIs: it never swaps Docker images, never uses
Docker exec, never injects a stream file and imposes no 98-second capture cap.  The production
relay service (``relay_service.py``) issues a single-use capability per bot and delivers audio to
Medical's durable recording protocol.

Usage:
  python pilot.py check
  python pilot.py meet abc-defg-hij [--now]
  python pilot.py status 20260101-100000
  python pilot.py cancel 20260101-100000
"""
from __future__ import annotations

import argparse
import secrets
import sys
import time

from medical_api import (BASE, cancel_bot, capabilities, create_consultation, get_bot,
                         get_consultation, schedule_bot, client)


def check() -> None:
    with client() as http:
        caps = capabilities(http)
        if 1 not in caps.get("record_versions", []):
            raise SystemExit("Medical recording protocol v1 is unavailable")
        print("Medical reachable:", BASE, "record_versions", caps.get("record_versions"))


def meet(code: str, now: bool) -> None:
    if not (len(code) == 11 and code[3] == "-" and code[8] == "-"):
        raise SystemExit("Use a Google Meet code like abc-defg-hij")
    generation = secrets.token_hex(16)
    with client() as http:
        row = create_consultation(http, generation, use_vexa_settings=True)
        cid = row["id"]
        print("Medical consultation", cid)
        body = {"bot_name": "Medical recording bot", "language": "fa"}
        if now:
            body["scheduled_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            body["lead_seconds"] = 0
        job = schedule_bot(http, cid, generation, "https://meet.google.com/" + code, **body)
        print("Bot job", job["id"], job["status"], "meeting", job["meeting_code"])
        try:
            while True:
                job = get_bot(http, cid).get("job") or {}
                state = get_consultation(http, cid)
                integrity = state.get("integrity") or {}
                print("status", job.get("status"), "failure", job.get("failure_reason"),
                      "delivery", integrity.get("delivery"), "source", integrity.get("source"), flush=True)
                if job.get("status") in ("completed", "failed", "cancelled"):
                    if job.get("status") == "failed":
                        print("Bot failed:", job.get("failure_reason"))
                    if job.get("status") == "completed":
                        print("Medical transcript ready:", state.get("transcript_ready"),
                              "status", state.get("status"))
                    return
                time.sleep(5)
        except KeyboardInterrupt:
            print("Cancelling...")
            cancel_bot(http, cid)
            raise


def show(cid: str) -> None:
    with client() as http:
        print(get_bot(http, cid))


def cancel(cid: str) -> None:
    with client() as http:
        print(cancel_bot(http, cid))


def main() -> None:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    m = sub.add_parser("meet")
    m.add_argument("code")
    m.add_argument("--now", action="store_true", help="start immediately instead of scheduling")
    s = sub.add_parser("status")
    s.add_argument("cid")
    c = sub.add_parser("cancel")
    c.add_argument("cid")
    args = p.parse_args()
    if args.cmd == "check":
        check()
    elif args.cmd == "meet":
        meet(args.code, args.now)
    elif args.cmd == "status":
        show(args.cid)
    elif args.cmd == "cancel":
        cancel(args.cid)


if __name__ == "__main__":
    main()
