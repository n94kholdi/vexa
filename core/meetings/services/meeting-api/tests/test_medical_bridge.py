"""Medical integration on Vexa: relay capability injection, webhook wiring, auto-join passthrough."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from meeting_api import medical_bridge
from meeting_api.bot_spawn.auto_join import auto_join_tick, due_rows
from meeting_api.bot_spawn.fakes import FakeRuntimeClient, InMemoryMeetingRepo
from meeting_api.bot_spawn.ports import SpawnFailed
from meeting_api.bot_spawn.service import request_bot
from meeting_api.webhooks.delivery import clean_meeting_data

CID = "20260101-100000"
GEN = "ab" * 16


def test_validate_request():
    assert medical_bridge.validate_request(None) is None
    assert medical_bridge.validate_request({"consultation_id": CID, "generation": GEN}) == {
        "consultation_id": CID, "generation": GEN}
    for bad in ({"consultation_id": "x", "generation": GEN},
                {"consultation_id": CID, "generation": "AB" * 16},
                {"consultation_id": CID, "generation": GEN, "api_key": "nope"},
                "x"):
        with pytest.raises(ValueError):
            medical_bridge.validate_request(bad)


def test_endpoint_validation(monkeypatch):
    monkeypatch.setenv("VEXA_MEDICAL_RELAY_URL", "http://relay.example")
    monkeypatch.setenv("VEXA_MEDICAL_RELAY_ADMIN_KEY", "x" * 20)
    monkeypatch.delenv("VEXA_MEDICAL_ALLOW_HTTP", raising=False)
    with pytest.raises(ValueError):
        medical_bridge.relay_config()
    monkeypatch.setenv("VEXA_MEDICAL_RELAY_URL", "https://relay.example")
    assert medical_bridge.relay_config()["url"] == "https://relay.example"
    monkeypatch.setenv("VEXA_MEDICAL_WEBHOOK_URL", "http://medical.example/hook")
    monkeypatch.setenv("VEXA_MEDICAL_WEBHOOK_SECRET", "s" * 24)
    with pytest.raises(ValueError):
        medical_bridge.webhook_config()


async def test_request_bot_injects_only_capability(monkeypatch):
    issued, released = [], []

    async def issue(bridge):
        issued.append(bridge)
        return {"binding_id": "b_1", "capability_url": "wss://relay.example/spool/secret-cap"}

    async def release(bid):
        released.append(bid)

    monkeypatch.setattr(medical_bridge, "issue_binding", issue)
    monkeypatch.setattr(medical_bridge, "release_binding", release)
    repo, rt = InMemoryMeetingRepo(), FakeRuntimeClient()
    row = await request_bot(
        repo, rt, user_id=1, platform="google_meet", native_meeting_id="abc-defg-hij",
        recording_enabled=False, transcribe_enabled=False,
        automatic_leave={"waitingRoomTimeout": 60000},
        webhook_url="https://medical.example/v1/vexa/webhook", webhook_secret="w" * 24,
        webhook_events={"meeting.completed": True},
        token_secret="s", redis_url="redis://r",
        medical_bridge={"consultation_id": CID, "generation": GEN},
    )
    assert issued == [{"consultation_id": CID, "generation": GEN}]
    assert released == []
    assert len(rt.specs) == 1
    env = rt.specs[0]["env"]
    import json
    bridge_env = json.loads(env["VEXA_MEDICAL_BRIDGE"])
    assert bridge_env["relayUrl"] == "wss://relay.example/spool/secret-cap"
    assert bridge_env["meetingUrl"] == "https://meet.google.com/abc-defg-hij"
    assert "server-key" not in json.dumps(env)
    assert "medical_api" not in json.dumps(env).lower()
    data = repo._meetings[row["id"]]["data"]
    assert data["medical_consultation_id"] == CID
    assert data["medical_bridge"]["binding_id"] == "b_1"
    assert "secret-cap" not in json.dumps(data)
    assert data["webhook_url"] == "https://medical.example/v1/vexa/webhook"
    assert data["webhook_secret"] == "w" * 24
    cleaned = clean_meeting_data(data)
    assert "medical_bridge" not in cleaned
    assert "webhook_secret" not in cleaned
    assert cleaned["medical_consultation_id"] == CID


async def test_binding_released_when_spawn_fails(monkeypatch):
    released = []

    async def issue(bridge):
        return {"binding_id": "b_2", "capability_url": "wss://relay.example/spool/cap"}

    async def release(bid):
        released.append(bid)

    monkeypatch.setattr(medical_bridge, "issue_binding", issue)
    monkeypatch.setattr(medical_bridge, "release_binding", release)
    repo, rt = InMemoryMeetingRepo(), FakeRuntimeClient(fail=True)
    with pytest.raises(SpawnFailed):
        await request_bot(repo, rt, user_id=1, platform="google_meet", native_meeting_id="abc-defg-hij",
                          transcribe_enabled=False, token_secret="s", redis_url="redis://r",
                          medical_bridge={"consultation_id": CID, "generation": GEN})
    assert released == ["b_2"]


def test_lifecycle_webhook_carries_medical_consultation_mapping_only(monkeypatch):
    from fastapi.testclient import TestClient
    from meeting_api import create_app
    from meeting_api.webhooks import DeliveryResult

    class Sink:
        def __init__(self):
            self.calls = []

        async def deliver(self, url, envelope, webhook_secret=None, *, scope="per-client",
                          events_config=None, label="", metadata=None):
            self.calls.append(envelope)
            return DeliveryResult(status="delivered", status_code=200)

    repo, sink = InMemoryMeetingRepo(), Sink()
    m = repo._meetings[1] = {
        "id": 1, "user_id": 1, "platform": "google_meet", "native_meeting_id": "abc-defg-hij",
        "platform_specific_id": "abc-defg-hij", "status": "requested", "bot_container_id": None,
        "start_time": None, "end_time": None, "created_at": "x", "updated_at": "x",
        "data": {"webhook_url": "https://medical.example/v1/vexa/webhook", "webhook_secret": "w" * 24,
                 "webhook_events": {"meeting.completed": True, "meeting.status_change": True},
                 "medical_consultation_id": CID,
                 "medical_bridge": {"consultation_id": CID, "generation": GEN, "binding_id": "b"}},
    }
    import asyncio
    asyncio.run(repo.create_session(meeting_id=1, session_uid="sess-1"))
    client = TestClient(create_app(open_callbacks=True, meeting_repo=repo, webhook_sink=sink))
    for event in (
        {"connection_id": "sess-1", "status": "joining", "timestamp": "2026-07-28T10:00:00.000Z"},
        {"connection_id": "sess-1", "status": "active", "timestamp": "2026-07-28T10:01:00.000Z"},
        {"connection_id": "sess-1", "status": "completed", "completion_reason": "stopped",
         "timestamp": "2026-07-28T10:02:00.000Z"},
    ):
        r = client.post("/bots/internal/callback/lifecycle", json=event)
        assert r.status_code == 200, r.text
    completed = [e for e in sink.calls if e["event_type"] == "meeting.completed"][-1]
    md = completed["data"]["meeting"]["data"]
    assert md["medical_consultation_id"] == CID
    assert "medical_bridge" not in md


def test_post_bots_route_medical_bridge_and_env_webhook(monkeypatch):
    from fastapi.testclient import TestClient
    from meeting_api import create_app

    async def issue(bridge):
        return {"binding_id": "b_route", "capability_url": "wss://relay.example/spool/cap-route"}

    async def release(bid):
        pass

    monkeypatch.setattr(medical_bridge, "issue_binding", issue)
    monkeypatch.setattr(medical_bridge, "release_binding", release)
    monkeypatch.setenv("VEXA_MEDICAL_WEBHOOK_URL", "https://medical.example/v1/vexa/webhook")
    monkeypatch.setenv("VEXA_MEDICAL_WEBHOOK_SECRET", "w" * 24)
    monkeypatch.setenv("ADMIN_TOKEN", "test-admin-token")
    repo, rt = InMemoryMeetingRepo(), FakeRuntimeClient()
    client = TestClient(create_app(open_callbacks=True, meeting_repo=repo, runtime=rt))
    bad = client.post("/bots", headers={"x-user-id": "1"}, json={
        "platform": "google_meet", "native_meeting_id": "abc-defg-hij",
        "medical_bridge": {"consultation_id": "../bad", "generation": GEN}})
    assert bad.status_code == 422
    r = client.post("/bots", headers={"x-user-id": "1"}, json={
        "platform": "google_meet", "native_meeting_id": "abc-defg-hij",
        "recording_enabled": False, "transcribe_enabled": False,
        "medical_bridge": {"consultation_id": CID, "generation": GEN}})
    assert r.status_code == 201, r.text
    data = repo._meetings[r.json()["id"]]["data"]
    assert data["webhook_url"] == "https://medical.example/v1/vexa/webhook"
    assert data["webhook_secret"] == "w" * 24
    assert data["webhook_events"]["meeting.completed"] is True
    assert data["medical_consultation_id"] == CID
    env = rt.specs[0]["env"]
    assert "wss://relay.example/spool/cap-route" in env["VEXA_MEDICAL_BRIDGE"]
    assert "medical-stable" not in json.dumps(env)


async def test_auto_join_honours_row_lead_and_passes_bridge(monkeypatch):
    issued = []

    async def issue(bridge):
        issued.append(bridge)
        return {"binding_id": "b_3", "capability_url": "wss://relay.example/spool/cap"}

    async def release(bid):
        pass

    monkeypatch.setattr(medical_bridge, "issue_binding", issue)
    monkeypatch.setattr(medical_bridge, "release_binding", release)
    now = datetime(2026, 7, 10, 15, 0, tzinfo=timezone.utc)
    repo, rt = InMemoryMeetingRepo(), FakeRuntimeClient()
    repo._meetings[1] = {
        "id": 1, "user_id": 7, "platform": "google_meet", "native_meeting_id": "abc-defg-hij",
        "platform_specific_id": "abc-defg-hij", "status": "scheduled", "bot_container_id": None,
        "start_time": None, "end_time": None, "created_at": "x", "updated_at": "x",
        "data": {"scheduled_at": (now + timedelta(seconds=200)).isoformat(), "auto_join": True,
                 "auto_join_lead_s": 300,
                 "medical_bridge": {"consultation_id": CID, "generation": GEN}},
    }
    # default lead 120 would not be due, the row's 300s lead makes it due
    assert due_rows(list(repo._meetings.values()), now=now)
    counters = await auto_join_tick(repo, rt, now=now, lead_s=120, transcribe_gate=lambda: None,
                                    allow_uncapped=True, token_secret="s", redis_url="redis://r")
    assert counters["spawned"] == 1
    assert issued == [{"consultation_id": CID, "generation": GEN}]
    assert "VEXA_MEDICAL_BRIDGE" in rt.specs[0]["env"]
