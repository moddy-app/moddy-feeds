"""Callbacks publics (WebSub, EventSub) : qui a le droit de nous parler."""

import hashlib
import hmac
import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from aiohttp.test_utils import TestClient, TestServer

from app import http_server, websub
from app.connectors import twitch_eventsub as eventsub
from app.core import db
from app.core.push import derive_secret

CID = "UC" + "a" * 22
TOPIC = f"https://www.youtube.com/xml/feeds/videos.xml?channel_id={CID}"


@pytest.fixture
async def client(push_settings):
    async with TestClient(TestServer(http_server.build_app())) as c:
        yield c


@pytest.fixture
def database(monkeypatch, make_target):
    """Base réduite à un dictionnaire ; `leases` note les baux posés ou retirés."""
    state = {"targets": {("youtube", CID): make_target("youtube", CID, initialized=True)}, "leases": {}}

    async def get_target(platform, target_id):
        return state["targets"].get((platform, target_id))

    async def set_lease(platform, target_id, until):
        state["leases"][(platform, target_id)] = until

    async def clear_lease(platform, target_id):
        state["leases"].pop((platform, target_id), None)

    async def save(*_args, **_kwargs):
        pass

    monkeypatch.setattr(db, "get_target", get_target)
    monkeypatch.setattr(db, "set_push_lease", set_lease)
    monkeypatch.setattr(db, "clear_push_lease", clear_lease)
    monkeypatch.setattr(db, "save_target_state", save)
    return state


def _path(platform="youtube", target_id=CID):
    return websub.callback_url(platform, target_id).removeprefix("https://feeds.example")


def _challenge(mode, topic=TOPIC, lease="432000"):
    return {"hub.mode": mode, "hub.topic": topic, "hub.challenge": "abc", "hub.lease_seconds": lease}


# ─── WebSub ────────────────────────────────────────────────────────────────
async def test_subscription_is_confirmed_and_leased(client, database):
    resp = await client.get(_path(), params=_challenge("subscribe"))
    assert resp.status == 200 and await resp.text() == "abc"
    assert ("youtube", CID) in database["leases"]


async def test_url_without_the_right_token_does_not_exist(client, database):
    good = _path()
    forged = good.replace(good.split("/")[3], "0" * 32)
    assert (await client.get(forged, params=_challenge("subscribe"))).status == 404
    assert (await client.post(forged, data=b"x")).status == 404
    # Le jeton d'une chaîne ne vaut pas pour une autre.
    other = _path(target_id="UC" + "b" * 22).split("/")[-1]
    assert (await client.get("/".join(good.split("/")[:-1] + [other]))).status == 404


async def test_nobody_can_unsubscribe_a_followed_channel(client, database):
    assert (await client.get(_path(), params=_challenge("unsubscribe"))).status == 404
    database["targets"].clear()
    assert (await client.get(_path(), params=_challenge("unsubscribe"))).status == 200
    assert (await client.get(_path(), params=_challenge("subscribe"))).status == 404


async def test_another_topic_is_refused(client, database):
    params = _challenge("subscribe", topic="https://evil.example/feed")
    assert (await client.get(_path(), params=params)).status == 404
    assert database["leases"] == {}


async def test_notification_needs_the_signature_of_its_target(client, database, monkeypatch):
    received = []

    async def process(*args):
        received.append(args)

    monkeypatch.setattr(websub, "process_push", process)
    body = b"<feed/>"
    secret = derive_secret(f"websub-hub|youtube|{CID}")

    def sign(key, algo="sha1"):
        return f"{algo}=" + hmac.new(key.encode(), body, getattr(hashlib, algo)).hexdigest()

    for bad in ("", "sha1=00", sign("autre"), "blake2b=00", "new=00", "deadbeef", "sha1=é"):
        resp = await client.post(_path(), data=body, headers={"X-Hub-Signature": bad})
        assert resp.status == 403, bad
    assert received == []
    for algo in ("sha1", "sha256"):
        resp = await client.post(_path(), data=body, headers={"X-Hub-Signature": sign(secret, algo)})
        assert resp.status == 204
    assert received == [("youtube", CID, body)] * 2


async def test_oversized_body_is_refused(client, database):
    assert (await client.post(_path(), data=b"x" * 1_100_000)).status == 413


# ─── EventSub ──────────────────────────────────────────────────────────────
def _twitch(payload, kind="notification", *, age=0, secret=None):
    body = json.dumps(payload).encode()
    # Format réel de Twitch : nanosecondes.
    sent = datetime.now(timezone.utc) - timedelta(seconds=age)
    stamp = sent.strftime("%Y-%m-%dT%H:%M:%S.123456789Z")
    digest = hmac.new(
        (secret or derive_secret("eventsub")).encode(), f"id{stamp}".encode() + body, hashlib.sha256
    ).hexdigest()
    return {
        "data": body,
        "headers": {
            "Twitch-Eventsub-Message-Id": "id",
            "Twitch-Eventsub-Message-Timestamp": stamp,
            "Twitch-Eventsub-Message-Signature": f"sha256={digest}",
            "Twitch-Eventsub-Message-Type": kind,
        },
    }


ONLINE = {
    "subscription": {"type": "stream.online", "condition": {"broadcaster_user_id": "12"}},
    "event": {
        "id": "999",
        "type": "live",
        "broadcaster_user_id": "12",
        "broadcaster_user_login": "streameuse",
        "broadcaster_user_name": "Streameuse",
        "started_at": "2026-12-31T10:00:00Z",
    },
}


async def test_twitch_challenge_is_echoed(client, database):
    payload = {**ONLINE, "challenge": "défi"}
    resp = await client.post(
        eventsub.CALLBACK_PATH, **_twitch(payload, "webhook_callback_verification")
    )
    assert resp.status == 200 and await resp.text() == "défi"
    assert ("twitch", "12") in database["leases"]


async def test_twitch_rejects_forged_and_replayed_messages(client, database):
    for message in (_twitch(ONLINE, secret="autre"), _twitch(ONLINE, age=700)):
        assert (await client.post(eventsub.CALLBACK_PATH, **message)).status == 403
    assert (await client.post(eventsub.CALLBACK_PATH, data=b"{}")).status == 403


async def test_twitch_revocation_gives_back_fast_polling(client, database):
    database["leases"][("twitch", "12")] = 1
    await client.post(eventsub.CALLBACK_PATH, **_twitch(ONLINE, "revocation"))
    assert database["leases"] == {}


async def test_live_not_yet_in_streams_still_has_title_and_game(
    push_settings, database, memory_redis, fake_http, make_target
):
    database["targets"][("twitch", "12")] = make_target("twitch", "12")

    def handler(request):
        if request.url.path == "/helix/streams":
            return httpx.Response(200, json={"data": []})
        if request.url.path == "/helix/channels":
            return httpx.Response(200, json={"data": [{"title": "On joue", "game_name": "Chess"}]})
        return httpx.Response(200, json={"access_token": "t", "expires_in": 5000})

    fake_http(handler)
    await eventsub.process_online(ONLINE["event"])
    await eventsub.process_online(ONLINE["event"])  # Twitch peut renvoyer un message
    [event] = memory_redis.published
    assert event["event_id"] == "twitch:999"
    assert (event["title"], event["game"]) == ("On joue", "Chess")
    assert event["author_url"] == "https://twitch.tv/streameuse"
    assert "{width}" not in event["thumbnail"]

    await eventsub.process_online({**ONLINE["event"], "id": "1000", "type": "rerun"})
    assert len(memory_redis.published) == 1


def test_reconciliation_plan():
    def sub(sid, target, status="enabled", callback="https://us"):
        return {
            "id": sid,
            "status": status,
            "condition": {"broadcaster_user_id": target},
            "transport": {"callback": callback},
        }

    covered, create, delete = eventsub.plan_reconciliation(
        [
            sub("1", "a"),
            sub("2", "a"),                                    # doublon
            sub("3", "b", "webhook_callback_verification_pending"),
            sub("4", "c", "notification_failures_exceeded"),  # à recréer
            sub("5", "gone"),                                 # plus suivie
            sub("6", "d", callback="https://other"),          # autre environnement
        ],
        {"a", "b", "c", "d"},
        "https://us",
    )
    assert covered == {"a"}
    assert create == ["c", "d"]
    assert delete == ["2", "4", "5"]
