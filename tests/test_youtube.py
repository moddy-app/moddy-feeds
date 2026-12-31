"""YouTube : type des vidéos, champs du message, lives programmés."""

import json
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from app.config import settings
from app.connectors import youtube, youtube_details
from app.connectors.base import ResolveError
from app.connectors.youtube_details import parse_details, parse_duration
from app.core import db, redis as r

CID = "UC" + "a" * 22


def _iso(**delta):
    return (datetime.now(timezone.utc) - timedelta(**delta)).isoformat()


def _feed(*entries):
    body = "".join(
        f"""<entry><yt:videoId>{vid}</yt:videoId><title>Titre {vid}</title>
        <link rel="alternate" href="{link}"/><published>{published}</published>
        <media:group><media:description>Ligne 1\nLigne 2</media:description></media:group></entry>"""
        for vid, link, published in entries
    )
    return f"""<?xml version="1.0"?><feed xmlns:yt="http://www.youtube.com/xml/schemas/2015"
        xmlns:media="http://search.yahoo.com/mrss/" xmlns="http://www.w3.org/2005/Atom">
        <author><name>Chaine</name></author>{body}</feed>""".encode()


def _watch(vid, **delta):
    return vid, f"https://www.youtube.com/watch?v={vid}", _iso(**(delta or {"minutes": 1}))


@pytest.fixture
def api(monkeypatch, fake_http, memory_redis):
    """API simulée : `items[id]` = élément `videos.list`, `shorts` = ids de shorts."""
    state = {"items": {}, "shorts": set(), "calls": 0, "status": 200}

    def handler(request: httpx.Request):
        if request.url.host == "www.googleapis.com":
            state["calls"] += 1
            wanted = request.url.params["id"].split(",")
            items = [state["items"][i] for i in wanted if i in state["items"]]
            return httpx.Response(state["status"], json={"items": items})
        vid = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200 if vid in state["shorts"] else 303)

    fake_http(handler)
    monkeypatch.setattr(settings, "youtube_api_key", "k")
    monkeypatch.setattr(youtube_details, "_api_paused_until", 0.0)
    return state


def _item(vid, broadcast="none", duration="PT10M", **live):
    return {
        "id": vid,
        "snippet": {"liveBroadcastContent": broadcast, "thumbnails": {"high": {"url": "https://t/h"}}},
        "contentDetails": {"duration": duration},
        "liveStreamingDetails": live,
    }


def test_parse_duration():
    assert parse_duration("PT1H2M3S") == 3723
    assert parse_duration("P1DT1S") == 86_401
    assert parse_duration("P0D") is None  # live en cours
    assert parse_duration(None) is None


def test_premiere_is_a_video_not_a_live():
    assert parse_details(_item("v", "live", "PT5M")).is_live is False
    assert parse_details(_item("v", "live", "P0D")).is_live is True


async def test_regular_video_carries_every_field(api, make_target):
    api["items"]["vid"] = _item("vid")
    [event] = await youtube.parse_feed(_feed(_watch("vid")), make_target("youtube", CID, initialized=True))
    assert event["type"] == "video"
    assert event["duration"] == 600
    assert event["description"] == "Ligne 1\nLigne 2"
    assert event["thumbnail"] == "https://t/h"
    assert event["author_url"].endswith(CID)
    assert event["author_name"] == "Chaine"
    assert event["published_at"].endswith("Z") and event["detected_at"].endswith("Z")


async def test_short_detected_from_the_link_and_from_the_site(api, make_target):
    api["items"] = {"a": _item("a", duration="PT30S"), "b": _item("b", duration="PT30S")}
    api["shorts"] = {"b"}
    feed = _feed(("a", "https://www.youtube.com/shorts/a", _iso(minutes=1)), _watch("b"))
    events = await youtube.parse_feed(feed, make_target("youtube", CID, initialized=True))
    assert [e["type"] for e in events] == ["short", "short"]


async def test_live_now(api, make_target):
    started = _iso(seconds=20)
    api["items"]["vid"] = _item(
        "vid", "live", "P0D", actualStartTime=started, concurrentViewers="42"
    )
    [event] = await youtube.parse_feed(
        _feed(_watch("vid", days=0, hours=3)), make_target("youtube", CID, initialized=True)
    )
    assert event["type"] == "live" and event["viewers"] == 42 and "duration" not in event
    assert event["published_at"][:16] == started[:16]


async def test_scheduled_live_is_notified_when_it_starts(api, make_target, monkeypatch, memory_redis):
    soon = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat()
    api["items"]["vid"] = _item("vid", "upcoming", "P0D", scheduledStartTime=soon)
    target = make_target("youtube", CID, initialized=True)
    assert await youtube.parse_feed(_feed(_watch("vid")), target) == []
    # Relu au poll suivant : ni notifié, ni redemandé à l'API.
    calls = api["calls"]
    assert await youtube.parse_feed(_feed(_watch("vid")), target) == []
    assert api["calls"] == calls

    async def get_target(*_):
        return target

    async def touch(*_):
        pass

    monkeypatch.setattr(db, "get_target", get_target)
    monkeypatch.setattr(db, "touch_event", touch)

    def make_due():
        record = json.loads(memory_redis.hashes[r.KEY_YOUTUBE_UPCOMING]["vid"])
        memory_redis.hashes[r.KEY_YOUTUBE_UPCOMING]["vid"] = json.dumps({**record, "next": 0})

    make_due()
    await youtube.check_upcoming()
    assert memory_redis.published == []

    make_due()
    api["status"] = 500  # API en panne : on garde le live en attente
    await youtube.check_upcoming()
    assert "vid" in memory_redis.hashes[r.KEY_YOUTUBE_UPCOMING]

    api["status"] = 200
    api["items"]["vid"] = _item("vid", "live", "P0D", actualStartTime=_iso(seconds=5))
    await youtube.check_upcoming()
    [event] = memory_redis.published
    assert event["type"] == "live" and event["title"] == "Titre vid"
    assert memory_redis.hashes[r.KEY_YOUTUBE_UPCOMING] == {}


async def test_first_pass_keeps_scheduled_lives(api, make_target, memory_redis):
    api["items"] = {"old": _item("old"), "next": _item("next", "upcoming", "P0D")}
    target = make_target("youtube", CID)
    assert await youtube.parse_feed(_feed(_watch("old"), _watch("next")), target) == []
    assert r.dedup_key("youtube:old") in memory_redis.kv
    assert r.dedup_key("youtube:next") not in memory_redis.kv
    assert "next" in memory_redis.hashes[r.KEY_YOUTUBE_UPCOMING]


async def test_api_failure_never_loses_a_video(api, make_target):
    api["status"] = 403
    target = make_target("youtube", CID, initialized=True)
    [event] = await youtube.parse_feed(_feed(_watch("vid")), target)
    assert event["type"] == "video" and "duration" not in event
    # Quota épuisé : l'API n'est plus appelée pendant la pause.
    await youtube.parse_feed(_feed(_watch("other")), target)
    assert api["calls"] == 1


async def test_seen_and_old_videos_cost_nothing(api, make_target, memory_redis):
    memory_redis.kv[r.dedup_key("youtube:seen")] = "1"
    feed = _feed(_watch("seen"), _watch("old", days=2))
    assert await youtube.parse_feed(feed, make_target("youtube", CID, initialized=True)) == []
    assert api["calls"] == 0


@pytest.mark.parametrize(
    "raw",
    [b"pas du xml", b'<!DOCTYPE a [<!ENTITY x "xx"><!ENTITY y "&x;&x;">]><feed>&y;</feed>'],
)
async def test_hostile_xml_is_refused(raw, api, make_target):
    with pytest.raises(ResolveError):
        await youtube.parse_feed(raw, make_target("youtube", CID, initialized=True))


def test_upcoming_checks_get_closer_to_the_start():
    now = time.time()
    assert youtube.next_upcoming_check(now + 60, now) == now + 30
    assert youtube.next_upcoming_check(now + 1000, now) == now + 100
    assert youtube.next_upcoming_check(now + 90_000, now) == now + 1800
    assert youtube.next_upcoming_check(now - 90_000, now) == now + 1800
