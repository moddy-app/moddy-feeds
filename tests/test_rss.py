"""Flux RSS : texte, image, hub, et surtout qui est nouveau ou non."""

import httpx
import pytest

from app.connectors import rss
from app.connectors.base import ResolveError
from app.connectors.rss import RSSConnector, _event_id, strip_html
from app.core import security

URL = "https://blog.example/feed.xml"


def _feed(*guids, date="", extra=""):
    items = "".join(
        f"<item><guid>{g}</guid><title>Titre &amp; {g}</title><link>https://blog.example/{g}</link>"
        f"<description>&lt;p&gt;Texte de {g}&lt;/p&gt;&lt;img src=\"https://blog.example/{g}.png\"&gt;"
        f"</description>{date}</item>"
        for g in guids
    )
    return (
        '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom"><channel>'
        f"<title>Blog</title><link>https://blog.example</link>{extra}{items}</channel></rss>"
    ).encode()


@pytest.fixture
def site(fake_http, memory_redis, monkeypatch):
    state = {"body": _feed("a"), "etag": '"1"', "requests": []}

    def handler(request):
        state["requests"].append(request)
        if request.headers.get("If-None-Match") == state["etag"]:
            return httpx.Response(304)
        return httpx.Response(200, content=state["body"], headers={"ETag": state["etag"]})

    async def safe(_url):
        return None

    fake_http(handler)
    monkeypatch.setattr(security, "assert_url_is_safe", safe)
    return state


def test_strip_html():
    assert strip_html("<p>Hello <b>world</b></p>") == "Hello world"
    assert strip_html("") == ""
    assert strip_html("<p>L&#8217;un</p><p>L&eacute;o</p>") == "L’un\nLéo"
    assert strip_html("<script>alert(1)</script>ok") == "ok"


def test_event_id_is_deterministic_and_prefixed():
    a = _event_id("https://feed.xml", "guid-1")
    assert a == _event_id("https://feed.xml", "guid-1") != _event_id("https://feed.xml", "guid-2")
    assert a.startswith("rss:")


async def test_first_article_after_subscribing_is_notified(site, make_target):
    """Un 304 au premier passage faisait avaler la première nouveauté."""
    connector = RSSConnector()
    resolved = await connector.resolve(URL)
    target = make_target("rss", URL, **(resolved.initial_state or {}))
    await connector.prime(target)
    assert target.state["initialized"]
    assert await connector.poll(target) == []

    site.update(body=_feed("b", "a"), etag='"2"')
    [event] = await connector.poll(target)
    assert event["title"] == "Titre & b"
    assert event["description"] == event["content"] == "Texte de b"
    assert event["image"] == "https://blog.example/b.png"
    assert event["author_url"] == "https://blog.example"


async def test_old_articles_stay_quiet_after_the_dedup_expires(site, make_target, memory_redis):
    connector = RSSConnector()
    target = make_target("rss", URL)
    await connector.prime(target)
    memory_redis.kv.clear()  # 7 jours plus tard
    site.update(body=_feed("b", "a"), etag='"2"')
    assert [e["url"] for e in await connector.poll(target)] == ["https://blog.example/b"]


async def test_targets_from_before_known_use_the_date(site, make_target):
    target = make_target("rss", URL, initialized=True)
    site["body"] = _feed("a", date="<pubDate>Mon, 01 Jan 2024 10:00:00 GMT</pubDate>")
    assert await RSSConnector().poll(target) == []
    assert target.state["known"] == [_event_id(URL, "a")]


async def test_hub_is_kept_only_over_https(site, make_target):
    links = '<atom:link rel="hub" href="{}"/><atom:link rel="self" href="https://blog.example/self"/>'
    target = make_target("rss", URL)
    site["body"] = _feed("a", extra=links.format("https://hub.example/"))
    await RSSConnector().prime(target)
    assert target.state["hub"] == {"url": "https://hub.example/", "topic": "https://blog.example/self"}
    site.update(etag='"2"')
    site["body"] = _feed("a", extra=links.format("http://hub.example/"))
    await RSSConnector().prime(target)
    assert "hub" not in target.state


async def test_empty_push_asks_for_a_poll(make_target):
    with pytest.raises(ResolveError):
        await RSSConnector().parse_push(b"", make_target("rss", URL, initialized=True))


def test_image_ignores_non_http_sources():
    assert rss.entry_image({"summary": '<img src="data:image/png;base64,AA">'}) is None
    assert rss.entry_image({"media_content": [{"url": "https://x/i.jpg?w=1"}]}) == "https://x/i.jpg?w=1"
    assert rss.entry_image({"media_content": [{"url": "https://x/v.mp4"}]}) is None
    assert rss.entry_image({"media_content": [{"medium": "image", "url": "https://x/i.jpg"}]}) == "https://x/i.jpg"
