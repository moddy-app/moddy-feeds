"""Connecteur RSS générique — polling conditionnel (ETag / Last-Modified).

Sécurité : toute URL est validée anti-SSRF à l'abonnement ET avant chaque fetch.
Les redirections sont suivies manuellement (max 3), chacune revalidée, et la
réponse est bornée à ~2 Mo.
"""

from __future__ import annotations

import hashlib
import html
import re
from typing import Any

import feedparser
import httpx

from app.connectors.base import Connector, ResolveError, ResolvedTarget
from app.core import security
from app.core.db import Target
from app.core.events import make_event, mark_seen
from app.core.http import get_http
from app.core.timeutils import too_old
from app.logging_config import get_logger

log = get_logger(__name__)

_TAG_RE = re.compile(r"<[^>]+>")
_HIDDEN_RE = re.compile(r"<(script|style)\b.*?</\1\s*>", re.IGNORECASE | re.DOTALL)
_BREAK_RE = re.compile(r"<br\s*/?>|</(?:p|div|li|h[1-6])>", re.IGNORECASE)
_IMG_RE = re.compile(r"""<img\b[^>]*?\bsrc\s*=\s*["']([^"']+)["']""", re.IGNORECASE)

_IMAGE_EXT_RE = re.compile(r"\.(?:jpe?g|png|webp|gif)(?:$|\?)", re.IGNORECASE)

# Entrées lues par flux, et identifiants d'entrées gardés dans l'état.
_MAX_ENTRIES = 20
_MAX_KNOWN = 100


def strip_html(text: str) -> str:
    """Texte lisible d'un fragment HTML (paragraphes et entités compris)."""
    text = _HIDDEN_RE.sub("", text or "")
    text = html.unescape(_TAG_RE.sub("", _BREAK_RE.sub("\n", text)))
    lines = (re.sub(r"[ \t\xa0]+", " ", line).strip() for line in text.splitlines())
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


def _http_url(value: Any) -> str | None:
    url = html.unescape(str(value or "")).strip()
    return url if url.startswith(("https://", "http://")) else None


def entry_image(entry: Any) -> str | None:
    """Image d'une entrée : média déclaré, pièce jointe, sinon première du texte."""
    for media in entry.get("media_content") or []:
        url = _http_url(media.get("url"))
        # Beaucoup de flux omettent le type : l'extension le dit alors.
        kind = media.get("medium") or media.get("type") or ""
        if url and (kind.startswith("image") or not kind and _IMAGE_EXT_RE.search(url)):
            return url
    for media in entry.get("media_thumbnail") or []:
        if url := _http_url(media.get("url")):
            return url
    for link in entry.get("enclosures") or []:
        if (link.get("type") or "").startswith("image/") and (url := _http_url(link.get("href"))):
            return url
    bodies = [entry.get("summary") or ""] + [c.get("value") or "" for c in entry.get("content") or []]
    for body in bodies:
        if (match := _IMG_RE.search(body)) and (url := _http_url(match.group(1))):
            return url
    return None


def find_hub(parsed: Any, feed_url: str) -> dict[str, str] | None:
    """Hub WebSub déclaré par le flux. HTTPS exigé : on lui confie un secret."""
    links = parsed.feed.get("links") or []
    hub = next((x.get("href") for x in links if x.get("rel") == "hub"), None)
    if not hub or not hub.startswith("https://"):
        return None
    topic = next((x.get("href") for x in links if x.get("rel") == "self"), None)
    return {"url": hub, "topic": topic or feed_url}


def _event_id(feed_url: str, guid: str) -> str:
    digest = hashlib.sha256(f"{feed_url}{guid}".encode()).hexdigest()[:24]
    return f"rss:{digest}"


async def _safe_get(url: str, headers: dict[str, str]) -> httpx.Response:
    """GET avec validation anti-SSRF, redirections manuelles bornées et taille max."""
    http = get_http()
    current = url
    for _ in range(security.MAX_REDIRECTS + 1):
        await security.assert_url_is_safe(current)
        resp = await http.get(current, headers=headers)
        if resp.is_redirect and (loc := resp.headers.get("location")):
            current = str(httpx.URL(current).join(loc))
            continue
        # Garde-fou taille (en plus du streaming idéal : httpx a déjà lu le corps).
        if len(resp.content) > security.MAX_RESPONSE_BYTES:
            raise ResolveError("feed_too_large", "réponse > 2 Mo")
        return resp
    raise ResolveError("too_many_redirects")


class RSSConnector(Connector):
    platform = "rss"

    async def resolve(self, identifier: str) -> ResolvedTarget:
        """Valide qu'un flux est fetchable et parsable avec ≥ 1 entrée."""
        url = identifier.strip()
        try:
            await security.assert_url_is_safe(url)
        except security.SSRFError as exc:
            raise ResolveError("unsafe_url", str(exc)) from exc

        try:
            resp = await _safe_get(url, headers={})
        except (httpx.HTTPError, security.SSRFError) as exc:
            raise ResolveError("fetch_failed", str(exc)) from exc

        if resp.status_code != 200:
            raise ResolveError("bad_status", f"HTTP {resp.status_code}")

        parsed = feedparser.parse(resp.content)
        if not parsed.entries:
            raise ResolveError("no_entries", "flux vide ou non parsable")

        title = parsed.feed.get("title") or url
        return ResolvedTarget(
            target_id=url,
            display_name=title,
            avatar_url=parsed.feed.get("image", {}).get("href")
            if isinstance(parsed.feed.get("image"), dict)
            else None,
        )

    async def prime(self, target: Target) -> None:
        """Premier passage : marquer toutes les entrées vues sans publier."""
        await self._run(target, prime=True)

    async def poll(self, target: Target) -> list[dict[str, Any]]:
        return await self._run(target, prime=False)

    async def _run(self, target: Target, *, prime: bool) -> list[dict[str, Any]]:
        # Fetch conditionnel seulement une fois le flux amorcé : un 304 au premier
        # passage ferait prendre la prochaine nouveauté pour du contenu déjà là.
        headers: dict[str, str] = {}
        if target.state.get("initialized"):
            if etag := target.state.get("etag"):
                headers["If-None-Match"] = etag
            if lm := target.state.get("last_modified"):
                headers["If-Modified-Since"] = lm

        resp = await _safe_get(target.target_id, headers)
        if resp.status_code == 304:
            return []
        if resp.status_code != 200:
            raise ResolveError("bad_status", f"HTTP {resp.status_code}")

        target.state["etag"] = resp.headers.get("ETag")
        target.state["last_modified"] = resp.headers.get("Last-Modified")

        parsed = feedparser.parse(resp.content)
        if hub := find_hub(parsed, target.target_id):
            target.state["hub"] = hub
        else:
            target.state.pop("hub", None)
        return await _collect(parsed, target, prime=prime)

    async def parse_push(self, body: bytes, target: Target) -> list[dict[str, Any]]:
        parsed = feedparser.parse(body)
        if not parsed.entries:
            raise ResolveError("no_entries")
        return await _collect(parsed, target)

    async def on_subscribe(self, target: Target) -> None:
        from app import websub

        await websub.request_subscription(target)


async def _collect(parsed: Any, target: Target, *, prime: bool = False) -> list[dict[str, Any]]:
    """Entrées nouvelles du flux. Mute `target.state` (amorçage, entrées connues).

    La dédup Redis oublie au bout de 7 jours, alors qu'un flux garde ses vieux
    articles : sans `known`, le prochain article d'un flux calme ferait
    re-notifier les précédents.
    """
    first_pass = prime or not target.state.get("initialized")
    known: list[str] | None = target.state.get("known")
    feed_title = parsed.feed.get("title") or target.display_name or target.target_id

    events: list[dict[str, Any]] = []
    seen_now: list[str] = []
    for entry in parsed.entries[:_MAX_ENTRIES]:
        guid = entry.get("id") or entry.get("link") or ""
        if not guid:
            continue
        eid = _event_id(target.target_id, guid)
        seen_now.append(eid)
        if first_pass:
            await mark_seen(eid)
            continue
        published = entry.get("published") or entry.get("updated")
        # `known` absent : flux suivi avant l'ajout de ce suivi, on se fie à la date.
        if eid in known if known is not None else too_old(published, hours=48):
            continue
        body = entry.get("summary") or next(
            (c.get("value") for c in entry.get("content") or []), ""
        )
        description = strip_html(body)
        events.append(
            make_event(
                event_id=eid,
                platform="rss",
                type="article",
                target_id=target.target_id,
                author_name=feed_title,
                author_url=_http_url(parsed.feed.get("link")),
                title=strip_html(entry.get("title") or ""),
                content=description[:300],
                description=description,
                image=entry_image(entry),
                url=entry.get("link"),
                published_at=published,
            )
        )

    target.state["known"] = list(dict.fromkeys(seen_now + (known or [])))[:_MAX_KNOWN]
    target.state["initialized"] = True
    return events
