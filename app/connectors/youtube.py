"""Connecteur YouTube — feed Atom public (sans clé ni quota) et push WebSub.

Le contenu vient du feed ; le type (vidéo, short, live), la durée et la miniature
viennent de `youtube_details.py`. Un live ou une première **programmés** ne sont
pas notifiés à leur création : ils attendent leur début dans Redis, surveillés
par `run_upcoming_worker`.

Résolution @handle → channel_id : API Data v3 si `YOUTUBE_API_KEY` présent
(fiable, 1 unité/abonnement), sinon fallback scraping HTML (gratuit, fragile).
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from typing import Any
from xml.etree.ElementTree import ParseError

import httpx
from defusedxml import ElementTree as ET
from defusedxml.common import DefusedXmlException

from app.config import settings
from app.connectors.base import Connector, ResolveError, ResolvedTarget
from app.connectors.youtube_details import MAX_IDS, VideoDetails, fetch_details, is_short
from app.core import db, redis as r
from app.core.db import Target
from app.core.events import already_seen, make_event, mark_seen, publish_event
from app.core.http import get_http
from app.core.timeutils import is_future, too_old
from app.logging_config import get_logger

log = get_logger(__name__)

NS = {
    "atom": "http://www.w3.org/2005/Atom",
    "yt": "http://www.youtube.com/xml/schemas/2015",
    "media": "http://search.yahoo.com/mrss/",
}

_FEED_URL = "https://www.youtube.com/feeds/videos.xml?channel_id={cid}"
_CHANNEL_ID_RE = re.compile(r'"(?:channelId|externalId)":"(UC[\w-]{22})"')
_CANONICAL_RE = re.compile(r'<link rel="canonical" href="https://www\.youtube\.com/channel/(UC[\w-]{22})"')


class YouTubeConnector(Connector):
    platform = "youtube"

    # ─── Résolution ────────────────────────────────────────────────────────
    async def resolve(self, identifier: str) -> ResolvedTarget:
        ident = identifier.strip()
        channel_id = self._extract_channel_id(ident)
        if channel_id:
            return await self._resolve_known_id(channel_id)
        if settings.youtube_api_key:
            return await self._resolve_via_api(ident)
        return await self._resolve_via_scrape(ident)

    @staticmethod
    def _extract_channel_id(ident: str) -> str | None:
        """Extrait un UC… si l'identifiant est déjà un channel_id ou une URL /channel/."""
        m = re.search(r"(UC[\w-]{22})", ident)
        return m.group(1) if m else None

    async def _resolve_known_id(self, channel_id: str) -> ResolvedTarget:
        """Cas channel_id direct : on récupère le nom via le feed Atom (gratuit)."""
        http = get_http()
        try:
            resp = await http.get(_FEED_URL.format(cid=channel_id), follow_redirects=True)
        except httpx.HTTPError as exc:
            raise ResolveError("fetch_failed", str(exc)) from exc
        if resp.status_code != 200:
            raise ResolveError("channel_not_found", f"HTTP {resp.status_code}")
        root = _parse_xml(resp.content)
        name = root.findtext("atom:title", default=channel_id, namespaces=NS)
        return ResolvedTarget(target_id=channel_id, display_name=name)

    async def _resolve_via_api(self, ident: str) -> ResolvedTarget:
        handle = ident.lstrip("@")
        http = get_http()
        try:
            resp = await http.get(
                "https://www.googleapis.com/youtube/v3/channels",
                params={
                    "part": "id,snippet",
                    "forHandle": f"@{handle}",
                    "key": settings.youtube_api_key,
                },
                follow_redirects=True,
            )
        except httpx.HTTPError as exc:
            raise ResolveError("fetch_failed", str(exc)) from exc
        data = resp.json()
        items = data.get("items") or []
        if not items:
            raise ResolveError("channel_not_found")
        item = items[0]
        snippet = item.get("snippet", {})
        thumbs = snippet.get("thumbnails", {})
        avatar = (thumbs.get("high") or thumbs.get("default") or {}).get("url")
        return ResolvedTarget(
            target_id=item["id"],
            display_name=snippet.get("title"),
            avatar_url=avatar,
        )

    async def _resolve_via_scrape(self, ident: str) -> ResolvedTarget:
        handle = ident if ident.startswith("@") else f"@{ident}"
        http = get_http()
        try:
            resp = await http.get(f"https://www.youtube.com/{handle}", follow_redirects=True)
        except httpx.HTTPError as exc:
            raise ResolveError("fetch_failed", str(exc)) from exc
        html = resp.text
        m = _CANONICAL_RE.search(html) or _CHANNEL_ID_RE.search(html)
        if not m:
            raise ResolveError("channel_not_found", "channelId introuvable dans le HTML")
        return await self._resolve_known_id(m.group(1))

    # ─── Polling ─────────────────────────────────────────────────────────────
    async def prime(self, target: Target) -> None:
        await self._run(target, prime=True)

    async def poll(self, target: Target) -> list[dict[str, Any]]:
        return await self._run(target, prime=False)

    async def _run(self, target: Target, *, prime: bool) -> list[dict[str, Any]]:
        # YouTube met ce feed en cache 15 minutes (`max-age=900`, constaté en
        # 2026-12) : sans paramètre variable, un poll par minute relit la même
        # copie et la nouveauté n'apparaît qu'à l'expiration du cache.
        resp = await get_http().get(
            "https://www.youtube.com/feeds/videos.xml",
            params={"channel_id": target.target_id, "t": str(int(time.time()))},
            follow_redirects=True,
        )
        if resp.status_code != 200:
            raise ResolveError("bad_status", f"HTTP {resp.status_code}")
        return await parse_feed(resp.content, target, prime=prime)

    # ─── Push (WebSub) ─────────────────────────────────────────────────
    async def parse_push(self, body: bytes, target: Target) -> list[dict[str, Any]]:
        return await parse_feed(body, target)

    async def on_subscribe(self, target: Target) -> None:
        """Demande au hub PubSubHubbub de pousser les futures vidéos de la chaîne."""
        from app import websub

        await websub.request_subscription(target)

    async def on_unsubscribe(self, target_id: str) -> None:
        from app import websub

        await websub.request_unsubscription(self.platform, target_id)


def _parse_xml(raw: bytes) -> Any:
    try:
        return ET.fromstring(raw)
    except (ParseError, DefusedXmlException) as exc:
        raise ResolveError("parse_error", str(exc)) from exc


def _event_id(video_id: str) -> str:
    return f"youtube:{video_id}"


def _read_entries(root: Any) -> list[dict[str, Any]]:
    """Entrées du feed réduites aux champs utiles (sérialisables en JSON)."""
    entries = []
    for entry in root.findall("atom:entry", NS):
        video_id = entry.findtext("yt:videoId", namespaces=NS)
        if not video_id:
            continue
        link = entry.find("atom:link[@rel='alternate']", NS)
        entries.append(
            {
                "id": video_id,
                "title": entry.findtext("atom:title", namespaces=NS),
                "published": entry.findtext("atom:published", namespaces=NS),
                "link": link.get("href") if link is not None else None,
                "description": entry.findtext(
                    "media:group/media:description", namespaces=NS
                ),
            }
        )
    return entries


async def parse_feed(
    raw: bytes, target: Target, *, prime: bool = False
) -> list[dict[str, Any]]:
    """Transforme un feed Atom YouTube en événements normalisés.

    Partagé par les deux chemins d'arrivée — poll périodique et push WebSub — pour
    qu'ils produisent des événements strictement identiques (même `event_id`,
    donc une seule notification quel que soit le chemin le plus rapide).

    Mute l'état de `target` (`display_name`, `initialized`) ; l'appelant persiste.
    """
    root = _parse_xml(raw)

    # La chaîne peut être renommée : rafraîchir le nom depuis le feed.
    feed_author = root.findtext("atom:author/atom:name", namespaces=NS)
    if feed_author and feed_author != target.display_name:
        target.display_name = feed_author

    entries = _read_entries(root)
    if prime or not target.state.get("initialized"):
        # Contenu déjà là : vu, sauf un live programmé, qui n'a pas commencé.
        details = await fetch_details([e["id"] for e in entries]) or {}
        for entry in entries:
            info = details.get(entry["id"])
            if info and info.is_upcoming:
                await _watch_upcoming(target.target_id, entry, info)
            else:
                await mark_seen(_event_id(entry["id"]))
        target.state["initialized"] = True
        return []

    # Filtrer avant d'enrichir : le feed répète 15 vidéos à chaque lecture.
    fresh = [e for e in entries if not too_old(e["published"], hours=24)]
    seen = await already_seen([_event_id(e["id"]) for e in fresh])
    fresh = [e for e in fresh if _event_id(e["id"]) not in seen]
    if fresh:
        waiting = await r.get_redis().hmget(r.KEY_YOUTUBE_UPCOMING, [e["id"] for e in fresh])
        fresh = [e for e, w in zip(fresh, waiting) if w is None]
    if not fresh:
        return []

    details = await fetch_details([e["id"] for e in fresh]) or {}
    events = []
    for entry in fresh:
        info = details.get(entry["id"])
        if info and info.is_upcoming:
            await _watch_upcoming(target.target_id, entry, info)
        elif info or not is_future(entry["published"]):
            events.append(await _make_video_event(target, entry, info))
    return events


async def _make_video_event(
    target: Target, entry: dict[str, Any], info: VideoDetails | None
) -> dict[str, Any]:
    video_id = entry["id"]
    info = info or VideoDetails()
    if info.is_live:
        kind = "live"
    elif info.broadcast == "none" and not info.started_at and await is_short(
        video_id, entry.get("link"), info.duration
    ):
        kind = "short"
    else:
        kind = "video"
    path = f"shorts/{video_id}" if kind == "short" else f"watch?v={video_id}"
    return make_event(
        event_id=_event_id(video_id),
        platform="youtube",
        type=kind,
        target_id=target.target_id,
        author_name=target.display_name,
        author_avatar=target.avatar_url,
        author_url=f"https://www.youtube.com/channel/{target.target_id}",
        title=entry.get("title"),
        # Un push WebSub ne contient pas la description, contrairement au feed.
        description=entry.get("description") or info.description,
        url=f"https://www.youtube.com/{path}",
        thumbnail=info.thumbnail or f"https://i.ytimg.com/vi/{video_id}/maxresdefault.jpg",
        duration=info.duration,
        viewers=info.viewers,
        # Live ou première : son début, pas la création de la page.
        published_at=info.started_at or entry.get("published"),
    )


# ─── Lives et premières programmés ─────────────────────────────────────────
_UPCOMING_TICK = 30
# On surveille de près autour de l'heure annoncée, de loin sinon (un live peut
# être avancé, reporté, ou être une salle de discussion programmée dans un an).
_UPCOMING_WINDOW_BEFORE = 900
_UPCOMING_WINDOW_AFTER = 7200
_UPCOMING_SLOW_EVERY = 1800


def next_upcoming_check(scheduled: float | None, now: float) -> float:
    """Prochaine vérification d'un live programmé (epoch)."""
    if scheduled is None:
        return now + _UPCOMING_SLOW_EVERY
    window_start = scheduled - _UPCOMING_WINDOW_BEFORE
    if window_start <= now <= scheduled + _UPCOMING_WINDOW_AFTER:
        return now + _UPCOMING_TICK
    if now < window_start:
        return min(window_start, now + _UPCOMING_SLOW_EVERY)
    return now + _UPCOMING_SLOW_EVERY


async def _watch_upcoming(channel_id: str, entry: dict[str, Any], info: VideoDetails) -> None:
    record = {
        "channel": channel_id,
        "entry": entry,
        "next": next_upcoming_check(info.scheduled_epoch, time.time()),
    }
    await r.get_redis().hset(r.KEY_YOUTUBE_UPCOMING, entry["id"], json.dumps(record))


async def run_upcoming_worker() -> None:
    """Notifie les lives et premières programmés au moment où ils commencent."""
    while True:
        try:
            await check_upcoming()
        except Exception:  # noqa: BLE001 — le worker ne doit jamais mourir
            log.exception("youtube upcoming check failed")
        await asyncio.sleep(_UPCOMING_TICK)


async def check_upcoming() -> None:
    """Un passage : vérifie les lives dus, publie ceux qui ont commencé."""
    client = r.get_redis()
    now = time.time()
    due = {
        vid: record
        for vid, raw in (await client.hgetall(r.KEY_YOUTUBE_UPCOMING)).items()
        if (record := json.loads(raw))["next"] <= now
    }
    ids = list(due)
    for i in range(0, len(ids), MAX_IDS):
        batch = ids[i : i + MAX_IDS]
        details = await fetch_details(batch)
        if details is None:  # API muette : réessayer au prochain passage
            return
        for vid in batch:
            await _settle_upcoming(vid, due[vid], details.get(vid))


async def _settle_upcoming(vid: str, record: dict[str, Any], info: VideoDetails | None) -> None:
    if info and info.is_upcoming:
        await _watch_upcoming(record["channel"], record["entry"], info)
        return
    target = await db.get_target("youtube", record["channel"]) if info else None
    # Vidéo supprimée, plus personne ne suit la chaîne, ou live trop ancien
    # (service arrêté pendant qu'il avait lieu) : oublier sans notifier.
    if info and target and not too_old(info.started_at, hours=24):
        event = await _make_video_event(target, record["entry"], info)
        event["via"] = "upcoming"
        if await publish_event(event):
            await db.touch_event("youtube", target.target_id)
    await r.get_redis().hdel(r.KEY_YOUTUBE_UPCOMING, vid)
