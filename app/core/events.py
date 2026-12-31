"""Pipeline d'événements : normalisation, déduplication et publication.

Tous les connecteurs produisent un dict via `make_event()` puis appellent
`publish_event()`. La dédup s'appuie sur Redis (SET NX EX) pour être partagée et
résistante aux redémarrages.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Literal

from app.core import redis as r
from app.core.timeutils import parse_datetime, to_iso_utc
from app.logging_config import get_logger

log = get_logger(__name__)

# `video`, `short` et `live` pour YouTube, `live` pour Twitch, `post` pour
# Bluesky/Instagram, `article` pour RSS.
EventType = Literal["video", "short", "live", "post", "article"]

# Au-delà, la description ne tiendrait de toute façon pas dans un message.
MAX_DESCRIPTION_LENGTH = 2000


def make_event(
    *,
    event_id: str,
    platform: str,
    type: EventType,
    target_id: str,
    author_name: str | None = None,
    author_avatar: str | None = None,
    author_url: str | None = None,
    title: str | None = None,
    content: str | None = None,
    description: str | None = None,
    url: str | None = None,
    thumbnail: str | None = None,
    image: str | None = None,
    duration: int | None = None,
    game: str | None = None,
    viewers: int | None = None,
    published_at: str | None = None,
) -> dict[str, Any]:
    """Construit un événement normalisé (cf. docs/integration.md §4).

    Clés stables ; une valeur vide est **omise**. `published_at` est ramené en
    ISO 8601 UTC quel que soit le format de la source, et `detected_at` note
    l'instant de la détection : leur écart est la latence du service.
    """
    parsed = parse_datetime(published_at)
    event = {
        "author_name": author_name,
        "author_avatar": author_avatar,
        "author_url": author_url,
        "title": title,
        "content": content,
        "description": (description or "").strip()[:MAX_DESCRIPTION_LENGTH],
        "url": url,
        "thumbnail": thumbnail,
        "image": image,
        "duration": duration,
        "game": game,
        "viewers": viewers,
        "published_at": to_iso_utc(parsed) if parsed else published_at,
    }
    return {
        "event_id": event_id,
        "platform": platform,
        "type": type,
        "target_id": target_id,
        **{k: v for k, v in event.items() if v not in (None, "", 0)},
        "detected_at": to_iso_utc(datetime.now(timezone.utc)),
    }


def _log_published(event: dict[str, Any]) -> None:
    """Trace la publication et son délai de détection (publication → détection)."""
    published = parse_datetime(event.get("published_at"))
    detected = parse_datetime(event.get("detected_at"))
    delay = round((detected - published).total_seconds(), 1) if published and detected else None
    log.info(
        "published %s (%s) detection_delay=%ss via=%s",
        event["event_id"],
        event.get("type"),
        delay,
        event.get("via", "poll"),
    )


async def already_seen(event_ids: list[str]) -> set[str]:
    """Sous-ensemble des événements déjà vus (lecture seule, ne pose rien).

    Sert à ne pas payer un appel d'API pour enrichir un contenu déjà notifié. La
    dédup reste celle de `publish_event`.
    """
    if not event_ids:
        return set()
    values = await r.get_redis().mget([r.dedup_key(e) for e in event_ids])
    return {e for e, v in zip(event_ids, values) if v is not None}


async def is_duplicate(event_id: str) -> bool:
    """True si l'événement a déjà été vu (pose le marqueur sinon). Atomique via SET NX."""
    client = r.get_redis()
    created = await client.set(r.dedup_key(event_id), "1", nx=True, ex=r.DEDUP_TTL_SECONDS)
    return not created


async def mark_seen(event_id: str) -> None:
    """Marque un événement comme vu SANS le publier (premier poll d'une cible)."""
    client = r.get_redis()
    await client.set(r.dedup_key(event_id), "1", nx=True, ex=r.DEDUP_TTL_SECONDS)


async def publish_event(event: dict[str, Any]) -> bool:
    """Publie sur `notifications:queue` si non dupliqué. Retourne True si publié."""
    event_id = event["event_id"]
    if await is_duplicate(event_id):
        log.debug("dedup skip %s", event_id)
        return False

    client = r.get_redis()
    await client.xadd(
        r.STREAM_NOTIFICATIONS,
        {"data": json.dumps(event, separators=(",", ":"))},
        maxlen=r.NOTIFICATIONS_MAXLEN,
        approximate=True,
    )
    _log_published(event)
    return True


async def publish_events(events: list[dict[str, Any]]) -> int:
    """Publie un lot d'événements en 2 aller-retours Redis. Retourne le nb publié.

    Le `SET NX` reste la seule porte d'entrée (invariant de dédup) : il est
    simplement pipeliné pour tout le lot, puis seuls les survivants sont `xadd`
    en un second pipeline. Sur une chaîne qui publie 5 vidéos d'un coup, ça passe
    de 10 aller-retours séquentiels à 2.
    """
    if not events:
        return 0
    if len(events) == 1:
        return 1 if await publish_event(events[0]) else 0

    client = r.get_redis()

    dedup = client.pipeline(transaction=False)
    for event in events:
        dedup.set(r.dedup_key(event["event_id"]), "1", nx=True, ex=r.DEDUP_TTL_SECONDS)
    created = await dedup.execute()

    fresh = [e for e, ok in zip(events, created) if ok]
    if not fresh:
        return 0

    publish = client.pipeline(transaction=False)
    for event in fresh:
        publish.xadd(
            r.STREAM_NOTIFICATIONS,
            {"data": json.dumps(event, separators=(",", ":"))},
            maxlen=r.NOTIFICATIONS_MAXLEN,
            approximate=True,
        )
    await publish.execute()

    for event in fresh:
        _log_published(event)
    return len(fresh)
