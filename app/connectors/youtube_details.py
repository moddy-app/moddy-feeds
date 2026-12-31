"""Détails d'une vidéo YouTube : type (vidéo, short, live), durée, miniature.

Deux sources, de la plus riche à la plus pauvre :

- **Data API v3** (`YOUTUBE_API_KEY`) : `videos.list`, 1 unité de quota pour 50
  vidéos au plus. Seule source qui dit si une vidéo est un live, s'il est
  seulement programmé, et combien dure une vidéo.
- **`/shorts/{id}`** (sans clé) : YouTube répond 200 pour un short et redirige
  vers `/watch` pour tout le reste.

Rien ici n'est bloquant : si une source ne répond pas, la vidéo est notifiée
quand même, avec les champs connus.
"""

from __future__ import annotations

import asyncio
import re
import time
from dataclasses import dataclass
from typing import Any

import httpx

from app.config import settings
from app.core.http import get_http
from app.core.timeutils import parse_datetime
from app.logging_config import get_logger

log = get_logger(__name__)

_VIDEOS_URL = "https://www.googleapis.com/youtube/v3/videos"
_SHORTS_URL = "https://www.youtube.com/shorts/{vid}"
# Vidéos par appel (limite de l'API).
MAX_IDS = 50

# Un short dure 3 minutes au plus : au-delà, inutile de poser la question.
_SHORT_MAX_SECONDS = 180

# Quota épuisé ou clé refusée : ne plus appeler l'API pendant ce temps.
_API_PAUSE_SECONDS = 1800
_api_paused_until = 0.0

_DURATION_RE = re.compile(r"P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?")


@dataclass(frozen=True)
class VideoDetails:
    """Ce que l'API sait d'une vidéo."""

    broadcast: str = "none"  # none | upcoming | live
    duration: int | None = None
    thumbnail: str | None = None
    description: str | None = None
    viewers: int | None = None
    started_at: str | None = None
    scheduled_at: str | None = None

    @property
    def is_live(self) -> bool:
        """En direct maintenant. Une première a déjà une durée : c'est une vidéo."""
        return self.broadcast == "live" and not self.duration

    @property
    def is_upcoming(self) -> bool:
        return self.broadcast == "upcoming"

    @property
    def scheduled_epoch(self) -> float | None:
        dt = parse_datetime(self.scheduled_at)
        return dt.timestamp() if dt else None


def parse_duration(value: str | None) -> int | None:
    """`PT1H2M3S` → 3723. None si absente, illisible ou nulle (live en cours)."""
    match = _DURATION_RE.fullmatch(value or "")
    if not match:
        return None
    days, hours, minutes, seconds = (int(g or 0) for g in match.groups())
    return days * 86_400 + hours * 3600 + minutes * 60 + seconds or None


def parse_details(item: dict[str, Any]) -> VideoDetails:
    """Lit un élément de la réponse `videos.list`."""
    snippet = item.get("snippet") or {}
    live = item.get("liveStreamingDetails") or {}
    thumbs = snippet.get("thumbnails") or {}
    best = next((thumbs[k] for k in ("maxres", "standard", "high") if k in thumbs), {})
    viewers = live.get("concurrentViewers")
    return VideoDetails(
        broadcast=snippet.get("liveBroadcastContent") or "none",
        duration=parse_duration((item.get("contentDetails") or {}).get("duration")),
        thumbnail=best.get("url"),
        description=snippet.get("description"),
        viewers=int(viewers) if str(viewers or "").isdigit() else None,
        started_at=live.get("actualStartTime"),
        scheduled_at=live.get("scheduledStartTime"),
    )


async def fetch_details(video_ids: list[str]) -> dict[str, VideoDetails] | None:
    """Détails de `MAX_IDS` vidéos au plus ; celles que l'API ne connaît pas manquent.

    None si l'API n'a pas répondu (pas de clé, quota, panne) : à ne pas confondre
    avec une vidéo supprimée.
    """
    global _api_paused_until
    if not video_ids or not settings.youtube_api_key or time.monotonic() < _api_paused_until:
        return None
    try:
        resp = await get_http().get(
            _VIDEOS_URL,
            params={
                "part": "snippet,contentDetails,liveStreamingDetails",
                "id": ",".join(video_ids[:MAX_IDS]),
                "key": settings.youtube_api_key,
            },
        )
    except httpx.HTTPError as exc:
        # Sans le message : il peut contenir l'URL, donc la clé.
        log.warning("youtube videos.list failed: %s", type(exc).__name__)
        return None
    if resp.status_code != 200:
        if resp.status_code in (400, 403, 429):
            _api_paused_until = time.monotonic() + _API_PAUSE_SECONDS
        log.warning("youtube videos.list HTTP %s — types et durées indisponibles", resp.status_code)
        return None
    return {item["id"]: parse_details(item) for item in resp.json().get("items") or []}


async def is_short(video_id: str, link: str | None, duration: int | None) -> bool:
    """La vidéo est-elle un short ? En cas de doute, non."""
    if link and "/shorts/" in link:
        return True
    if duration and duration > _SHORT_MAX_SECONDS:
        return False
    try:
        async with asyncio.timeout(4):
            resp = await get_http().head(_SHORTS_URL.format(vid=video_id))
    except (httpx.HTTPError, TimeoutError):
        return False
    return resp.status_code == 200
