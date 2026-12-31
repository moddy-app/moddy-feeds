"""Twitch EventSub en transport **webhook** — live détecté en quelques secondes.

Pourquoi le webhook et pas le websocket sortant : un websocket est limité à un
coût total de 10 par compte Twitch, et suivre une chaîne qui n'a pas autorisé
notre application coûte 1. Il ne couvrirait donc que 10 chaînes. Le webhook
s'utilise avec le token applicatif, sans compte humain derrière.

Sécurité (l'URL est publique) : chaque message est signé en HMAC-SHA256 avec
notre secret, sur son identifiant, sa date et son corps. Un message non signé,
mal signé ou vieux de plus de 10 minutes est rejeté.

Cohabitation avec le polling : même `event_id` (`twitch:{stream_id}`), donc une
seule notification. Une cible couverte porte un bail court (`state.push_until`)
que la réconciliation renouvelle ; si Twitch suspend un abonnement ou si ce
worker s'arrête, le bail expire et le polling rapide reprend.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from datetime import datetime, timezone
from typing import Any

import httpx
from aiohttp import web

from app.config import settings
from app.connectors.twitch import make_live_event
from app.core import db, redis as r
from app.core.events import publish_event
from app.core.http import get_http
from app.core.push import derive_secret, read_body
from app.core.tasks import spawn
from app.core.timeutils import parse_datetime
from app.logging_config import get_logger

log = get_logger(__name__)

CALLBACK_PATH = "/eventsub/twitch"

_SUBSCRIPTIONS_URL = "https://api.twitch.tv/helix/eventsub/subscriptions"
_STREAMS_URL = "https://api.twitch.tv/helix/streams"
_CHANNELS_URL = "https://api.twitch.tv/helix/channels"

_MESSAGE_MAX_AGE = 600  # au-delà, c'est peut-être un message rejoué
_LEASE_SECONDS = 1800
_RECONCILE_EVERY = 600
_CREATE_CONCURRENCY = 5
# Statuts d'un abonnement qui marche, ou qui attend la réponse à son challenge.
_ENABLED = "enabled"
_PENDING = "webhook_callback_verification_pending"


def callback_url() -> str:
    return f"{settings.public_url}{CALLBACK_PATH}"


def is_enabled() -> bool:
    return settings.push_configured and settings.twitch_configured


# ─── Réception ─────────────────────────────────────────────────────────────
def verify_message(secret: str, headers: Any, body: bytes, now: datetime) -> bool:
    """Signature et fraîcheur d'un message EventSub."""
    message_id = headers.get("Twitch-Eventsub-Message-Id", "")
    timestamp = headers.get("Twitch-Eventsub-Message-Timestamp", "")
    signature = headers.get("Twitch-Eventsub-Message-Signature", "")
    signed = (message_id + timestamp).encode() + body
    expected = "sha256=" + hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected.encode(), signature.encode()):
        return False
    # Twitch envoie des nanosecondes, que `fromisoformat` refuse.
    sent_at = parse_datetime(timestamp.split(".")[0].rstrip("Z") + "Z")
    return sent_at is not None and abs((now - sent_at).total_seconds()) <= _MESSAGE_MAX_AGE


async def handle_callback(request: web.Request) -> web.Response:
    """Point d'entrée HTTP : challenge, notification ou révocation."""
    body = await read_body(request)
    if body is None:
        return web.Response(status=413)
    if not verify_message(
        derive_secret("eventsub"), request.headers, body, datetime.now(timezone.utc)
    ):
        log.warning("eventsub message rejected: bad signature or too old")
        return web.Response(status=403)

    try:
        payload = json.loads(body)
    except ValueError:
        return web.Response(status=400)

    kind = request.headers.get("Twitch-Eventsub-Message-Type")
    subscription = payload.get("subscription") or {}
    if kind == "webhook_callback_verification":
        target_id = (subscription.get("condition") or {}).get("broadcaster_user_id", "")
        await db.set_push_lease("twitch", target_id, int(time.time()) + _LEASE_SECONDS)
        return web.Response(text=payload.get("challenge", ""), content_type="text/plain")
    if kind == "notification" and subscription.get("type") == "stream.online":
        # Twitch suspend un callback lent : répondre d'abord, traiter ensuite.
        spawn(process_online(payload.get("event") or {}), "eventsub-online")
    elif kind == "revocation":
        target_id = (subscription.get("condition") or {}).get("broadcaster_user_id", "")
        log.warning("eventsub revoked for %s (%s)", target_id, subscription.get("status"))
        await db.clear_push_lease("twitch", target_id)
    return web.Response(status=204)


async def process_online(event: dict[str, Any]) -> None:
    """Publie le début d'un live, enrichi du titre, du jeu et de la miniature."""
    user_id, stream_id = event.get("broadcaster_user_id"), event.get("id")
    if not user_id or not stream_id or event.get("type") != "live":
        return
    target = await db.get_target("twitch", user_id)
    if target is None:  # désabonnée entre-temps
        return

    stream = await _stream_details(event)
    live = make_live_event(stream, target.display_name, target.avatar_url)
    live["via"] = "push"
    if await publish_event(live):
        # Le poller gère la fin du live ; ici on note seulement son début.
        target.state.update(live=True, offline_cycles=0)
        await db.save_target_state(target, mark_polled=False, had_event=True)


async def _stream_details(event: dict[str, Any]) -> dict[str, Any]:
    """Objet stream complet, au format de `/streams`.

    `/streams` met parfois quelques dizaines de secondes à connaître un live qui
    vient de commencer. `/channels` donne tout de suite le titre et le jeu : on
    complète avec lui plutôt que d'attendre.
    """
    user_id, login = event["broadcaster_user_id"], event.get("broadcaster_user_login", "")
    stream = {
        "id": event["id"],
        "user_id": user_id,
        "user_login": login,
        "user_name": event.get("broadcaster_user_name"),
        "started_at": event.get("started_at"),
        "thumbnail_url": "https://static-cdn.jtvnw.net/previews-ttv/"
        f"live_user_{login}-{{width}}x{{height}}.jpg",
    }
    found, channel = await asyncio.gather(
        _helix_first(_STREAMS_URL, {"user_id": user_id}),
        _helix_first(_CHANNELS_URL, {"broadcaster_id": user_id}),
    )
    if found and found.get("id") == event["id"]:
        return found
    if channel:
        stream.update(title=channel.get("title"), game_name=channel.get("game_name"))
    return stream


async def _helix_first(url: str, params: dict[str, str]) -> dict[str, Any] | None:
    try:
        async with asyncio.timeout(4):
            resp = await get_http().get(url, params=params, headers=await _headers())
        data = resp.json().get("data") if resp.status_code == 200 else None
        return data[0] if data else None
    except Exception as exc:  # noqa: BLE001 — l'enrichissement est facultatif
        log.warning("twitch enrichment failed: %s", type(exc).__name__)
        return None


async def _headers() -> dict[str, str]:
    from app.connectors import get_connector

    return await get_connector("twitch").app_headers()  # type: ignore[attr-defined]


# ─── Abonnements ───────────────────────────────────────────────────────────
async def subscribe(target_id: str) -> int | None:
    """Demande à Twitch de nous pousser les lives d'une chaîne. Retourne le statut HTTP.

    Le bail n'est posé qu'à la réception du challenge : tant que Twitch n'a pas
    prouvé qu'il nous joint, la cible reste en polling rapide.
    """
    if not is_enabled():
        return None
    try:
        resp = await get_http().post(
            _SUBSCRIPTIONS_URL,
            headers=await _headers(),
            json={
                "type": "stream.online",
                "version": "1",
                "condition": {"broadcaster_user_id": target_id},
                "transport": {
                    "method": "webhook",
                    "callback": callback_url(),
                    "secret": derive_secret("eventsub"),
                },
            },
        )
    except Exception as exc:  # noqa: BLE001 — le polling reste le filet
        log.warning("eventsub subscribe failed for %s: %s", target_id, exc)
        return None
    if resp.status_code not in (202, 409):  # 409 = déjà abonné
        log.warning(
            "eventsub subscribe %s → HTTP %s: %s", target_id, resp.status_code, resp.text[:200]
        )
    return resp.status_code


async def _list_subscriptions() -> list[dict[str, Any]]:
    """Tous les abonnements `stream.online` de l'application. Lève en cas d'échec."""
    subscriptions: list[dict[str, Any]] = []
    params = {"type": "stream.online"}
    while True:
        resp = await get_http().get(_SUBSCRIPTIONS_URL, params=params, headers=await _headers())
        resp.raise_for_status()
        page = resp.json()
        subscriptions += page.get("data") or []
        cursor = (page.get("pagination") or {}).get("cursor")
        if not cursor:
            return subscriptions
        params = {"type": "stream.online", "after": cursor}


def plan_reconciliation(
    subscriptions: list[dict[str, Any]], wanted: set[str], callback: str
) -> tuple[set[str], list[str], list[str]]:
    """Compare Twitch et la base : (chaînes couvertes, à créer, abonnements à supprimer).

    Un abonnement dont le callback n'est pas le nôtre est laissé tranquille : la
    même application Twitch peut servir à un autre environnement.
    """
    covered: set[str] = set()
    present: set[str] = set()
    to_delete: list[str] = []
    for sub in subscriptions:
        if (sub.get("transport") or {}).get("callback") != callback:
            continue
        target_id = (sub.get("condition") or {}).get("broadcaster_user_id")
        status = sub.get("status")
        if target_id not in wanted or target_id in present or status not in (_ENABLED, _PENDING):
            to_delete.append(sub["id"])
            continue
        present.add(target_id)
        if status == _ENABLED:
            covered.add(target_id)
    return covered, sorted(wanted - present), to_delete


async def reconcile() -> None:
    """Aligne les abonnements Twitch sur les cibles suivies et renouvelle les baux."""
    targets = await db.fetch_active_targets("twitch")
    covered, to_create, to_delete = plan_reconciliation(
        await _list_subscriptions(), {t.target_id for t in targets}, callback_url()
    )
    until = int(time.time()) + _LEASE_SECONDS
    for target_id in covered:
        await db.set_push_lease("twitch", target_id, until)
    for sub_id in to_delete:
        await get_http().delete(_SUBSCRIPTIONS_URL, params={"id": sub_id}, headers=await _headers())

    # Les chaînes actives d'abord, au cas où Twitch refuserait la suite.
    last_event = {t.target_id: t.last_event_at.timestamp() if t.last_event_at else 0 for t in targets}
    to_create.sort(key=lambda tid: last_event[tid], reverse=True)
    for i in range(0, len(to_create), _CREATE_CONCURRENCY):
        batch = to_create[i : i + _CREATE_CONCURRENCY]
        statuses = await asyncio.gather(*(subscribe(t) for t in batch))
        if 429 in statuses:
            log.warning(
                "eventsub limit reached: %d channel(s) stay on polling", len(to_create) - i
            )
            break
    log.info(
        "eventsub: %d covered, %d requested, %d removed",
        len(covered),
        len(to_create),
        len(to_delete),
    )


async def run() -> None:
    """Réconciliation périodique (la première couvre le démarrage à froid)."""
    await asyncio.sleep(5)  # le serveur HTTP doit écouter avant le premier challenge
    while True:
        try:
            await reconcile()
        except httpx.HTTPStatusError as exc:
            log.warning("eventsub reconcile: HTTP %s", exc.response.status_code)
            if exc.response.status_code == 401:
                await r.get_redis().delete(r.KEY_TWITCH_TOKEN)
        except Exception:  # noqa: BLE001 — le worker ne doit jamais mourir
            log.exception("eventsub reconcile failed")
        await asyncio.sleep(_RECONCILE_EVERY)
