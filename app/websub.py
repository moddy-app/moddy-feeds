"""WebSub (PubSubHubbub) — nouveautés YouTube et RSS poussées par leur hub.

YouTube passe par le hub public de Google ; un flux RSS passe par celui qu'il
déclare (`<link rel="hub">`), s'il en déclare un.

Protocole, côté sécurité (le point qui compte, l'URL étant publique) :

1. L'URL de callback est propre à chaque cible et porte un jeton dérivé de
   `PUSH_SECRET`. Sans ce jeton, n'importe qui pourrait demander au hub de nous
   (dés)abonner à notre place : WebSub n'authentifie pas les demandes.
2. Le hub rappelle en `GET` avec `hub.challenge` → on ne le renvoie que si la
   demande correspond à l'état réel en base.
3. Les notifications arrivent en `POST`, signées `X-Hub-Signature` avec le
   secret de la cible. Une notification non signée est ignorée.

Le bail accordé par le hub est stocké dans `state.push_until` et renouvelé par
`run_renewal_worker`. S'il expire, le polling rapide reprend de lui-même.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import time

from aiohttp import web

from app.config import settings
from app.connectors import get_connector
from app.connectors.base import ResolveError
from app.core import db, security
from app.core.db import Target
from app.core.events import publish_events
from app.core.http import get_http
from app.core.push import derive_secret, read_body
from app.core.tasks import spawn
from app.logging_config import get_logger

log = get_logger(__name__)

ROUTE = "/websub/{platform}/{token}/{target}"

_YOUTUBE_HUB = "https://pubsubhubbub.appspot.com/subscribe"
_YOUTUBE_TOPIC = "https://www.youtube.com/xml/feeds/videos.xml?channel_id={cid}"

# La norme laisse le hub choisir ; ces deux algorithmes couvrent ceux qu'on croise.
_HASHES = {"sha1": hashlib.sha1, "sha256": hashlib.sha256, "sha512": hashlib.sha512}

_LEASE_MAX_SECONDS = 864_000  # 10 jours : borne ce que le hub annonce
_RENEW_MARGIN = 43_200        # renouveler 12 h avant l'expiration
_RENEW_EVERY = 1800
_RENEW_BATCH = 5000
_RENEW_CONCURRENCY = 5


# ─── URL de callback et secrets ────────────────────────────────────────────
def _token(platform: str, target_id: str) -> str:
    return derive_secret(f"websub-url|{platform}|{target_id}")[:32]


def _hub_secret(platform: str, target_id: str) -> str:
    return derive_secret(f"websub-hub|{platform}|{target_id}")


def callback_url(platform: str, target_id: str) -> str:
    encoded = base64.urlsafe_b64encode(target_id.encode()).decode().rstrip("=")
    return f"{settings.public_url}/websub/{platform}/{_token(platform, target_id)}/{encoded}"


def _authenticate(request: web.Request) -> tuple[str, str] | None:
    """(plateforme, target_id) si l'URL porte le bon jeton, None sinon."""
    platform = request.match_info["platform"]
    encoded = request.match_info["target"]
    try:
        target_id = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode()
    except ValueError:
        return None
    if platform not in ("youtube", "rss"):
        return None
    if not hmac.compare_digest(
        _token(platform, target_id).encode(), request.match_info["token"].encode()
    ):
        return None
    return platform, target_id


def verify_signature(secret: str, body: bytes, header: str | None) -> bool:
    """Valide `X-Hub-Signature: <algo>=<hexdigest>` en temps constant."""
    algo, _, digest = (header or "").partition("=")
    hasher = _HASHES.get(algo.strip().lower())
    if hasher is None:
        return False
    expected = hmac.new(secret.encode(), body, hasher).hexdigest()
    return hmac.compare_digest(expected.encode(), digest.strip().lower().encode())


# ─── Demandes au hub ───────────────────────────────────────────────────────
def _hub_and_topic(platform: str, target_id: str, state: dict) -> tuple[str, str] | None:
    """Hub et topic d'une cible, None si elle ne propose pas de push."""
    if platform == "youtube":
        return _YOUTUBE_HUB, _YOUTUBE_TOPIC.format(cid=target_id)
    hub = state.get("hub") or {}
    if hub.get("url") and hub.get("topic"):
        return hub["url"], hub["topic"]
    return None


async def request_subscription(target: Target) -> bool:
    """Demande l'abonnement au hub. La confirmation arrive ensuite en GET."""
    endpoint = _hub_and_topic(target.platform, target.target_id, target.state)
    if endpoint is None:
        return False
    return await _send(target.platform, target.target_id, *endpoint, mode="subscribe")


async def request_unsubscription(platform: str, target_id: str) -> bool:
    """Demande l'arrêt des envois. Un flux RSS n'a plus d'état ici (cible déjà
    supprimée) : son bail expirera seul et ses envois sont refusés d'ici là."""
    endpoint = _hub_and_topic(platform, target_id, {})
    if endpoint is None:
        return False
    return await _send(platform, target_id, *endpoint, mode="unsubscribe")


async def _send(platform: str, target_id: str, hub: str, topic: str, *, mode: str) -> bool:
    if not settings.push_configured:
        return False
    try:
        if platform != "youtube":  # adresse choisie par l'auteur du flux
            await security.assert_url_is_safe(hub)
        resp = await get_http().post(
            hub,
            data={
                "hub.callback": callback_url(platform, target_id),
                "hub.topic": topic,
                "hub.mode": mode,
                "hub.verify": "async",
                "hub.secret": _hub_secret(platform, target_id),
                "hub.lease_seconds": str(settings.websub_lease_seconds),
            },
        )
    except Exception as exc:  # noqa: BLE001 — le polling reste le filet
        log.warning("websub %s failed for %s:%s: %s", mode, platform, target_id, exc)
        return False
    if not resp.is_success:
        log.warning("websub %s %s:%s → HTTP %s", mode, platform, target_id, resp.status_code)
        return False
    log.debug("websub %s requested for %s:%s", mode, platform, target_id)
    return True


# ─── Callbacks ─────────────────────────────────────────────────────────────
async def handle_verification(request: web.Request) -> web.Response:
    """GET : le hub demande confirmation. On compare à l'état réel en base."""
    identity = _authenticate(request)
    if identity is None:
        return web.Response(status=404)
    platform, target_id = identity
    params = request.query
    mode, challenge = params.get("hub.mode"), params.get("hub.challenge")
    target = await db.get_target(platform, target_id)

    if mode == "denied":
        log.warning("websub denied by the hub for %s:%s", platform, target_id)
        await db.clear_push_lease(platform, target_id)
        return web.Response(status=200)
    if not challenge:
        return web.Response(status=400)

    if mode == "unsubscribe" and target is None:
        return web.Response(text=challenge)
    if mode == "subscribe" and target is not None:
        endpoint = _hub_and_topic(platform, target_id, target.state)
        if endpoint and params.get("hub.topic") == endpoint[1]:
            asked = params.get("hub.lease_seconds", "")
            lease = int(asked) if asked.isdigit() else settings.websub_lease_seconds
            lease = min(lease, _LEASE_MAX_SECONDS)
            await db.set_push_lease(platform, target_id, int(time.time()) + lease)
            log.info("websub confirmed for %s:%s (lease %ss)", platform, target_id, lease)
            return web.Response(text=challenge)

    log.info("websub %s refused for %s:%s", mode, platform, target_id)
    return web.Response(status=404)


async def handle_notification(request: web.Request) -> web.Response:
    """POST : contenu poussé par le hub."""
    identity = _authenticate(request)
    if identity is None:
        return web.Response(status=404)
    body = await read_body(request)
    if body is None:
        return web.Response(status=413)
    if not verify_signature(_hub_secret(*identity), body, request.headers.get("X-Hub-Signature")):
        log.warning("websub notification rejected for %s:%s: bad signature", *identity)
        return web.Response(status=403)
    # Répondre vite au hub : le traitement se fait hors du cycle requête/réponse.
    spawn(process_push(*identity, body), "websub-push")
    return web.Response(status=204)


async def process_push(platform: str, target_id: str, body: bytes) -> None:
    """Transforme le feed poussé en événements (même chemin que le poll)."""
    target = await db.get_target(platform, target_id)
    # Une cible non amorcée laisse le poll faire le premier passage, plutôt que
    # de prendre l'historique poussé pour des nouveautés.
    if target is None or not target.state.get("initialized"):
        return
    try:
        events = await get_connector(platform).parse_push(body, target)
    except ResolveError:
        # Hub qui prévient sans joindre le contenu : aller le lire.
        await db.request_poll_now(platform, target_id)
        return
    for event in events:
        event["via"] = "push"
    published = await publish_events(events)
    await db.save_target_state(target, mark_polled=False, had_event=published > 0)


# ─── Renouvellement ────────────────────────────────────────────────────────
async def run_renewal_worker() -> None:
    """(Ré)abonne les cibles sans bail ou dont le bail expire bientôt.

    Couvre aussi le démarrage à froid et l'activation du temps réel sur des
    cibles existantes : elles n'ont pas de bail.
    """
    await asyncio.sleep(5)  # le serveur HTTP doit écouter avant la première confirmation
    while True:
        try:
            await renew_all()
        except Exception:  # noqa: BLE001 — le worker ne doit jamais mourir
            log.exception("websub renewal cycle failed")
        await asyncio.sleep(_RENEW_EVERY)


async def renew_all() -> None:
    deadline = int(time.time()) + _RENEW_MARGIN
    targets = await db.fetch_push_renewals("youtube", deadline, _RENEW_BATCH)
    targets += await db.fetch_push_renewals("rss", deadline, _RENEW_BATCH, state_key="hub")
    accepted = 0
    for i in range(0, len(targets), _RENEW_CONCURRENCY):
        batch = targets[i : i + _RENEW_CONCURRENCY]
        accepted += sum(await asyncio.gather(*(request_subscription(t) for t in batch)))
    if targets:
        log.info("websub renewal: %d/%d request(s) accepted", accepted, len(targets))
