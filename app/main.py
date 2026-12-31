"""Point d'entrée — lance tous les workers asyncio.

Tâches toujours lancées :
  • consumer feeds:commands  (abonnements / désabonnements)
  • scheduler tick           (polling YouTube / RSS / Twitch / Instagram)
  • worker Bluesky Jetstream (websocket temps réel)
  • heartbeat                (healthcheck Railway via Redis)
  • health monitor           (heartbeat sortant vers le Moddy Health Monitor)
  • betterstack heartbeat    (heartbeat sortant vers Better Stack, toutes les 3 min)

  • lives YouTube programmés (si `YOUTUBE_API_KEY`)

Tâches du temps réel, si une URL publique et `PUSH_SECRET` sont fournis :
  • serveur HTTP des callbacks (`app/http_server.py`)
  • renouvellement WebSub    (YouTube + flux RSS qui déclarent un hub)
  • réconciliation EventSub  (Twitch)

Le push est un **accélérateur**, jamais une dépendance : sans configuration, le
service fonctionne en polling, et si le push tombe en marche, le bail
`state.push_until` expire et le polling rapide reprend de lui-même.

Arrêt propre sur SIGINT/SIGTERM : annulation des tâches puis fermeture des pools.
"""

from __future__ import annotations

import asyncio
import signal

from app import __version__
from app.commands import run_commands_consumer
from app.config import settings
from app.connectors import BlueskyConnector, get_connector
from app.core.db import close_db, init_db
from app.core.betterstack_heartbeat import BetterStackHeartbeat
from app.core.health_monitor import HeartbeatClient
from app.core.http import close_http
from app.core.redis import close_redis, get_redis
from app.logging_config import get_logger, setup_logging
from app.schedulers import build_health_checks, build_health_status, run_heartbeat, run_scheduler

log = get_logger("moddy-feeds")


async def _bootstrap() -> None:
    """Vérifie les connexions infra avant de lancer les workers."""
    await init_db()
    await get_redis().ping()
    log.info("infrastructure ready (db + redis)")


async def main() -> None:
    setup_logging()
    log.info("starting moddy-feeds…")
    await _bootstrap()

    # Heartbeat vers le Moddy Health Monitor : fire-and-forget, se désactive
    # proprement si HM_URL/HM_INGEST_TOKEN sont absents (cf. core/health_monitor.py).
    health_monitor = HeartbeatClient(
        "moddy-feeds",
        url=settings.hm_url,
        token=settings.hm_ingest_token,
        version=__version__,
        build=build_health_checks,
    )
    health_monitor.start()

    # Heartbeat sortant vers Better Stack : GET périodique tant que le service
    # va bien, se désactive proprement si BETTERSTACK_HEARTBEAT_URL est absent.
    betterstack_heartbeat = BetterStackHeartbeat(
        url=settings.betterstack_heartbeat_url,
        build_status=build_health_status,
        interval=settings.betterstack_heartbeat_interval_seconds,
    )
    betterstack_heartbeat.start()

    tasks: list[asyncio.Task] = [
        asyncio.create_task(run_commands_consumer(), name="commands"),
        asyncio.create_task(run_scheduler(), name="scheduler"),
        asyncio.create_task(run_heartbeat(), name="heartbeat"),
    ]

    if settings.bluesky_enabled:
        bluesky: BlueskyConnector = get_connector("bluesky")  # type: ignore[assignment]
        tasks.append(asyncio.create_task(bluesky.run(), name="bluesky"))

    if settings.youtube_api_key:
        from app.connectors.youtube import run_upcoming_worker

        tasks.append(asyncio.create_task(run_upcoming_worker(), name="youtube-upcoming"))
    else:
        log.warning("YOUTUBE_API_KEY absent: lives and durations of videos are not known")

    if settings.push_configured:
        from app import http_server, websub
        from app.connectors import twitch_eventsub

        tasks.append(asyncio.create_task(http_server.run_server(), name="http-server"))
        tasks.append(asyncio.create_task(websub.run_renewal_worker(), name="websub-renewal"))
        if settings.twitch_configured:
            tasks.append(asyncio.create_task(twitch_eventsub.run(), name="twitch-eventsub"))
        log.info("push enabled (%s)", settings.public_url)
    else:
        log.warning(
            "push disabled, polling only: needs a public HTTPS domain and PUSH_SECRET "
            "(32 characters or more)"
        )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # pragma: no cover (non-unix)
            pass

    log.info("running %d workers", len(tasks))

    # Si une tâche meurt, on arrête tout (Railway redémarre le process).
    done_task = asyncio.create_task(stop.wait(), name="stop")
    await asyncio.wait({*tasks, done_task}, return_when=asyncio.FIRST_COMPLETED)

    log.info("shutting down…")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await health_monitor.stop()
    await betterstack_heartbeat.stop()
    await _shutdown()


async def _shutdown() -> None:
    await close_http()
    await close_redis()
    await close_db()
    log.info("bye")


if __name__ == "__main__":
    asyncio.run(main())
