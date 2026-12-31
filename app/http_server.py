"""Serveur HTTP des callbacks push — le **seul** HTTP entrant du service.

Il ne démarre que si une URL publique et `PUSH_SECRET` sont fournis
(cf. `settings.push_configured`). Toute requête est authentifiée par son module.
"""

from __future__ import annotations

import asyncio

from aiohttp import web

from app import websub
from app.config import settings
from app.connectors import twitch_eventsub
from app.core.push import MAX_BODY_BYTES
from app.logging_config import get_logger

log = get_logger(__name__)


async def _handle_health(_: web.Request) -> web.Response:
    return web.Response(text="ok")


def build_app() -> web.Application:
    app = web.Application(client_max_size=MAX_BODY_BYTES)
    app.router.add_get("/health", _handle_health)
    app.router.add_get(websub.ROUTE, websub.handle_verification)
    app.router.add_post(websub.ROUTE, websub.handle_notification)
    if settings.twitch_configured:
        app.router.add_post(twitch_eventsub.CALLBACK_PATH, twitch_eventsub.handle_callback)
    return app


async def run_server() -> None:
    """Sert les callbacks jusqu'à annulation de la tâche."""
    runner = web.AppRunner(build_app(), access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, "0.0.0.0", settings.http_port).start()
        log.info("push server listening on :%d (%s)", settings.http_port, settings.public_url)
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()
