"""Briques communes aux callbacks push (WebSub, EventSub)."""

from __future__ import annotations

import hashlib
import hmac

from aiohttp import web

from app.config import settings

# Taille max d'une notification (un feed d'une entrée est minuscule).
MAX_BODY_BYTES = 1_048_576


def derive_secret(purpose: str) -> str:
    """Secret propre à un usage, dérivé de `PUSH_SECRET` (64 caractères hexa).

    Un hub WebSub tiers reçoit le secret de *son* flux : il ne doit rien pouvoir
    en déduire pour les autres.
    """
    return hmac.new((settings.push_secret or "").encode(), purpose.encode(), hashlib.sha256).hexdigest()


async def read_body(request: web.Request) -> bytes | None:
    """Corps de la requête, ou None s'il dépasse la limite."""
    body = bytearray()
    async for chunk in request.content.iter_chunked(65_536):
        body += chunk
        if len(body) > MAX_BODY_BYTES:
            return None
    return bytes(body)
