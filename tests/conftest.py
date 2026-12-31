"""Fixtures communes : environnement minimal, Redis en mémoire, HTTP simulé."""

import os

os.environ.setdefault("DATABASE_URL", "postgresql://localhost/test")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")

import json  # noqa: E402
from types import SimpleNamespace  # noqa: E402

import httpx  # noqa: E402
import pytest  # noqa: E402

from app.config import settings  # noqa: E402
from app.core import redis as r  # noqa: E402


class FakeRedis:
    """Les quelques commandes utilisées par les connecteurs, en mémoire."""

    def __init__(self):
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.published: list[dict] = []

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        return True

    async def get(self, key):
        return self.kv.get(key)

    async def delete(self, key):
        self.kv.pop(key, None)

    async def mget(self, keys):
        return [self.kv.get(k) for k in keys]

    async def hset(self, name, key, value):
        self.hashes.setdefault(name, {})[key] = value

    async def hmget(self, name, keys):
        return [self.hashes.get(name, {}).get(k) for k in keys]

    async def hgetall(self, name):
        return dict(self.hashes.get(name, {}))

    async def hdel(self, name, key):
        self.hashes.get(name, {}).pop(key, None)

    async def xadd(self, _stream, fields, **_kwargs):
        self.published.append(json.loads(fields["data"]))


@pytest.fixture
def memory_redis(monkeypatch):
    client = FakeRedis()
    monkeypatch.setattr(r, "get_redis", lambda: client)
    return client


@pytest.fixture
def fake_http(monkeypatch):
    """`fake_http(handler)` remplace le client HTTP partagé par un transport simulé."""
    from app.core import http

    def install(handler):
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(http, "_client", client)

    return install


@pytest.fixture
def push_settings(monkeypatch):
    monkeypatch.setattr(settings, "public_url_override", "https://feeds.example")
    monkeypatch.setattr(settings, "push_secret", "s" * 40)
    monkeypatch.setattr(settings, "twitch_client_id", "id")
    monkeypatch.setattr(settings, "twitch_client_secret", "secret")


@pytest.fixture
def make_target():
    """Cible en mémoire (mêmes attributs que `db.Target`)."""

    def build(platform, target_id, **state):
        return SimpleNamespace(
            platform=platform,
            target_id=target_id,
            display_name="Nom",
            avatar_url=None,
            last_event_at=None,
            state=state,
        )

    return build
