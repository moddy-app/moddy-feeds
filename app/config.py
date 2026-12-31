"""Configuration centralisée (12-factor) chargée depuis l'environnement.

Tout le réglage du service passe par des variables d'environnement, validées au
démarrage par pydantic-settings. Importer `settings` (singleton) partout ailleurs.
"""

from __future__ import annotations

from dataclasses import dataclass

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


@dataclass(frozen=True)
class PollBounds:
    """Bornes de l'intervalle de polling pour une plateforme (en secondes).

    `min`/`max` permettent de clamp silencieusement la valeur demandée par le bot.
    `default` est utilisé quand aucun intervalle n'est fourni.
    `realtime` = la plateforme ne poll pas (websocket) → le paramètre est ignoré.
    """

    min: int
    max: int
    default: int
    realtime: bool = False

    def clamp(self, value: int | None) -> int | None:
        """Ramène `value` dans [min, max]. None → default. Realtime → None."""
        if self.realtime:
            return None
        if value is None:
            return self.default
        return max(self.min, min(self.max, value))


# Bornes par plateforme — source de vérité unique (cf. PROMPT §2).
#
# Les valeurs sont agressives parce que tous les pollers font du *fetch
# conditionnel* (ETag / Last-Modified) : un poll sans nouveauté coûte un 304 de
# quelques centaines d'octets. Les cibles couvertes par un transport push
# (WebSub YouTube, EventSub Twitch) sont automatiquement ralenties par le
# scheduler — cf. `PUSH_FALLBACK_INTERVALS` : le poll n'est plus qu'un filet.
POLL_BOUNDS: dict[str, PollBounds] = {
    "youtube": PollBounds(min=30, max=3600, default=120),
    "twitch": PollBounds(min=10, max=600, default=30),
    # 60 s pour tout le monde : un flux sans hub WebSub n’a que ce chemin, et un poll
    # sans nouveauté ne coûte qu’un 304.
    "rss": PollBounds(min=60, max=60, default=60),
    "instagram": PollBounds(min=600, max=86_400, default=1800),
    "bluesky": PollBounds(min=0, max=0, default=0, realtime=True),
}

# Intervalle plancher appliqué à une cible dont le push est actif (`state.push_until`
# dans le futur) : inutile de poller vite ce qui arrive déjà en temps réel. Il
# reste court, parce qu'un push perdu n'est rattrapé que par ce poll. Twitch est
# groupé par 100 cibles, donc presque gratuit.
PUSH_FALLBACK_INTERVALS: dict[str, int] = {
    "youtube": 300,
    "twitch": 60,
    "rss": 600,
    "instagram": 1800,
}

# Longueur minimale de PUSH_SECRET : c'est lui qui authentifie les callbacks.
PUSH_SECRET_MIN_LENGTH = 32

# Fenêtre « chaude » : après un événement, une cible est pollée `HOT_FACTOR` fois
# plus vite pendant `HOT_WINDOW_SECONDS`. Les publications sont corrélées (série
# de shorts, redémarrage de stream après une coupure), donc c'est là que la
# réactivité paie le plus. Borné par le `min` de la plateforme.
HOT_WINDOW_SECONDS = 7200
HOT_FACTOR = 3

# Plateformes pollées par le scheduler à chaque tick (Bluesky est temps réel).
POLLED_PLATFORMS: tuple[str, ...] = ("youtube", "rss", "twitch", "instagram")

SUPPORTED_PLATFORMS: frozenset[str] = frozenset(POLL_BOUNDS.keys())


class Settings(BaseSettings):
    """Variables d'environnement du service (cf. PROMPT §11)."""

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # Infrastructure (requis).
    database_url: str = Field(..., alias="DATABASE_URL")
    redis_url: str = Field(..., alias="REDIS_URL")

    # Résolution des handles / API plateformes (optionnels).
    youtube_api_key: str | None = Field(default=None, alias="YOUTUBE_API_KEY")
    twitch_client_id: str | None = Field(default=None, alias="TWITCH_CLIENT_ID")
    twitch_client_secret: str | None = Field(default=None, alias="TWITCH_CLIENT_SECRET")

    # Temps réel (WebSub YouTube/RSS, EventSub Twitch) : exige une URL publique
    # HTTPS et un secret. L'un des deux absent → aucun port ouvert, tout reste en
    # polling. Railway fournit RAILWAY_PUBLIC_DOMAIN dès qu'un domaine est généré.
    public_url_override: str | None = Field(default=None, alias="PUBLIC_URL")
    railway_public_domain: str | None = Field(default=None, alias="RAILWAY_PUBLIC_DOMAIN")
    push_secret: str | None = Field(default=None, alias="PUSH_SECRET")
    http_port: int = Field(default=8080, alias="PORT")
    websub_lease_seconds: int = Field(default=432_000, alias="WEBSUB_LEASE_SECONDS")

    # Réglages runtime (valeurs par défaut sûres).
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    # "console" (lisible), "json" (Railway), ou None → auto selon TTY.
    log_format: str | None = Field(default=None, alias="LOG_FORMAT")
    scheduler_tick_seconds: int = Field(default=2, alias="SCHEDULER_TICK_SECONDS")
    heartbeat_seconds: int = Field(default=30, alias="HEARTBEAT_SECONDS")
    bluesky_enabled: bool = Field(default=True, alias="BLUESKY_ENABLED")
    instagram_enabled: bool = Field(default=False, alias="INSTAGRAM_ENABLED")

    # Moddy Health Monitor (heartbeat sortant, cf. docs/integration.md). Absents
    # → heartbeat désactivé proprement (pas d'impact sur le reste du service).
    hm_url: str | None = Field(default=None, alias="HM_URL")
    hm_ingest_token: str | None = Field(default=None, alias="HM_INGEST_TOKEN")

    # Heartbeat Better Stack (cron/heartbeat monitor, cf. docs/integration.md).
    # URL secrète complète (https://uptime.betterstack.com/api/v1/heartbeat/<TOKEN>).
    # Absent → heartbeat désactivé proprement (pas d'impact sur le reste du service).
    betterstack_heartbeat_url: str | None = Field(default=None, alias="BETTERSTACK_HEARTBEAT_URL")
    betterstack_heartbeat_interval_seconds: int = Field(
        default=180, alias="BETTERSTACK_HEARTBEAT_INTERVAL_SECONDS"
    )

    # Tailles de lot / limites (scalabilité).
    scheduler_batch_limit: int = Field(default=500, alias="SCHEDULER_BATCH_LIMIT")
    # Nb max de lots drainés dans un même tick (garde-fou anti-boucle infinie).
    scheduler_max_batches: int = Field(default=20, alias="SCHEDULER_MAX_BATCHES")
    poll_concurrency: int = Field(default=50, alias="POLL_CONCURRENCY")
    db_pool_max: int = Field(default=20, alias="DB_POOL_MAX")

    @property
    def twitch_configured(self) -> bool:
        return bool(self.twitch_client_id and self.twitch_client_secret)

    @property
    def public_url(self) -> str | None:
        """URL publique du service, sans slash final."""
        if self.public_url_override:
            return self.public_url_override.rstrip("/")
        if self.railway_public_domain:
            return f"https://{self.railway_public_domain}"
        return None

    @property
    def push_configured(self) -> bool:
        """Le temps réel exige une URL publique HTTPS *et* un secret assez long."""
        return bool(
            self.public_url
            and self.public_url.startswith("https://")
            and self.push_secret
            and len(self.push_secret) >= PUSH_SECRET_MIN_LENGTH
        )


# Singleton importable : `from app.config import settings`.
settings = Settings()  # type: ignore[call-arg]
