"""Schedulers — boucle par tick (poll des cibles dues) + heartbeat Railway.

Un tick sélectionne les cibles dont l'intervalle *effectif* est écoulé et les
poll. L'intervalle effectif n'est pas celui demandé par le bot : il est modulé
en base (cf. `db.claim_due_targets`) selon deux régimes — ralenti si la cible
est couverte par un transport push, accéléré si elle a publié récemment.

Trois propriétés tiennent la latence sous contrôle quand le volume monte :

1. **Drain complet** — un tick redemande des lots tant qu'il en trouve, au lieu
   de s'arrêter à un lot fixe. Sans ça, la capacité est plafonnée à
   `batch_limit / tick` cibles/s : au-delà, la file ne se vide plus et
   l'intervalle réel dérive silencieusement.
2. **Cadence fixe** — on dort `tick - durée_du_tick`, pas `tick` tout court,
   pour que la période reste la période même quand les polls sont lents.
3. **Retard mesuré** — le backlog est échantillonné et loggé en `warn` dès
   qu'il dépasse le seuil, parce qu'une dérive silencieuse est invisible autrement.

Twitch est traité par batch de 100 (Helix /streams) ; les autres par cible.
Concurrence bornée par un sémaphore pour ne pas saturer l'event loop ni le pool DB.
"""

from __future__ import annotations

import asyncio
import time

import httpx

from app.config import (
    HOT_FACTOR,
    HOT_WINDOW_SECONDS,
    POLL_BOUNDS,
    POLLED_PLATFORMS,
    PUSH_FALLBACK_INTERVALS,
    settings,
)
from app.connectors import available_platforms, get_connector
from app.connectors.base import ResolveError
from app.core import db, redis as r
from app.core.events import publish_events
from app.core.security import SSRFError
from app.core.tasks import spawn
from app.logging_config import get_logger

log = get_logger(__name__)

_FAIL_DISABLE_AFTER = 50

# Horodatage (monotonic) du dernier tick scheduler qui s'est terminé sans lever
# — utilisé par `build_health_checks()` pour détecter un scheduler figé.
_last_tick_at: float | None = None
# Un scheduler considéré figé au-delà de ce multiple du tick (cf. build_health_checks).
_STALL_FACTOR = 3
# … mais jamais en dessous : le tick est court (2 s) et un tick qui draine
# plusieurs lots ou attend des sites lents dure légitimement plus longtemps.
_STALL_MIN_SECONDS = 120.0

# Polls en cours, toutes plateformes confondues.
_in_flight: set[asyncio.Task] = set()

# Échantillonnage du retard : toutes les N secondes (requête d'agrégat non gratuite).
_BACKLOG_SAMPLE_EVERY = 60.0
# Au-delà de ce retard, le service ne tient plus la cadence annoncée.
_BACKLOG_WARN_SECONDS = 30.0


def _bounds_map(key: str) -> dict[str, int]:
    """Défauts ou minimums par plateforme, injectés dans la requête SQL."""
    return {
        p: getattr(POLL_BOUNDS[p], key)
        for p in POLLED_PLATFORMS
        if not POLL_BOUNDS[p].realtime
    }


async def run_scheduler() -> None:
    """Boucle principale du scheduler (tick périodique, cadence fixe)."""
    global _last_tick_at
    sem = asyncio.Semaphore(settings.poll_concurrency)
    tick = settings.scheduler_tick_seconds
    loop = asyncio.get_running_loop()
    log.info(
        "scheduler started (tick=%ss, batch=%d, concurrency=%d)",
        tick,
        settings.scheduler_batch_limit,
        settings.poll_concurrency,
    )

    last_sample = 0.0
    while True:
        started = loop.time()
        try:
            await _scheduler_tick(sem)
            _last_tick_at = time.monotonic()
            if started - last_sample >= _BACKLOG_SAMPLE_EVERY:
                last_sample = started
                await _log_backlog()
                if retried := await db.retry_disabled_targets():
                    log.info("retrying %d disabled target(s)", retried)
        except Exception:  # noqa: BLE001 — un tick raté ne doit pas tuer la boucle
            log.exception("scheduler tick failed")

        # Cadence fixe : la durée du tick est absorbée, pas ajoutée.
        await asyncio.sleep(max(0.0, tick - (loop.time() - started)))


async def _scheduler_tick(sem: asyncio.Semaphore) -> None:
    """Draine la file des cibles dues, par lots, jusqu'à épuisement."""
    platforms = [p for p in available_platforms() if p in POLLED_PLATFORMS]
    if not platforms:
        return

    limit = settings.scheduler_batch_limit
    for _ in range(settings.scheduler_max_batches):
        # Contre-pression : ne pas réserver plus que ce qu'on sait traiter bientôt.
        if len(_in_flight) >= limit:
            return
        due = await db.claim_due_targets(
            platforms,
            _bounds_map("default"),
            _bounds_map("min"),
            push_fallback=PUSH_FALLBACK_INTERVALS,
            hot_window=HOT_WINDOW_SECONDS,
            hot_factor=HOT_FACTOR,
            limit=limit,
        )
        if not due:
            return
        _start_batch(sem, due)
        if len(due) < limit:
            return  # file vidée : inutile de redemander


def _start_batch(sem: asyncio.Semaphore, due: list) -> None:
    """Lance les polls d'un lot sans attendre leur fin.

    Les cibles sont déjà réservées en base (`last_poll_at` estampillé), donc un
    tick suivant ne les reprendra pas. Attendre ici ferait patienter toutes les
    plateformes derrière le site le plus lent du lot (jusqu'au timeout HTTP).
    """
    # Twitch : traitement groupé (batching /streams).
    twitch_targets = [t for t in due if t.platform == "twitch"]
    if twitch_targets:
        _track(_poll_twitch(twitch_targets), "poll-twitch")
    for target in due:
        if target.platform != "twitch":
            _track(_poll_one(sem, target), "poll")


def _track(coro, name: str) -> None:
    task = spawn(coro, name)
    _in_flight.add(task)
    task.add_done_callback(_in_flight.discard)


async def _log_backlog() -> None:
    """Mesure le retard du scheduler et alerte s'il décroche."""
    platforms = [p for p in available_platforms() if p in POLLED_PLATFORMS]
    if not platforms:
        return
    count, overdue = await db.scheduler_backlog(
        platforms,
        _bounds_map("default"),
        _bounds_map("min"),
        push_fallback=PUSH_FALLBACK_INTERVALS,
        hot_window=HOT_WINDOW_SECONDS,
        hot_factor=HOT_FACTOR,
    )
    if overdue >= _BACKLOG_WARN_SECONDS:
        log.warning(
            "scheduler behind: %d targets due, oldest overdue by %.0fs "
            "(augmenter POLL_CONCURRENCY/SCHEDULER_BATCH_LIMIT ou scaler)",
            count,
            overdue,
        )
    elif count:
        log.debug("scheduler backlog: %d due, oldest overdue %.1fs", count, overdue)


async def _poll_twitch(targets: list) -> None:
    connector = get_connector("twitch")
    try:
        await connector.poll_batch(targets)  # gère lui-même publish + save_state
    except Exception:  # noqa: BLE001
        log.exception("twitch batch poll failed (%d targets)", len(targets))


async def _poll_one(sem: asyncio.Semaphore, target) -> None:
    connector = get_connector(target.platform)
    async with sem:
        try:
            events = await connector.poll(target)
        except (ResolveError, httpx.HTTPError, SSRFError) as exc:
            reason = exc.code if isinstance(exc, ResolveError) else repr(exc)
            log.warning("poll soft-fail %s:%s — %s", target.platform, target.target_id, reason)
            await db.register_failure(target, disable_after=_FAIL_DISABLE_AFTER)
            return
        except Exception:  # noqa: BLE001
            log.exception("poll crashed %s:%s", target.platform, target.target_id)
            await db.register_failure(target, disable_after=_FAIL_DISABLE_AFTER)
            return

    published_any = await publish_events(events) > 0
    # `mark_polled=False` : la réservation dans `claim_due_targets` a déjà estampillé.
    await db.save_target_state(target, mark_polled=False, had_event=published_any)


async def build_health_checks() -> dict:
    """Construit `{status, checks, meta}` pour le Moddy Health Monitor.

    Dépendances vitales (postgres, redis) mortes → `down`. Scheduler figé
    (aucun tick réussi depuis `_STALL_FACTOR` × l'intervalle) → `degraded` :
    le process est vivant mais ne fait plus son travail.
    """
    checks: dict[str, dict] = {}

    start = time.perf_counter()
    try:
        async with asyncio.timeout(2):
            async with db.get_pool().acquire() as conn:
                await conn.fetchval("SELECT 1")
        checks["postgres"] = {"ok": True, "latency_ms": round((time.perf_counter() - start) * 1000)}
    except Exception as exc:  # noqa: BLE001
        checks["postgres"] = {"ok": False, "error": str(exc)[:120]}

    start = time.perf_counter()
    try:
        async with asyncio.timeout(2):
            await r.get_redis().ping()
        checks["redis"] = {"ok": True, "latency_ms": round((time.perf_counter() - start) * 1000)}
    except Exception as exc:  # noqa: BLE001
        checks["redis"] = {"ok": False, "error": str(exc)[:120]}

    tick = settings.scheduler_tick_seconds
    stall_age = None
    if _last_tick_at is not None:
        stall_age = time.monotonic() - _last_tick_at
    scheduler_ok = stall_age is not None and stall_age <= max(tick * _STALL_FACTOR, _STALL_MIN_SECONDS)
    checks["scheduler"] = {"ok": scheduler_ok, "last_tick_age_s": round(stall_age) if stall_age is not None else None}

    return {
        "status": _status_from_checks(checks),
        "checks": checks,
        "meta": {"last_tick_age_s": checks["scheduler"]["last_tick_age_s"]},
    }


def _status_from_checks(checks: dict[str, dict]) -> str:
    """Décide le statut global à partir des checks (pure, testable sans infra).

    `postgres`/`redis` sont vitaux (indisponibles → `down`). `scheduler` est
    secondaire : le process répond mais ne fait plus son travail → `degraded`.
    """
    if not checks["postgres"]["ok"] or not checks["redis"]["ok"]:
        return "down"
    if not all(c["ok"] for c in checks.values()):
        return "degraded"
    return "ok"


async def build_health_status() -> str:
    """Statut seul (`ok`/`degraded`/`down`), pour le heartbeat Better Stack."""
    checks = await build_health_checks()
    return checks["status"]


async def run_heartbeat() -> None:
    """Écrit `feeds:heartbeat` périodiquement (healthcheck surveillé par le backend)."""
    client = r.get_redis()
    interval = settings.heartbeat_seconds
    loop = asyncio.get_running_loop()
    while True:
        try:
            await client.set(r.KEY_HEARTBEAT, str(loop.time()), ex=interval * 3)
        except Exception:  # noqa: BLE001
            log.warning("heartbeat write failed")
        await asyncio.sleep(interval)
