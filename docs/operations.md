# Exploitation (Railway)

## Déploiement

Le service tourne sur **Railway** comme worker. Il n'écoute sur aucun port, sauf
si le temps réel est configuré (cf. § « Temps réel » ci-dessous).

- `Dockerfile` : image `python:3.11-slim`, utilisateur non-root.
- `railway.json` : builder Dockerfile, `startCommand: python -m app.main`,
  `restartPolicyType: ON_FAILURE` (10 retries).

Provisionner sur Railway :
1. Un service **PostgreSQL** dédié → fournit `DATABASE_URL`.
2. Le **Redis partagé** avec le bot → `REDIS_URL`.
3. Déployer ce repo ; les migrations s'appliquent automatiquement au boot.

## Variables d'environnement

| Variable | Requis | Rôle |
|---|---|---|
| `DATABASE_URL` | ✅ | PostgreSQL dédiée (targets + state) |
| `REDIS_URL` | ✅ | Redis **partagé** avec le bot (commandes + queue) |
| `YOUTUBE_API_KEY` | ⬜ | Résolution @handle fiable (sinon scraping HTML) |
| `TWITCH_CLIENT_ID` | ⬜* | App Twitch (*requis pour Twitch) |
| `TWITCH_CLIENT_SECRET` | ⬜* | App Twitch (*requis pour Twitch) |
| `LOG_LEVEL` | ⬜ | `INFO` par défaut |
| `LOG_FORMAT` | ⬜ | `console` \| `json` (auto : `json` hors TTY / Railway) |
| `PUSH_SECRET` | ⬜ | active le temps réel (32 caractères au moins) — **ouvre un port HTTP** |
| `PUBLIC_URL` | ⬜ | URL publique HTTPS ; inutile sur Railway une fois un domaine généré |
| `WEBSUB_LEASE_SECONDS` | ⬜ | durée demandée au hub (déf. 432000) |
| `PORT` | ⬜ | port d'écoute des callbacks (déf. 8080, fourni par Railway) |
| `SCHEDULER_TICK_SECONDS` | ⬜ | période du tick (déf. 2) |
| `HEARTBEAT_SECONDS` | ⬜ | période heartbeat (déf. 30) |
| `BLUESKY_ENABLED` | ⬜ | `true` par défaut |
| `INSTAGRAM_ENABLED` | ⬜ | `false` par défaut |
| `SCHEDULER_BATCH_LIMIT` | ⬜ | taille d'un lot réservé (déf. 500) |
| `SCHEDULER_MAX_BATCHES` | ⬜ | lots max drainés par tick (déf. 20) |
| `POLL_CONCURRENCY` | ⬜ | polls HTTP simultanés (déf. 50) |
| `DB_POOL_MAX` | ⬜ | taille max du pool asyncpg (déf. 20) |
| `HM_URL` | ⬜ | Moddy Health Monitor (sans slash final) — absent ⇒ heartbeat désactivé |
| `HM_INGEST_TOKEN` | ⬜* | token d'ingestion (*requis avec `HM_URL`) |
| `BETTERSTACK_HEARTBEAT_URL` | ⬜ | URL secrète du heartbeat Better Stack — absente ⇒ heartbeat désactivé |
| `BETTERSTACK_HEARTBEAT_INTERVAL_SECONDS` | ⬜ | période du ping (déf. 180 = 3 min, doit matcher la config Better Stack) |

## Temps réel (optionnel)

Sans lui le service fonctionne, en polling. L'activer ne change pas le contrat
Redis.

1. Railway → service `moddy-feeds` → Settings → Networking → **Generate Domain**.
2. Variable `PUSH_SECRET` = résultat de `openssl rand -hex 32`.
3. Redéployer. Au boot : `push enabled (https://…)`, `push server listening`, puis
   `websub confirmed for youtube:…` et `eventsub: N covered, M requested`.

Tout le reste est automatique : les chaînes et flux déjà suivis sont abonnés au
démarrage. `/health` peut servir de `healthcheckPath` Railway **uniquement** si le
temps réel est activé (sinon rien n'écoute).

`YOUTUBE_API_KEY` est nécessaire pour reconnaître les lives (cf. `connectors.md`).

Changer `PUSH_SECRET` invalide les abonnements en cours : ils sont recréés au
cycle suivant côté WebSub (à l'échéance du bail) et côté Twitch (après suspension) ;
d'ici là, le polling prend le relais. Pour revenir en arrière : retirer la
variable et redéployer.

## Surveiller la latence

**Par notification** — le service logge `published <event_id> (<type>)
detection_delay=<s>s via=<poll|push|upcoming>` (publication → détection), et le bot
logge `[Social] delivered` avec le délai total (publication → envoi). Comparer les
deux dit si le retard vient de la source, du service ou de l'envoi. Objectif du
ticket : moins de 2 minutes.

La métrique à regarder est le **retard du scheduler**, échantillonné toutes les
60 s. Au-delà de 30 s de retard, un `warn` est émis :

```
scheduler behind: 1240 targets due, oldest overdue by 95s
```

Ça veut dire que la file de cibles dues ne se vide plus : l'intervalle réel n'est
plus celui annoncé aux utilisateurs. Dans l'ordre : augmenter `POLL_CONCURRENCY`,
puis `SCHEDULER_BATCH_LIMIT`, puis `DB_POOL_MAX` ; si le retard persiste, lancer
une seconde instance (la réservation `FOR UPDATE SKIP LOCKED` permet à plusieurs
instances de drainer la même file sans doublon).

## Logs

Les logs sont conçus pour être **lisibles à l'œil en local** et **exploitables par
Railway en prod** :

- **`LOG_FORMAT=console`** (auto en terminal) : ligne colorée et alignée
  `HH:MM:SS  LEVEL  module  message`.
- **`LOG_FORMAT=json`** (auto hors TTY, donc sur Railway) : une ligne JSON par log
  avec un champ **`level`** que Railway reconnaît pour **colorer et filtrer par
  sévérité**. Mapping :

  | Python | `level` Railway |
  |---|---|
  | DEBUG | `debug` |
  | INFO | `info` |
  | WARNING | `warn` |
  | ERROR / CRITICAL | `error` |

  Exemple : `{"level":"info","logger":"app.commands","message":"subscribed youtube:UC… (poll=120, new=True)","time":"…"}`

`PYTHONUNBUFFERED=1` (Dockerfile) garantit que les logs sortent immédiatement.
Pour filtrer dans Railway : utiliser le sélecteur de niveau (`error`, `warn`…).

### Conventions de niveaux

- `INFO` : cycle de vie normal (abonnements, événements publiés, connexions).
- `WARNING` (`warn`) : dégradation récupérable (échec réseau ponctuel, reconnexion
  Bluesky, `/streams` non-200).
- `ERROR` : exception inattendue (crash d'une commande, d'un tick) — toujours
  accompagnée de la stacktrace dans le champ `error`.

## Healthcheck / monitoring

- Le worker `heartbeat` écrit `feeds:heartbeat` toutes les 30 s (TTL ~90 s). Le
  backend surveille la présence de cette clé (`EXISTS feeds:heartbeat`).
- Si `HM_URL`/`HM_INGEST_TOKEN` sont renseignés, un heartbeat sortant est aussi
  poussé toutes les 20 s vers le **Moddy Health Monitor**
  (`POST $HM_URL/ingest/heartbeat`, cf. `app/core/health_monitor.py`). Fire-and-
  forget : un échec ne fait que logger un warning, jamais planter le service.
  Statut calculé par `build_health_checks()` (`app/schedulers.py`) :
  - `postgres`/`redis` injoignables → `down`.
  - scheduler figé (aucun tick réussi depuis 2 minutes) → `degraded`.
  - sinon → `ok`.
- Si `BETTERSTACK_HEARTBEAT_URL` est renseignée, un heartbeat Better Stack
  (cron/heartbeat monitor) est aussi pingé toutes les
  `BETTERSTACK_HEARTBEAT_INTERVAL_SECONDS` (déf. 180 s = 3 min, cf.
  `app/core/betterstack_heartbeat.py`) :
  - statut `ok` (même calcul que ci-dessus) → `GET $BETTERSTACK_HEARTBEAT_URL`.
  - sinon (`degraded`/`down`) → `GET $BETTERSTACK_HEARTBEAT_URL/fail`, pour
    déclencher l'incident sans attendre le délai de grâce.
  - Fire-and-forget : un échec ne fait que logger un warning.
  - La fréquence et la grace period doivent être configurées côté Better Stack
    pour matcher `BETTERSTACK_HEARTBEAT_INTERVAL_SECONDS`.
- Railway redémarre automatiquement le process sur crash (`ON_FAILURE`).
- Indicateurs utiles à grapher côté backend :
  - longueur de `notifications:queue` (`XLEN`) — alerte si le bot ne consomme pas.
  - longueur du backlog `feeds:commands` du group `moddy-feeds` (`XPENDING`).

## Scalabilité

| Aspect | Capacité |
|---|---|
| Twitch | `/streams` accepte 100 user_id/req, rate limit ≈ 800 req/min → ~80 000 streamers/min |
| YouTube/RSS | RSS : poll conditionnel (304) très léger. YouTube : feed complet (~15 entrées) à chaque lecture. Concurrence `POLL_CONCURRENCY` (déf. 50) |
| Bluesky | 10 000 DIDs/connexion ; au-delà, ouvrir plusieurs connexions (évolution) |
| Twitch EventSub | plafond de coût fixé par Twitch (`max_total_cost`) ; au-delà (429, loggé), le reste reste en polling |
| DB | `idx_targets_active_due` → sélection des cibles dues en ~1,3 ms pour 50 000 cibles |

### Lancer plusieurs instances

- **Worker commandes** : le consumer group `moddy-feeds` garantit qu'une commande
  n'est traitée qu'une fois → scaling horizontal sûr.
- **Scheduler** : la réservation des cibles se fait en `FOR UPDATE SKIP LOCKED`
  dans la requête de sélection → deux instances ne peuvent pas servir la même
  cible. Scaling horizontal sûr, et c'est le levier à utiliser si le retard du
  scheduler ne se résorbe pas.
- **Bluesky** : le worker maintient un état websocket en mémoire ; garder **une
  seule instance** Bluesky (ou sharder les DIDs par instance — évolution).
- **Push** : l'état est en base et les callbacks peuvent arriver sur n'importe
  quelle instance. Garder tout de même **une seule instance** des workers de
  renouvellement : plusieurs feraient les mêmes demandes en double.

> Recommandation v1 : **une seule instance** du service suffit largement aux
> besoins (des dizaines de milliers de cibles). Scaler les commandes en premier
> si nécessaire.

## Robustesse intégrée

- Cibles en échec : `failing` après le 1ᵉʳ échec, `disabled` après ~50 échecs
  consécutifs (RSS injoignable, chaîne supprimée…). Une cible `failing` continue
  d'être pollée, simplement **espacée** proportionnellement à `fail_count`
  (×2, ×3… plafonné à ×10) : une erreur réseau isolée ne doit pas rendre une
  cible muette. Une cible `disabled` reçoit un essai toutes les 24 h, et redevient
  active dès qu'il réussit ou que quelqu'un s'y réabonne.
- Anti-faux-positif Twitch : 3 cycles offline avant de clore un live.
- Reprise Bluesky sans perte via `cursor`.
- Backoffs exponentiels sur reconnexion Bluesky et erreurs Redis.
