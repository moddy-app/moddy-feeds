# Connecteurs

Chaque plateforme est un module dans `app/connectors/` qui implémente l'interface
`Connector` (`app/connectors/base.py`) :

```python
async def resolve(identifier) -> ResolvedTarget   # identifiant libre → forme canonique
async def prime(target)                            # 1er poll : marquer le contenu vu
async def poll(target) -> list[event]              # pollers : retourne les events à publier
async def parse_push(body, target) -> list[event]  # contenu poussé par WebSub
async def on_subscribe(target)                     # hook (Bluesky : ajoute le DID)
async def on_unsubscribe(target_id)                # hook (Bluesky : retire le DID)
```

Le registre `get_connector(platform)` résout l'instance. `available_platforms()`
filtre selon la config (`BLUESKY_ENABLED`, `INSTAGRAM_ENABLED`).

---

## YouTube (`youtube.py`, `youtube_details.py`)

- **Push :** WebSub (`app/websub.py`), hub `pubsubhubbub.appspot.com`.
- **Repli :** feed Atom public, sans clé ni quota. ⚠️ YouTube met ce feed en
  cache **15 minutes** (`cache-control: max-age=900`, constaté en 2026-12, et
  aucun `ETag`) : la requête porte donc un paramètre `t` variable, sinon un poll
  par minute relit la même copie.
- **Forme canonique :** `channel_id` (`UC…`). Un @handle est résolu par la Data
  API si `YOUTUBE_API_KEY` est présent, sinon en lisant la page de la chaîne.
- **Type d'une vidéo :**

  | `type` | Comment on le sait |
  |---|---|
  | `live` | Data API : diffusion en cours, sans durée |
  | `short` | lien `/shorts/` dans le feed, sinon `youtube.com/shorts/{id}` répond 200 (303 pour une vidéo) |
  | `video` | tout le reste, premières comprises |

- **Lives et premières programmés :** pas notifiés à leur création. Ils attendent
  dans `feeds:youtube:upcoming` (Redis) ; `run_upcoming_worker` les vérifie toutes
  les 30 s autour de l'heure annoncée (de 15 min avant à 2 h après), toutes les
  30 min sinon, et publie quand ils commencent.
- **Sans `YOUTUBE_API_KEY`** (ou quota épuisé : pause de 30 min) : tout est notifié
  quand même, mais un live est annoncé comme une vidéo, dès sa programmation, et
  `duration` / `viewers` manquent. La description manque aussi quand la vidéo
  arrive par le push, qui ne la contient pas.
- **Filtres :** contenus de plus de 24 h ignorés ; l'API n'est appelée que pour
  des vidéos jamais vues.
- **Premier poll :** vidéos existantes marquées vues, sauf les lives à venir.
- **XML :** lu avec `defusedxml` (le callback est public).

---

## Twitch (`twitch.py`, `twitch_eventsub.py`)

- **Push :** EventSub **webhook**, avec le token applicatif. Le websocket n'est pas
  utilisé : son coût total est plafonné à 10 par compte, et suivre une chaîne qui
  n'a pas autorisé l'application coûte 1.
- **Réconciliation (10 min) :** crée les abonnements manquants, supprime ceux des
  chaînes plus suivies, recrée ceux que Twitch a suspendus, renouvelle les baux.
  Les abonnements d'un autre callback (autre environnement) ne sont pas touchés.
- **Enrichissement :** `/streams` (titre, jeu, spectateurs), sinon `/channels`,
  qui connaît le titre et le jeu avant que le live n'apparaisse dans `/streams`.
- **Repli :** polling Helix `GET /streams`, 100 chaînes par requête, en parallèle.
- **Même `event_id`** des deux côtés (`twitch:{stream_id}`) → une notification.
- **Token applicatif :** client credentials, gardé dans Redis
  (`feeds:twitch:token`), jeté sur un 401.
- **Forme canonique :** `user_id` Twitch ; un login ou une URL sont résolus par
  `GET /users`.
- **Fin du live :** confirmée sur 3 cycles consécutifs (anti micro-coupure).
- **`viewers` :** absent au tout début d'un live, où Twitch répond 0.
- **Prérequis :** `TWITCH_CLIENT_ID` + `TWITCH_CLIENT_SECRET`, sinon
  `twitch_not_configured`.

---

## Bluesky (`bluesky.py`)

- **Détection :** websocket **Jetstream** (connexion sortante, publique, sans
  auth, temps réel) filtré sur `app.bsky.feed.post` + `wantedDids`.
- **Forme canonique :** `did:plc:…`.
- **Résolution :**
  - Handle → DID : `com.atproto.identity.resolveHandle`.
  - Nom + avatar : `app.bsky.actor.getProfile`.
- **Mise à jour à chaud :** chaque subscribe/unsubscribe envoie un
  `options_update` sur le websocket (pas de reconnexion). Max **10 000 DIDs** par
  connexion.
- **Filtres :** seuls les `commit`/`create` sur `app.bsky.feed.post` non-`reply`
  sont publiés. Les images sont extraites de `record.embed` (URL CDN reconstruite).
- **Reprise :** `cursor` (`time_us`) sauvegardé toutes les ~10 s dans
  `feeds:bluesky:cursor`. Reconnexion en backoff exponentiel (1 s → 60 s) avec
  rotation des hôtes Jetstream (`jetstream1/2.us-east/west`).
- Le paramètre `poll_interval` est **ignoré** (temps réel).

---

## RSS (`rss.py`)

- **Push :** si le flux déclare un hub (`<link rel="hub">`, HTTPS exigé), WebSub.
  Le hub est mémorisé dans `state.hub` et passe la même garde anti-SSRF. Un push
  sans contenu déclenche une lecture immédiate du flux.
- **Repli :** polling conditionnel (`If-None-Match` / `If-Modified-Since`), sauf au
  premier passage.
- **Nouveauté ou non :** `state.known` garde les 100 dernières entrées vues. La dédup
  Redis seule oublie au bout de 7 jours, alors qu'un flux garde ses vieux articles.
- **Image :** `media:content`, `media:thumbnail`, pièce jointe, sinon la première
  image du texte.
- **Forme canonique :** l'URL du flux elle-même.
- **`event_id` :** `rss:` + `sha256(url + guid)[:24]` (déterministe).
- **Sécurité — LE point critique :** les URLs viennent des utilisateurs.
  `app/core/security.py` impose **anti-SSRF** :
  - schéma `http(s)` uniquement,
  - résolution DNS et **refus des IP** privées / loopback / link-local /
    réservées / metadata cloud (`169.254.169.254`),
  - **3 redirections max**, chacune revalidée,
  - réponse bornée à **~2 Mo**.
  Validation à l'abonnement **et** avant chaque fetch (anti DNS-rebinding).
- **Validation à l'abonnement :** un fetch test doit renvoyer un flux parsable
  avec ≥ 1 entrée, sinon `ok: false` (`no_entries`).
- **Premier poll :** entrées existantes marquées vues sans publier.

---

## Instagram (`instagram.py`) — désactivé par défaut

Il **n'existe aucune API officielle** pour suivre un compte arbitraire (la Graph
API ne couvre que les comptes qu'on possède). Le connecteur est un **squelette**
prêt à brancher sur un scraper tiers payant (Option A : Apify, RapidAPI…) le jour
où la demande le justifie — sa structure est identique à un poller RSS.

Tant que `INSTAGRAM_ENABLED=false`, la plateforme n'apparaît pas dans
`available_platforms()` et toute commande répond `platform_disabled` /
`not_supported`. Voir la section 8 du `PROMPT.md` pour l'analyse complète des
options (et pourquoi lancer sans Instagram).

### Brancher l'Option A plus tard

1. Mettre `INSTAGRAM_ENABLED=true`.
2. Implémenter `resolve()` (username → id stable) et `poll()` (appel scraper →
   `make_event(type="post", …)`) dans `instagram.py`.
3. Ajouter un quota dur (nombre max de comptes IG) pour borner la facture.
