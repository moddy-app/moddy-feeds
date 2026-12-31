-- Migration 003 — flux RSS vérifiés toutes les 60 s (cf. POLL_BOUNDS).
-- L'intervalle est figé à l'abonnement : aligner les flux déjà suivis.
UPDATE targets SET poll_interval = 60 WHERE platform = 'rss';
