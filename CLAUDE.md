# json2sql — instructions pour Claude

Fichier court, lu à chaque session : le détail est dans `docs/` (y renvoyer, ne pas recopier).
Méthode de travail commune (skills, hooks, cerveau) : plugin `methode` de `claude-config-v2`, activé par
`.claude/settings.json`.

## Rôle dans l'écosystème
Importe des JSON/NDJSON volumineux dans PostgreSQL en inférant le schéma (CLI `json2sql`, IHM `json2sql-ui`,
worker `json2sql-worker`). Contrat de données : aucun pour l'instant ; le schéma SQL produit est la sortie publique.

## Commandes (identiques à la CI)
- format : `cargo fmt --all`
- lint   : `cargo clippy --workspace --all-targets -- -D warnings` (compile l'IHM : dépendances Dioxus/webkit requises)
- tests  : `cargo test -p json2sql -p json2sql-worker --lib --bins`
- tout   : `make check`
- lents, hors boucle de dev :
  - intégration : `TEST_DATABASE_URL=postgres://… cargo test --no-fail-fast --tests` (sans la variable, les tests
    affichent `[SKIP]`) ; ou `--features json2sql/integration-tests,json2sql-worker/integration-tests` avec Docker
    (testcontainers)
  - corpus réel : `scripts/corpus.sh <dossier>` puis `J2S_CORPUS_DIR=<dossier>` en plus de `TEST_DATABASE_URL`
- couverture exigée en CI : json2sql 85 %, json2sql-worker 75 %, json2sql-ui 65 % (lignes)

## Avant de modifier
1. `docs/index.md` dit quel document lire pour quelle question.
2. Une zone couverte par une fiche `docs/guides/` : lire la fiche avant (le hook la signale), puis à la fin la mettre à
   jour ou avancer `verified_at` (`/guide-zone`). `tests/guides_consistency.rs` vérifie les références en CI.
3. Le travail part d'une issue GitHub (`/brain-feature`) ou d'une tâche donnée dans la conversation.

## Règles propres au projet
- stdout réservé aux résultats (DDL, rapports demandés) ; progression et logs sur stderr.
- Une valeur d'entrée ne se perd jamais en silence : `NULL` + entrée au rapport d'anomalies, ou une colonne/table qui
  la garde.
- Pas de `unwrap()` hors tests (`clippy.toml`), pas d'`unsafe` (`forbid`) ; seuils de complexité dans `clippy.toml`.
- Une option CLI se recopie dans `PipelineConfig::from_cli` ; la chaîne IHM est séparée (voir
  `docs/guides/cli-pipeline.md`).
- Tests d'intégration : un seul thread (`.cargo/config.toml`), une base de test dédiée, jamais une base de travail.

## Mémoire
- `_brain/` (local, non versionné : le dépôt est public) : tâche en cours, terminé, dette.
- Décisions durables : dans la PR et l'issue liées, ou `docs/` quand elles changent le comportement.
