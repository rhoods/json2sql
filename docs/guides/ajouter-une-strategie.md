---
type: recette
sujet: Ajouter une stratégie de matérialisation
verified_at: 9cd4740
files:
  - src/schema/table_schema.rs
  - src/schema/strategies.rs
  - src/schema/finalizer/orchestrator.rs
  - src/schema/finalizer/wide_strategy.rs
  - src/schema/finalizer/guard.rs
  - src/schema/wide_strategies.rs
  - src/schema/cascading/
  - src/schema/config.rs
  - src/schema/persistence.rs
  - src/pipeline.rs
  - src/pass2/insert.rs
  - src/pass2/traversal.rs
  - src/cli.rs
  - json2sql-ui/src/screens/common/strategy_badges.rs
  - json2sql-ui/src/screens/common/overrides.rs
  - json2sql-ui/src/screens/strategy.rs
  - json2sql-ui/src/screens/setup.rs
  - json2sql-ui/src/screens/preview.rs
  - docs/functional/strategies.md
  - docs/functional/usage.md
  - docs/technical/schema-inference.md
  - examples/strategies/
  - tests/integration_strategies.rs
  - tests/header_consistency.rs
symbols:
  - SchemaConfig
  - apply_config
  - apply_confirmed_grids
  - grid_decisions
  - InferredStrategy
  - SiblingSchema
  - UserOverride
  - StrategyName
  - TableSchema
  - TableSchema::effective_strategy
  - TableSchema::takes_column_groups
  - InferredStrategy::absorbs_children
  - InferredStrategy::is_wide
  - InferredStrategy::from
  - SchemaFinalizer::run
  - finalize_cascading
  - apply_wide_table_strategies
  - apply_wide_strategy
  - apply_non_autosplit_strategy
  - suggest_wide_strategy
  - build_finalizer_config
  - FinalizerConfig
  - apply_column_limit_guard
  - exclude_absorbed_children
  - apply_wide_strategy_columns
  - apply_overrides
  - apply_overrides_complete
  - apply_strategy_override
  - conflicting_strategy_override
  - rebuilds_columns
  - apply_user_overrides
  - apply_single_user_override
  - dissolve_column_groups
  - split_with_group_columns
  - build_effective_schemas
  - DeferredFlatten
  - format_version
  - COLUMN_GROUPS_FORMAT_VERSION
  - insert_object
  - write_root_jsonb
  - write_autosplit_rows
  - recurse_children
  - insert_child_object
  - insert_array
  - dispatch_child_routes
  - route_independent_child
  - write_keyed_route_row
  - should_skip_parent
  - refused_at_root
  - push_generated_col_insert
  - StrategyName::as_str
  - StrategyName::try_from
  - StrategyName::OPTIONAL
  - StrategyName::switch
  - strategy_label
  - strategy_badge
  - user_override_badge
  - PreviewScreen
  - StrategyScreen
  - SetupScreen
  - apply_pivot_split
  - apply_suffix_unpivot_split
  - is_pg_array
---

# Ajouter une stratégie

Cette fiche dit **où intervenir** pour ajouter une stratégie. C'est la fiche pilote du format discuté dans #96. Ce que
fait chaque stratégie (le SQL produit, avec et sans)
est dans [strategies.md](../functional/strategies.md), les heuristiques de détection dans
[schema-inference.md](../technical/schema-inference.md).

## Rôle

Une stratégie décide comment une table JSON devient du SQL : une colonne par clé, des lignes clé/valeur, un blob JSONB,
une fusion de tables sœurs… Elle est portée par `TableSchema` (la stratégie inférée et deux overrides possibles) et ne
s'exprime qu'à deux endroits :

- la **forme des colonnes** du schéma. Le DDL (`src/db/`) ignore la stratégie : il crée les colonnes qu'on lui donne ;
- le **routage des valeurs** en Pass 2.

## 1. Quel genre de stratégie ?

Les stratégies existantes, par origine :

| `InferredStrategy` | Détectée automatiquement | Réglable par l'utilisateur | Désactivable (option `--no-…`) |
|---|---|---|---|
| `Columns` | par défaut | TOML `columns` | — |
| `Unpivot` | phase 3 (`suggest_wide_strategy`, valeurs d'un seul type) | TOML `unpivot` (`pivot` avant #267), IHM | non (partie du split, #200) |
| `Jsonb` | phase 4 seulement (plus de 1 600 colonnes) | TOML `jsonb`, IHM | — |
| `SuffixUnpivot` | avant les groupes, quand l'échantillon confirme la grille et qu'elle ne laisse pas une table large (`grouping::auto::grid_decisions`, #243, #249), tables que le split pivoterait comprises ; sinon proposée par `--suggest` (#200) | TOML `suffix_columns`, ou `prefix_columns` pour des parties en début de clé (`SuffixSchema.side`, #199) | non : son réglage est `--no-suffix-unpivots` (#243) |
| `SiblingMerge` | phase 2 (`finalize_cascading`) | TOML `[group.*]` (`strategy = "sibling_merge"`) | `--no-sibling-merge` |
| `SiblingMergeByShape` | phase 2 | — | `--no-sibling-merge` |
| `AutoSplit` | phase 3 (racine large ; enfant large aux types mélangés ; une table `SiblingMerge` large garde sa stratégie et reçoit le compagnon `_wide` dans `SiblingSchema`, #137) | — | non (le split est obligatoire) |
| `Ignore` | jamais : projection de `UserOverride::Skip` | IHM (`Skip`), TOML `skip` (217b) | — |
| `Flatten` | jamais | TOML `flatten` | — |

Toute nouvelle stratégie passe par le **socle** (§ 4). Selon ses lignes dans ce tableau, ajoute ensuite :

- **A** si elle est détectée automatiquement ;
- **B** si l'utilisateur peut la demander (TOML, IHM) ;
- **C** si une option `--no-…` peut la couper.

**La grille automatique** (#243) passe par le même chemin que le TOML : `apply_confirmed_grids` construit une
`SchemaConfig` de `suffix_columns` et l'applique avec `apply_config`, juste avant les groupes.

**Hors du tableau : les groupes de colonnes** (actifs par défaut depuis #238, `--no-group-columns` ou la case « Column
groups » de l'IHM pour les couper, #91). Ce n'est pas une variante d'`InferredStrategy` : c'est une couche posée avant
le split, qui découpe une table `Columns`, `AutoSplit` ou `SiblingMerge` en tables 1:1, une par famille de colonnes. La table garde sa stratégie. Une nouvelle stratégie n'a qu'une
décision à prendre de ce côté : `TableSchema::takes_column_groups` (§ 4). Le reste relève de la carte des groupes de
colonnes (#107).

## 2. Flux

```text
Pass 1 (observation)
└─ SchemaFinalizer::run
   ├─ phase 1  schémas de base, table par table
   ├─ phase 2  finalize_cascading           → SiblingMerge(Multi)               [sibling]
   ├─ phase 3  apply_wide_table_strategies  → Unpivot, AutoSplit (après le TOML, #200), _wide d'une table fusionnée (#137)
   └─ phase 4  apply_column_limit_guard (→ Jsonb), puis exclude_absorbed_children
Overrides : TOML (apply_overrides_complete), IHM (apply_user_overrides)
   → TableSchema::effective_strategy : IHM > TOML > inférée
Snapshot (persistence.rs) : schéma et overrides sauvegardés entre Pass 1 et Pass 2
Groupes de colonnes, seulement si TableSchema::takes_column_groups :
   CLI  split_with_group_columns, après la sauvegarde du snapshot et le TOML, avant le split (#238) ;
        une clé column_groups du TOML l'emporte
   IHM  derive → split_with_groups, la même règle
Pass 2 : insert_object → recurse_children → insert_child_object
         (élément d'un tableau d'objets, via insert_array, et cible de routage : le même insert_child_object)
```

## 3. Invariants et pièges

- **La phase 2 précède la phase 3.** Les tables fusionnables sont fusionnées avant toute stratégie par table ; sinon la
  stratégie vise une table qui va disparaître (table manquante ou double découpage). Voir la doc de `SchemaFinalizer::run`.
- **Deux lectures de la stratégie.** Le champ `inferred_strategy` garde le résultat de l'inférence, même après un
  override (les overrides le restaurent, voir B). `TableSchema::effective_strategy` donne la stratégie appliquée
  (IHM > TOML > inférée) : c'est elle que lisent la Pass 2 et les décisions de schéma (absorption, groupes de colonnes).
  `PreviewScreen` lit `inferred_strategy` exprès, pour montrer l'écart entre l'inférence et le choix de l'utilisateur.
- **Absorption.** Si la stratégie stocke elle-même les données des tables enfants (comme `Unpivot` ou `Jsonb`),
  `InferredStrategy::absorbs_children` doit le dire ; sinon `exclude_absorbed_children` garde les tables enfants dans le
  schéma, et le DDL les crée.
- **Snapshot.** `InferredStrategy` et `UserOverride` sont sérialisés tels quels (serde). Une nouvelle variante rend le
  snapshot illisible par un binaire plus ancien. Un renommage casse les anciens snapshots, sauf avec
  `#[serde(alias = …)]` (précédent : `Skip`, alias `Ignore`). Précédent de versionnement : `format_version` n'écrit
  `COLUMN_GROUPS_FORMAT_VERSION` que si la fonctionnalité sert.
- **Les noms de stratégie en chaîne ne sont pas vérifiés par le compilateur** : valeurs TOML, noms enregistrés par
  l'IHM (`disabled_strategies`), messages d'erreur, docs. Ils sont listés au § 4.
- **Les tests PostgreSQL sont ignorés sans `TEST_DATABASE_URL`** : ils affichent `[SKIP]` et passent au vert. Un run
  vert sans la variable n'a pas testé la Pass 2.

## 4. Recette

### Socle

Ajoute la variante à `InferredStrategy`, puis lance `cargo check --workspace --all-targets`. Le compilateur liste les
`match` sans cas par défaut à compléter (état au commit `verified_at`) :

- `apply_wide_strategy_columns` : forme des colonnes de la table ;
- `insert_child_object` : Pass 2, seul aiguillage pour un enfant d'un objet (ordinaire ou JSONB), un élément de
  tableau d'objets et une cible de routage (#172) ;
- `strategy_label`, `strategy_badge` : libellé et badge dans l'IHM.

Les erreurs de l'IHM n'apparaissent qu'une fois la lib corrigée : une erreur dans `json2sql` empêche de compiler
`json2sql-ui`.

Le compilateur ne voit pas le reste :

- [ ] `InferredStrategy::absorbs_children` : la stratégie absorbe-t-elle ses enfants ? (voir § 3)
- [ ] `InferredStrategy::is_wide` : vrai pour tout sauf `Columns` ; vérifier que c'est voulu.
- [ ] `TableSchema::takes_column_groups` : la table peut-elle être découpée en groupes de colonnes ? (aujourd'hui
  `Columns` et `AutoSplit`). `--group-columns`, la case de l'IHM et `--suggest` passent tous par ce test :
  une stratégie oubliée ici n'est jamais découpée, sans avertissement.
- [ ] Pass 2, table racine : `insert_object` traite à part `Jsonb` (`write_root_jsonb`), `SiblingMergeByShape` et
  `AutoSplit` (`write_autosplit_rows`).
- [ ] Pass 2, tableau d'objets : la fonction d'écriture reçoit `order`, l'index de l'élément, à écrire dans
  `j2s_order` (`push_generated_col_insert`). Seul un élément scalaire en `Jsonb` est traité à part par `insert_array`.
- [ ] Pass 2, cible d'une route par clé (#173, et membre d'un groupe TOML, #171) : `write_keyed_route_row`, appelée
  par `dispatch_child_routes` et `recurse_children`, écrit la ligne d'une clé routée (`fr` → `…_selected_key`,
  `home` → la table du groupe) si la cible est `SiblingMerge`, avec un cas par défaut
  pour le reste.
  Une stratégie qui écrit une ligne par clé y a sa place ; sinon, sur une telle cible (après un override), la valeur
  passe par `insert_child_object`, qui la lit comme un objet de clés sœurs : colonnes en anomalie, sous-clés prises
  pour des clés de ligne.
- [ ] Racine : une stratégie qui écrit une ligne par clé n'a pas de ligne parente à laquelle relier ces lignes. La
  détection (`should_skip_parent` pour `SiblingMerge`), l'override de l'IHM (`apply_user_overrides`) et le TOML
  (`refused_at_root`) la refusent sur la racine : à étendre à la nouvelle stratégie si elle en fait autant.

### A. Détection automatique

- [ ] Choisir la phase : entre tables, phase 2 (`finalize_cascading`, dossier `cascading/`) ; table par table, phase 3
  (`apply_wide_strategy` et `apply_non_autosplit_strategy` dans `finalizer/wide_strategy.rs`).
- [ ] Construire les colonnes : un cas dans le `match` d'`apply_wide_strategy_columns`, ou une fonction `apply_*` dédiée dans
  `wide_strategies.rs`.
- [ ] Si la stratégie remplace les colonnes de données : garder les colonnes PG array et les vraies tables filles sur
  une table d'identité, en ne déplaçant que les colonnes concernées dans un compagnon (comme `apply_pivot_split` et
  `apply_suffix_unpivot_split`). Sinon les tableaux et les tables filles disparaissent sans message (#48, #85, #163).
- [ ] Décrire l'heuristique dans `schema-inference.md`.

### B. Choix de l'utilisateur

- [ ] Ajouter la variante à `UserOverride`. Le compilateur signale : `InferredStrategy::from` (projection vers la
  stratégie), `apply_single_user_override`, `user_override_badge`, `PreviewScreen`.
- [ ] TOML : un cas pour la valeur TOML dans le `match` d'`apply_strategy_override`, et la valeur dans les listes de `conflicting_strategy_override` et
  de `rebuilds_columns`. Ce sont trois listes de chaînes à garder alignées.
- [ ] Si l'override réutilise `apply_wide_strategy_columns` : cette fonction écrit aussi `inferred_strategy`. Les cas
  `unpivot` et `jsonb` (`apply_strategy_override`, `apply_single_user_override`) sauvegardent la valeur avant l'appel et
  la restaurent après ; faire de même.
- [ ] Si l'application touche d'autres tables que la table visée (comme `flatten`) : passer par le mécanisme différé
  d'`apply_overrides` (`DeferredFlatten`).
- [ ] Si la stratégie reconstruit les colonnes : `apply_user_overrides` dissout les groupes de colonnes pour `Unpivot` et
  `Jsonb` (`dissolve_column_groups`). Ajouter la variante si besoin.
- [ ] IHM : les boutons de `StrategyScreen`, écrits à la main override par override (actions en masse comprises), et
  la liste `matches!` de la mention « Auto-detected strategy — configurable via CLI only ».
- [ ] Documenter la valeur TOML dans `usage.md` et `strategies.md`.

### C. Désactivable (option `--no-…`)

- [ ] Ajouter la variante à `StrategyName`. Le compilateur signale `StrategyName::as_str` et `StrategyName::switch`
  (le nom de l'option, comme `no-sibling-merge`).
- [ ] À la main : `StrategyName::OPTIONAL`, `StrategyName::try_from`, l'option booléenne dans `src/cli.rs`, branchée
  dans `main.rs` sur `disabled_strategies`, et sa ligne dans `usage.md` (`tests/guides_consistency.rs` vérifie
  l'option, sa ligne et la colonne « Désactivable » ci-dessus). Une option par stratégie, depuis #267.
- [ ] Brancher la coupure : un champ de `FinalizerConfig` rempli par `build_finalizer_config` (phase 3), ou un test
  dans `SchemaFinalizer::run` (phase 2, comme `sibling`).
- [ ] IHM : un interrupteur par stratégie, écrit à la main dans `SetupScreen`. La config projet de l'IHM passe déjà par
  `StrategyName::as_str` et `StrategyName::try_from`.

### Toujours : doc et tests

- [ ] `strategies.md` : une section « sans / avec » et ses fichiers dans `examples/strategies/`. Aucun test ne rejoue
  ces exemples : relancer la commande de la section.
- [ ] Le tableau des stratégies du `//!` de `table_schema.rs`, et les blocs `Fonctions :` des fichiers touchés
  (vérifiés par `tests/header_consistency.rs`).
- [ ] Tests unitaires de la détection, dans son module.
- [ ] Un test de bout en bout dans `tests/integration_strategies.rs` : Pass 1, application, Pass 2, puis requêtes sur
  PostgreSQL.
- [ ] Le corpus de vrais JSON (`tests/corpus.rs`, #270) : si la stratégie change le schéma produit par défaut, ses
  attendus changent. Les réécrire avec `J2S_CORPUS_BLESS=1`, relire le diff des `.sql` et `.counts`, et ajouter la ligne
  au corps de #248 (CHANGELOG des défauts qui changent le schéma).
- [ ] Le contrôle de conservation (`tests/conservation.rs`, #270) : chaque valeur des fixtures doit finir en base ou
  dans une anomalie. Une colonne que la stratégie remplit avec une clé JSON (comme la colonne de clé d'une fusion sibling) se déclare dans
  `key_columns` de `tests/common/conservation.rs`, sinon ses clés comptent comme des valeurs en trop.
  Chaque fixture y passe aussi avec 4 workers et 4 connexions, et avec son `.toml` du même nom s'il en a un : une
  fixture qui teste un réglage TOML de la stratégie est donc contrôlée avec ce réglage.

## 5. Vérifier

```bash
cargo check --workspace --all-targets
cargo test --lib --bins
cargo test --test header_consistency
TEST_DATABASE_URL=postgres://user:pass@localhost/testdb cargo test --test integration_strategies
scripts/corpus.sh && J2S_CORPUS_DIR=target/corpus TEST_DATABASE_URL=postgres://user:pass@localhost/testdb cargo test --test corpus
cargo clippy --workspace --all-targets
```

**Revérifier la liste du compilateur** (si la fiche semble périmée). Le faire dans un worktree jetable, jamais dans une
copie de travail qui a des changements en cours : les modifications de la sonde se mélangeraient aux tiennes.

```bash
git worktree add /tmp/j2s-sonde HEAD
```

Dans `/tmp/j2s-sonde`, ajouter une variante factice à `InferredStrategy`, `UserOverride` et `StrategyName`, puis lancer
`cargo check --workspace --all-targets` (avec `CARGO_TARGET_DIR` pointant sur le `target/` du dépôt pour réutiliser les
dépendances compilées). Le premier tour ne montre que les erreurs de la lib. Pour atteindre l'IHM, compléter ces
`match` par `_ => todo!()` et relancer. Une variante de `StrategyName` jamais construite échoue aussi sur
`deny(dead_code)`. Les tests `tc_*` (`--features integration-tests`) ne font aucun `match` sur ces enums. Pour finir :

```bash
git worktree remove --force /tmp/j2s-sonde
```

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées. Chacune peut devenir une issue de refacto.

1. **Trois enums pour une même notion.** `InferredStrategy` (11 variantes), `UserOverride` (7) et `StrategyName` (3),
   plus les chaînes TOML. Une stratégie que l'utilisateur peut demander existe deux fois, reliée par
   `InferredStrategy::from`. Leurs rôles diffèrent (résultat, choix, interrupteur) ; reste à voir si la duplication est
   nécessaire.
2. **Deux répartiteurs presque identiques en Pass 2.** Résolu (#98) : l'enfant d'un objet JSONB passe aussi par
   `recurse_children` et `insert_child_object` ; une nouvelle stratégie ne s'ajoute plus qu'à un `match`.
3. **Des décisions en `matches!`, invisibles au compilateur.** `InferredStrategy::absorbs_children`,
   `TableSchema::takes_column_groups`, `apply_user_overrides` et la mention de `StrategyScreen` classent les
   stratégies par listes : une nouvelle variante y est rangée « non » sans avertissement.
4. **Les noms en chaîne sont recopiés.** Valeurs TOML dans trois fonctions de `config.rs` ; liste des stratégies
   désactivables dans `StrategyError` (deux fois), `src/cli.rs`, `usage.md` et `strategies.md`.
5. **IHM écrite variante par variante.** Les interrupteurs de `SetupScreen` et les boutons de `StrategyScreen` sont
   recopiés pour chaque stratégie au lieu de parcourir `StrategyName::OPTIONAL`.
6. **`JsonbFlatten` semblait inatteignable.** (Supprimé : aucun appelant hors des tests, #200.)
7. **Docs existantes déjà décalées.** (Corrigé : `architecture.md` décrit `InferredStrategy`, et `strategy = "ignore"`,
   que le TOML rejette, a quitté usage.md et `schema-inference.md` § 12, #200 ; `schema-inference.md` § 7 décrit
   `SiblingMerge`, #138.)
8. **Un effet de bord à compenser.** `apply_wide_strategy_columns` écrit `inferred_strategy` en plus des colonnes ;
   chaque override qui l'appelle doit sauvegarder puis restaurer la valeur à la main.
