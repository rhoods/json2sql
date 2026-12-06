---
type: carte
sujet: Config TOML, overrides de l'IHM et snapshot du schéma
verified_at: 7e65096
files:
  - src/schema/config.rs
  - src/schema/cascading/detection/mod.rs
  - src/schema/persistence.rs
  - src/schema/strategies.rs
  - src/schema/table_schema.rs
  - src/schema/wide_strategies.rs
  - src/schema/column_groups.rs
  - src/pipeline.rs
  - json2sql-ui/src/state/mod.rs
  - json2sql-ui/src/screens/common/overrides.rs
  - json2sql-ui/src/screens/strategy.rs
  - json2sql-ui/src/screens/setup.rs
  - json2sql-ui/src/screens/analysis.rs
  - docs/functional/usage.md
  - docs/technical/schema-inference.md
  - tests/integration_overrides.rs
  - tests/fixtures/
symbols:
  - numbered_unpivots
  - key_column_name
  - declared_suffixes
  - CheckedGrid::turn_if_upside_down
  - TomlStrategy
  - TomlStrategy::parse
  - SchemaConfig
  - SchemaConfig::from_file
  - GroupConfig
  - ConfigWarning
  - ConfigWarning::to_message
  - NumberedList
  - apply_overrides
  - apply_overrides_complete
  - apply_config_file
  - apply_config
  - derive
  - apply_strategy_override
  - apply_suffix_columns_override
  - suffix_columns_already_applied
  - apply_column_type_overrides
  - apply_group_overrides
  - apply_keyed_pivot_merge
  - rebuilds_columns
  - conflicting_strategy_override
  - DeferredFlatten
  - apply_user_overrides
  - apply_single_user_override
  - compute_skip_cascade
  - SkipCascadeWarning
  - prime_tracker_from_pg_type
  - type_map_of
  - parse_pg_type
  - UserOverride
  - InferredStrategy
  - TableSchema
  - TableSchema::effective_strategy
  - TableSchema::set_toml_override
  - TableSchema::set_ui_override
  - apply_wide_strategy_columns
  - apply_flatten
  - flatten_refusal
  - apply_column_groups
  - dissolve_column_groups
  - exclude_absorbed_children
  - recurse_children
  - write_keyed_route_row
  - collect_surviving_route_targets
  - already_overridden
  - kept_toml_rebuild
  - absorbed_names
  - StrategyName
  - StrategyName::switch
  - SchemaSnapshot
  - format_version
  - SCHEMA_FORMAT_VERSION
  - COLUMN_GROUPS_FORMAT_VERSION
  - write_snapshot
  - SUPPORTED_VERSIONS
  - AppState::pass1_snapshot
  - parse_snapshot
  - load
  - ColumnStats
  - Pass1Result
  - PgType
  - ChildKind
  - JsonFormat
  - run_pipeline
  - load_or_infer_schema
  - restore_from_snapshot
  - post_process_schema
  - apply_schema_config
  - save_schema_snapshot
  - split_with_group_columns
  - split_with_groups
  - toml_snapshot
  - warn_if_other_source
  - SchemaConfig::snapshot_path
  - record_skipped_children
  - SourceFingerprint
  - remove_skipped
  - is_auto
  - AppState::load_snapshot
  - build_effective_schemas
  - StrategyScreen
---

# Config TOML, overrides et snapshot

Carte de la zone qui modifie un schéma déjà finalisé (overrides) et qui l'enregistre (snapshot), pour savoir où
intervenir et ce qui casse sans erreur de compilation. Le format du TOML est décrit pour l'utilisateur dans
[usage.md § Config TOML](../functional/usage.md#config-toml---schema-config) et
[schema-inference.md § 12](../technical/schema-inference.md#12-surcharges-manuelles-toml-de-config) ; **ces deux
pages sont en partie fausses** (§ 3). Ajouter une stratégie a sa propre fiche :
[ajouter-une-strategie.md](ajouter-une-strategie.md).

## Rôle

Après la Pass 1, deux sources peuvent changer le schéma : le **TOML** de `--schema-config` (lu aussi par l'IHM,
Setup > Schema config, #217) et les **overrides de l'IHM** (`UserOverride` Unpivot, Jsonb, Skip, gardés dans le snapshot).
Chaque `TableSchema` garde sa stratégie inférée et un override par source ; `TableSchema::effective_strategy` choisit
dans l'ordre IHM, puis TOML, puis inférée. Le **snapshot** (`SchemaSnapshot`, un JSON) enregistre le résultat de la
Pass 1 pour le recharger sans relire le fichier : `--schema-output` / `--schema-input` en CLI, Save / Load dans l'IHM.
Depuis #200, les surcharges passent **avant** le split des tables larges : le TOML voit toutes les clés, et une table
qu'il règle n'est pas coupée. Le snapshot de la CLI est écrit avant le TOML ; celui de l'IHM, après le TOML et le split.

## 1. Où intervenir

| Changement | Où | Le compilateur aide ? |
|---|---|---|
| Nouvelle valeur de `strategy = …` | `TomlStrategy` (variante, `ALL`, `name`), puis `apply_strategy_override` (§ 4) | **oui** : chaque règle (`one_row_per_key`, `rebuilds_columns`, `conflicts_with_suffix_columns`, `user_override`) est un `match` sans cas par défaut (#132) |
| Nouvelle clé d'une table (comme `prefix`) | sa lecture, et la liste des clés réservées d'`apply_column_type_overrides` (§ 3) | **non** |
| Nouveau type forçable | `parse_pg_type` | **non** : cas par défaut `None` |
| Nouvelle stratégie de groupe (`[group.*]`) | `apply_group_overrides` ; `sibling_merge` (ou son ancien nom `keyed_pivot`, #267) passe par `apply_keyed_pivot_merge` | **non** |
| Nouvel avertissement | une variante de `ConfigWarning`, son message dans `ConfigWarning::to_message`, une ligne au tableau ci-dessous | oui pour le message |
| Nouvel override de l'IHM | `UserOverride`, `apply_single_user_override`, les boutons de `StrategyScreen` | oui pour les `match` sans cas par défaut |
| Nouveau champ du snapshot | `SchemaSnapshot`, ses écrivains et ses lecteurs (§ 4) | oui pour les écrivains, **non** pour les lecteurs |
| Nouvelle version du snapshot | `format_version`, `SUPPORTED_VERSIONS` (les versions que `load` accepte, #133) | **non** |
| Stratégies désactivables (une option `--no-…` chacune, #267) | `StrategyName` (`switch` : le nom de l'option) ; voir la fiche des stratégies | en partie |

Ce que chaque avertissement laisse de côté. Tous sont des avertissements : rien n'arrête l'import.

| `ConfigWarning` | Déclenché par | Ce qui est ignoré |
|---|---|---|
| `UnknownTable` | une section `[t]` dont le nom n'est pas une table du schéma (nom PostgreSQL, tronqué) | toute la section |
| `UnknownColumn` | une clé non réservée qui n'est pas une colonne | cette clé |
| `UnknownType` | une chaîne que `parse_pg_type` ne reconnaît pas (dont `JSONB`), ou une valeur qui n'est pas une chaîne (`age = 5`, une section `[t.columns]`, #131) ; aussi `numbered_unpivot` qui n'est pas un booléen (#264) | ce type (la clé `numbered_unpivot`) |
| `UnknownStrategy` | une valeur de `strategy` inconnue, dont `ignore` | la stratégie |
| `RemovedStrategy` | `strategy = "normalize_dynamic_keys"`, retirée (#200) : la fusion `sibling` automatique fait le même travail ; `strategy = "structured_pivot"`, retirée (#267) : elle ne faisait rien, `suffix_columns` applique la grille (qui s'applique toujours) | la stratégie |
| `UnknownGroupStrategy` | `[group.g]` avec une autre stratégie que `sibling_merge` (ou `keyed_pivot`, son nom avant #267) | le groupe |
| `GroupMergeFailed` | moins de deux membres trouvés | la fusion |
| `GroupMemberUnsupported` | un membre qu'une ligne du groupe ne peut pas garder : pas un objet du même parent que les autres, colonnes reconstruites par une stratégie, ou tables enfants à lui (#171) | la fusion (les membres restent des tables séparées) |
| `InvalidOverride` | `columns` ou `suffix_columns` sur une table dont la stratégie inférée n'est pas `Columns` | l'override |
| `AlreadyOverridden` | `strategy` ou `suffix_columns` sur une table qui a déjà un autre override (IHM, ou TOML gardé par le snapshot) ; le même override est ignoré sans avertissement (#129) | `strategy` et `suffix_columns` |
| `ConflictingOverride` | `strategy` (une valeur qui existe encore) avec `suffix_columns` | `strategy` |
| `BothGrids` | `suffix_columns` et `prefix_columns` dans la même section (#199) | `prefix_columns` |
| `ArrayColumnOverride` | un type forcé sur une colonne tableau (#84) | ce type |
| `RootOverride` | `strategy = "unpivot"` sur la table racine, qui n'a pas de ligne parente (#172) | la stratégie |
| `ColumnGroupsMalformed` | `column_groups` qui n'est pas une table de listes | les groupes de la table |
| `ColumnGroupMalformed` | un groupe qui n'est pas une liste de noms | ce groupe |
| `ColumnGroupUnknownColumn` | une colonne absente | ce groupe |
| `ColumnGroupColumnRepeated` | une colonne déjà prise | ce groupe |
| `ColumnGroupGeneratedColumn` | une colonne `j2s_…`, ou la colonne de la clé sœur d'une table fusionnée (#238) | ce groupe |
| `ColumnGroupTooSmall` | moins de colonnes que le minimum | ce groupe |
| `ColumnGroupNameTaken` | un nom de table déjà pris | ce groupe |
| `ColumnGroupParentStrategy` | une table ni `Columns`, ni `AutoSplit`, ni `SiblingMerge` (#238) | les groupes de la table |
| `ColumnGroupEmptiesParent` | des groupes qui videraient la table | les groupes de la table |
| `ColumnGroupTooManyKeys` | groupes automatiques d'une table qui a plus de 2 000 clés au-dessus de `--group-floor` (#238) | les groupes de la table (le split seul la coupe) |
| `ColumnGroupFusionUnconfirmed` | groupes automatiques (`--group-columns`, case de l'IHM, `"auto"`) d'une table sans signaux de données (pas d'échantillon de la Pass 1, colonnes changées depuis) dont une fusion restait à confirmer (#155) | la fusion (la table est groupée par ses noms seuls) |
| `FlattenRefused` | `strategy = "flatten"` sur la racine, un tableau d'objets, une table qui n'est pas en `Columns` (Unpivot, Jsonb, `AutoSplit`…), ou qui a des tables, des routes ou des colonnes aplaties à elle (#170) | le flatten (la table reste telle quelle) |
| `NumberedList` | pas un problème, un avis : une liste numérotée confirmée sortie de sa table vers une table de lignes (#264) ; la CLI l'affiche en `numbered-unpivots:` | rien |

Les overrides de stratégie, qui les pose et ce qu'en fait `apply_single_user_override` (chemin IHM et snapshot) :

| `UserOverride` | Posé par | `apply_single_user_override` |
|---|---|---|
| `Columns` | TOML `strategy = "columns"` (`toml_override`, si la table est inférée `Columns`) | pose `ui_override` si la table est `Columns`, ne change rien d'autre ; refusé si le TOML a déjà reconstruit les colonnes (`kept_toml_rebuild`) |
| `Unpivot` | TOML (`pivot` avant #267, encore lu) et IHM | reconstruit les colonnes (`apply_wide_strategy_columns`), remet la stratégie inférée ; refusé si le TOML les a déjà reconstruites autrement, gardées si c'est le même |
| `Jsonb` | TOML et IHM | reconstruit les colonnes, même déjà reconstruites par le TOML ; gardées si c'est le même |
| `Skip` | IHM, et TOML `skip` (217b ; `ignore` reste refusé) | rien : `remove_skipped` (`compute_skip_cascade`, `record_skipped_children`) retire la table, son compagnon `_wide` et ses enfants ; le `skip` du TOML passe par la même fonction, après `flatten` |
| `Flatten` | personne : le TOML `flatten` passe par `apply_flatten`, qui retire l'enfant | **rien** |

## 2. Flux

```text
CLI : run_pipeline
  load_or_infer_schema ─┬─ Pass 1
                        └─ --schema-input, sinon la clé snapshot du TOML (toml_snapshot, si le fichier existe) :
                           restore_from_snapshot (warn_if_other_source : empreinte du JSON source)
                              load (version, migration de strategy_overrides vers ui_override)
                              └─ apply_user_overrides (si strategy_overrides n'est pas vide),
                                   qui finit par exclude_absorbed_children
  post_process_schema
    ├─ save_schema_snapshot (--schema-output) : le schéma AVANT le TOML et le split (#200)
    ├─ apply_schema_config → apply_config_file : SchemaConfig::from_file → apply_overrides_complete → reindex_stats
    │     ├─ apply_overrides, table par table :
    │     │    already_overridden : une table qui a déjà un override saute strategy et suffix_columns
    │     │    dissolve_column_groups si rebuilds_columns
    │     │    apply_strategy_override (flatten : DeferredFlatten,
    │     │                             appliqués après la boucle sur tout le schéma)
    │     │    apply_suffix_columns_override, apply_column_type_overrides
    │     ├─ apply_group_overrides ([group.*]) : apply_keyed_pivot_merge, puis routes du parent vers le groupe
    │     ├─ apply_column_groups (column_groups)
    │     └─ exclude_absorbed_children
    └─ split_with_group_columns → split_with_groups (grouping/auto.rs, partagé avec l'IHM) : les listes
                            numérotées confirmées (apply_confirmed_lists, par défaut sauf --no-numbered-unpivots, #264 ;
                            jamais une table dont la section a numbered_unpivot = false, ou une forme décidée par le
                            TOML), puis les grilles de suffixes confirmées (apply_confirmed_grids → grid_decisions, par défaut sauf
                            --no-suffix-unpivots, #243, #249 ; jamais si la grille laisse une table large :
                            une SchemaConfig de suffix_columns passée à apply_config, sauf les tables dont la section
                            a suffix_columns, prefix_columns, strategy ou ses propres column_groups), puis les groupes
                            automatiques (par défaut sauf --no-group-columns, tables cochées du snapshot,
                            column_groups = "auto" ; jamais une table aux groupes propres), puis le split des tables
                            larges et creuses que le TOML n'a pas réglées (voir finalisation.md, #238)

IHM : Pass 1 (AnalysisScreen : run_before_split) ou Load (setup.rs : persistence::load → AppState::load_snapshot)
  la Pass 1 est gardée telle quelle (#217 U2) ; derive en part sur une copie, avec le TOML gardé en mémoire :
  apply_config (TOML du projet, s'il y en a un) → split_wide_tables
    avertissements → SchemaState.config_warnings (bannière de Strategy) ; un TOML qui ne s'applique pas laisse le
    schéma sans lui
  changer de TOML recalcule le schéma depuis la Pass 1 en mémoire (rederive), sans relire le snapshot
  StrategyScreen : boutons Unpivot / Jsonb / Skip / Reset → `strategy` dans le TOML en mémoire (set_table_strategy,
    toml_edit, commentaires gardés, toml_dirty) → rederive ; « Save project as » → save_project : le TOML (clé
    snapshot ajoutée si absente) et la Pass 1 seule (AppState::pass1_snapshot) dans ce snapshot ; import refusé tant
    que toml_dirty (#217 U4)
  build_effective_schemas : copie du schéma dérivé (choix déjà appliqués), puis groupes cochés → le worker
```

## 3. Invariants et pièges

- **Les colonnes ne disent pas la stratégie, seul `effective_strategy` le fait.** Un override Unpivot ou Jsonb
  reconstruit les colonnes avec `apply_wide_strategy_columns`, qui écrit aussi `inferred_strategy` ; chaque appelant le
  remet à la main (quatre endroits). Une table dépivotée par override a donc des colonnes « key » et « value » et une stratégie
  inférée `Columns`. Les gardes qui lisent `inferred_strategy` (`columns`, `suffix_columns`) la croient encore en
  colonnes : c'est `already_overridden` qui les protège, en passant avant elles.
- **Un override ne reconstruit qu'une fois les colonnes (#129).** Avant #200, le snapshot de la CLI était écrit
  *après* le TOML et gardait `toml_override` ; il est maintenant écrit avant, mais un snapshot plus ancien le garde
  encore, et `restore_from_snapshot` applique l'IHM avant le TOML. Deux overrides peuvent donc viser la
  même table, et le second partirait des colonnes du premier (avant #129 : `value VARCHAR(2)` devenu `TEXT`, ou
  `suffix_columns` sur une table dépivotée, sans avertissement). Côté TOML, `already_overridden` : le même override est
  ignoré sans bruit (snapshot rechargé avec son TOML, usage normal), un autre donne `AlreadyOverridden` (l'IHM gagne,
  comme dans `effective_strategy`). Côté IHM, `kept_toml_rebuild` : sur des colonnes déjà reconstruites par le TOML,
  Unpivot et Columns sont refusés (avertissement sur stderr seulement : l'IHM ne l'affiche pas), Jsonb reconstruit.
  Depuis #217 U3, l'IHM n'y arrive plus : un clic Unpivot remplace la `strategy` de `t` dans le TOML, il n'y a plus de
  second override.
  Autre limite : un snapshot enregistré par l'IHM avant #217 est déjà coupé, et une grille du TOML y est refusée sur
  la table `AutoSplit` (`InvalidOverride`, test `a_grid_of_the_toml_is_refused_on_a_snapshot_already_split`) ; l'IHM
  l'annonce au chargement (`SchemaState.snapshot_warning`, U5). Depuis #217 U4, l'IHM enregistre la Pass 1 seule
  (`pass1.json`), avant le split : la limite ne touche plus que ces anciens snapshots.
  Vérifié en `--dry-run` sur les quatre enchaînements. **Limites** : `suffix_columns` et
  `flatten` ne posent pas `toml_override`. Rejouer les mêmes `suffix_columns` sur un snapshot ne change rien
  (`suffix_columns_already_applied`, #163) ; d'autres suffixes donnent `InvalidOverride`. Un `unpivot` posé ensuite sur
  la table d'identité n'a pas été revérifié depuis #163. Rejouer `flatten` semble sans effet
  (colonnes dédoublonnées par nom), non testé.
- **Les deux chemins d'override finissent par `exclude_absorbed_children`** : `apply_overrides_complete` (TOML) et
  `apply_user_overrides` (IHM). Une table enfant laissée sous un parent Unpivot ou Jsonb reçoit ses données *en plus* du
  parent : la Pass 2 descend dans tout enfant présent dans le schéma (`recurse_children`). C'était le cas de l'IHM
  avant #130 (vérifié sur PostgreSQL, `test_ui_jsonb_on_root_does_not_duplicate_children`). L'IHM montre ces tables
  (`absorbed_names`) : badge « merged » dans Strategy, section « Removed with parent » dans Preview.
- **Un groupe `sibling_merge` n'est rempli que par les routes de son parent** (#171). `apply_keyed_pivot_merge`
  remplace les membres par une seule table (chemin `[nom_du_groupe]`, colonne « key », ou `j2s_key` si un membre a déjà un champ « key », comme une fusion `sibling` :
  `key_column_name`, #210) et note dans `child_routes`
  du parent la clé JSON de chaque membre vers cette table : la Pass 2 y écrit une ligne par objet membre, avec sa clé
  (`write_keyed_route_row`, voir [pass2.md](pass2.md)). Sans ces routes (avant #171), la table restait vide et chaque
  objet membre laissait une anomalie « table » sur le parent. Une ligne du groupe ne garde que les colonnes de
  l'objet : la fusion est refusée (`GroupMemberUnsupported`, les membres restent des tables séparées) pour un membre
  qui n'est pas un objet du même parent que les autres, dont la stratégie n'est pas `Columns`, ou qui a ses propres
  tables enfants. Fusionné, ce dernier perdait leurs données sans anomalie (vérifié : `home.geo` d'un membre `home`).
  Un parent qui absorbe ses enfants (`Jsonb`, `Unpivot`…) ne reçoit pas de route : le groupe part avec eux dans
  `exclude_absorbed_children` ; une route le garderait, et la Pass 2 l'écrirait en plus du blob (vérifié en
  `--dry-run`). **Limites**, déduites du code : un groupe nommé comme la clé d'un de ses membres (`[group.home]` pour
  `people.home`) est pris pour une route directe, et ce membre retombe en anomalies ; un Jsonb posé ensuite par l'IHM
  sur le parent garde ses routes, donc la table du groupe, écrite en plus du blob (`collect_surviving_route_targets`,
  même trou que pour les tables routées de la cascade).
- **`suffix_columns` type la grille d'après les colonnes déjà typées (#117).** À ce moment, les compteurs de la
  Pass 1 n'existent plus : `type_map_of` en refait un par colonne avec `prime_tracker_from_pg_type`. Un `VARCHAR(n)`
  garde sa longueur (avec la marge de 20 % de la Pass 1 : `VARCHAR(4)` devient `VARCHAR(5)`), `TEXT` reste `TEXT`.
  Avant #117 la longueur était oubliée : `unit` sortait en `VARCHAR(1)`, et la Pass 2 mettait à `NULL` toute unité de
  plus d'une lettre (vérifié sur 20 000 lignes OFF : 148 035 unités perdues sur 286 615). Les colonnes tableau PG et
  `JSONB` restent sur la table d'identité : la Pass 2 n'envoie à l'unpivot que des valeurs simples (ni objets ni tableaux).
- **Ce que `--suggest` écrit dans `suffix_columns`, `declared_suffixes` doit le relire tel quel** (#213). Un tiret bas est
  ajouté devant un suffixe qui commence par une minuscule ou un chiffre (`unit` → `_unit`), après un préfixe qui ne
  finit ni par un tiret bas ni par `-` ; `-kcal`, `Min` (camelCase) et `min-` sont lus tels quels. Une grille à l'envers en
  camelCase n'est donc jamais proposée : son préfixe `min` se relirait `min_` (`CheckedGrid::turn_if_upside_down`).
- **`flatten` n'aplatit qu'un objet simple (#170).** `apply_flatten` copie les colonnes de l'enfant dans le parent,
  qui les lit dans l'objet de sa clé, puis retire l'enfant et toutes les tables sous lui. Avant #170, un tableau
  d'objets donnait une colonne toujours `NULL`, une table `Jsonb` une colonne `data` `NULL`, et les tables filles de
  l'enfant disparaissaient avec leurs données, sans anomalie (vérifié sur PostgreSQL). `flatten_refusal` refuse donc
  (`FlattenRefused`, la table reste) : la racine, un tableau d'objets (dont une clé tantôt objet, tantôt tableau,
  #169), une stratégie autre que `Columns`, des tables enfants (compagnons `_wide` / `_unpivot` compris), des routes ou
  des colonnes déjà aplaties. Le refus est vérifié dans la boucle différée, après les autres overrides : aplatir
  `t_n` et son enfant `t_n_sub` donne le même résultat dans les deux ordres du TOML (`t_n_sub` dans `t_n`, `t_n`
  refusée). **Limite** : une table refusée a déjà rendu ses groupes de colonnes (`dissolve_column_groups` passe avant),
  sans perte. L'IHM ne propose pas `Flatten`.
- **Les types forcés se mettent à plat dans `[table]`** (`age = "BIGINT"`, comme `tests/fixtures/`). Une section
  `[table.columns]` donne une clé `columns` dont la valeur est une table : `apply_column_type_overrides` la signale en
  `UnknownType`, comme `age = 5`, sans rien changer (#131). Restent ignorés sans avertissement : un `max_depth` hors
  de 0..255 (remplacé par 1), un `suffix_columns` sans chaîne.
- **Des noms réservés.** `strategy`, `suffix_columns`, `prefix_columns`, `id_column`, `prefix`, `max_depth`,
  `column_groups` et `numbered_unpivot` (#264) sont des clés de la table : une colonne qui porte un de ces noms ne peut pas être typée. Une table nommée `group` ne peut pas
  être configurée : `[group]` est lu comme les groupes de fusion (erreur de lecture du TOML, vérifié). De même
  `snapshot` (217b), lu comme le chemin du snapshot.
- **`strategy = "ignore"` n'existe pas** : il donne `UnknownStrategy` (vérifié). Skip s'écrit `skip` dans le TOML
  depuis 217b.
- **Les noms de stratégie du TOML sont lus une fois** (#132, #200) : `TomlStrategy::parse`, puis `rebuilds_columns`,
  `conflicting_strategy_override`, `already_overridden` (par `user_override`) et `apply_strategy_override` décident
  par un `match` sans cas par défaut. Une valeur ajoutée à `TomlStrategy` ne compile pas tant que ces règles ne disent
  pas ce qu'elle fait (§ 1).
- **Ce que le snapshot écrit, il faut pouvoir le relire.** Les noms des variantes de `InferredStrategy`,
  `UserOverride`, `ChildKind`, `JsonFormat` et `PgType` sont écrits dans le fichier : renommer une variante rend les
  anciens snapshots illisibles (précédents : l'alias `Ignore` de `Skip`, `wide_strategy`, le message dédié de
  `parse_snapshot` pour `ScalarArray`). `ColumnStats` n'a pas de `#[serde(default)]` (voir [pass1.md](pass1.md)).
- **Les deux lecteurs nomment chaque champ du snapshot** (#133). `restore_from_snapshot` (vers un `Pass1Result`) et
  `AppState::load_snapshot` (vers l'état de l'IHM) le déstructurent sans `..` : un champ ajouté ne compile pas tant
  qu'il n'y est pas lu ou écarté (`champ: _`) avec sa raison. L'IHM écarte `overflow_warnings` : le split de `derive`
  les recalcule à chaque recalcul, la bannière de Strategy ne dépend donc pas du snapshot.
- **Les overrides de l'IHM sont écrits une seule fois, relus deux fois.** Le Save de l'IHM les met dans
  `strategy_overrides` (racine) ; `load` les recopie dans `ui_override` de chaque table, sans écraser un `ui_override`
  déjà là, puis `apply_user_overrides` les applique.
- **Le parcours du TOML suit une `HashMap`** : l'ordre des tables, donc celui des avertissements, change d'un run à
  l'autre.

## 4. Points d'extension

Les endroits prévus sont listés au § 1. Trois changements demandent des étapes que le compilateur ne rappelle pas.

**Nouvelle valeur de `strategy`.**

- [ ] son cas dans `apply_strategy_override` ; si elle a besoin de tout le schéma, la reporter après la boucle comme
  `DeferredFlatten` ;
- [ ] si elle reconstruit ou déplace des colonnes : l'ajouter à `rebuilds_columns` ; si elle contredit
  `suffix_columns` : à `conflicting_strategy_override` ;
- [ ] décider si elle pose `toml_override` (`TableSchema::set_toml_override`) et si elle remet `inferred_strategy` ;
- [ ] ses clés propres dans la liste réservée d'`apply_column_type_overrides` ;
- [ ] un test dans `config.rs`, puis un test sur un snapshot rechargé avec le même TOML (§ 3, `snapshot_round_trip`) ;
  si elle reconstruit les colonnes, la poser dans `toml_override` et l'ajouter au `match` d'`already_overridden` ;
- [ ] usage.md (« Format général », tableau des stratégies) et schema-inference.md § 12.

**Nouveau champ du snapshot.**

- [ ] le champ dans `SchemaSnapshot` avec `#[serde(default, skip_serializing_if = …)]` : un ancien snapshot se lit
  encore, et un ancien programme ignore le champ. Sans changement de format, pas de nouvelle version (exemple :
  `samples`) ;
- [ ] les écrivains (le compilateur les signale, ce sont des littéraux de `SchemaSnapshot` passés à `write_snapshot`) :
  `save_schema_snapshot` (CLI) et `AppState::pass1_snapshot` (Save de l'IHM), plus les littéraux des tests ;
- [ ] les deux lecteurs (le compilateur les signale aussi, #133) : `restore_from_snapshot` (et `Pass1Result` si
  besoin), `AppState::load_snapshot` ;
- [ ] un test d'aller-retour et un test d'ancien snapshot sans le champ, comme dans `persistence.rs`.

**Nouvelle version du snapshot**, quand un ancien programme lirait le fichier de travers (exemple : les groupes de
colonnes, `COLUMN_GROUPS_FORMAT_VERSION`) :

- [ ] la constante, `format_version` (n'écrire la nouvelle version que si le schéma en a besoin), et les versions
  acceptées par `load`, écrites en dur avec leur message d'erreur.

## 5. Vérifier

```bash
cargo test --lib schema::config
cargo test --lib schema::persistence
cargo test --lib schema::strategies
cargo test --lib pipeline
cargo test --test integration_overrides
cargo test --test guides_consistency
cargo test --lib --bins
```

Un TOML se vérifie sans base avec `--dry-run` : les lignes `Override:` disent ce qui est appliqué, `WARNING:` ce qui est
ignoré, et le DDL le résultat. Pour un piège du § 3, enchaîner `--schema-output` puis `--schema-input` avec le même
TOML.

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées.

1. **Une notion, quatre écritures** (odeurs 1 et 4 de #96, toujours vraies ; #132) : `InferredStrategy`, `UserOverride`,
   `StrategyName`, et les valeurs du TOML. (Côté TOML, une seule écriture depuis #200 : l'enum `TomlStrategy`, #132.)
2. **`inferred_strategy` écrit puis remis à la main** (odeur 8 de #96 ; laissé à #132 par #129) :
   `apply_wide_strategy_columns` le modifie, ses appelants le restaurent. Les gardes qui le lisent après un override se
   tromperaient ; `already_overridden` passe avant elles (§ 3).
3. ~~**Le snapshot est relu champ par champ**~~ Réglé par #133 : les deux lecteurs déstructurent sans `..`.
4. **Code sans effet** : `Flatten` n'est jamais posé comme `UserOverride` (odeur 6 de #96 ; `JsonbFlatten` supprimé,
   #200). (Réglés : `save` et `save_with_overrides`, qui ne servaient qu'aux tests, n'y restent que comme aides de test,
   #133 ; `config_warnings` est rempli depuis #217.)
5. ~~**Docs décalées**~~ Réglé par #131 : la forme plate dans usage.md et schema-inference.md, les clés de `flatten`
   et les noms réservés dans usage.md, l'en-tête de `config.rs` ; une valeur non chaîne est signalée.
