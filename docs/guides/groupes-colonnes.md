---
type: carte
sujet: Groupes de colonnes, proposition (--suggest) et application (TOML, groupes automatiques par défaut, IHM)
verified_at: 7e65096
files:
  - src/schema/grouping/
  - src/schema/column_groups.rs
  - src/schema/numbered_unpivots.rs
  - src/schema/persistence.rs
  - src/schema/naming.rs
  - src/schema/config.rs
  - src/pipeline.rs
  - src/pass2/insert.rs
  - src/pass1/runner.rs
  - json2sql-ui/src/screens/common/overrides.rs
  - docs/functional/strategies.md
  - docs/functional/usage.md
  - docs/technical/schema-inference.md
  - docs/technical/modules.md
  - docs/guides/ajouter-une-strategie.md
  - docs/guides/pass1.md
  - tests/bench_column_groups.rs
  - tests/column_groups/mod.rs
  - tests/tc_column_groups.rs
symbols:
  - numbered_unpivots
  - NumberedList
  - RankedColumn
  - split_rank
  - fills_in_order
  - pairs_with
  - MIN_EVIDENCE_ROWS
  - numbered_families
  - apply_confirmed_lists
  - apply_numbered_unpivots
  - toml_list_tables
  - AutoSteps
  - has_content
  - is_present
  - Presence::is_set
  - write_ranked_rows
  - written_as_column
  - lists_markdown
  - take_out_lists
  - RankKeys
  - TableSample::select
  - set_table_grid
  - Step
  - TableSchema::sibling_key_column
  - write_side_rows
  - object_path
  - split_off
  - sibling_companions
  - split_alternatives
  - ASPECT_MIN_OVERLAP
  - CheckedGrid::turn_if_upside_down
  - CheckedGrid::confirm_repeated
  - MIN_REPEATED_BASES
  - apply_confirmed_grids
  - grid_decisions
  - refusal
  - wide_rest
  - GridRefusal
  - GridRefusal::reason
  - keys_read
  - grid_candidates
  - may_split
  - apply_suffix_unpivot_split
  - toml_grid_tables
  - suffix_grid
  - TomlStrategy::rebuilds_columns
  - TableSchema
  - TableSchema::takes_column_groups
  - TableSchema::data_columns
  - apply_column_groups
  - dissolve_column_groups
  - prune_missing_groups
  - rebuilds_columns
  - reindex_stats
  - judge
  - check_group
  - forbid_emptying
  - MIN_GROUP_COLUMNS
  - apply_name_groups
  - name_proposals
  - confirmed_config
  - signals_of
  - suggest
  - suggest_groups
  - Suggestion
  - proposal_for
  - eligible
  - data_columns_by_name
  - key_path
  - samples_of_rows
  - samples_of
  - RowSampler
  - MIN_TABLE_COLUMNS
  - propose
  - avoid_taken_names
  - TableProposal
  - Status
  - Evidence
  - Evidence::passes
  - Signal
  - DataSignals
  - DataSignals::verdict
  - DataSignals::evidence
  - Signal::ALL
  - Signal::place
  - TableSchema::column_keys
  - unconfirmed_fusions
  - evidence_text
  - LexicalParams
  - LexicalParams::default
  - lexical_groups
  - normalize
  - Presence
  - Shape
  - shape
  - Nature
  - ValueProfile
  - ValueProfile::observe_row
  - shared_value_pairs
  - rank_correlations
  - placements
  - StaticEmbedder
  - to_toml
  - to_markdown
  - sample_tables
  - group_proposals
  - apply_auto_groups
  - proposals_after_grids
  - grid_only
  - sample_view
  - observe_row
  - is_present
  - TableSample
  - StoredSample
  - DEFAULT_BUDGET
  - group_table_name
  - format_version
  - COLUMN_GROUPS_FORMAT_VERSION
  - SchemaSnapshot
  - SchemaConfig
  - post_process_schema
  - apply_schema_config
  - save_schema_snapshot
  - split_with_group_columns
  - split_with_groups
  - group_view
  - drop_column_less_groups
  - rare_keys
  - written_as_column
  - toml_group_tables
  - is_auto
  - apply_overrides_complete
  - apply_user_overrides
  - build_effective_schemas
  - display_schemas
  - group_preview
  - grouped_tables
  - derive
  - set_table_groups
  - insert_object
  - write_group_rows
  - column_value
  - push_data_col
---

# Groupes de colonnes : proposer et appliquer

Carte de la zone `src/schema/grouping/` et `src/schema/column_groups.rs`, pour savoir où intervenir et ce qui casse
sans erreur de compilation. Le fonctionnement est décrit dans [strategies.md](../functional/strategies.md) (section
« Groupes de colonnes »), [usage.md](../functional/usage.md) (`column_groups`, `--group-columns`, `--suggest`),
[schema-inference.md](../technical/schema-inference.md) et [modules.md](../technical/modules.md) ; le côté stratégies
dans [ajouter-une-strategie.md](ajouter-une-strategie.md) ; l'échantillon pris en Pass 1 (`RowSampler`, `samples_of`)
dans la [carte Pass 1](pass1.md).

## Rôle

Un groupe de colonnes est une **couche posée sur le schéma de la Pass 1** : il découpe une table `Columns`, `AutoSplit` ou
`SiblingMerge` (table fusionnée, #238 ; `TableSchema::takes_column_groups`) en tables 1:1, une par thème de colonnes. La table garde sa stratégie. La zone
fait deux choses :

- **proposer** (`--suggest`, #78) : un TOML `column_groups` et un rapport, sans toucher la base ;
- **appliquer** : `apply_column_groups` lit un TOML `column_groups` ; `split_with_groups` sort d'abord les listes
  numérotées que l'échantillon confirme (`apply_confirmed_lists`, #264, `--no-numbered-unpivots` pour les garder), puis
  applique les grilles de suffixes que l'échantillon confirme (`apply_confirmed_grids`, #243, `--no-suffix-unpivots` pour les couper), puis les groupes
  confirmés que la zone propose elle-même, actifs par défaut depuis #238 (`--no-group-columns`, case « Column
  groups » de l'IHM pour les couper, #91), en passant par le même `apply_column_groups`, **avant** le split.

Une proposition part des **noms** : `normalize` réduit chaque nom à ses mots de thème, `lexical_groups` regroupe ces
radicaux. Un groupe d'une seule famille de préfixe est confirmé par les noms seuls ; un groupe qui **fusionne**
plusieurs familles n'est confirmé que si un **signal de données** (tableau ci-dessous) soutient assez de paires
(`Evidence::passes`), sinon il reste « à confirmer » et n'est jamais appliqué.

## 1. Où intervenir

| Changement | Où | Le compilateur aide ? |
|---|---|---|
| Nouveau signal de données | `Signal`, `Signal::ALL` et `Signal::place`, `DataSignals::verdict`, `evidence_text` (§ 4) | oui (#154) |
| Seuils de la proposition | constantes en tête de `proposal.rs`, `LexicalParams::default`, `MIN_TABLE_COLUMNS` ; mesurer avec `tests/bench_column_groups.rs` (§ 4) | non |
| Découpe des noms | `normalize` (`names.rs`) | non |
| Sorties de `--suggest` | `to_toml`, `to_markdown` (`render.rs`) | non |
| Grille proposée par `--suggest` : suffixes alternatifs, grille à l'envers (#199) | `split_alternatives`, `ASPECT_MIN_OVERLAP`, `CheckedGrid::turn_if_upside_down` (`suffixes.rs`), appelés par `suffix_grid` (`suggest.rs`) | non |
| Liste numérotée sortie en table de lignes (#264) | détection : `numbered_unpivots`, `split_rank`, `fills_in_order`, `pairs_with`, `MIN_EVIDENCE_ROWS` (`numbered.rs`), sur les familles de `numbered_families` (`names.rs`) ; application : `apply_numbered_unpivots` (`numbered_unpivots.rs`), appelée par `apply_confirmed_lists`, sauf `toml_list_tables` (`auto.rs`) ; Pass 2 : `write_ranked_rows`, `written_as_column` (`insert.rs`) | non |
| Grille appliquée seule avant les groupes (#243, #249) | `CheckedGrid::confirm_repeated`, `MIN_REPEATED_BASES` (`suffixes.rs`) ; `grid_decisions`, `refusal`, `wide_rest`, `keys_read`, `apply_confirmed_grids`, `toml_grid_tables` (`auto.rs`) | non |
| Règles d'un groupe appliqué | `apply_column_groups`, `judge`, `check_group`, `forbid_emptying`, `MIN_GROUP_COLUMNS` | non |
| Nom des tables de groupe | `group_table_name` (`naming.rs`), `avoid_taken_names` | non |
| Tables proposées | `eligible`, puis les filtres de `suggest` et de `name_proposals` (§ 3) | non |
| Échantillon | Pass 1 : `samples_of_rows`, lu par l'import et par `--suggest` (#152) ; stocké : `StoredSample` (§ 4). `sample_tables` (relecture du fichier) ne sert plus qu'au bench `tests/bench_column_groups.rs` | non pour le snapshot |
| IHM | cases de Strategy → `set_table_groups` (TOML du projet) ; section « Suffix grid » → `set_table_grid`, qui lit les décisions de grille que `split_with_groups` renvoie (#199) ; `derive` → `split_with_groups` ; `display_schemas`, `grouped_tables`, `group_preview` (`overrides.rs`) | non |
| Écriture en Pass 2 | `write_group_rows` (`insert.rs`) | non |
| Stratégie qui accepte ou non les groupes | `TableSchema::takes_column_groups`, voir [ajouter-une-strategie.md](ajouter-une-strategie.md) | non |

Les signaux de données, et ce qu'ils lisent dans l'échantillon d'une table :

| `Signal` | Lien entre deux colonnes | Colonnes jugées | Module |
|---|---|---|---|
| `Presence` | remplies ensemble : φ ajusté par richesse de la fiche, qui doit aussi battre nettement le bruit de fond de la table | présentes dans 2 % à 98 % des lignes (`Presence`) | `presence.rs` |
| `SharedValues` | mêmes valeurs, pondérées par leur rareté (`shared_value_pairs`) | texte (`Nature`), au moins cinq valeurs distinctes | `shared.rs` |
| `Rank` | corrélation de rang forte (`rank_correlations`) | numériques (`Nature`) | `numeric.rs` |
| `Shape` | même forme précise (`Shape` : année, epoch, degrés, via `shape`) | numériques avec une forme | `numeric.rs` |

Les embeddings (`StaticEmbedder`, `placements`, option `--embedding-model`) ne sont pas un signal : ils suggèrent dans
le rapport où iraient les colonnes restées dans la table, sans rien confirmer ni déplacer.

## 2. Flux

```text
CLI : post_process_schema (pipeline.rs)
  ├─ save_schema_snapshot                       ← avant le TOML : ni groupes du TOML, ni groupes automatiques
  ├─ apply_schema_config → apply_overrides_complete → apply_column_groups (TOML), reindex_stats
  └─ split_with_group_columns → split_with_groups (auto.rs, la même règle pour l'IHM, dans derive, #217, #238) :
     par défaut (sauf --no-group-columns ; IHM : la case de Setup), tables cochées dans un ancien snapshot de l'IHM,
     ou column_groups = "auto" (is_auto, 217b) ; sauf tables dont le TOML a leurs propres column_groups ou {}
     (toml_group_tables)
       ├─ apply_confirmed_lists (sauf --no-numbered-unpivots, #264) : numbered_unpivots de chaque table encore Columns et non
       │  fusionnée, sauf toml_list_tables (numbered_unpivot = false, ou une forme décidée par le TOML), puis
       │  apply_numbered_unpivots : table de lignes, membres retirés, statistiques sommées (le split ne les voit plus)
       ├─ apply_confirmed_grids (sauf --no-suffix-unpivots, #243) → confirmed_grids → grid_decisions (#249) : sur
       │  sample_view (group_view, une table dépivotée y étant réduite au plancher), suffix_grid de chaque table eligible
       │  d'avant le split encore Columns, avec ses signaux (keys_read : ses propres clés pour une table réduite) ; une
       │  grille qui applies (confirm_repeated, et wide_rest : ce qu'elle laisse n'est pas une table large) devient un
       │  suffix_columns passé à apply_config ; sauf toml_grid_tables (suffix_columns, prefix_columns, strategy,
       │  column_groups propres)
       ├─ group_view (registry.rs), recalculée après les grilles : le split au vrai seuil (un unpivot reste un unpivot), chaque table coupée gardant
       │  ses clés au-dessus de group_floor (keep_threshold) : la vue qu'a échantillonnée la Pass 1
       ├─ name_proposals sur la vue : tables eligible, pas déjà découpées, au plus MAX_COLUMNS clés
       │  (sinon ColumnGroupTooManyKeys), triées par nom
       │    └─ proposal_for(table, signals_of(table, échantillon Pass 1))
       │         └─ propose : normalize → lexical_groups → familles → DataSignals → statut, puis avoid_taken_names
       ├─ drop_column_less_groups : retire un groupe large sans clé stable (il ne serait qu'un _wide)
       ├─ confirmed_config → apply_column_groups sur le schéma d'avant le split, puis reindex_stats
       └─ split_wide_tables : le reste de chaque table et chaque table de groupe encore large et creuse, par
          fréquence seulement, chacun avec son _wide (Pass 2 : write_group_rows, rare_keys)

--suggest : suggest_groups → finalized_schema (sans le split) → suggest (suggest.rs), avec l'échantillon de la
  Pass 1 (aucun pour --limit 0), sans relire le fichier (#152)
  ├─ take_out_lists (sauf --no-numbered-unpivots, #264) : sur une copie, comme l'import ; lists_markdown les liste dans le
  │  rapport, qui n'a que cette section si plus aucune table n'est eligible
  ├─ grid_decisions (auto.rs, la même décision que l'import, #249) : la grille de chaque table eligible et ses
  │  signaux ; les tables sans échantillon y sont lues aux noms seuls, pour le rapport
  ├─ proposals_after_grids : sur une copie, apply_confirmed_grids (sauf --no-suffix-unpivots), group_view, puis
  │  group_proposals (auto.rs) : name_proposals + drop_column_less_groups, la même règle que l'import
  ├─ placements avec un modèle ; grid_only pour les autres tables eligible (dépivotées, ou trop étroites après
  │  leur grille) : leur grille et leurs signaux dans le rapport
  └─ Suggestion { toml: to_toml, report: to_markdown }, tables par nom

IHM : build_effective_schemas (overrides.rs)
  └─ apply_user_overrides, puis apply_name_groups sur les tables cochées

Pass 2 : insert_object → write_group_rows : une ligne par table de groupe, lue dans l'objet du parent ;
  → write_ranked_rows : une ligne par rang rempli d'une liste numérotée (RankKeys), j2s_order = le rang (#264)
```

L'échantillon de la Pass 1 vient de `samples_of` (`runner.rs`), qui appelle `samples_of_rows` sur les lignes gardées
par `RowSampler` ; il est sauvé dans le snapshot (`SchemaSnapshot`, champ `samples`).

## 3. Invariants et pièges

- **Une table fusionnée se lit sous chaque objet sœur** (#238). `object_path` (`suggest.rs`) donne le chemin d'une
  ligne racine vers les objets d'une table en `Step` : une clé (`Step::Key`), puis, après une table `SiblingMerge`,
  tous ses objets sœurs (`Step::Siblings`, un tableau d'objets donnant un objet par élément). Chaque objet sœur est une
  ligne de l'échantillon. Un pivot de `SiblingMergeByShape` ou un sous-pivot keyed-pivot (atteint par une autre clé
  que son dernier segment) n'a pas d'échantillon. La colonne de la clé sœur (`TableSchema::sibling_key_column`) n'est
  ni proposée ni échantillonnée (`data_columns_by_name`), et un groupe du TOML qui la cite est refusé comme une colonne
  `j2s_*`. La Pass 2 écrit les lignes de groupe d'une ligne fusionnée dans `write_side_rows`, sous son `j2s_id`, et les
  tables de groupe d'une table fusionnée reprennent ses `merged_from` (`split_off`) : le split lit leurs statistiques
  sur les tables d'origine, limitées à leurs colonnes. L'exclusion des enfants absorbés (phase 4) les garde
  (`sibling_companions`) : une table fusionnée absorbe ses enfants, mais écrit elle-même ses groupes.

- **Une liste numérotée se décide avant tout le reste** (#264). `apply_confirmed_lists` sort les membres de la table
  et somme leurs statistiques sous la table de lignes : les grilles, les groupes et le split, qui ne lisent que les
  statistiques, ne les voient plus, et `written_as_column` les garde hors du `_wide`. Une liste sortie après le
  split laisserait les rangs rares dans `_wide` et les écrirait deux fois. La présence de l'échantillon
  (`has_content`) compte une chaîne d'espaces comme vide, contrairement à `is_present` qu'utilise la Pass 2 : une
  valeur `" "` d'un groupe reste écrite. `Presence::is_set` lit la présence d'une case (ligne, colonne).
- **Les colonnes d'une table sont prises triées par nom** (`data_columns_by_name`) : c'est l'ordre de l'échantillon
  (`StoredSample`, champ `columns`), des indices de `TableProposal` et des signaux. Une fonction qui parcourt
  `table.columns` à la place met les signaux d'une colonne sur une autre, **en silence**.
- **Des signaux éteints groupent la table par ses noms seuls.** `signals_of` (`auto.rs`) rend une raison au lieu de
  signaux quand la table n'a pas d'échantillon (vieux snapshot) ou que ses colonnes ont changé depuis la Pass 1 (un
  `flatten` du TOML) ; aucune fusion n'est alors appliquée. La raison est dans `TableProposal::data`
  (`DataStatus::Off`) : `unconfirmed_fusions` en fait l'avertissement `ColumnGroupFusionUnconfirmed` (CLI, bandeau de
  l'IHM) quand une fusion restait à confirmer, et `group_preview` la donne dans l'aperçu (`names_only`), #155.
- **Une seule règle pour proposer et appliquer** (#152). `--suggest` et l'import passent par `group_proposals` sur
  la même vue, avec l'échantillon de la Pass 1 : le TOML proposé confirme les fusions que l'import applique (test
  `group_columns_applies_the_active_groups_suggest_groups_proposes` de `pipeline.rs`). Une règle ajoutée d'un seul
  côté (avant `group_proposals` dans `apply_auto_groups`, ou après dans `suggest`) recrée l'écart.
- **Lire une colonne comme la Pass 2.** `key_path` (`suggest.rs`) et `column_value` (`insert.rs`) lisent tous deux
  `TableSchema::column_keys` (#153) : par `flatten_sources` si la colonne vient d'un enfant aplati, sinon par son nom
  d'origine. L'échantillon lit donc la valeur que la Pass 2 importe.
- **La liste des signaux est gardée par le compilateur.** `DataSignals::evidence` parcourt `Signal::ALL` ;
  `Signal::place` est un `match` sans cas par défaut, et une assertion à la compilation vérifie que `ALL` suit ces
  places dans l'ordre (#154).
- **Ordre en CLI** (#200, #238, #243). `save_schema_snapshot`, puis le TOML, puis `split_with_group_columns` (grilles
  confirmées, groupes automatiques, puis split) : un snapshot de la CLI ne contient aucun groupe. Un groupe du TOML voit toutes les clés ;
  les groupes automatiques, celles au-dessus de `group_floor` (`group_view`, la vue qu'échantillonne la Pass 1). Le
  split coupe ensuite par fréquence le reste de la table et chaque table de groupe encore large et creuse, chacun avec
  son `_wide`. Une clé `column_groups` dans la section TOML d'une table, **même vide**, coupe les groupes
  automatiques pour cette table.
- **La grille se décide sur la vue, s'applique au schéma** (#243). `apply_confirmed_grids` lit `group_view`, celle
  qu'a échantillonnée la Pass 1 : sur le schéma d'avant le split, `signals_of` refuserait chaque table large (« columns
  changed »). La table d'identité d'une grille n'a plus que certaines colonnes de son échantillon : `signals_of` en
  lit la part (`TableSample::select`, #199), et ses fusions restent jugées sur les données. Seule une grille de suffixes
  s'applique ; une grille à l'envers (`prefixes`) reste proposée.
- **L'identité d'une grille n'est plus coupée** (#249). Après `apply_suffix_unpivot_split`, la table d'identité est
  `AutoSplit` et `may_split` la saute : toutes les clés hors grille restent des colonnes. `wide_rest` refuse donc une
  grille qui laisserait plus de `wide_column_threshold` colonnes ; la table garde alors ses groupes et son split. Une
  seule décision (`grid_decisions`) sert l'import et `--suggest` : un critère ajouté ailleurs recrée l'écart de #152.
- **Confirmée n'est pas appliquée** (#269, point 3). `confirm_repeated` dit ce que voit l'échantillon ; `refusal`
  garde à part pourquoi une grille confirmée ne s'applique pas (`CheckedGrid::refused` : `--no-suffix-unpivots`, forme
  décidée par le TOML ou la stratégie, table large restante). `--suggest` (rapport, commentaire du TOML) et l'IHM
  disent ce motif avec `GridRefusal::reason` ; « to confirm » reste pour une grille que l'échantillon ne confirme pas.
- **Deux `_wide` ne prennent jamais la même clé** (#238). Le `_wide` d'un groupe ne prend que ses clés rares
  (`rare_keys` : les `medium_keys` de son `AutoSplit`) ; celui de la table laisse les colonnes et les clés rares de
  ses groupes (`written_as_column`) et prend tout le reste, même une clé que la Pass 1 n'a pas vue. La ligne d'un
  groupe est écrite dès qu'une de ses colonnes ou de ses clés rares a une valeur : ses lignes `_wide` pointent vers
  elle (la clé étrangère est validée à la fin de l'import).
- **Un snapshot d'avant #238** a ses échantillons pris sur les clés stables : les colonnes ne correspondent plus à la
  vue, ses tables se groupent par les noms seuls (avertissement #155).
- **Les groupes automatiques sont recalculés à chaque chargement.** Changer un seuil, `normalize` ou un signal change
  en silence ce qu'importe un snapshot existant (groupes par défaut, cases cochées). Un TOML déjà produit par
  `--suggest` reste, lui, figé.
- **Le même TOML doit donner le même schéma.** `SchemaConfig` range ses tables dans une `HashMap` ;
  `apply_column_groups` les trie par nom avant d'appliquer, et applique les groupes d'une table dans l'ordre de leurs
  noms. Une nouvelle boucle sur ces tables doit trier aussi.
- **Snapshot.** `format_version` n'écrit `COLUMN_GROUPS_FORMAT_VERSION` que si une table a des groupes : un programme
  plus ancien refuse alors le fichier. Les échantillons (`TableSample`, et dedans `Presence` et `ValueProfile`) sont
  sérialisés sans `#[serde(default)]` sur leurs champs : un champ ajouté rend illisible tout snapshot qui contient des
  échantillons, pas seulement ces échantillons.
- **Un groupe invalide est écarté, pas refusé.** `judge` et `check_group` (colonne inconnue, générée ou dans deux
  groupes, moins de `MIN_GROUP_COLUMNS` colonnes, nom déjà pris) et `forbid_emptying` (le groupe viderait la table)
  donnent un avertissement ; le reste du TOML s'applique.
- **Une stratégie qui reconstruit les colonnes défait les groupes** (`dissolve_column_groups`) : dans l'IHM,
  `apply_user_overrides` le fait pour `Unpivot` et `Jsonb` ; dans le TOML, `rebuilds_columns` décide (stratégies `unpivot`,
  `jsonb`, `flatten`, ou `suffix_columns` ; `TomlStrategy::rebuilds_columns`, un `match` sans cas par défaut), deux
  listes à tenir ensemble. Après un `Skip`,
  `prune_missing_groups` retire les noms des tables de groupe disparues.
- **`reindex_stats` suit chaque application en CLI**, sinon les statistiques d'une colonne déplacée restent rangées
  sous l'ancienne table. L'IHM ne l'appelle pas : elle sauve les schémas d'origine, sans groupes.
- **`suggest` et `name_proposals` ne choisissent pas les mêmes tables, exprès.** `suggest` repropose une table déjà
  découpée par un TOML, sur les colonnes qui lui restent ; `name_proposals` l'écarte, pour qu'appliquer deux fois ne
  change rien. Les deux écartent les tables de groupe elles-mêmes.
- **Pass 2.** `write_group_rows` n'écrit une ligne de groupe que si l'une de ses colonnes a une valeur (`is_present` :
  ni `null`, ni `""`, ni `[]`, ni `{}`, la même règle que l'échantillon) ; sa ligne reprend l'identifiant de la ligne
  parente. Une table de groupe absente de `path_map` est sautée en silence.
- **Homonymes.** `signals_of` existe dans `auto.rs` et dans `suggest.rs` ; `observe_row` est une fonction de
  `sample.rs` et une méthode, `ValueProfile::observe_row`. Toujours dire de quel fichier on parle.

## 4. Points d'extension

Les endroits prévus sont listés au § 1. Trois changements demandent des étapes que le compilateur ne rappelle pas.

**Nouveau signal de données.**

- [ ] la variante dans `Signal`, et une ligne dans le tableau des signaux du § 1 (le test `guides_consistency` le
  vérifie) ;
- [ ] son calcul dans `DataSignals` et son cas dans `DataSignals::verdict` (le compilateur le signale), en rendant
  `None` pour une paire qu'il ne sait pas juger ;
- [ ] sa place dans `Signal::place` (le compilateur le signale) et la variante à cette place dans `Signal::ALL`, que
  lit `DataSignals::evidence` (l'assertion à la compilation vérifie l'ordre) ;
- [ ] son libellé dans `evidence_text` (le compilateur le signale) ;
- [ ] si le signal demande une donnée que l'échantillon ne garde pas : voir « Changer l'échantillon stocké » ;
- [ ] mesurer sur le banc, sans regarder les jeux `held_out` pour régler un seuil.

**Changer un seuil** (`LexicalParams::default`, constantes de `proposal.rs`, `MIN_TABLE_COLUMNS`) :

- [ ] lancer le banc `tests/bench_column_groups.rs` avant et après ; ses rapports de données et d'embeddings ne font
  rien sans `J2S_BENCH_DATA` et `J2S_BENCH_MODEL` (voir l'en-tête du fichier) ;
- [ ] les jeux `role = "held_out"` de `tests/fixtures/column_groups/` ne servent qu'à vérifier, jamais à régler ;
- [ ] un snapshot existant importera d'autres groupes (§ 3) : le dire dans la PR.

**Changer l'échantillon stocké** (`TableSample`, `Presence`, `ValueProfile`) :

- [ ] tout champ ajouté prend `#[serde(default)]`, sinon les snapshots existants deviennent illisibles ;
- [ ] les tableaux de nombres passent par `packed.rs` (forme hexadécimale), sinon le snapshot grossit d'un facteur dix ;
- [ ] remplir le champ dans `observe_row` (`sample.rs`), utilisé par la Pass 1 (et par `sample_tables`, pour le bench).

## 5. Vérifier

```bash
cargo test --lib schema::grouping
cargo test --lib schema::column_groups
cargo test --lib pipeline
cargo test --test bench_column_groups
cargo test --test guides_consistency
cargo test --lib --bins
cargo check --workspace --all-targets
cargo test --features integration-tests --test tc_column_groups
```

`tc_column_groups` démarre un PostgreSQL dans Docker (testcontainers) : c'est le seul test qui écrit vraiment les
tables de groupe. Les autres ne demandent pas de base.

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées.

1. ~~**Deux échantillonneurs**~~ Réglé par #152 : `--suggest` lit l'échantillon de la Pass 1 et propose par
   `group_proposals`, comme l'import. `sample_tables` reste pour le bench seul.
2. ~~**La lecture d'une colonne est écrite deux fois**~~ Réglé par #153 : `TableSchema::column_keys`.
3. ~~**La liste des signaux est écrite en dur**~~ Réglé par #154 : `Signal::ALL`, gardée par `Signal::place`.
4. ~~**La raison des signaux éteints se perd**~~ Réglé par #155 : avertissement `ColumnGroupFusionUnconfirmed` (CLI,
   IHM) et `names_only` dans l'aperçu de l'IHM.
