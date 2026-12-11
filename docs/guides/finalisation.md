---
type: carte
sujet: Finalisation du schéma, des observations de la Pass 1 aux TableSchema
verified_at: 90ec6b6
files:
  - src/schema/finalizer/
  - src/schema/cascading/
  - src/schema/table_schema.rs
  - src/schema/wide_strategies.rs
  - src/schema/suffix_detector.rs
  - src/schema/naming.rs
  - src/schema/registry.rs
  - src/schema/config.rs
  - docs/technical/schema-inference.md
  - tests/integration_strategies.rs
  - tests/tc_sibling_merge.rs
  - tests/tc_wide_table.rs
symbols:
  - split_points
  - CheckedGrid::confirm_repeated
  - MIN_REPEATED_BASES
  - suffix_grid
  - group_view
  - GridSide::base_of
  - SchemaRegistry::finalize_before_split
  - split_wide_tables
  - SchemaFinalizer
  - SchemaFinalizer::new
  - SchemaFinalizer::run
  - SchemaFinalizer::split
  - ColumnStats
  - ColumnStats::add
  - RegistryConfig
  - merged_sources
  - sibling_companions
  - TableSchema::stat_sources
  - reindex_stats
  - key_column_name
  - TableEntry
  - NamingRegistry
  - NamingRegistry::table_name_from_dot_key
  - NamingRegistry::table_name_lookup_from_dot_key
  - ColumnNameRegistry
  - ColumnCollision
  - PG_TABLE_MAX_IDENT
  - TableSchema
  - TableSchema::new
  - ColumnSchema
  - ColumnSchema::generated
  - ColumnSchema::parent_fk
  - InferredStrategy
  - KeyShape
  - ChildKind
  - SiblingSchema
  - SiblingGroup
  - OverflowWarning
  - PG_MAX_COLUMNS
  - StrategyName
  - StrategyName::OPTIONAL
  - StrategyName::switch
  - FinalizerConfig
  - build_finalizer_config
  - build_base_schemas
  - TableEntry::is_scalar_column
  - finalize_cascading
  - run_sibling_wave
  - drain_cascade_waves
  - run_keyed_pivot_children_wave
  - shape_clusters
  - greedy_schema_clusters
  - should_skip_parent
  - handle_single_co_sibling
  - cascade_grandchildren_to_next_wave
  - collect_pivot_co_siblings
  - collect_children_by_key
  - is_multi_pivot
  - reparent
  - reparent_and_update_routes
  - pk_name
  - fk_name
  - build_co_sibling_schema
  - make_subgroup
  - make_pivot_preamble
  - derived_table_name
  - unique_derived_table_name
  - dedup_and_sort
  - unique_cluster_suffix
  - pick_unique_suffix
  - rename_shared_pivots
  - unique_companion_name
  - classify_key_shape
  - build_union_columns
  - apply_wide_table_strategies
  - apply_wide_strategy
  - apply_non_autosplit_strategy
  - apply_pivot_split
  - apply_autosplit_strategy
  - suggest_wide_strategy
  - detect_suffix_schema
  - apply_wide_strategy_columns
  - apply_column_limit_guard
  - exclude_absorbed_children
  - collect_surviving_route_targets
  - apply_overrides_complete
  - build_sibling_merge_from_siblings
  - InferredStrategy::absorbs_children
  - TableSchema::takes_column_groups
  - TableSchema::has_order_column
---

# Finalisation du schéma

Carte de la finalisation, pour savoir où intervenir et ce qui casse sans erreur de compilation. Les heuristiques
(tables larges, suffixes, tables sœurs, noms) sont décrites dans [schema-inference.md](../technical/schema-inference.md) ;
ce qui précède (lecture, observation, `SchemaRegistry::finalize_before_split`) dans la carte [pass1.md](pass1.md) ;
ajouter une stratégie a sa propre fiche : [ajouter-une-strategie.md](ajouter-une-strategie.md).

## Rôle

La finalisation transforme les observations de la Pass 1 (un `TableEntry` par chemin JSON) en une liste de
`TableSchema` triés parents avant enfants : noms PostgreSQL, colonnes typées, colonnes générées (`j2s_…`), stratégie
de chaque table. Elle rend aussi les collisions de noms de colonnes (`ColumnCollision`) et les tables converties par
la garde des 1 600 colonnes (`OverflowWarning`). Elle se fait en deux temps (#200) : `SchemaFinalizer::run` construit
les tables et fusionne les tables sœurs (phases 1 et 2) ; `SchemaFinalizer::split` coupe les tables larges puis
applique la garde (phases 3 et 4). Entre les deux, la CLI sauve le snapshot, applique le TOML et ses groupes de
colonnes, puis les groupes automatiques (#238) : ceux du TOML voient toutes les clés d'une table large, les automatiques
celles au-dessus du plancher `group_floor` (`group_view`). `split_wide_tables` lance le second temps ; il lit les
clés de chaque table dans les statistiques de la Pass 1 (`ColumnStats`), que le snapshot garde. `TableSchema`, défini
dans `table_schema.rs`, est le modèle que lisent ensuite les overrides, le DDL, la Pass 2 et l'IHM.

## 1. Où intervenir

| Changement | Où | Le compilateur aide ? |
|---|---|---|
| Nouvelle stratégie | la fiche [ajouter-une-strategie.md](ajouter-une-strategie.md) | en partie |
| Nouveau seuil ou réglage | un champ de `RegistryConfig`, lu par son nom dans `SchemaFinalizer::new` (#112), puis `FinalizerConfig` et `build_finalizer_config` pour la phase 3 | oui |
| Choix de stratégie d'une table large | `apply_wide_strategy`, `apply_non_autosplit_strategy`, `suggest_wide_strategy` | non |
| Grille de suffixes proposée ou appliquée | `detect_suffix_schema` (appelée par `suffix_grid`, qui la vérifie sur l'échantillon dans `grouping/suffixes.rs`, #199) ; appliquée seule avant les groupes quand `CheckedGrid::confirm_repeated` la confirme (`MIN_REPEATED_BASES`, #243), sinon par le TOML `suffix_columns` ou `prefix_columns`. Une clé est découpée par `GridSide::base_of`, en Pass 1 comme en Pass 2 ; les points de coupe (le tiret bas, puis `-` et camelCase s'il ne trouve rien, #213) sont dans `split_points` | non |
| Fusion de tables sœurs | `finalize_cascading` et les vagues de `cascading/detection/` | non |
| Forme des clés des tables sœurs | `KeyShape`, `classify_key_shape`, et le nom de colonne clé (§ 4) | **non** |
| Nom d'une table ou d'une colonne | `NamingRegistry`, `ColumnNameRegistry` (`naming.rs`) | non |
| Nouvelle table créée par la finalisation | § 4 | non |
| Garde des 1 600 colonnes | `apply_column_limit_guard` (`PG_MAX_COLUMNS`) | non |
| Quelles tables enfants disparaissent | `exclude_absorbed_children`, `InferredStrategy::absorbs_children` | non |
| Nouveau champ de `TableSchema` | `TableSchema`, `TableSchema::new` (§ 4) | oui pour `TableSchema::new`, non pour les snapshots |
| Fusion manuelle depuis l'IHM | `build_sibling_merge_from_siblings` (`cascading/merge.rs`) | non |

La colonne clé d'une table fusionnée s'appelle toujours `"key"`, ou `"j2s_key"` quand un champ des objets fusionnés
s'appelle déjà `"key"` (`key_column_name`, #200). Les formes de clé des tables sœurs ne servent plus qu'aux journaux et
à la coupure numérique / texte (`SiblingMergeByShape`) :

| `KeyShape` | Clés |
|---|---|
| `Numeric` | entiers (`0`, `1`, `42`) |
| `IsoLang` | codes de 2 ou 3 lettres (`fr`, `deu`) |
| `Slug` | autres chaînes (`en_glass`) |
| `Mixed` | entiers et codes mêlés |

Les genres de table enfant (champ `child_kind`, vide pour la racine) :

| `ChildKind` | Vient de | Conséquences |
|---|---|---|
| `Object` | un objet imbriqué | pas de `j2s_order` |
| `ObjectArray` | un tableau d'objets, même si la clé vaut ailleurs un objet (#169) | une colonne `j2s_order` (`TableSchema::has_order_column`) |

## 2. Flux

```text
SchemaRegistry::finalize_before_split (voir pass1.md)
└─ SchemaFinalizer::run(tables: TableEntry par chemin, NamingRegistry)
   ├─ pré-enregistre le nom de chaque chemin (NamingRegistry::table_name_from_dot_key)
   ├─ phase 1  build_base_schemas (parallèle) : une TableSchema par TableEntry
   │           colonnes générées, puis colonnes de données (ColumnNameRegistry) ; doublons retirés, tri
   ├─ phase 2  finalize_cascading (sauf --no-sibling-merge)
   │           run_sibling_wave (vague 0) → drain_cascade_waves (vagues 1+) → vague 0 bis
   │           → run_keyed_pivot_children_wave ; crée des tables synthétiques et des child_routes
   └─ doublons de nom retirés, tri par profondeur puis chemin JSON
→ (Vec<TableSchema>, Vec<ColumnCollision>)

   (CLI : snapshot, puis TOML et ses groupes de colonnes, puis groupes automatiques : split_with_groups, #238)

split_wide_tables(schemas, stats: ColumnStats de la Pass 1, RegistryConfig)
└─ SchemaFinalizer::split
   ├─ phase 3  apply_wide_table_strategies : par table encore Columns, ou fusionnée (SiblingMerge) pas
   │           encore coupée, sans stratégie du TOML ni de l'IHM, et qui a des statistiques (à son nom, ou
   │           à ceux de ses tables merged_from, additionnées)
   │           apply_wide_strategy → AutoSplit (racine, table fusionnée, table de groupe ou reste d'une
   │           table groupée, #238) ou apply_non_autosplit_strategy
   │           (apply_pivot_split si un seul type, sinon AutoSplit ; jamais de grille de suffixes :
   │           la grille confirmée passe avant, dans split_with_groups, #243) ; may_split
   │           saute la table d'une liste numérotée (rank_keys non vide, #264) : la Pass 2 n'écrit
   │           que ses colonnes ;
   │           compagnons _wide / _unpivot ajoutés à la fin, dans l'ordre des tables
   └─ phase 4  apply_column_limit_guard (si apply_pg_guard), puis exclude_absorbed_children
→ Vec<OverflowWarning>

group_view(schemas, stats, RegistryConfig) : la même phase 3, sans garde ni journal, qui décide chaque stratégie au
vrai seuil (stable_threshold) mais garde dans chaque table coupée ses clés au-dessus de group_floor
(SchemaFinalizer::keep_threshold) : la vue des groupes automatiques (#238)
```

Les overrides TOML, appliqués entre les deux temps, passent aussi par `exclude_absorbed_children` (`apply_overrides_complete`).

## 3. Invariants et pièges

- **La phase 3 lit les statistiques des tables d'origine d'une table fusionnée** (#137). `apply_wide_table_strategies`
  lit les clés de chaque table dans les `ColumnStats` de la Pass 1, par clé JSON (`original_name` : deux clés peuvent
  avoir le même nom de colonne). Une table que la phase 2 a fusionnée n'a pas de statistiques à son nom, ou celles de
  la table d'avant la fusion (le parent d'un collapse simple garde son nom) : la cascade note dans `merged_from` les
  tables du Pass 1 dont elle reprend les lignes (`TableSchema::stat_sources`, `merged_sources`), et la phase 3 additionne
  leurs comptes clé par clé (`ColumnStats::add`). Les lignes de ces tables sont distinctes : la somme est exactement ce
  qu'aurait compté une observation de la table fusionnée. Son `row_count` est aussi la somme des leurs (sauf pour la
  racine, dont les lignes restent les enregistrements du fichier). Une table `SiblingMerge` large n'est coupée que
  par fréquence (c'est déjà un pivot de ses sœurs) : elle garde sa stratégie et sa colonne clé, ses clés rares partent
  dans un compagnon `_wide` noté dans `SiblingSchema::wide_table_name`, que la Pass 2 remplit. Une table synthétique
  `Columns` de la cascade (`build_co_sibling_schema`) est coupée comme une autre. La phase 3 saute toute table à qui
  le TOML ou l'IHM donne une stratégie, `columns` compris, et toute table fusionnée sans `merged_from` (snapshot
  d'avant #137 : son nom porte les statistiques de la table d'avant la fusion, d'où la garde de #45). Une table de
  groupe a ses statistiques, car `reindex_stats` y déplace celles de ses colonnes : elle est coupée si elle est encore
  large.
- **Couper deux fois ne change rien.** Une table déjà coupée n'est plus `Columns` (ou a déjà son `wide_table_name`),
  et ses compagnons n'ont pas de statistiques. Un snapshot que l'IHM a sauvé (déjà coupé) se recharge donc en CLI sans
  écart.
- **Une table de même nom qu'une autre est retirée.** Après la phase 1 et après la phase 2, un `retain` ne garde que
  la première table de chaque nom. Deux tables de même chemin sont la même table construite deux fois : la seconde
  disparaît sans message. Deux chemins sous un même nom sont une collision : la cascade retrouve ses tables par leur
  nom, les enfants des deux se mélangent et les routes vers la table retirée écrivent dans l'autre. `dedup_and_sort`
  l'annonce par un `WARNING` (et un `debug_assert` en test, #180). Sur OFF, avant #180, `nutriscore.<année>.data`
  écrivait ainsi dans la table du champ racine `nutriscore_data`. Les noms synthétiques se rendent donc uniques à leur
  création : `unique_cluster_suffix` (phase 2, et la passe keyed-pivot), `pick_unique_suffix` (`make_subgroup`),
  `unique_derived_table_name` (tables fusionnées de `cascade.rs`), `unique_companion_name` (phase 3, compagnons `_unpivot` et `_wide`). Unique aussi
  contre les tables créées plus tôt dans la même vague (#136) : deux parents longs qui ne diffèrent que par les
  premiers mots que `derived_table_name` retire tirent le même nom de table pivot. La vague 0 choisit les noms de
  tous ses parents avant d'en créer une seule : `rename_shared_pivots` donne ensuite un hash du nom brut au doublon,
  sans changer son chemin. La passe keyed-pivot ajoute chaque sous-pivot dès sa création, pour que
  `unique_cluster_suffix` le voie au parent suivant (`…_key_2`). Avant #136, la seconde table était retirée : sur un
  test, 9 lignes perdues, et 27 lignes écrites dans la table de l'autre parent, dont la FK était refusée.
- **La passe keyed-pivot fusionne par forme** (#276). Ses candidates sous un parent (tables de la cascade et clés
  présentes sous une seule sœur) fusionnent toutes quand elles se ressemblent ; sinon `shape_clusters` les répartit
  en groupes de même forme avec `greedy_schema_clusters`, comme la vague 0, un sous-pivot par groupe (`…_key`,
  `…_key_2`). Le dernier segment de son chemin compte les groupes de ce parent seulement (« key », « key_2 ») ; son
  nom peut prendre un autre suffixe, unique parmi toutes les tables (#136). Une table qui ne ressemble à aucune autre garde sa
  table et sa route : une clé isolée (`zz` à côté de `fr`, `en`, `de`, fixture `keyed_pivot_odd_key`) n'empêche plus
  la fusion des autres. Avant, c'était tout ou rien.
- **Les noms synthétiques passent par `derived_table_name`** (#180). `NamingRegistry` limite un nom de table à
  53 octets (`PG_TABLE_MAX_IDENT`), pour que `pk_…`, `fk_…_parent` et `j2s_…_id` tiennent dans les 63 de PostgreSQL.
  Un nom construit en ajoutant un suffixe (`{parent}_key`, `_num_2`, `_cluster_N`, `{table}_unpivot`, table fusionnée
  `{parent}_{clé}`) est nettoyé, puis ses premiers mots sont retirés jusqu'à ce qu'il tienne : la fin, qui distingue
  les tables, reste lisible ; un hash seulement en dernier recours. Seul le nom change : `path`, `path_segment` et
  `absorbed_path_segments` restent bruts, la Pass 2 route avec. Le nettoyage confond des clés différentes (`es` /
  `ES`, `en:x` / `en-x`) : les fonctions de création comparent donc les noms dérivés, et une table fusionnée dont le
  nom est déjà pris par un autre chemin reçoit un hash de sa clé brute (`unique_derived_table_name`). Les décisions de
  la cascade (graine des regroupements, ordre du travail) suivent le chemin JSON, pas le nom : couper ou hasher un nom
  ne change pas les regroupements. `make_pivot_preamble` écrit encore la colonne parente à la main, sans l'assertion
  de `ColumnSchema::parent_fk`.
- **Rattacher une table à un autre parent passe par `reparent`** (#183). La cascade rattache sans fusion trois genres
  de table : le seul co-sibling d'un groupe (`handle_single_co_sibling` ; dès la vague 0, une clé présente sous une
  seule table absorbée, comme `no` sous `front` seulement sur OFF, fait un groupe d'un, sinon elle n'a ni table ni
  route, #276), le petit-enfant présent sous une seule des
  tables fusionnées (`cascade_grandchildren_to_next_wave`) et l'enfant unique d'un sous-pivot
  (`collect_pivot_co_siblings`). `reparent` change `parent_table` et refait la colonne parente avec
  `ColumnSchema::parent_fk`. Écrire `parent_table` à la main garde `j2s_{ancien parent}_id` : le DDL et la Pass 2
  trouvent la colonne par son indicateur `is_parent_fk`, donc tout marche, mais le nom en base désigne une table qui
  n'existe pas (sur OFF, `nutriscore_2023_data_components` avant #183). `test_every_table_name_fits_postgresql`
  vérifie ce nom sur toutes les fixtures. Seul `reparent_and_update_routes` écrit encore `parent_table` à la main :
  ses tables sont absorbées, puis retirées.
- **Un pivot `SiblingMergeByShape` n'est pas une clé JSON** (#182). Pour fusionner les enfants de tables sœurs,
  `collect_children_by_key` les regroupe par le dernier segment de leur chemin. Le segment d'un pivot de groupe
  (`"key"`, `"num"`, `"num_2"`, `"cluster_N"`) n'est pas une clé du JSON : fusionné, il donnait une table routée
  sous une clé que la Pass 2 ne rencontre jamais, donc toujours vide (sur OFF, `…selected_key_sizes_key`, `_num` et
  `_num_2`).
  `is_multi_pivot` écarte ces pivots, d'après les `pivot_table` des groupes de la table sœur ; une autre table
  synthétique qui ne vient pas d'une clé du JSON devra être écartée au même endroit. Effet sur la vague 0 bis : la
  table fusionnée ne voit plus que de vraies clés. Sous `images.uploaded`, `full` était regroupée avec le faux `"num"`
  fusionné dans un pivot `_key` ; seule désormais, elle garde sa table `…_sizes_full`, et le pivot des tailles
  numériques s'appelle `_num` au lieu de `_num_2`. `test_every_child_route_key_is_a_json_key` vérifie la fixture
  `keyed_route_selected_images.jsonl`.
- **Une nouvelle forme de clé devient `"key"` en silence.** Le nom de la colonne clé est choisi par un `match` sur
  `KeyShape` avec un cas par défaut `_ => "key"`, recopié trois fois (deux dans `wave0.rs`, un dans
  `keyed_pivot.rs`).
- **`inferred_strategy` est écrit après la finalisation.** `apply_wide_strategy_columns` l'écrit pour `Unpivot`, `Jsonb`
  et `SuffixUnpivot`, et le split comme la garde l'appellent (la doc du champ le dit depuis #138).
  Les overrides qui l'appellent sauvegardent puis restaurent la valeur (voir la fiche des stratégies).
- **La garde retire les tables enfants.** `apply_column_limit_guard` passe la table en `Jsonb`, qui absorbe ses
  enfants, et `exclude_absorbed_children` les retire juste après (sa doc le dit depuis #138). Un test de `registry.rs`
  vérifie ce retrait.
- **La phase 2 ne touche que les parents `Columns` ou `AutoSplit`** (`should_skip_parent`). Un parent déjà fusionné
  n'est pas refusionné : c'est ce qui rend les vagues successives sûres.
- **L'exclusion suppose les parents avant les enfants.** `exclude_absorbed_children` retire les descendants d'une
  table absorbante en un seul passage sur la liste. Le tri par profondeur puis chemin est refait après la phase 2, mais
  les compagnons de la phase 3 sont ajoutés à la fin sans nouveau tri : sans risque tant qu'ils n'ont pas d'enfants.
  Une table ajoutée en fin de liste avec des enfants casserait l'exclusion en cascade. Le compagnon `_wide` d'une
  table fusionnée et ses tables de groupe sont les enfants d'une table qui absorbe ses enfants : `sibling_companions`
  les garde, tant que la table fusionnée reste elle-même (#137, #238). Sans cela, un groupe du TOML, appliqué avant
  le split, était retiré ici alors que ses colonnes avaient déjà quitté la table.
- **Une cible de `child_routes` survit, et ses propres cibles aussi** (#177). `collect_surviving_route_targets`
  protège les cibles des tables qui survivent, puis recommence avec les cibles protégées jusqu'à ce que rien ne
  change. `…_selected_key` est sous une table `SiblingMerge` : sans ce point fixe, sa route `sizes` passait pour
  périmée, et `…_selected_key_sizes` était retirée alors que la Pass 2 y écrit.
- **Un chemin non pré-enregistré n'est vu qu'en debug.** `NamingRegistry::table_name_lookup_from_dot_key` a un
  `debug_assert` ; en release, il recalcule un nom qui peut différer de celui du registre (sans troncature à 53, sans
  suffixe d'unicité).

## 4. Points d'extension

Les endroits prévus sont listés au § 1. Trois changements demandent des étapes que le compilateur ne rappelle pas.

**Nouvelle forme de clé** (`KeyShape`).

- [ ] la variante, avec sa ligne dans le tableau du § 1 (le test `guides_consistency` le vérifie) ;
- [ ] sa détection dans `classify_key_shape` ;
- [ ] son libellé dans l'implémentation `Display` de `KeyShape` (le compilateur le signale) ;
- [ ] son nom de colonne clé dans les trois `match` à cas par défaut (§ 3) ;
- [ ] `schema-inference.md` § 7, tableau des formes de clé.

**Nouvelle table créée par la finalisation** (une table qui ne vient pas d'un chemin observé).

- [ ] un nom unique contre toutes les tables déjà connues (`unique_cluster_suffix`, `unique_companion_name`), y compris
  celles créées plus tôt dans la même vague (§ 3), sinon le dédoublonnage la retire ;
- [ ] un nom passé par `derived_table_name` (53 octets au plus), et la colonne parente par `ColumnSchema::parent_fk` ;
- [ ] `parent_table`, `child_kind`, `depth` et `path` remplis : la Pass 2 retrouve la table par son chemin ;
- [ ] si la Pass 2 doit y router des sous-objets, une entrée dans `child_routes` du parent ;
- [ ] si elle reprend les lignes d'autres tables, son `merged_from` (`merged_sources`) et son `row_count` : sans eux la
  phase 3 ne la coupe pas (§ 3).

**Nouveau champ de `TableSchema`.** Le compilateur signale `TableSchema::new` et les constructions en littéral, pas
le reste :

- [ ] `#[serde(default)]` : le schéma est écrit dans le snapshot entre Pass 1 et Pass 2 ;
- [ ] les tables synthétiques de la phase 2 et de la phase 3 partent de `TableSchema::new` : vérifier la valeur
  qu'elles doivent porter ;
- [ ] ce que deviennent les tables fusionnées : le champ d'une table absorbée est perdu.

Couper une étape par une option `--no-…` (`StrategyName::OPTIONAL`, `StrategyName::switch`) relève de la fiche des
stratégies (§ 4 C).

## 5. Vérifier

```bash
cargo test --lib schema::finalizer
cargo test --lib schema::cascading
cargo test --lib schema::registry
cargo test --lib schema::naming
cargo test --lib schema::wide_strategies
cargo test --lib schema::suffix_detector
cargo test --test guides_consistency
cargo test --lib --bins
TEST_DATABASE_URL=postgres://user:pass@localhost/testdb cargo test --test integration_strategies
cargo test --features integration-tests --test tc_sibling_merge --test tc_wide_table
```

La plupart des tests de la finalisation sont dans `registry.rs` (#113), pas à côté du code : `schema::finalizer`
seul n'en lance qu'un. Les tests `tc_*`
démarrent un PostgreSQL dans Docker ; sans `TEST_DATABASE_URL`, `integration_strategies` affiche `[SKIP]` et passe.

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées. Déjà suivies ailleurs : tests du
finaliseur dans `registry.rs` (#113), décisions en `matches!` et effet de bord sur `inferred_strategy` (odeurs 3 et 8
de la fiche des stratégies).

1. **Colonne clé choisie en trois copies** (#135). (Une seule fonction, `key_column_name`, depuis #200 : la colonne
   s'appelle toujours `"key"`.)
2. **Colonne parente écrite à la main** (#147). #136 a mesuré la phase 2 contre PostgreSQL : aucun nom coupé (les
   noms passent par `derived_table_name`, 53 octets au plus, depuis #180 ; `pk_name` / `fk_name` coupent à 63 avec un
   hash, #179), mais deux tables pivot qui prenaient le même nom, corrigées (§ 3). Reste la colonne parente :
   `make_pivot_preamble` et d'autres constructeurs de la cascade l'écrivent en littéral, sans l'assertion de
   `ColumnSchema::parent_fk`. Sans effet aujourd'hui : un parent fait 53 octets au plus, donc `j2s_…_id` au plus 60.
3. ~~**La phase 3 lit des statistiques pré-fusion**~~ Réglé par #137 : une table fusionnée porte ses tables d'origine
   (`merged_from`), dont la phase 3 additionne les statistiques ; une table `SiblingMerge` large reçoit un compagnon
   `_wide`. Le paramètre inutilisé de `build_base_schemas` est retiré. Reste : les tables absorbées sont encore
   coupées en phase 3 (lignes `Wide table detected` à leur nom) avant que la phase 4 les retire, avec leurs
   compagnons.
4. ~~**Docs décalées**~~ Réglé par #138 : `schema-inference.md` (§ 7, 10, 11), les docs d'`apply_column_limit_guard` et
   du champ `inferred_strategy`.
