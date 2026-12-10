---
type: carte
sujet: Pass 2, parcours du JSON et insertion dans PostgreSQL
verified_at: 9cd4740
files:
  - src/pass2/
  - src/db/copy_sink.rs
  - src/db/copy_text.rs
  - src/schema/table_schema.rs
  - src/schema/config.rs
  - src/anomaly/collector.rs
  - src/pipeline.rs
  - json2sql-worker/src/pipeline.rs
  - src/ipc.rs
  - docs/technical/architecture.md
  - tests/integration_strategies.rs
  - tests/integration_anomalies.rs
  - tests/integration_limit.rs
symbols:
  - record_missing_table
  - route_multi_collapse_children
  - apply_user_overrides
  - remove_skipped
  - run_interruptible
  - check_before_ddl
  - load_and_constrain
  - run_pass2
  - run_pipeline
  - dispatch_loop
  - run_worker_diskless
  - process_worker_item_diskless
  - run_flusher
  - next_flush_candidate
  - schema_parent_map
  - build_copy_sql_map
  - build_freeze_targets
  - freeze_load_allowed
  - copy_sql
  - MemSink
  - RowBuilder
  - RowSink
  - CaptureSink
  - InsertCtx
  - insert_object
  - write_row_of
  - write_root_jsonb
  - push_jsonb_col
  - write_group_rows
  - write_autosplit_rows
  - write_companion_rows
  - write_sibling_row
  - recurse_children
  - insert_child_object
  - insert_array
  - without_tabled_objects
  - insert_pivot_object
  - push_generated_col_insert
  - TableSchema::column_keys
  - push_coerced
  - push_coerced_as
  - write_row
  - insert_jsonb_object
  - coerce
  - coerce_with_scale
  - read_numeric_string
  - NumericScale
  - CoerceResult
  - infer_string_type
  - to_utc
  - AnomalyCollect
  - push_key
  - push_text
  - AnomalyCollector::record_covering
  - record_dropped_scalar
  - content_values
  - AnomalyProxy
  - AnomalyCollector
  - Pass2Config
  - WorkerConfig::into_pass2_config
  - validate_run_params
  - ColumnSchema::generated
  - ColumnSchema::parent_fk
  - TableSchema::effective_strategy
  - TableSchema::find_by_original
  - TableSchema
  - InferredStrategy
  - PgType
  - insert_sibling_merge_object
  - insert_sibling_merge_array_of_objects
  - insert_suffix_unpivot_object
  - dispatch_child_routes
  - write_keyed_route_row
  - route_independent_child
  - write_wide_row
---

# Pass 2 : parcours et insertion

Carte de la zone `src/pass2/`, pour savoir où intervenir et ce qui casse sans erreur de compilation. Le fonctionnement
(pipeline *diskless*, flusher, `COPY FREEZE`, réglages PG, annulation) est décrit dans
[architecture.md § src/pass2/](../technical/architecture.md#srcpass2) ; ajouter une stratégie a sa propre fiche :
[ajouter-une-strategie.md](ajouter-une-strategie.md).

## Rôle

La Pass 2 relit le fichier source et écrit chaque objet JSON dans les tables que la Pass 1 a décidées. Elle ne décide
rien sur le schéma : elle suit `schemas` (une liste de `TableSchema` finalisés, overrides appliqués) et ne fait que
**router** les valeurs vers les tables et les **convertir** vers leur type PostgreSQL.

## 1. Où intervenir

| Changement | Où | Le compilateur aide ? |
|---|---|---|
| Nouvelle stratégie, ou routage d'une stratégie | `insert_child_object`, puis la fiche [ajouter-une-strategie.md](ajouter-une-strategie.md) | oui pour ce `match`, non pour le reste |
| Nouveau type PostgreSQL | `coerce` (un `match` sans cas par défaut sur `PgType`) | oui |
| Nouvelle colonne générée (`j2s_…`) | `push_generated_col_insert`, et chaque écriture de ligne codée en dur (§ 3) | **non** |
| Nouvelle forme de ligne (une table écrite autrement) | une fonction `insert_*` dans `traversal.rs`, appelée depuis le répartiteur | non |
| Nouveau paramètre du run | `Pass2Config`, `validate_run_params` si besoin ; il se remplit dans `run_pass2` (CLI) et `WorkerConfig::into_pass2_config` (IHM) | oui : `Pass2Config` est construit en littéral partout, tests compris |
| Ordonnancement des COPY, mémoire | `run_flusher`, `next_flush_candidate` ; lire d'abord architecture.md | non |
| Nouvelle anomalie de valeur | `CoerceResult` et son traitement dans `push_coerced_as` (le seul, appelé aussi via `push_coerced`) | en partie |

## 2. Flux

```text
run_pass2 (CLI)  ─┐
run_pipeline (worker, IHM) ─┴─► run_interruptible
   └─ load_and_constrain
      ├─ path_map : chemin JSON joint → TableSchema ; un MemSink par table et par worker
      ├─ dispatch_loop ──round-robin──► run_worker_diskless (× --parallel)
      │     └─ process_worker_item_diskless : parse, puis
      │        insert_object(racine, j2s_id = UUIDv7, parent = None)
      │          ├─ write_row_of : une ligne, dans l'ordre de schema.columns
      │          ├─ write_group_rows (et le _wide de chaque groupe : ses clés rares seulement, #238),
      │          │  write_autosplit_rows (le _wide de la table : ni ses colonnes ni celles de ses groupes)
      │          └─ recurse_children : pour chaque champ objet / tableau
      │               ├─ route vers la clé d'une ligne (membre d'un groupe TOML) → write_keyed_route_row
      │               ├─ objet  → insert_child_object (répartit selon effective_strategy ; une table
               │           SiblingMerge : write_sibling_row, puis write_companion_rows si elle a un
               │           compagnon _wide, #137)
      │               └─ tableau → insert_array (un insert_child_object par élément objet, scalaires → anomalie)
      ├─ run_flusher : COPY FROM STDIN par lots, parents avant enfants au drain final
      └─ COMMIT, VACUUM (ANALYZE), contraintes (PK puis FK)
```

Les identifiants sont des UUIDv7 tirés dans le worker. Aucune ligne ne dépend d'une autre : les workers n'ont rien à
se partager, et les PK/FK ne sont posées qu'à la fin.

## 3. Invariants et pièges

- **Une ligne écrite = les colonnes de `schema.columns`, dans cet ordre.** `copy_sql` liste ces colonnes pour le
  `COPY`, et `write_row_of` les parcourt, comme les écritures de `traversal.rs`. Deux écritures posent encore leurs
  valeurs en dur, sans lire `schema.columns` : `write_wide_row` (compagnon `AutoSplit` : `j2s_id`, le parent, la clé
  puis la valeur) et `write_root_jsonb` (`j2s_id` puis le blob). Si la Pass 1 produit ces colonnes dans un autre
  ordre, ou en ajoute une, le `COPY` échoue sur un type ; pire, deux colonnes de même type (deux UUID, deux textes)
  sont échangées **sans erreur**.
- **Un seul aiguillage par stratégie** (#172). Un objet enfant, un élément de tableau d'objets et une cible de
  routage (`dispatch_child_routes`, `route_independent_child`) passent tous par `insert_child_object`, qui choisit
  l'écriture selon `effective_strategy` et transmet `order` (l'index de l'élément, pour `j2s_order`). Un objet seul
  dans une table `ObjectArray` (sa clé vaut ailleurs un tableau d'objets) y est un tableau d'un élément : `order` 0,
  car `j2s_order` est NOT NULL (#169). Un tableau, lui, passe par `insert_array`, depuis `recurse_children`,
  `dispatch_child_routes` et `route_independent_child` : sous une table de routage `SiblingMergeByShape`, une clé
  qui a sa propre table y va, objet ou tableau ; seules les autres sont réparties entre les groupes (#193). Une table
  `Unpivot` ou `SiblingMerge` atteinte autrement serait écrite comme une table `Columns` : ses colonnes ne
  correspondraient pas à l'objet, et les enfants qu'elle absorbe seraient perdus. La racine n'y passe pas : elle ne
  prend jamais une stratégie qui écrit une ligne par clé (elle n'a pas de ligne parente à laquelle relier ces
  lignes), la Pass 1 et les overrides la refusent.
- **Une route par clé écrit une seule ligne, sans passer par l'aiguillage** (#173). La post-passe keyed-pivot fait
  pointer plusieurs clés (`fr`, `en`…) vers une même table dont le chemin finit par « key » (`…_selected_key`) : la
  clé routée y est la clé de la ligne, pas le nom JSON de la table. `dispatch_child_routes` le reconnaît au dernier
  segment du chemin de la cible, différent de la clé, et `write_keyed_route_row` écrit une ligne `SiblingMerge`
  avec cette clé. Un groupe TOML `sibling_merge` (`keyed_pivot` avant #267, #171) pose le même genre de route sur le parent
  de ses membres (`home`, `work` → la table du groupe) : `recurse_children` fait donc le même test avant
  l'aiguillage. Passée à `insert_child_object`, la valeur serait lue comme un objet de clés sœurs : colonnes en
  anomalie, sous-clés prises pour des clés de ligne. Une clé de ligne nommée « key » serait prise pour une route
  directe, de même qu'un groupe nommé comme la clé d'un de ses membres.
- **Une clé sans table laisse une anomalie, sauf abandon voulu** (#167). `recurse_children` cherche d'abord le champ
  dans `child_routes` (un enfant que la cascade a rattaché sans fusion garde son propre chemin : sur OFF,
  `nutriscore.2023.data.components` sous la fusion `nutriscore.data`, #180), puis son chemin dans `path_map` ; absent,
  l'objet ou le tableau passe par `record_missing_table`, qui laisse une anomalie
  (type attendu `table`) sur la table parente. Elle se tait quand rien n'est perdu ou que l'abandon est voulu : valeur
  vide (`{}`, `[]`), parent en `Jsonb` (le blob garde tout), colonne du même nom ou objet d'un enfant aplati
  (`flatten_sources` ; un tableau sous sa clé laisse une anomalie, ses colonnes ne lisent qu'un objet, aux clés de
  `TableSchema::column_keys`, que l'échantillon des groupes de colonnes lit aussi, #170, #153),
  sur le parent ou sur l'une de ses tables de groupe (colonne tableau, type mixte), ou enfant retiré
  par un `Skip` (`skipped_children`, rempli par `remove_skipped` pour le Skip de l'IHM et le `skip` du TOML, et gardé dans le
  snapshot ; il y note aussi
  les clés de `child_routes` qui menaient à la table retirée). Même règle pour la table pivot d'un groupe
  `SiblingMergeByShape` absente (`route_multi_collapse_children`) et pour une cible de `child_routes` absente
  (`dispatch_child_routes`, #177). Sous une ligne fusionnée, `dispatch_child_routes` passe aussi par
  `record_missing_table` pour un objet ou un tableau sans route (#276, #277, #278) : une clé présente sous un seul
  sibling (`NC_001` sous `gcf_001` seulement) ou une entrée restée hors fusion n'a pas de table, et se perdait sans
  trace. Une nouvelle façon de retirer une table du schéma
  doit donc soit laisser sa trace sur le parent, soit accepter l'anomalie.
- **Un sink absent est une erreur.** Les sinks et `path_map` viennent de la même liste `schemas` : `write_row` refuse
  d'écrire dans une table sans sink au lieu de compter la ligne et de la perdre. Le seul cas connu, un compagnon
  `AutoSplit` retiré seul par `Skip`, est écarté avant (`write_autosplit_rows` ne l'écrit pas). Le compagnon `_wide`
  d'une table fusionnée coupée (#137) suit la même règle dans `write_sibling_row`.
- **Une colonne générée inconnue vaut `NULL`.** `push_generated_col_insert` reconnaît `j2s_id`, `j2s_order` et la
  clé parente (`is_parent_fk`) ; tout autre nom tombe dans `_ => push_null()`. Une colonne `NOT NULL` le signale au
  `COPY` ; sinon, rien. Les colonnes générées se construisent avec `ColumnSchema::generated` et
  `ColumnSchema::parent_fk`.
- **Un tableau d'objets n'a pas de colonne pour ses scalaires.** `insert_array` (et
  `insert_sibling_merge_array_of_objects`) écrit une ligne par élément objet. Les éléments scalaires donnent **une
  anomalie par tableau** (#86), avec le premier comme valeur, sauf en stratégie `Jsonb`, où chacun devient un blob.
  Exception : si le parent a une colonne tableau pour ce champ (le champ vaut ailleurs un tableau de scalaires),
  c'est elle qui garde les scalaires, et il n'y a pas d'anomalie. Les objets, eux, ne vont que dans la table
  enfant (#279) : `without_tabled_objects` met `NULL` à leur place dans la colonne tableau, si bien qu'un scalaire
  garde l'indice que `j2s_order` donne à l'objet dans sa table. Sans table enfant (Skip, snapshot d'avant #169), la
  colonne garde l'objet en JSON texte (#87), sa seule place. Un tableau de scalaires seul n'y passe pas : c'est
  une colonne tableau, convertie par `coerce`. Sous une table `Object` (snapshot enregistré avant #169, où une clé
  vue d'abord comme objet gardait ce genre), un tableau n'a pas de table où aller : une anomalie pour le tableau
  entier, sauf s'il est vide ou que le parent garde ses scalaires.
- **Une valeur qui ne se convertit pas devient `NULL` et une anomalie** (`CoerceResult`), jamais une erreur : le
  `COPY` ne doit pas échouer sur une donnée. Une erreur de `COPY` est donc un bug de schéma ou d'écriture, pas de
  donnée. Une colonne UUID, DATE ou TIMESTAMP ne reçoit que ce que la Pass 1 type ainsi (`infer_string_type`) ;
  une autre chaîne laisse une anomalie `string_invalid_format` (#116). Les éléments d'un tableau de ces types sont
  vérifiés de la même façon : un élément d'un autre format devient `NULL` dans le tableau, une anomalie par cellule.
  Une chaîne vers une colonne numérique passe par `coerce_with_scale` (#211) : lue par `read_numeric_string`
  (séparateurs, zéro de tête, cas ambigu), contrôlée contre l'échelle de la colonne (`NumericScale`, notée par la
  Pass 1 dans `ColumnSchema::numeric_scale`), puis coercée comme un nombre JSON. Sans échelle (ancien snapshot,
  valeur d'une ligne large, élément de tableau), elle reste une anomalie `string`. `push_coerced` passe l'échelle de
  la colonne ; un nouvel appel à `push_coerced_as` doit passer la sienne, ou `None`. Règles : schema-inference.md § 1.
  PostgreSQL ignore le décalage horaire d'une valeur TIMESTAMP : une valeur avec décalage (`±HH`, `±HHMM`, `±HH:MM`)
  est donc écrite en heure UTC (`to_utc`, #194), dans une colonne comme dans un tableau ; `Z`, une heure sans fuseau
  et une date restent telles qu'écrites. Une colonne qui mêle heures sans fuseau et heures avec décalage mêle ainsi
  des heures écrites et des heures UTC. Une colonne DATE garde le jour écrit, décalage compris. Chaque ligne compte aussi dans le total de sa table (`inc_total`), dénominateur du taux d'anomalies.
- **Une anomalie dit combien de valeurs de l'entrée elle représente** (#270) : le champ `values` de sa ligne
  NDJSON, passé par `AnomalyCollector::record_covering` et compté par `content_values` (feuilles qui ont un contenu, une par élément de
  tableau). 1 pour un scalaire, toutes les valeurs d'un objet ou d'un tableau jeté (`record_missing_table`,
  `record_dropped_scalar`, blob JSONB à octet nul), chaque élément qu'un tableau PostgreSQL a remplacé par `NULL`
  (`CoerceResult::OkWithAnomaly::lost`). Le contrôle de conservation des tests (`tests/conservation.rs`) vérifie que
  les valeurs perdues sont exactement celles que les anomalies couvrent : une nouvelle anomalie doit passer le bon
  compte, ou ce test échoue.
- **Un blob `jsonb` ne contient jamais d'octet nul** (#192). Dans le JSON, l'octet nul s'écrit `\u0000`, que le type
  `jsonb` refuse : le `COPY` échouerait, et tout l'import avec. `push_jsonb_col` (colonne `JSONB`, table enfant en
  `Jsonb`) et `write_root_jsonb` (racine en `Jsonb`) cherchent donc l'octet nul dans les chaînes et les clés de la
  valeur, à toute profondeur, avant de l'écrire. S'il y en a un, le blob vaut `NULL`, avec une anomalie
  `string_contains_null_byte`, comme une colonne texte et un élément de `JSONB[]`. Pour une racine
  en `Jsonb`, c'est tout l'enregistrement : le rapport n'en garde que 200 caractères. Une nouvelle écriture de JSON
  vers une colonne `jsonb` doit faire le même test, sur la valeur et pas sur le JSON écrit : une chaîne qui contient
  le texte `\u0000` devient `\\u0000` dans le JSON, où une recherche de `\u0000` la prendrait à tort pour un octet nul.
- **Une clé JSON écrite en colonne perd ses octets nuls** (#270). La colonne « key » d'un unpivot ou d'un compagnon
  `_wide`, `name` d'une grille de suffixes et la clé d'une fusion sibling passent par `push_key`, qui retire l'octet
  et garde le reste du nom (`"d\u0000e"` → `de`), sans anomalie : aucune valeur ne se perd. Avant, la clé valait
  `NULL`, en silence. Une valeur, elle, passe par `push_text` : un octet nul y donne `NULL` et une anomalie.
- **La stratégie lue est `TableSchema::effective_strategy`**, pas `inferred_strategy` (voir la fiche des stratégies).
- **Deux points d'entrée.** La CLI (`run_pass2`) et le worker de l'IHM (`run_pipeline` de `json2sql-worker`) appellent
  tous deux `run_interruptible`, chacun après son propre DDL, lui-même précédé de `check_before_ddl` (table racine
  dans le schéma, entrée lisible, `parallel`, dossier d'anomalies : sinon échec avant tout `DROP`). Un changement
  d'appel se fait dans les deux, et une nouvelle cause d'échec de la Pass 2 se vérifie dans `check_before_ddl`.
- **Les tests PostgreSQL passent au vert sans base.** Sans `TEST_DATABASE_URL`, ils affichent `[SKIP]` : un run vert
  n'a alors pas testé le `COPY`, le flusher ni les contraintes.

## 4. Points d'extension

Les endroits prévus pour étendre la zone sont listés au § 1. Deux d'entre eux demandent des étapes que le
compilateur ne rappelle pas.

Les écritures de ligne se testent sans base : `CaptureSink` (dans `test_utils.rs`) implémente `RowSink` et garde les
lignes en mémoire. C'est le premier test à écrire pour une nouvelle forme de ligne, en comparant la ligne à
`schema.columns`.

**Nouvelle colonne générée** (une colonne `j2s_…` que json2sql remplit lui-même). `push_generated_col_insert` choisit
la valeur à écrire d'après le **nom** de la colonne, avec un cas par défaut qui écrit `NULL`. Une nouvelle colonne
compile donc sans erreur et reste vide en base. À faire à la main :

- [ ] la créer côté schéma (`ColumnSchema::generated`) ;
- [ ] ajouter son nom au `match` de `push_generated_col_insert`, avec la valeur à écrire ;
- [ ] mettre à jour chaque écriture qui pose ses valeurs dans un ordre fixe au lieu de suivre `schema.columns`
  (`write_wide_row`, `write_root_jsonb`) ;
- [ ] un test `CaptureSink` par forme de ligne touchée, puis un test PostgreSQL.

**Nouveau paramètre du run.** `Pass2Config` force tous les sites de construction, mais chacun y met sa valeur à la main.
Vérifier que la CLI (`run_pass2`) et l'IHM (`WorkerConfig::into_pass2_config`) passent bien la valeur voulue, pas
une valeur par défaut recopiée.

## 5. Vérifier

```bash
cargo test --lib pass2
cargo test --lib --bins
TEST_DATABASE_URL=postgres://user:pass@localhost/testdb cargo test --test integration_strategies --test integration_anomalies --test integration_limit
cargo test --features integration-tests --test tc_nested_fk --test tc_sibling_merge --test tc_wide_table
```

Les tests `tc_*` démarrent un PostgreSQL dans Docker (testcontainers) : il faut Docker, pas `TEST_DATABASE_URL`.

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées.

1. **Les écritures en dur.** Pour `write_wide_row` et `write_root_jsonb`, l'ordre des colonnes est défini deux fois :
   par la Pass 1 (le schéma) et par l'écriture (les valeurs). Un `RowBuilder` qui remplirait les valeurs par nom de colonne supprimerait
   le piège de l'ordre.
2. **Deux styles de contexte.** `insert.rs` passe un `InsertCtx`, `traversal.rs` passe `sinks` et `anomalies`
   séparément. `insert_array`, `insert_jsonb_object`, `dispatch_child_routes` et `route_independent_child` reçoivent
   les deux morceaux et reconstruisent un `InsertCtx` pour appeler `insert_child_object` ou `recurse_children`.
3. **architecture.md décalé hors Pass 2** : corrigé, la partie `src/schema/` décrit `InferredStrategy` (relu pour
   #200), et `schema-inference.md` § 7 décrit `SiblingMerge` (#138).
