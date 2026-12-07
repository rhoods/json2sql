---
type: carte
sujet: Pass 1, lecture du fichier, observation des types et échantillon
verified_at: 7c755c8
files:
  - src/pass1/
  - src/io/reader.rs
  - src/schema/registry.rs
  - src/schema/observer.rs
  - src/schema/type_tracker.rs
  - src/schema/stats.rs
  - src/schema/inspector.rs
  - src/pipeline.rs
  - json2sql-ui/src/screens/analysis.rs
  - docs/technical/architecture.md
  - docs/technical/schema-inference.md
  - tests/integration_schema.rs
symbols:
  - TableEntry::is_scalar_column
  - apply_flatten
  - group_view
  - run_pipeline
  - load_or_infer_schema
  - restore_from_snapshot
  - run_pass1_workers
  - save_schema_snapshot
  - AnalysisScreen
  - run
  - run_parallel
  - run_before_split
  - run_parallel_before_split
  - run_inspect
  - effective_workers
  - read_rows
  - root_object
  - Progress
  - read_and_dispatch
  - spawn_worker_threads
  - join_and_merge_workers
  - build_pass1_result
  - build_inspect_registry
  - samples_of
  - samples_of_rows
  - Pass1Config
  - Pass1Result
  - RowSampler
  - SampledRow
  - StoredSample
  - JsonFormat
  - JsonReader
  - detect_format
  - RegistryConfig
  - RegistryConfig::default
  - RegistryConfig::standard
  - SchemaFinalizer::new
  - TableSchema
  - SchemaRegistry
  - SchemaRegistry::merge
  - SchemaRegistry::finalize_before_split
  - split_wide_tables
  - SchemaRegistry::split_view
  - sample_view
  - floor_cut
  - SchemaRegistry::collect_stats
  - SchemaFinalizer
  - SchemaObserver
  - SchemaObserver::observe_root
  - SchemaObserver::observe_row
  - SchemaObserver::merge
  - SchemaObserver::drop_null_shadows
  - JsonReader::left_out_keys
  - JsonReader::current_key
  - ByteScanner::skip_value
  - JsonReader::open
  - RootValue
  - emit_root_wrapper_warning
  - JsonRootWrapperReader::advance_to_next_array
  - FirstSeen::tick
  - TableEntry
  - TableEntry::merge
  - TableEntry::array_column_type
  - TypeTracker
  - TypeTracker::observe
  - TypeTracker::merge
  - TypeTracker::to_pg_type
  - TypeTracker::has_frequent_strings
  - TypeTracker::has_anomalies
  - InferredType
  - infer_string_type
  - infer_number_type
  - widen_pg_types
  - PgType
  - PgType::as_sql
  - ColumnStats
  - make_stat
  - collect_stats
  - write_text_report
  - coerce
  - coerce_pg_array_element
  - prime_tracker_from_pg_type
  - parse_pg_type
  - NamingRegistry
  - ProgressEvent
---

# Pass 1 : lecture et observation

Carte de la Pass 1, pour savoir où intervenir et ce qui casse sans erreur de compilation. Les règles d'inférence
(élargissement des types, tables enfants, tables larges) sont décrites dans
[schema-inference.md](../technical/schema-inference.md) ; les modules dans
[architecture.md § src/pass1/](../technical/architecture.md#srcpass1) et § `src/schema/`.

## Rôle

La Pass 1 lit le fichier une fois, en entier, et **observe** chaque objet racine : pour chaque champ de chaque table,
un `TypeTracker` compte les types vus. Elle garde aussi un échantillon borné de lignes (`RowSampler`, pour les groupes
de colonnes, #91). Elle ne décide rien elle-même : à la fin, `SchemaRegistry::finalize_before_split` passe la main à
la finalisation (`SchemaFinalizer` : noms, tables sœurs), qui produit les `TableSchema` **avant le split des tables
larges** (#200). `run` et `run_parallel` coupent ensuite les tables larges (`split_wide_tables`) ; la CLI et l'IHM (#217) appellent
`run_before_split` / `run_parallel_before_split` et ne coupent qu'après le TOML (et, en CLI, le snapshot). Les échantillons sont pris
sur la vue des groupes (`SchemaRegistry::split_view`, `sample_view`) : chaque table que le split couperait garde ses
clés au-dessus du plancher `group_floor`, celles que les groupes automatiques peuvent prendre avant le split (#238).
Une table que le split dépivote (valeurs d'un seul type) y est sa table d'avant le split, réduite à ses clés au-dessus
du plancher (`floor_cut`, 2 000 au plus) : `--suggest` y vérifie la grille de suffixes sur les données sans relire le
fichier (#152).

`registry.rs` est la **frontière** : `SchemaRegistry` réunit l'observation (`SchemaObserver`) et la finalisation. Cette
fiche le décrit comme point d'entrée ; ce qui se passe après `finalize_before_split` relève de la finalisation.

## 1. Où intervenir

| Changement | Où | Le compilateur aide ? |
|---|---|---|
| Nouveau format de fichier | `JsonFormat`, `detect_format`, `JsonReader` (`reader.rs`) | oui pour les `match` sur `JsonFormat`, non pour la détection |
| Nouvelle statistique par colonne | `TypeTracker` : `TypeTracker::observe`, `TypeTracker::merge`, puis `ColumnStats` (§ 4) | oui pour la fusion (#111) |
| Nouvelle donnée par table | `TableEntry`, `SchemaObserver::observe_root`, `TableEntry::merge` | oui pour la fusion (#111) |
| Nouveau type inféré | `InferredType`, `infer_string_type` / `infer_number_type`, `TypeTracker::to_pg_type` (§ 4) | **non** |
| Nouveau seuil ou réglage | `RegistryConfig` ; rempli par la CLI (`run_pass1_workers`) et l'IHM (`AnalysisScreen`) | oui : construit en littéral partout |
| Progression | `Progress` (`row`, `finish`), appelé par `read_rows` pour les deux modes, événements `ProgressEvent` | non |
| Échantillon de lignes | `RowSampler`, `samples_of` | non |

Les types inférés, et le type PostgreSQL (`PgType`) qu'ils donnent quand ils sont seuls dans une colonne :

| `InferredType` | `PgType` | Produit par |
|---|---|---|
| `Null` | — | un `null` ; compté à part (`null_count`), jamais dans l'histogramme ; doit rester l'indice 0 |
| `Boolean` | `Boolean` | un booléen |
| `Integer` | `Integer` | un entier qui tient sur 32 bits (`infer_number_type`) |
| `BigInt` | `BigInt` | un entier plus grand |
| `Float` | `DoublePrecision` | un nombre à virgule, ou un entier au-delà de 64 bits |
| `Uuid` | `Uuid` | une chaîne de 36 octets au format UUID (`infer_string_type`) |
| `Date` | `Date` | une chaîne de 10 octets `AAAA-MM-JJ`, jour qui existe dans le calendrier (`2024-13-45` est une chaîne ordinaire) |
| `Timestamp` | `Timestamp` | une date, `T` ou une espace, `HH:MM`, puis secondes, fraction, `Z` ou décalage `±HH:MM` facultatifs ; rien d'autre après |
| `Varchar` | `VarChar(n)` ou `Text` | toute autre chaîne ; `Text` au-delà de `text_threshold` |
| `Text` | `Text` | **jamais produit** : le choix `VarChar` / `Text` se fait sur la longueur, dans `TypeTracker::to_pg_type` |
| `Object` | — | un objet : devient une table enfant, jamais une colonne |
| `Array` | — | un tableau : table enfant (tableau d'objets) ou colonne tableau (tableau de scalaires) ; comme élément d'un tableau, il rend la colonne `JSONB[]` (#83) |

## 2. Flux

```text
CLI : run_pipeline → load_or_infer_schema ─┬─ --schema-input : restore_from_snapshot (pas de Pass 1)
                                            └─ run_pass1_workers ─┐
IHM : AnalysisScreen ─────────────────────────────────────────────┴─► workers > 1 ? run_parallel_before_split
                                                                       : run_before_split (puis TOML et split, #217)
inspect (CLI) : run_inspect → build_inspect_registry (seuils désactivés), read_rows sans échantillon ni progression,
  handle = root_object puis observe_root, jusqu'à N objets ; sans stats

read_rows (#110) : la seule boucle de lecture, pour les trois modes
  ├─ JsonReader::next_raw : les octets bruts de chaque ligne racine, avec sa clé d'enveloppe
  ├─ RowSampler : garde la ligne telle que lue si son offset passe le pas suivant (le même échantillon à 1 ou N workers)
  ├─ handle(ligne) : ce que le mode en fait ; il dit s'il faut lire la suivante
  └─ Progress::row, puis Progress::finish

run (séquentiel)
  └─ JsonReader::open (detect_format) → read_rows, handle = root_object puis observe_root
       ├─ SchemaRegistry → SchemaObserver::observe_root (pile, pas de récursion)
       │    ├─ objet           → table enfant, empilé
       │    ├─ tableau d'objets → table enfant, chaque objet empilé
       │    ├─ tableau de scalaires → array_columns (un TypeTracker des éléments)
       │    └─ scalaire        → TypeTracker::observe

run_parallel
  ├─ read_and_dispatch (thread appelant) : read_rows, handle = envoi dans un canal
  ├─ spawn_worker_threads : N threads, un SchemaRegistry chacun, root_object puis observe_row
  └─ join_and_merge_workers : SchemaRegistry::merge → TableEntry::merge → TypeTracker::merge

build_pass1_result (les deux) : finalize_before_split, collect_stats, samples_of (sur split_view : sample_view), noms tronqués, collisions
  → Pass1Result, tables larges pas encore coupées

run / run_parallel : le même, puis split (split_wide_tables, guard des 1 600 colonnes)
```

Le worker de l'IHM (`json2sql-worker`) ne fait jamais de Pass 1 : il reçoit les schémas déjà finalisés.

## 3. Invariants et pièges

- **La fusion parallèle nomme chaque champ.** `TypeTracker::merge`, `TableEntry::merge`, `SchemaObserver::merge` et
  `SchemaRegistry::merge` commencent par déstructurer `other` sans `..` : un champ ajouté ne compile pas tant qu'il
  n'y est pas fusionné ou écarté (`champ: _`) avec sa raison (#111). Écarté à tort, il reste perdu dès que
  `--workers` dépasse 1. Le test `merge_equals_one_tracker_over_all_values` compare deux trackers fusionnés à un seul.
- **Un nouveau type inféré devient `TEXT` en silence.** `TypeTracker::to_pg_type` est une suite de `if` qui finit par
  `PgType::Text`, pas un `match` sans cas par défaut. `widen_pg_types` (élargissement de deux `PgType`) a un `_ =>`
  vers `Text`. L'assertion `const` de `type_tracker.rs` vérifie `ALL` contre `COUNT`, mais ne voit pas une variante
  ajoutée sans toucher `COUNT` : le compteur de types (`type_counts`, de taille `COUNT`) déborde alors à l'exécution.
- **Deux règles d'élargissement qui diffèrent.** Dans une colonne, `TypeTracker::to_pg_type` donne `Timestamp` pour
  dates + timestamps, `Integer` pour entiers + booléens (les booléens deviennent des anomalies). Entre deux `PgType`,
  `widen_pg_types` donne `Text` dans ces deux cas. Un nouveau type doit trouver sa place dans les deux.
- **Les détecteurs de dates et d'UUID servent aussi en Pass 2** (#116). `coerce` n'écrit dans une colonne UUID, DATE
  ou TIMESTAMP que ce que `infer_string_type` type ainsi ; le reste devient `NULL` + anomalie. Un détecteur élargi à
  une forme que PostgreSQL refuse fait donc échouer le `COPY` ; un détecteur resserré fait passer des colonnes en
  texte. Dans une colonne, UUID et dates n'ont pas de type commun : mêlés entre eux, ou à des nombres ou des booléens,
  ils donnent du texte (`TypeTracker::has_frequent_strings`), sauf s'ils sont rares parmi les nombres.
- **L'ordre des colonnes est l'ordre de première rencontre dans le fichier.** `TableEntry` range ses colonnes dans un
  `IndexMap`, et la finalisation garde cet ordre pour le DDL. En parallèle, les threads prennent les lignes au fil de
  l'eau (pas en tourniquet) : chaque table et chaque colonne retient donc sa première apparition (`first_seen` : numéro
  de la ligne, que le lecteur envoie avec ses octets, puis rang dans la ligne), la fusion garde la plus petite et
  `SchemaObserver::merge` remet tables et colonnes dans cet ordre. Le DDL est le même quel que soit `--workers`
  (#90). Une nouvelle façon de créer une table ou une colonne dans l'observateur doit prendre sa position avec
  `FirstSeen::tick`, sinon elle remonte en tête après la fusion. Le genre d'une table, lui, ne dépend ni de l'ordre ni de la fusion : une clé vue tantôt comme objet,
  tantôt comme tableau d'objets devient un tableau d'objets (`ensure_table_key`, `TableEntry::merge`, #169). Le test `parallel_pass_1_keeps_the_column_order_of_the_file`
  (`src/pass1/runner.rs`) compare l'ordre des colonnes à 1 et 8 workers.
- **Une seule boucle de lecture** (#110). `read_rows` lit, échantillonne et suit la progression pour le séquentiel, le
  parallèle et l'inspection ; chaque mode ne fournit que ce qu'il fait d'une ligne. L'échantillon garde les octets tels
  que lus dans les deux modes (avant #110, le séquentiel gardait la ligne réécrite en JSON compact : le budget en
  octets était atteint à d'autres lignes sur un fichier indenté) ; test
  `the_sample_keeps_the_rows_as_read_whatever_the_number_of_workers`. Un traitement ajouté à la boucle se met dans
  `read_rows`, pas dans un `handle`.
- **L'ordre des appels de `build_pass1_result` compte.** `SchemaRegistry::collect_stats` et les noms tronqués lisent le
  `NamingRegistry` que remplit la finalisation : ils doivent venir après `finalize_before_split`.
- **`ColumnStats` est écrit dans le snapshot sans `#[serde(default)]`.** Un champ ajouté sans ce défaut rend illisibles
  les snapshots déjà enregistrés. Les noms des variantes d'`InferredType` y sont aussi écrits (histogramme de
  `make_stat`, en `{:?}`) : renommer une variante change le contenu des snapshots.
- **`Pass1Result` est recopié champ par champ** dans `save_schema_snapshot` et la reprise dans `AnalysisScreen` (IHM) :
  un champ ajouté à `Pass1Result` compile et n'y est ni sauvé ni montré. `restore_from_snapshot` le construit en
  littéral et déstructure le snapshot sans `..` (#133) : là, le compilateur signale le champ.
- **Deux jeux de défauts, et pas le même rôle.** Les défauts de la CLI et de l'IHM sont les mêmes : les constantes
  `RegistryConfig::DEFAULT_*` (tables larges 15, tables sœurs 2, Jaccard 0,8, stable 0,10, texte 256), lues par les
  options de la CLI et par `RegistryConfig::standard`, que l'IHM appelle (#112). `RegistryConfig::default`, lui,
  coupe le split des tables larges : c'est la base des tests, pas un défaut de l'outil. Changer un défaut = changer
  la constante, puis la table des options de `usage.md`.
- **`SchemaFinalizer::new` lit les seuils dans le `RegistryConfig`**, par leur nom : `SchemaRegistry` garde la config
  telle quelle au lieu de la recopier champ par champ (#112).
- **`run_inspect` ignore la config reçue**, sauf `text_threshold` : `build_inspect_registry` fixe les autres seuils.
- **Une erreur de lecture arrête la Pass 1**, pas d'anomalie. Une racine qui n'est pas un objet aussi. En parallèle,
  le thread de lecture va jusqu'au bout du fichier avant de rendre l'erreur d'un worker. Exception : un tableau JSON
  coupé entre deux éléments est lu comme une fin normale (#37).
- **Un objet `null` par endroits n'a pas de colonne** (#83). L'observateur ne passe pas les objets au `TypeTracker`
  du champ (ils vont sur la pile), seulement ses `null` : sans correction, le parent aurait une colonne toujours
  `NULL` à côté de la table enfant. `SchemaObserver::drop_null_shadows` retire, avant la finalisation et les
  statistiques, la colonne d'un champ qui est une table enfant et n'a vu que des `null` ; après la fusion parallèle,
  pour couvrir un worker qui n'a vu que les `null`.
- **Enveloppe : un seul tableau d'objets est lu** (#83). `detect_format` classe chaque clé racine (`RootValue`,
  d'après le premier élément d'un tableau) : tableau d'objets, tableau vide, autre chose. Que des tableaux d'objets
  ou vides : wrapper, chaque clé est une table racine. Sinon un seul tableau d'objets : `JsonFormat::Envelope`, les
  autres clés rendues à `JsonReader::open` et nommées dans un avertissement (`emit_root_wrapper_warning`) ; le
  lecteur les saute sans les garder en mémoire (`advance_to_next_array`, `ByteScanner::skip_value`), avant ou après
  le tableau. Aucun : un seul enregistrement. Plusieurs : erreur. Les lignes d'une enveloppe vont dans la table
  racine de `--table` : `JsonReader::current_key` rend `None` pour elle, comme pour un fichier sans clé, et la Pass 2
  ne prend la racine d'une clé que pour `RootWrapper`. Sinon deux GeoJSON importés dans un même schéma
  partageraient la table `features`. Un snapshot garde `Envelope` : relu, il ne répète pas l'avertissement.
- **Ce que l'observateur ne voit pas** : un tableau vide (pareil qu'un champ absent) ; les scalaires d'un tableau qui
  contient aussi des objets (aucun type observé, pas de colonne : la Pass 2 en fait une anomalie, #86).
- **Un seul élément tableau change le type de toute la colonne tableau** : `TableEntry::array_column_type` rend
  `JSONB[]` dès que le compte `Array` du `TypeTracker` des éléments n'est pas nul, avant l'élargissement par les
  occurrences scalaires (#48), sans seuil de rareté : un seuil ferait revenir la perte de #83. Un objet n'y arrive
  jamais : il fait du tableau une table enfant.
- **Un tableau de chaînes est toujours `TEXT[]`** (#87) : `array_column_type` remplace un `VARCHAR(n)` d'éléments
  par `TEXT`, pour que `tags @> ARRAY['x']` marche sans cast et qu'aucun élément ne déborde. Un snapshot enregistré
  avant garde son `VARCHAR(n)[]`.
- **La Pass 1 ne s'annule pas.** Dans l'IHM, l'annulation fait `abort()` sur une tâche `spawn_blocking`, sans effet
  une fois lancée : la lecture va jusqu'au bout du fichier.

## 4. Points d'extension

Les endroits prévus sont listés au § 1. Deux changements courants demandent des étapes que le compilateur ne rappelle
pas ; ce sont les recettes de #96 « Ajouter un signal ou une statistique en Pass 1 » et « Ajouter un type inféré ».

**Nouvelle statistique par colonne.**

- [ ] le champ dans `TypeTracker`, initialisé dans son constructeur (le compilateur le signale) ;
- [ ] sa mise à jour dans `TypeTracker::observe` ; décider si les colonnes tableau (`array_columns`, un compte par
  élément et non par ligne) l'alimentent ;
- [ ] sa fusion dans `TypeTracker::merge` (le compilateur le signale), dans un calcul qui ne dépend pas de l'ordre (somme, maximum) ;
- [ ] un test qui compare `run` et `run_parallel` sur cette statistique ;
- [ ] `observe` est appelé pour chaque champ de chaque ligne : pas d'allocation, et une limite à tout ensemble de
  valeurs distinctes ;
- [ ] pour l'exposer : un champ dans `ColumnStats` avec `#[serde(default)]`, rempli dans `make_stat`, affiché si
  besoin par `write_text_report`.

**Nouveau type inféré.**

- [ ] la variante dans `InferredType`, avec l'indice suivant ; augmenter `COUNT` et compléter `ALL` (rien ne force à
  toucher `COUNT`) ; une ligne dans le tableau du § 1 (le test `guides_consistency` le vérifie) ;
- [ ] sa détection dans `infer_string_type` ou `infer_number_type` (attention au tri par longueur de chaîne : 36, 10,
  16 octets et plus) ;
- [ ] sa place dans `TypeTracker::to_pg_type` et dans `widen_pg_types` ;
- [ ] s'il se détecte sur une chaîne (`infer_string_type`) : l'ajouter à un des comptes écrits en dur de
  `TypeTracker::has_frequent_strings` (#166, #116), avec les chaînes ordinaires, les UUID ou les dates. Sinon ses
  valeurs ne comptent pas dans la part des chaînes : mêlées à des nombres et à quelques chaînes ordinaires, elles
  passent pour rares, la colonne reste numérique, et chacune devient `NULL` + anomalie en Pass 2. S'il a son propre
  `PgType`, `coerce` doit vérifier ses valeurs avec `infer_string_type`, comme pour les UUID et les dates ;
- [ ] s'il faut un nouveau `PgType` : le compilateur signale `PgType::as_sql`, `coerce` et
  `prime_tracker_from_pg_type`, mais pas `widen_pg_types`, `coerce_pg_array_element` ni `parse_pg_type` (types des
  overrides TOML) ;
- [ ] `TypeTracker::has_anomalies` compte toute colonne à deux types comme mixte : un type plus fin augmente ce compte.

## 5. Vérifier

```bash
cargo test --lib pass1
cargo test --lib io::reader
cargo test --lib schema::type_tracker
cargo test --lib schema::registry
cargo test --test integration_schema
cargo test --test guides_consistency
cargo test --lib --bins
```

Aucun de ces tests ne demande PostgreSQL. `observer.rs`, `stats.rs` et `inspector.rs` n'ont pas de tests propres :
ils passent par ceux de `registry.rs` et de `runner.rs`.

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées.

1. ~~**Trois boucles de lecture**~~ Réglé par #110 : `read_rows`, `root_object` et `Progress`, partagés par les trois
   modes. La progression compte les lignes lues dans les deux modes.
2. ~~**`registry.rs` est surtout des tests du finaliseur**~~ Réglé par #113 : les tests de la finalisation sont dans
   `finalizer/tests.rs`, ceux des tables sœurs dans `cascading/tests.rs`, ceux d'`apply_flatten` dans
   `wide_strategies.rs` ; `registry.rs` garde ceux de la façade (observation, fusion des workers, ordre des tables).
   Aides partagées : `schema/test_support.rs`. Le filtre « colonne scalaire » n'est plus écrit qu'une fois :
   `TableEntry::is_scalar_column`, lu par la finalisation et par les statistiques.
3. ~~**Docs décalées**~~ Réglé par #115 : architecture.md (`inspector.rs` au lieu de `SchemaReporter`), les en-têtes
   de `runner.rs`, `stats.rs`, `inspector.rs` et `row_sample.rs`, le commentaire de l'assertion `const`.
