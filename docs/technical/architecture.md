# Architecture technique

Vue d'ensemble du pipeline `json2sql` et documentation détaillée de chaque module.

---

## Vue d'ensemble

`json2sql` est un outil CLI en Rust qui importe des fichiers JSON/NDJSON dans PostgreSQL. Il fonctionne en **deux passes** :

- **Pass 1** : lecture complète du fichier pour inférer le schéma (tables, colonnes, types)
- **Pass 2** : relecture du fichier pour insérer les données via `COPY FROM STDIN`, sans fichier temporaire (pipeline *diskless* : workers → buffers mémoire → flusher → PostgreSQL)

```
src/
├── main.rs              # point d'entrée CLI : parse les arguments, PipelineConfig::from_cli
├── pipeline.rs          # orchestration indépendante de clap (stdin → Pass 1 → overrides → Pass 2)
├── ipc.rs               # IPC IHM ↔ worker (socket Unix, Linux/macOS uniquement)
├── lib.rs               # déclaration des modules publics
├── cli.rs               # arguments CLI
├── error.rs             # types d'erreur
├── anomaly/             # détection et rapport d'anomalies de type
├── db/                  # couche PostgreSQL (DDL, COPY, échappement)
├── io/                  # lecture JSON, progress bar, événements IHM, mesure RAM
├── pass1/               # Pass 1 : inférence de schéma
├── pass2/               # Pass 2 : insertion des données
│   └── runner/          # orchestration diskless : dispatch, worker, flusher, config
└── schema/              # modèle de schéma, inférence, config, persistance
    ├── finalizer/       # observations → TableSchema (phases base, wide strategy, garde-fou)
    └── cascading/       # détection et fusion des tables sœurs
```

---

## `src/main.rs` et `src/pipeline.rs`

`main.rs` parse les arguments CLI, gère la sous-commande `inspect`, puis obtient un `PipelineConfig` (sans type `clap`) par `PipelineConfig::from_cli` et appelle `pipeline::run_pipeline()`. Cette séparation permet aux tests et au worker IHM d'appeler le pipeline sans passer par la CLI.

Séquence de `run_pipeline()` :

1. Résout l'entrée (fichier, ou stdin bufferisé dans un fichier temporaire — seul usage disque de l'outil, nécessaire car le fichier est lu deux fois)
2. Lance la Pass 1 sans le split des tables larges (`run_before_split`), ou charge un snapshot via `--schema-input`
3. Affiche les avertissements (noms tronqués, collisions de colonnes, dépassement de profondeur)
4. Sauvegarde le snapshot (`--schema-output`), **avant** le TOML et le split (#200) : un snapshot garde toutes les clés de ses tables larges, ne contient jamais de groupes automatiques ni de surcharges du TOML, et se relance avec un autre TOML sans refaire la Pass 1
5. Applique les surcharges TOML (`--schema-config` : types, stratégies, groupes de fusion, groupes de colonnes, grilles `suffix_columns`), puis ré-exclut les tables enfants absorbées
6. Les listes numérotées que l'échantillon de la Pass 1 confirme (par défaut, sauf `--no-numbered-unpivots`, #264 : une famille d'au moins 8 colonnes dont les rangs se suivent depuis 0 ou 1 et se remplissent dans l'ordre), sorties de leur table vers une table de lignes, statistiques des membres sommées (`schema::grouping::auto::apply_confirmed_lists`, `schema::numbered_unpivots`) ; puis les grilles de suffixes que l'échantillon de la Pass 1 confirme (par défaut, sauf `--no-suffix-unpivots`, #243 : au moins deux suffixes remplis ensemble, trois bases qui en portent deux, 30 % des clés ; jamais à la racine ni sur une table dont le TOML décide la forme), appliquées comme un `suffix_columns` du TOML ; puis les groupes de colonnes automatiques (par défaut, sauf `--no-group-columns` ; ou les tables cochées dans un snapshot de l'IHM, #91, #238) : proposés sur la vue des groupes (`registry::group_view` : chaque table que le split couperait garde ses clés au-dessus de `--group-floor`), appliqués au schéma d'avant le split, sauf les tables dont le TOML a une clé `column_groups`, puis ré-indexe les statistiques (`schema::grouping::auto::split_with_groups`)
7. Le split des tables larges (`split_wide_tables` → `SchemaFinalizer::split`) : coupe les tables larges et creuses que le TOML n'a pas réglées, d'après les statistiques de la Pass 1 (`ColumnStats`, gardées dans le snapshot) ; une table de groupe et le reste d'une table groupée par fréquence seulement, chacune avec son `_wide` ; puis la garde des 1600 colonnes
8. Génère le rapport de schéma (optionnel)
9. En mode `--dry-run` : affiche le DDL SQL et sort
10. Sinon : se connecte à PostgreSQL, crée les tables, lance la Pass 2
11. Affiche le résumé d'import et les anomalies

Avec `--suggest` (incompatible avec `--group-columns`), `main.rs` appelle `pipeline::suggest_groups()` à la place : les étapes 1 à 5 (partagées via `finalized_schema()`, sans le split), puis la proposition de découpage de toutes les tables larges par la règle des groupes automatiques, avec l'échantillon de la Pass 1, sans relire le fichier (`schema::grouping::suggest`, #152), et, avec `--embedding-model`, les deux groupes les plus proches de chaque colonne laissée dans la table (`placement`) ; aucune base n'est touchée (#78).

---

## `src/ipc.rs`

Protocole entre l'IHM (`json2sql-ui`) et le processus `json2sql-worker` : config envoyée en JSON sur stdin, commandes sur socket Unix, résultat final écrit sur disque. Commande (`Command`, aujourd'hui `cancel`) et statut de fin (`WorkerStatus` : succès, erreur ou annulé) sont des enums, partagés par les deux binaires (#119). Le fichier résultat se déduit du socket par `result_path` ; le worker supprime son socket en sortant, l'IHM le fichier résultat une fois lu ou inutile (#122). `test_worker_config` (feature `test-support`) est la seule `WorkerConfig` des tests (#123). Détails : [../guides/worker-ipc.md](../guides/worker-ipc.md). Les sockets Unix ne sont pas disponibles sous Windows : le worker y renvoie une erreur `Unsupported`, l'IHM est donc **Linux/macOS uniquement**. La CLI, elle, est testée en CI sous Linux, macOS et Windows.

---

## `src/lib.rs`

Déclare tous les modules comme publics pour que les tests d'intégration (`tests/`) puissent y accéder.

---

## `src/cli.rs`

Définit la structure `Cli` via `clap`. Tous les paramètres CLI de l'outil y sont déclarés. Voir [../functional/usage.md](../functional/usage.md) pour la référence complète des flags.

---

## `src/error.rs`

Définit `J2sError`, l'enum d'erreur centrale du projet, et l'alias `Result<T>`.

| Variante | Source | Usage |
|---|---|---|
| `Io` | `std::io::Error` | Lecture de fichiers |
| `Json` | `serde_json::Error` | Parse JSON avec position byte |
| `Db` | `tokio_postgres::Error` | Erreurs PostgreSQL génériques |
| `DbContext` | String construite | Erreurs PostgreSQL avec contexte (nom table/opération) |
| `InvalidInput` | String | Validation de paramètres |
| `Schema` | String | Erreurs de config TOML |
| `AnomalyReport` | String | Écriture du rapport d'anomalies |

---

## `src/anomaly/`

Gestion des anomalies de type : valeurs qui ne peuvent pas être converties vers le type PostgreSQL inféré pour la colonne (insérées en NULL, voir `pass2/coercer.rs`).

### `collector.rs`

- **`AnomalyExample`** : un exemple d'anomalie conservé en mémoire (row_id, valeur tronquée à 200 chars, type)
- **`AnomalyCollector`** : accumulateur d'anomalies pendant la Pass 2. Consommation mémoire bornée : compteurs + max 5 exemples par `(table, colonne)`. Si `anomaly_dir` est fourni, chaque anomalie est streamée dans `<dir>/<AAAA-MM-JJ_HHMMSS>/<table>_anomalies.ndjson` (un sous-dossier par import, #71), avec `values`, le nombre de valeurs de l'entrée qu'elle représente (#270).
  - `record()` → `Result<()>` : fast-path quand les exemples sont cappés et qu'il n'y a pas de streaming fichier
  - Méthodes : `record()`, `inc_total()`, `summaries()`, `total_anomalies()` O(1), `finish()` (flush + idempotent), `written_paths()`, `overall_anomaly_rate()`
- **`AnomalySummary`** : statistiques agrégées par `(table, colonne)` : count, total_rows, taux, jusqu'à 5 exemples

### `reporter.rs`

- **`write_report()`** : génère le rapport de synthèse en JSON ou CSV vers un fichier ou stdout
- Format JSON : `{ summaries, total_anomalies, overall_anomaly_rate }`, summaries triés par count desc
- Format CSV : `table, column, expected_type, anomaly_count, total_rows, anomaly_rate_pct, example_value, example_type`

---

## `src/db/`

Couche d'accès PostgreSQL.

### `connection.rs`

- **`connect()`** : établit une connexion `tokio_postgres` chiffrée selon le `sslmode` de l'URL (`disable`, `prefer` par défaut, `require`, `verify-ca`, `verify-full` ; connecteurs rustls de `db::tls` : certificat non vérifié en `prefer` et en `require` sans fichier de CA comme dans libpq, vérifié sur `sslrootcert` (fichier, `system`, `~/.postgresql/root.crt`) en `verify-*`, et comme `verify-ca` en `require` avec `sslrootcert`, #259 ; en `prefer`, une tentative chiffrée qui échoue est reprise en clair, comme libpq ; erreurs avec leur cause (raison rustls, message du serveur) ; `sslmode` non pris en charge refusé avec la liste des valeurs, #247), abandonne après 10 s (`CONNECT_TIMEOUT`), spawn la tâche de gestion de la connexion en background. Toutes les connexions y passent : CLI, contraintes, worker, test de l'IHM (#149)

### `ddl.rs`

La DDL est séparée en deux temps : **création de tables sans contraintes** (avant le chargement) + **ajout des contraintes** (après le chargement). Cela permet de charger en parallèle sans conflit de FK.

- **`create_tables_no_constraints()`** : crée toutes les tables sans PK ni FK (`IF NOT EXISTS`). Si `drop_existing = true`, supprime d'abord en CASCADE. À appeler avant `pass2::runner::run()`, et après `pass2::runner::check_before_ddl()`, qui refuse avant tout `DROP` ce sur quoi la Pass 2 échouerait (table racine absente du schéma, entrée illisible, `parallel = 0`, dossier d'anomalies impossible à créer).
- **`generate_create_table_no_constraints()`** : génère le SQL `CREATE TABLE IF NOT EXISTS` sans contraintes pour un schéma.
- **`generate_add_pk_sql()`** : génère l'`ALTER TABLE … ADD CONSTRAINT … PRIMARY KEY` pour un schéma.
- **`generate_add_fk_sql()`** : génère l'`ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY … NOT VALID` pour un schéma enfant (instantané, les lignes ne sont pas encore vérifiées). Retourne `None` pour les tables racines.
- **`generate_validate_fk_sql()`** : génère l'`ALTER TABLE … VALIDATE CONSTRAINT` qui vérifie ensuite les lignes de la FK (#68). Ne prend qu'un verrou léger sur le parent : les validations vers un même parent tournent en même temps.
- **`drop_parent_fks()`** : avant le chargement, retire les FK enfant → parent laissées par un import précédent, qui refuseraient un enfant écrit avant son parent (#146).
- **`set_tables_autovacuum()`** : coupe ou rétablit l'autovacuum de toutes les tables, en parallèle (#65).
- **`vacuum_analyze_tables()`** : `VACUUM (ANALYZE)` de toutes les tables en parallèle, après le chargement et avant les contraintes (#68).
- **`add_constraints()`** : pose les PK manquantes (fatal en cas d'erreur — collision UUID = bug ; une table qui en a déjà une est sautée), puis toutes les FK en `NOT VALID`, puis leurs `VALIDATE` en parallèle (échec → `ConstraintWarning` et la FK est retirée). Appelé en fin de Pass 2, après le chargement complet (sauté avec `--no-constraints`).
- **`ConstraintWarning`** : clé étrangère non appliquée après le chargement (table, message). Une clé primaire qui échoue est une erreur, pas un warning (#150).
- **`generate_ddl_preview()`** : les requêtes exécutées pour une table, dans l'ordre (`CREATE`, PK, FK `NOT VALID`, `VALIDATE`), pour l'aperçu de l'IHM ; le `--dry-run` affiche les mêmes pour toutes les tables (#148).
- **`quote_ident()`** : échappe les identifiants PostgreSQL avec guillemets doubles.

### `copy_text.rs`

Type et fonction garantissant la sécurité du format COPY PostgreSQL texte au niveau du type Rust.

- **`CopyEscaped`** : newtype wrappant une `String` dont tous les caractères COPY-dangereux (`\t`, `\n`, `\r`, `\\`) ont été échappés et qui ne contient pas d'octet nul. Champ interne privé — s'obtient uniquement via `escape_copy_text()` ou `CopyEscaped::from_safe_ascii()`.
- **`escape_copy_text()`** : fast-path sans allocation si la chaîne ne contient aucun caractère spécial ; retourne `None` si la chaîne contient un octet nul.
- **`CopyEscaped::from_safe_ascii()`** : wrapping sans échappement pour les valeurs dont la sécurité est une invariante de compilation (entiers, booléens, UUIDs générés, etc.).

### `copy_sink.rs`

Construction des lignes au format COPY texte et envoi vers PostgreSQL. Aucun fichier temporaire : tout transite en mémoire.

- **`RowBuilder`** : construit une ligne au format texte COPY (colonnes séparées par `\t`, NULL représenté par `\N`). `push_value()` prend un `&CopyEscaped`. `push_null()` et `push_uuid()` disponibles. `finish()` ajoute le `\n` et retourne le buffer.
- **`MemSink`** : buffer `BytesMut` des lignes COPY d'une table, détenu par un worker. Pré-génère la requête `COPY … FROM STDIN` (`copy_sql`). `write_row()` accumule une ligne déjà formatée.
- **`flush_mem_sink_to_pg()`** : ouvre une session `COPY FROM STDIN` et envoie un buffer par chunks de 4 MiB.

---

## `src/io/`

Lecture de fichiers JSON, suivi de progression et communication avec l'IHM.

### `reader.rs`

Lecteur de fichiers JSON en streaming, sans charger tout le fichier en mémoire.

- **`JsonFormat`** : format détecté automatiquement (voir [usage.md](../functional/usage.md#formats-dentrée)) : `Array` (`[...]`), `Lines` (NDJSON), `RootWrapper` (`{"clé": [...], ...}`, ), `Envelope` (un seul tableau d'objets à côté d'autres valeurs : ses objets vont dans la table racine nommée par `--table`, les autres clés sont laissées de côté et nommées par `JsonReader::left_out_keys`, #83), `SingleObject` (un seul objet, éventuellement sur plusieurs lignes)
- **`JsonLinesReader`** : itérateur ligne par ligne pour le format NDJSON (un objet par ligne)
- **`JsonArrayReader`** : parseur de tableau JSON par profondeur de bracket. Extrait chaque objet sans charger tout le tableau.
- **`JsonReader`** : enum unificateur exposant `Iterator<Item = serde_json::Value>` pour les quatre formats. `SingleObject` lit le fichier en une fois (un objet = une ligne, il doit de toute façon être parsé entier)

### `progress.rs`

- **`ProgressTracker`** : affiche deux barres de progression via `indicatif` (bytes et lignes). Affiche le débit en bytes/s et lignes/s. Utilisé uniquement en mode CLI pur (sans IHM).

### `progress_event.rs`

Protocole de communication entre les runners et l'IHM Dioxus.

- **`ProgressEvent`** : enum des événements streamés via un canal `tokio::sync::mpsc::UnboundedSender<ProgressEvent>`. Le sender est optionnel — `None` en mode CLI, fourni par l'IHM sinon.

| Variante | Données | Émis par |
|---|---|---|
| `Pass1Progress` | rows_scanned, bytes_read, total_bytes | Pass 1, périodique |
| `Pass1Done` | total_rows, tables_count, columns_count | Pass 1, fin |
| `Pass1Log` | String | Pass 1, messages de log |
| `DdlStart` / `DdlProgress` / `DdlDone` | table_count, done/total | Création des tables |
| `ConstraintsStart` / `ConstraintsProgress` / `ConstraintsDone` | table_count, done/total | Ajout des PK/FK |
| `Pass2Progress` | rows_processed, bytes_read, total_bytes | Dispatch, périodique |
| `Pass2Flush` | table_name, rows_flushed | Flusher, après chaque COPY réussi |
| `Pass2Error` | table_name, message | Flusher, COPY en échec (erreur PG réelle) |
| `Pass2AnomalyUpdate` | table_name, count | Une fois par table après la fin des workers |
| `Pass2Log` | String | Pass 2, messages de log |
| `Pass2Done` | total_rows, anomaly_count, constraint_warning_count, anomaly_dir | Pass 2, fin |

- **`ProgressTx`** : alias `tokio::sync::mpsc::UnboundedSender<ProgressEvent>`

---

## `src/pass1/`

### `runner.rs`

Orchestre la Pass 1. Lit le fichier en streaming, appelle `SchemaObserver::observe_root()` pour chaque objet JSON racine, suit la progression, puis délègue la finalisation à `SchemaFinalizer`. `run_before_split()` (et `run_parallel_before_split()`) s'arrête avant le split des tables larges, que `split()` lance une fois le snapshot écrit et le TOML appliqué (#200) ; `run()` enchaîne les deux.
- `stats` : statistiques de colonnes, qui servent aussi au split (le snapshot les garde)

Retourne `Pass1Result` contenant :
- `schemas` : liste topologique des `TableSchema`
- `total_rows` : nombre total de lignes lues
- `truncated_names` : noms de tables raccourcis pour tenir en 53 octets
- `column_collisions` : collisions de noms de colonnes résolues par hash

---

## `src/pass2/`

### `sink.rs`

Abstraction sur l'écriture de lignes, découplant la logique d'insertion du stockage concret.

- **`trait RowSink`** : `write_row(&mut self, row: Vec<u8>) -> Result<()>`. Implémenté par `MemSink` (dans `db/copy_sink.rs`) ; une implémentation in-memory peut être fournie pour les tests unitaires.

### `traversal.rs`

Les écritures propres à chaque stratégie (`InferredStrategy`), appelées par `insert_child_object()` (dans `insert.rs`). Chacune construit ses lignes en suivant `schema.columns` ; les colonnes générées (`j2s_id`, clé parente, `j2s_order`) passent par `push_generated_col_insert()`.

- `insert_pivot_object()` : une ligne `(key, value)` par champ
- `insert_jsonb_object()` : l'objet entier sérialisé en JSONB, puis ses tables enfants ; un octet nul dans une chaîne ou une clé, que jsonb refuse, rend le blob `NULL` avec une anomalie (#192, comme `write_root_jsonb()` pour la racine)
- `insert_suffix_unpivot_object()` : une ligne par base de la grille de suffixes `(name, value, suffixe1…)`
- `insert_sibling_merge_object()` / `insert_sibling_merge_array_of_objects()` : tables sœurs fusionnées, une ligne par clé (et par élément quand les sœurs sont des tableaux d'objets)
- `route_multi_collapse_children()` : `SiblingMergeByShape`, répartit les clés entre les tables pivot de chaque groupe
- `dispatch_child_routes()` / `route_independent_child()` : envoient un sous-objet ou un tableau vers sa table cible (après une fusion de tables sœurs ; sous une table de routage `SiblingMergeByShape` pour le second, #193). Sous une ligne fusionnée, un sous-objet ou un tableau sans route laisse une anomalie `table` (`record_missing_table`, #276)
- `insert_array()` : tableau d'objets, une ligne par élément objet (un tableau de scalaires n'y passe pas : c'est une colonne tableau, écrite avec les autres colonnes de sa table)

### `coercer.rs`

Convertit les valeurs JSON en format texte COPY PostgreSQL selon le type PG cible.

- **`CoerceResult`** : `Ok(CopyEscaped)`, `Null`, `Anomaly`, ou `OkWithAnomaly` (tableau écrit dont au moins un élément est mis à `NULL`)
- **`coerce()`** : dispatch principal vers des coerceurs spécialisés par type
- Types gérés : Integer (contrôle de plage i32), BigInt, DoublePrecision (NaN/Infini → NULL), Boolean (flexible : "yes"/"no"/"1"/"0"...), UUID, Date, Timestamp (seules les chaînes que la Pass 1 type ainsi, `infer_string_type`, sinon anomalie `string_invalid_format` ; une valeur avec décalage horaire est écrite en heure UTC, #194), Text, VarChar, Jsonb, Array PG
- **`coerce_pg_array()`** : sérialise un tableau JSON en litéral PostgreSQL `{elem1,elem2,NULL}`. Un élément non convertible (type, longueur d'un `VARCHAR(n)`, octet nul) devient `NULL` et le premier est rapporté : une seule anomalie par cellule. Dans un `JSONB[]` (#83), chaque élément est écrit en JSON ; un octet nul, que jsonb refuse, rend l'élément `NULL`

### `runner/`

Orchestre la Pass 2 via un pipeline **diskless** : les données ne touchent jamais le disque entre le fichier source et PostgreSQL.

```
                 ┌─► worker 1 ─┐  (MemSink par table)
dispatcher ──────┼─► worker 2 ─┼──► canal borné ──► flusher ──COPY FROM STDIN──► PostgreSQL
(round-robin)    └─► worker N ─┘                      │
                        ▲                             │
                        └──── pause_flag (RAM) ◄──────┘
```

| Fichier | Rôle |
|---|---|
| `mod.rs` | `run()` — câble dispatcher, workers, flusher puis contraintes ; `Pass2Result`, `Pass2Timing` |
| `config.rs` | `Pass2Config` (tous les paramètres d'un run) et validation |
| `dispatch.rs` | Boucle de dispatch, progression, rapport d'anomalies, avertissement si tables déjà non vides |
| `worker.rs` | Boucle worker : parse `simd_json`, `insert_object()`, envoie un buffer au flusher dès qu'il dépasse le seuil |
| `flusher.rs` | Draine les buffers vers PostgreSQL, met les workers en pause sous pression RAM |

**Signature `run()`** :

```rust
pub async fn run(
    path: &Path,
    schemas: &[TableSchema],
    client: &Client,         // connexion principale
    pg_url: &str,            // pour les connexions COPY et contraintes
    config: &Pass2Config,
    progress_tx: Option<ProgressTx>,
) -> Result<Pass2Result>
```

**Streaming** :
- Le dispatcher lit le fichier et envoie chaque objet JSON racine (`Vec<u8>`) à un worker en round-robin (`--parallel` workers).
- Chaque worker parse avec `simd_json`, appelle `insert_object()` récursivement et accumule les lignes dans son propre `HashMap<table, MemSink>`.
- Quand le buffer d'une table dépasse le seuil par worker (`mem_flush_threshold / parallel`, 64 MiB / N par défaut), il est envoyé au flusher via un canal borné (256 messages) — la contre-pression du canal limite la RAM.

**Flusher** :
- Une tâche unique qui reçoit les buffers et les agrège par table. Les `COPY FROM STDIN` (`flush_mem_sink_to_pg`) partent en tâches sur un pool de `--parallel` connexions (#65), plusieurs COPY pouvant viser la même table en même temps (la table racine domine souvent le volume), sauf pour une table chargée en `COPY FREEZE`, qui reste sur la connexion qui l'a vidée ; la boucle continue de recevoir pendant les COPY.
- Le volume en attente compte aussi les COPY en cours (décrémenté à la fin du COPY). S'il dépasse 512 MiB, il lève `pause_flag` : les workers attendent pendant que le flusher draine les plus gros buffers, jusqu'à repasser sous 128 MiB. Les watermarks RAM système (`ram_high_watermark`) ne servent qu'au log.
- En fin de stream, il draine les buffers restants en parallèle, une table n'étant lancée qu'une fois son **parent** entièrement écrit (parents avant enfants).
- En cas d'erreur PG, il lève `error_flag` (les workers s'arrêtent), émet `Pass2Error` et annule les autres COPY ; c'est son erreur — qui contient la table et le message PG — qui est remontée, pas l'erreur générique des workers.

**Réglages PG autour du chargement** (#65, `db/pg_tuning.rs`) :
- l'autovacuum est coupé sur toutes les tables pendant le chargement (`ALTER TABLE … SET (autovacuum_enabled = false)`, sans réécriture), puis rétabli **après** les contraintes (`put_back_autovacuum`), qu'elles réussissent ou non. Avant les contraintes, un `VACUUM (ANALYZE)` séparé (`vacuum_analyze_tables`) laisse les tables prêtes : l'autovacuum n'a plus rien à y faire en revenant. Il est aussi rétabli si l'import échoue. Sa réactivation est enregistrée dans le même marqueur que `max_wal_size` (voir ci-dessous), indexée par cible de connexion et schéma, sans mot de passe ;
- `--tune-wal` (opt-in) relève `max_wal_size` à 16 GB pour la durée de la Pass 2 (`ALTER SYSTEM` + `pg_reload_conf()`), puis remet l'ancienne valeur, même en cas d'échec. Il faut un rôle superuser ; sinon, un warning et aucun changement. Le retour arrière est garanti de deux façons :
  - **marqueur persistant** : la commande de retour arrière est écrite dans `$XDG_STATE_HOME/json2sql/pg_tuning_restore.json` (par défaut `~/.local/state`), indexée par serveur (`data_directory:port`), **avant** de modifier le serveur. Les mises à jour se font sous verrou de fichier. Chaque Pass 2 commence par appliquer tous les retours arrière en attente (`max_wal_size` et autovacuum), ce qui couvre `kill -9`, un crash ou une coupure de courant ;
  - **interruption propre** : `run_interruptible` arrête la Pass 2 sur le Cancel du worker, SIGTERM/SIGINT/SIGHUP (worker ; SIGHUP = fermeture du terminal de lancement) ou Ctrl-C (CLI), puis remet `max_wal_size` et l'autovacuum avant de sortir. Le bouton Cancel de l'UI envoie SIGTERM et ne fait un SIGKILL qu'après 2 min ;
- au démarrage, un avertissement est émis si `shared_buffers` < 1 GB (il ne change qu'au redémarrage de PG), ou si `max_wal_size` < 16 GB sans `--tune-wal` ;
- quand les tables enfants sont chargées en `COPY FREEZE`, un avertissement est émis si `wal_level` n'est pas `minimal` (#75). Avec `minimal`, PostgreSQL n'écrit pas dans le WAL une table vidée puis remplie dans la même transaction : il synchronise ses fichiers sur disque au COMMIT. Les index des contraintes se construisent aussi sans WAL. Sur OFF 70 GB : chargement 46 min 20 → 39 min 20, Pass 2 64 → 55 min, WAL 64,6 → 35,7 GiB. Avec `minimal`, la racine est aussi chargée en `COPY FREEZE`, sur une seule connexion (#77) : chargement 39 min 20 → 27 min 40, VACUUM de la racine 541 → 308 s, Pass 2 55 → 38 min 40, WAL du chargement 36,1 → 0 GiB. En `replica`, la racine garde plusieurs connexions : seule, elle attend l'écriture de son WAL, et le chargement aurait duré environ 10 min de plus (projection : run annulé à 26 min). Le VACUUM de la racine réécrit encore son TOAST, dont `COPY FREEZE` ne marque pas les pages visibles. json2sql ne change jamais ce réglage : il demande un redémarrage de PG et désactive la réplication.

Un essai `UNLOGGED` puis `SET LOGGED` a été retiré : la réécriture dans le WAL coûtait plus de 43 min sur OFF 70 GB, pour quelques minutes gagnées sur le COPY.

**Annulation** : une interruption abandonne `load_and_constrain`. Son `DropGuard` annule le `CancellationToken` des workers, y compris ceux en pause, et le flusher, tenu par un `AbortOnDropHandle`, s'arrête avec ses COPY. Ses connexions se ferment : PostgreSQL annule les transactions de chargement et libère leurs verrous, et la remise en place des réglages part aussitôt (#80). Lâcher une connexion ne suffit pas pour une requête que PostgreSQL exécute encore : tokio-postgres ne ferme la connexion qu'une fois la réponse reçue, et PostgreSQL irait au bout de la requête en gardant ses verrous, que la remise en place attendrait. C'est le cas, pendant le chargement, du `LOCK` qui réserve une table au `COPY FREEZE` ou d'un COPY qui attend un verrou avant de démarrer ; après le chargement, du `VACUUM (ANALYZE)` ou d'un `ADD PRIMARY KEY` (plusieurs minutes sur la racine d'OFF 70 GB). Ces requêtes passent donc par `cancel_on_drop` (`db/connection.rs`) : abandonnée en cours, une requête est annulée côté serveur (`cancel_query`), et la remise en place part en quelques secondes. Les COMMIT du chargement, eux, vont toujours au bout, car en valider une partie et annuler les autres laisserait un chargement partiel. Ils partent tous en même temps, et une interruption qui tombe pendant ces COMMIT attend le dernier (mutex `commits` de `run_interruptible`) ; même si le worker est tué entre-temps, PostgreSQL les termine. Les tables gardent alors toutes leurs lignes, sans `VACUUM` ni contraintes, et la Pass 2 se termine en « interrupted ». Avec `wal_level = minimal`, chaque COMMIT synchronise ses tables sur disque : envoyés l'un après l'autre, les 8 COMMIT ont pris environ 50 s sur OFF 70 GB (run du 24/10) ; leur durée en parallèle n'est pas encore mesurée. C'est pourquoi le SIGKILL de secours de l'UI attend 2 min après le SIGTERM : au-delà, la remise en place des réglages n'a pas lieu, et le marqueur la rattrape au prochain import.

**Contraintes** : `add_constraints()` ajoute les PK (fatal en cas d'erreur) puis les FK (échecs → `constraint_warnings`), sur `parallel` connexions. Sauté avec `--no-constraints`.

**Types de retour** :
- **`Pass2Timing { streaming_ms, copy_ms }`** : durée du streaming et de la phase finale (drain + contraintes). `total_ms()` retourne la somme.
- **`Pass2Result { rows_per_table, anomaly_collector, constraint_warnings, timing }`** : résumé complet de la Pass 2.

**`insert_object()`** (dans `insert.rs`) : écrit la ligne d'un objet dans sa table (`write_row_of`), avec ses colonnes générées (UUID, FK parent, `j2s_order`) — sauf pour une racine en `Jsonb`, dont `write_root_jsonb()` écrit le blob — puis :
  - `SiblingMergeByShape` : la ligne écrite sert de ligne de routage, et `route_multi_collapse_children()` répartit les clés (rien d'autre n'est fait) ;
  - `AutoSplit` : les clés qui ne sont pas des colonnes vont dans la table compagnon `_wide` (EAV, `write_autosplit_rows` puis `write_companion_rows`), même les plus rares — voir [schema-inference.md](schema-inference.md) ;
  - enfin `recurse_children()` parcourt les champs objet et tableau.

**Un seul aiguillage par stratégie** (#172) : `insert_child_object()` choisit l'écriture de `traversal.rs` selon `effective_strategy()` (sinon `insert_object()`). Un objet enfant (`recurse_children()`), un élément de tableau d'objets (`insert_array()`, avec l'index de l'élément pour `j2s_order` ; un objet seul dans une table `ObjectArray` prend 0, #169) et une cible de routage (`dispatch_child_routes()`, `route_independent_child()`) y passent tous. La racine n'y passe pas : elle ne prend jamais une stratégie qui écrit une ligne par clé (`Unpivot`, `SiblingMerge`), faute de ligne parente à laquelle relier ces lignes ; la détection et les overrides (IHM et TOML) la refusent. Exception : une route que la post-passe keyed-pivot a réécrite (clé `fr` → table dont le chemin finit par `key`, #173), ou la route d'un membre de groupe TOML vers la table du groupe (clé `home`, #171), écrit directement une ligne dont la clé est la clé routée (`write_keyed_route_row()`), depuis `dispatch_child_routes()` comme depuis `recurse_children()`.

**Groupes de colonnes** (#78, dans `insert.rs`) : pour une table `Columns` ou `AutoSplit` (une table `SiblingMerge` passe par `write_side_rows`, #238) qui a des tables de groupe (une ligne de groupe est aussi écrite quand seule une de ses clés rares est là, puis ses clés rares vont dans son `_wide` : `rare_keys`, #238), `insert_object()` écrit après la ligne de la table (`write_row_of`) une ligne par groupe (`write_group_rows`) : même `j2s_id` et même clé étrangère que la ligne d'origine, seulement si une colonne du groupe a une valeur (ni `null`, ni `""`, ni `[]`, ni `{}`). Les tables enfants ordinaires restent rattachées à la ligne d'origine.

**Table fusionnée coupée ou groupée** (#137, #238, dans `traversal.rs`) : `write_sibling_row()` écrit la ligne d'un objet sœur d'une table `SiblingMerge`, puis `write_side_rows()` ses lignes de groupe (`write_group_rows`, même `j2s_id`), et, si le split lui a donné un compagnon (`SiblingSchema::wide_table_name`, lu sur la table elle-même : la copie que garde un parent `SiblingMergeByShape` n'en a pas), ses scalaires qui ne sont pas des colonnes dans ce compagnon `_wide` (`write_companion_rows`, comme `AutoSplit`), rattachés à la ligne fusionnée.

**Traversal des tableaux** (dans `traversal.rs`) : `insert_array()` — chaque élément objet passe par `insert_child_object()`. Un tableau de scalaires n'a pas de table : c'est une colonne tableau.

---

## `src/schema/`

Modèle de données du schéma et toute la logique d'inférence.

### `table_schema.rs`

Définit les types de données fondamentaux du schéma :

- **`InferredStrategy`** : stratégie de stockage d'une table, choisie par la cascade, le split et le TOML
  - `Columns` : colonnes normales (défaut)
  - `Unpivot` (`Pivot` avant #267) : EAV générique ; le split la pose sur l'identité d'une table enfant aux valeurs d'un seul type (compagnon `_unpivot`), le TOML et l'IHM sur la table elle-même
  - `Jsonb` : objet JSONB, sur demande seulement (TOML, IHM) ou par la garde des 1600 colonnes ; jamais choisi par le split (#200)
  - `SuffixUnpivot(SuffixSchema)` : grille de suffixes, posée par `suffix_columns` du TOML (#200), ou avant les groupes quand l'échantillon la confirme (#243)
  - `SiblingMerge(SiblingSchema)` : fusion de tables sœurs en une table, une ligne par clé ; `wide_table_name` nomme le compagnon `_wide` que le split lui donne quand elle est large (#137)
  - `SiblingMergeByShape(Vec<SiblingGroup>)` : fusion de tables sœurs en une table pivot par forme de clé
  - `AutoSplit { stable_threshold, medium_keys, wide_table_name }` (`medium_keys` partagé en `Arc` : copier un schéma ne recopie pas les 190 000 clés de la racine d'OpenFoodFacts) : tri par fréquence (split de la racine, ou d'une table enfant aux types mélangés) ; aussi l'identité d'une grille `suffix_columns`
  - `Flatten { prefix, max_depth }` : surcharge (TOML)
  - `Ignore` : table retirée de l'import (tables absorbées par une fusion de tables sœurs, `Skip`)
- **`UserOverride`** : choix de l'IHM (`Columns`, `Unpivot`, `Jsonb`, `Skip`, `Flatten`), prioritaire sur `InferredStrategy` ; `TableSchema::effective_strategy` donne la stratégie retenue
- **`ColumnSchema`** : définition d'une colonne (nom PG, nom original, type, nullable, is_generated)
- **`TableSchema`** : définition complète d'une table (nom, chemin JSON, colonnes, parent, profondeur, stratégie) ; `merged_from` liste les tables du Pass 1 dont une table fusionnée reprend les lignes, et dont le split lit les statistiques additionnées (#137)
- **`ChildKind`** : `Object`, `ObjectArray`
- **`KeyShape`** : forme des clés détectées (Numeric, IsoLang, Slug, Mixed) ; ne choisit plus le nom de la colonne clé ni le choix « ces clés sont-elles des données ? » (#200)
- **`SuffixSchema`** / **`SiblingSchema`** : métadonnées pour SuffixUnpivot et SiblingMerge. `SiblingSchema` contient le nom de la colonne clé (`key_col_name` : toujours `key`, `j2s_key` si un champ s'appelle déjà `key`, y compris pour un groupe TOML `[group.*]` depuis #210), la forme des clés (`KeyShape`) et le flag `array_children` (ObjectArray vs Object) ; il n'y a pas de colonne JSONB brute

### `type_tracker.rs`

Accumule les observations de type pour un champ JSON.

- **`TypeTracker`** : histogramme de types + max longueur chaîne + compteurs null/total. `to_pg_type()` applique un **élargissement** (le type le plus large observé l'emporte, pas le plus fréquent) — voir [schema-inference.md](schema-inference.md)
- **`InferredType`** : types JSON observés
- **`PgType`** : types PostgreSQL cibles avec méthode `as_sql()` pour la génération DDL

### `observer.rs`

Observation mutable row-by-row pendant le streaming JSON.

- **`SchemaObserver`** : accumule les observations dans un `IndexMap<String, TableEntry>` indexé par `path_key` (chemin JSON joint par `\x00`)
- **`TableEntry`** (privé) : état d'observation d'une table (colonnes `IndexMap<String, TypeTracker>`, compteurs, type d'enfants)
- **`observe_root()`** : parcours d'un objet racine avec une pile explicite, sans récursion (pas de dépassement de pile sur une imbrication profonde) — un champ scalaire passe par `TableEntry::observe_field` (son `TypeTracker`), un tableau par `observe_array_field` (objets → table enfant, scalaires → colonne PG array ; `TableEntry::array_column_type` en fait un `JSONB[]` si un élément est un tableau, un `TEXT[]` pour des chaînes, #87), un objet est empilé comme table enfant
- **`merge()`** : fusionne deux `SchemaObserver` (parallélisme de la Pass 1)

### `finalizer/`

Transformations post-stream sur `Vec<TableSchema>` — après que l'observation est terminée.

- **`SchemaFinalizer`** : configuration (`wide_column_threshold`, `sibling_threshold`, `sibling_jaccard`…)
- **`run()`** : phases 1 et 2 — construit les `TableSchema`, délègue la détection de sœurs à `cascading::finalize_cascading()` (sauf `--no-sibling-merge`), trie topologiquement ; sans le split
- **`split()`** : phases 3 et 4, appelées après le TOML (#200) — coupe les tables larges et creuses d'après les `ColumnStats` de la Pass 1 (`wide_strategy.rs` : racine par fréquence ; enfant en `Unpivot` si un seul type, sinon par fréquence ; aucune clé jetée), puis la garde des 1600 colonnes et l'exclusion des enfants absorbés. Une table que le TOML ou l'IHM a réglée, ou que la cascade a fusionnée, n'est pas coupée
- **`build_base_schemas()`** : phase 1, une `TableSchema` par `TableEntry` (en parallèle, via `build_entry_schema_base()`), avec résolution des types et sans stratégie large
- **`apply_column_limit_guard()`** : détecte les tables dépassant `PG_MAX_COLUMNS` (1 600) et applique Jsonb
- **`exclude_absorbed_children()`** : supprime les tables enfants absorbées par une stratégie wide (Flatten, Unpivot, Jsonb…)
- **`OverflowWarning`** : type retourné quand une table est forcée en Jsonb par le garde-fou

### `cascading/`

Algorithme de détection et fusion des tables sœurs (sibling detection).

- **`finalize_cascading()`** : détecte les tables sœurs candidate et les fusionne en `SiblingMerge` ou `SiblingMergeByShape`
- **`child_compatibility_score()`** : score de compatibilité structurelle entre deux tables sœurs (jaccard sur les colonnes)
- **`pairwise_jaccard_min()`** : jaccard minimum parmi toutes les paires d'un groupe
- **`build_parent_child_maps()`**, **`run_sibling_wave()`**, **`process_co_sibling_group()`** : helpers de l'algorithme de fusion par vagues

### `inspector.rs`

Convertit un `SchemaObserver` en `ColumnStats` pour le rapport de la sous-commande `inspect`.

### `strategies.rs`

Enum `StrategyName` des heuristiques désactivables, une option `--no-…` chacune (`StrategyName::switch`, #267) : seule `sibling` (`StrategyName::OPTIONAL`), coupée par `--no-sibling-merge`. Un autre nom enregistré par le projet de l'IHM (`pivot`, `structured_pivot` d'une version plus ancienne) est ignoré. `--disable-strategy`, retirée par #267, échoue avec un message qui renvoie à `--no-sibling-merge`.

### `wide_strategies.rs`

Application des stratégies de stockage wide sur les `TableSchema`.

- **`apply_wide_strategy_columns()`** : restructure les colonnes d'une table selon une `InferredStrategy` (Unpivot, Jsonb, SuffixUnpivot…)
- **`apply_suffix_unpivot_columns()`** : colonnes pour SuffixUnpivot — `(name TEXT, value <type>, <suffix_col>...)` ; le TOML passe par `apply_suffix_unpivot_split` (finalizer), qui garde l'identité et crée le compagnon `_unpivot`
- **`apply_flatten()`** : inline les colonnes scalaires d'un enfant dans le parent avec un préfixe ; le TOML ne l'appelle que pour un objet en `Columns` sans tables, routes ni colonnes aplaties à lui (`flatten_refusal` dans `config.rs`, avertissement `FlattenRefused`, #170)
- **`build_union_columns()`** : union des colonnes de plusieurs tables sœurs (plus large type par colonne)
- **`classify_key_shape()`** / **`suggest_wide_strategy()`** : forme des clés (sert encore à la cascade) ; homogénéité des types des valeurs, qui décide du split d'une table enfant (un seul type → `Unpivot`, sinon `AutoSplit`)

### `inspector.rs`

- **`collect_stats()`** : construit les statistiques de colonnes (`ColumnStats`) depuis l'observer, après chaque Pass 1 complète : le split des tables larges y lit ses clés, le snapshot et `--schema-report` les gardent

### `registry.rs`

Façade publique (~200 lignes de code prod) qui délègue à `SchemaObserver` (observation), `SchemaFinalizer` (finalisation) et `inspector` (statistiques).

- **`SchemaRegistry`** : agrège observer + finalizer et garde le `RegistryConfig` (#112). Expose `observe_root()`, `observe_row()`, `merge()`, `finalize()`, `finalize_before_split()`, `split_view()` (`sample_view` : la vue des groupes, une table dépivotée y étant échantillonnée sur ses clés au-dessus du plancher, #152), `collect_stats()`, `anomaly_iter()`, `truncated_names()`, `column_collisions()` ; `split_wide_tables()` coupe les tables larges après le TOML et les groupes
- Conservé pour la compatibilité de l'API publique — ne contient plus de logique métier

### `naming.rs`

Sanitisation et déduplication des noms d'identifiants PostgreSQL.

- **`NamingRegistry`** : mappe les chemins JSON vers des noms de tables PG uniques, de 53 octets au plus (`PG_TABLE_MAX_IDENT`) : un nom trop long perd d'abord les premiers segments de son chemin, un hash 7 hex (FNV) n'arrive qu'en dernier recours ou en cas de collision.
- **`derived_table_name()`** / **`group_table_name()`** : nom d'une table dérivée d'une autre (`_unpivot`, `_key`, table fusionnée de la cascade…) ou d'une table de groupe de colonnes, en 53 octets aussi
- **`ColumnNameRegistry`** : détecte les collisions de noms de colonnes (plusieurs clés JSON → même identifiant SQL)
- **`sanitize_identifier()`** : minuscules, non-alphanumériques → `_`, déduplication des `_`
- **`truncate_to_pg_limit()`** : tronque à 63 octets en préservant un hash d'unicité ; sert aux noms de colonnes et aux noms de contraintes `pk_…` / `fk_…_parent` (#179)

### `config.rs`

Parsing et application des surcharges manuelles depuis un fichier TOML.

- **`SchemaConfig`** : structure parsée depuis le TOML. `tables` : une section par table (`table_name` → clés de la section : `strategy`, `suffix_columns`, `column_groups`, `numbered_unpivot`, types de colonnes…, gardées en `toml::Value`) ; `group` : les groupes de fusion manuels
- **`GroupConfig`** : un groupe de fusion (`strategy`, `members`)
- **`apply_overrides()`** : applique les surcharges sur la liste de `TableSchema` de la Pass 1, avant le split (#200)
- **`parse_pg_type()`** : parse les chaînes de type (`INTEGER`, `BIGINT`, `VARCHAR(255)`, etc.)

### `stats.rs`

Rapport de statistiques du schéma post-inférence.

- **`ColumnStats`** : métadonnées d'une colonne (table, nom, type PG, taux nullité, histogramme de types)
- **`write_text_report()`** : rapport lisible en texte vers un writer (stderr ou fichier), avec marqueur `MIXED` pour les colonnes hétérogènes

### `suffix_detector.rs`

Détection de patterns `{base}_{suffixe}` dans les tables larges (puis `-` et camelCase quand `_` ne trouve aucune grille, #213) : **proposée** (`--suggest`, en `# suffix_columns = [...]` commenté, #200), et **appliquée seule** avant les groupes quand l'échantillon la confirme sur au moins trois bases (`grouping::auto::apply_confirmed_grids`, #243).

- **`detect_suffix_schema()`** : analyse les colonnes d'une table large et identifie les suffixes fréquents (appelée par `--suggest`)
- **`build_suffix_schema_from_list()`** : construit un `SuffixSchema` depuis une liste explicite (TOML)

### `persistence.rs`

Sérialisation et désérialisation du résultat Pass 1 — permet à l'IHM de découpler les deux passes.

- **`SchemaSnapshot`** : struct sérialisable contenant `version`, `total_rows`, `schemas`, `truncated_names`, `column_collisions`, `stats`, et deux champs optionnels de #91 : `group_columns` (tables cochées dans l'IHM) et `samples` (présence et valeurs des tables larges dans l'échantillon du Pass 1, tables de nombres en hexadécimal). Ces champs ne changent pas la version : une version antérieure les ignore sans perte
- **`write_snapshot()`** : le seul écrivain ; les appelants construisent le `SchemaSnapshot` en littéral (`save_schema_snapshot` pour `--schema-output`, `AppState::pass1_snapshot` pour le Save de l'IHM), avant le TOML et le split (#200) : le split se refait au chargement, d'après `stats`
- **`load()`** : désérialise et vérifie la version (`SUPPORTED_VERSIONS` : 2, ou 3 avec des groupes de colonnes) ; refuse, avec un message qui demande de relancer la Pass 1, un snapshot d'avant #84 qui contient une table de jonction `ScalarArray`, ou d'avant #200 avec une stratégie retirée. Ses deux lecteurs, `restore_from_snapshot` (CLI) et `AppState::load_snapshot` (IHM), nomment chaque champ (#133)

---

## `tests/`

Tests d'intégration Rust qui testent des cas end-to-end sur une vraie base PostgreSQL.

| Fichier | Couverture |
|---|---|
| `integration_schema.rs` | Inférence de schéma : tables, colonnes, types, normalisation |
| `integration_strategies.rs` | Stratégies wide : AutoSplit, Unpivot, Jsonb, SuffixUnpivot, SiblingMerge |
| `strategy_examples.rs` | DDL de `--dry-run` (sans base) des exemples de #200 : split, `sibling`, grilles de suffixes proposées par `--suggest` ou appliquées quand l'échantillon les confirme (#243) |
| `corpus.rs` | Corpus de vrais JSON (#270 : OpenFoodFacts, OWID, GH Archive, préparés par `scripts/corpus.sh`) : DDL de `--dry-run` et lignes/anomalies par table après import, comparés à `tests/corpus/<jeu>.sql` et `.counts`. Ne tourne que si `J2S_CORPUS_DIR` est posée (job `integration-ubuntu` de la CI) ; `J2S_CORPUS_BLESS=1` réécrit les attendus. Sur le même import, le contrôle de conservation de `conservation.rs` (aucun écart connu depuis #282) |
| `conservation.rs` | Contrôle de conservation (#270, méthode B) : chaque fixture `.jsonl` importée trois fois : réglages par défaut, puis 4 workers en Pass 1 et 4 connexions en Pass 2 (ordre de fusion, écritures partagées), puis avec son `.toml` du même nom s'il en a un (racine tirée de sa première section ; le test échoue si le `.toml` ne change pas le schéma) ; chaque valeur du fichier est en base ou couverte par une anomalie, rien n'est écrit en trop, aucune clé n'est `NULL` (`common/conservation.rs`). Les écarts connus sont listés avec leur issue (liste vide depuis #282). Une table passée en JSONB garde ses sous-objets dans le blob, sans table enfant : pas de double écriture (`jsonb_with_children`). Linux seulement (`ignore` ailleurs) : logique indépendante du système |
| `integration_overrides.rs` | Surcharges TOML : types forcés, stratégies manuelles |
| `integration_anomalies.rs` | Pipeline d'anomalies : détection, rapport, max-anomaly-rate |
| `common/` | Helpers partagés (connexion DB, setup/teardown de schéma) |
| `fixtures/` | Fichiers JSON/NDJSON d'entrée pour les tests |

---

## Fichiers racine

| Fichier | Description |
|---|---|
| `Cargo.toml` | Workspace (`json2sql`, `json2sql-ui`, `json2sql-worker`) et dépendances |
| `Cargo.lock` | Versions exactes des dépendances (reproductibilité) |
| `Makefile` | Raccourcis build / test / lint |
| `LICENSE` | Licence MIT |
