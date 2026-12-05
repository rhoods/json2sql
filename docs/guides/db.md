---
type: carte
sujet: Base de données, création des tables, contraintes, réglages du serveur et connexions
verified_at: 90ec6b6
files:
  - src/db/connection.rs
  - src/db/tls.rs
  - src/ipc.rs
  - src/db/ddl.rs
  - src/db/pg_tuning.rs
  - src/db/error.rs
  - src/pass2/runner/mod.rs
  - src/pipeline.rs
  - json2sql-worker/src/pipeline.rs
  - json2sql-ui/src/screens/preview.rs
  - json2sql-ui/src/screens/setup.rs
  - src/schema/type_tracker.rs
  - src/schema/naming.rs
  - src/schema/config.rs
  - docs/technical/architecture.md
  - docs/technical/modules.md
  - tests/tc_pg_tuning.rs
  - tests/tc_nested_fk.rs
symbols:
  - connect
  - any_cert
  - checking
  - IgnoreName
  - Roots
  - tls_query
  - parse_config
  - tls_mode
  - roots
  - url_options
  - uri_options
  - without
  - PgEnv
  - kv_unescape
  - refuse_weak_direct
  - attempt
  - describe
  - connect_within
  - kv_pairs
  - fit_tls_to_hosts
  - AcceptAnyCert
  - cancel_on_drop
  - pg_err
  - pg_detail
  - parent_fk_column
  - CONNECT_TIMEOUT
  - connect_and_create_tables
  - check_before_ddl
  - print_dry_run_ddl
  - create_tables_no_constraints
  - build_col_defs
  - generate_create_table_no_constraints
  - generate_add_pk_sql
  - pk_name
  - fk_name
  - truncate_to_pg_limit
  - derived_table_name
  - NamingRegistry
  - generate_add_fk_sql
  - generate_validate_fk_sql
  - generate_ddl_preview
  - generate_autovacuum_sql
  - generate_vacuum_analyze_sql
  - quote_ident
  - add_constraints
  - add_pk
  - validate_fk
  - drop_unvalidated_fk
  - drop_parent_fks
  - existing_pks
  - to_fk_warning
  - open_constraints_conn
  - try_configure_constraints_conn
  - try_set_synchronous_commit_off
  - pk_mem_mb
  - calc_maintenance_work_mem_mb
  - table_sizes
  - largest_first
  - set_tables_autovacuum
  - vacuum_analyze_tables
  - ConstraintWarning
  - run_interruptible
  - load_and_constrain
  - put_back_autovacuum
  - preflight_warn_nonempty
  - restore_pending
  - warn_pg_tuning
  - warn_wal_level
  - tuning_hints
  - wal_level_hint
  - raise_max_wal_size
  - record_then_raise
  - restore_max_wal_size
  - record_autovacuum_restore
  - forget_restore
  - set_marker
  - marker_path
  - WalRestore
  - TUNED_MAX_WAL_SIZE_MB
  - PgType
  - PgType::as_sql
  - parse_pg_type
  - coerce
  - PG_TABLE_MAX_IDENT
  - TableSchema
---

# Base de données : tables, contraintes, réglages

Carte de la couche PostgreSQL (`src/db/`), pour savoir où intervenir et ce qui casse sans erreur de compilation. Le
fonctionnement est décrit dans [architecture.md § src/db/](../technical/architecture.md#srcdb) et, pour les réglages
du serveur et l'annulation, dans [architecture.md § src/pass2/](../technical/architecture.md#srcpass2). L'écriture des
lignes (`COPY`, `copy_sink.rs`, `copy_text.rs`) a sa fiche : [pass2.md](pass2.md).

## Rôle

Avant la Pass 2, créer les tables (colonnes seules, sans clés). Après le chargement, les finir : `VACUUM (ANALYZE)`,
clés primaires (PK), puis clés étrangères vers le parent (FK). Pendant tout l'import, régler le serveur pour un gros
chargement (autovacuum coupé, `max_wal_size` relevé sur demande), et **toujours** le remettre comme avant, même après
un `kill -9`.

## 1. Où intervenir

| Changement | Où | Le compilateur aide ? |
|---|---|---|
| Nouveau type PostgreSQL | `PgType` et `PgType::as_sql` (rendu SQL, tableau ci-dessous) ; côté Pass 1, la checklist de [pass1.md](pass1.md) ; côté écriture, `coerce` ([pass2.md](pass2.md)) | oui pour `PgType::as_sql` et `coerce` ; **non** pour `parse_pg_type` (types des overrides TOML) |
| Définition d'une colonne (type, `NOT NULL`) | `build_col_defs`, commun à tous les `CREATE TABLE` | non |
| Nom d'une contrainte, nouvelle contrainte | écrit en dur dans cinq fonctions (§ 4) | **non** |
| Ordre ou parallélisme de la phase des contraintes, mémoire des PK | `add_constraints`, `pk_mem_mb`, `calc_maintenance_work_mem_mb` ; lire d'abord architecture.md | non |
| Réglage de session des connexions de contraintes | `try_configure_constraints_conn` (le `VACUUM` règle sa propre connexion dans `vacuum_analyze_tables`, le chargement les siennes, voir pass2.md ; `try_set_synchronous_commit_off` sert aux deux) | non |
| Réglage temporaire du serveur (comme `max_wal_size`) | `pg_tuning.rs`, sur le modèle de `record_then_raise` (§ 4) | non |
| Conseil au démarrage (réglage serveur peu adapté) | `tuning_hints` ou `wal_level_hint`, fonctions pures testées sans base | non |
| Connexion (TLS, délai d'attente) | `db::connection::connect`, par où passent toutes les connexions (§ 3, #149) | non |

Rendu SQL de chaque type et type accepté dans un override TOML (`parse_pg_type`). Le test `guides_consistency`
vérifie que chaque variante de `PgType` a sa ligne.

| Variante | Rendu DDL | Override TOML |
|---|---|---|
| `Integer` | `INTEGER` | oui (`INT`, `INT4`) |
| `BigInt` | `BIGINT` | oui (`INT8`) |
| `DoublePrecision` | `DOUBLE PRECISION` | oui (`FLOAT`, `FLOAT8`, `REAL`, `FLOAT4`) |
| `Boolean` | `BOOLEAN` | oui (`BOOL`) |
| `Uuid` | `UUID` | oui |
| `Date` | `DATE` | oui |
| `Timestamp` | `TIMESTAMP` | oui (`TIMESTAMP WITHOUT TIME ZONE`) |
| `VarChar` | `VARCHAR(n)` | oui (`CHARACTER VARYING(n)`) |
| `Text` | `TEXT` | oui |
| `Array` | type de l'élément suivi de `[]` | non : un override sur une colonne tableau est ignoré, avec un avertissement |
| `Jsonb` | `JSONB` | non (type inconnu, avertissement) |

## 2. Flux

```text
check_before_ddl (CLI et worker) : table racine, entrée lisible, parallel ≥ 1, dossier d'anomalies, sinon échec avant toute connexion
CLI : connect_and_create_tables ─┐
IHM : run_pipeline (worker)     ─┴─► create_tables_no_constraints
                                       DROP … CASCADE de toutes les tables (si --drop-existing), un seul envoi
                                       CREATE TABLE IF NOT EXISTS par lots de 50, sans PK ni FK
run_interruptible
  ├─ restore_pending       : retours arrière laissés par un import interrompu
  ├─ warn_pg_tuning        : conseils shared_buffers / max_wal_size
  ├─ raise_max_wal_size    : si --tune-wal (marqueur écrit avant le ALTER SYSTEM)
  ├─ record_autovacuum_restore, puis set_tables_autovacuum(false)
  ├─ load_and_constrain
  │    ├─ drop_parent_fks      : FK enfant → parent d'un import précédent retirées (sauf --no-constraints)
  │    ├─ chargement COPY (pass2.md)
  │    ├─ vacuum_analyze_tables : la plus grosse table d'abord, sans freinage
  │    └─ add_constraints (sauf --no-constraints)
  │         1. PK manquantes (existing_pks), plus grosses tables d'abord, au plus 4 connexions, mémoire prise dans un budget commun
  │         2. FK ajoutées NOT VALID, une connexion, instantané
  │         3. VALIDATE de chaque FK, en parallèle
  ├─ put_back_autovacuum   : toujours, même en erreur
  └─ restore_max_wal_size  : toujours, même en erreur
```

Les deux points d'entrée (CLI et worker de l'IHM) créent les tables chacun de leur côté, puis passent tous deux par
`run_interruptible` : tout ce qui suit la création est commun.

## 3. Invariants et pièges

- **Le DDL affiché est le DDL exécuté.** Le `--dry-run` (`print_dry_run_ddl`) et l'aperçu de l'IHM
  (`generate_ddl_preview`, une table) affichent les requêtes que la Pass 2 lance, produites par les mêmes fonctions
  `generate_*` et dans le même ordre : `DROP` (avec `--drop-existing`), `CREATE`, puis après le chargement PK, FK
  `NOT VALID`, `VALIDATE` (#148). Sans base, le dry-run ne peut pas montrer ce qui dépend de son état : les FK d'un
  import précédent retirées par `drop_parent_fks`, les PK déjà posées que `add_constraints` saute.
- **Relancer un import sans `--drop-existing` ajoute les lignes et garde les PK.** Les tables existantes sont
  gardées (`IF NOT EXISTS`). Avant le chargement, `drop_parent_fks` retire les FK enfant → parent : laissées en
  place, elles refuseraient un enfant écrit avant son parent (23503), et le chargement repasse en une transaction
  par connexion. Après le chargement, `add_constraints` saute les tables qui ont déjà une PK (`existing_pks` : la
  reconstruire trierait toute la table), puis repose les FK : le `VALIDATE` relit toute la table enfant, anciennes
  lignes comprises. Si le chargement échoue entre les deux, les tables restent sans FK jusqu'au prochain import.
  Avec `--no-constraints`, rien n'est retiré : des FK déjà posées peuvent alors refuser le chargement. PK et FK
  sont trouvées par type dans `pg_constraint`, pas par nom. (#146)
- **Une table existante garde ses anciennes colonnes.** Avec `IF NOT EXISTS`, un schéma qui a changé n'est pas
  appliqué : le `COPY` liste ses colonnes, donc une colonne absente le fait échouer, une colonne en trop reste `NULL`.
  C'est le cas d'un réimport dans une base créée avant #200 : colonne « key » au lieu de « lang_code » ou « key_id », une table
  `_wide` qui reçoit les clés rares, une ancienne table JSONB devenue split. Rien ne compare les colonnes avant le
  `COPY` : l'import échoue sur l'erreur de PostgreSQL. Documenté dans usage.md (`--drop-existing`).
- **Ce sur quoi la Pass 2 échouerait est vérifié avant le `DROP`.** Avant toute connexion, `check_before_ddl`
  cherche dans le schéma la table racine que la Pass 2 lira (première clé d'un wrapper, sinon `--table`), ouvre le
  fichier d'entrée, refuse `--parallel 0` et crée le dossier `--anomaly-dir` ; le format qu'elle détecte est repris
  par la Pass 2. Sans elle, un snapshot rechargé (`--schema-input`) sous un autre `--table` avec `--drop-existing`
  vidait les tables de l'import précédent puis échouait sur « Root table … not found ». Toute nouvelle étape qui
  touche la base passe après elle, et toute nouvelle cause d'échec de la Pass 2 qui se voit sans la base s'y ajoute.
- **`DROP … CASCADE` emporte aussi les objets de l'utilisateur** qui dépendent des tables (vues, FK d'autres tables).
- **Noms de contraintes à la limite.** Les contraintes s'appellent `pk_<table>` et `fk_<table>_parent`, construits
  par `pk_name` et `fk_name`. `NamingRegistry` limite un nom de table à `PG_TABLE_MAX_IDENT` (53) caractères :
  `fk_` + 53 + `_parent` = 63, exactement la limite de PostgreSQL ; les noms de la cascade passent aussi par cette
  limite (`derived_table_name`, #180). Si un nom dépassait quand même, PostgreSQL le tronquerait (un simple `NOTICE`,
  que json2sql n'affiche pas) et deux contraintes porteraient le même nom (sur OFF, avant #180 :
  `…_nutrients_cluster_0` et `_1`, 42P07). `pk_name` et `fk_name` coupent donc aussi à 63 avec un hash du nom complet
  (#179), en filet. Un nom de **table** de plus de 63 caractères reste coupé par PostgreSQL lui-même.
- **`NOT NULL` seulement sur les colonnes générées.** `build_col_defs` ne l'écrit que si la colonne est `not_null`
  **et** générée (`j2s_…`). Une colonne de données est toujours nullable : une valeur non convertie devient `NULL`
  (voir pass2.md).
- **Une PK qui échoue arrête l'import, une FK qui échoue non.** Une erreur de PK est fatale (doublon de `j2s_id` = bug).
  Une FK qui ne se valide pas devient un `ConstraintWarning` et la contrainte est supprimée : la table reste sans FK.
- **Le compteur de progression des contraintes est calculé à part.** `add_constraints` compte une étape par table
  (PK) plus une par table enfant (FK). Une nouvelle contrainte doit aussi entrer dans ce total, sinon la barre de
  progression de l'IHM finit avant ou après 100 %, sans erreur.
- **Certains avertissements ne vont qu'à stderr.** Ceux de `try_configure_constraints_conn` et les durées de `add_pk`
  passent par `eprintln!` : l'IHM ne les voit pas. Ceux de `pg_tuning.rs` passent aussi par l'IHM.
- **Le marqueur d'abord, le serveur ensuite.** Chaque retour arrière est écrit dans le fichier marqueur
  (`marker_path`, sous verrou dans `set_marker`) **avant** de modifier le serveur, et chaque Pass 2 commence par
  `restore_pending`. Inverser l'ordre laisse le serveur modifié après un `kill -9`.
- **Le retour de l'autovacuum efface un réglage de l'utilisateur.** `generate_autovacuum_sql` remet l'autovacuum par
  `RESET (autovacuum_enabled)`, pas à sa valeur d'avant (limite connue, commentée dans le code).
- **Les requêtes longues passent par `cancel_on_drop`.** Une requête abandonnée sans lui continue côté serveur et
  garde ses verrous. Toute nouvelle requête longue (index, `VACUUM`, `VALIDATE`) doit y passer.
- **Une seule façon d'ouvrir une connexion : `connect`** (TLS rustls, 10 s au plus, `CONNECT_TIMEOUT`). La CLI, le
  chargement, `VACUUM`, l'autovacuum, `open_constraints_conn` (qui règle ensuite sa session), le worker et le bouton de
  test de l'IHM y passent (#149). Un nouvel appel direct à `tokio_postgres::connect` perdrait le délai, le TLS et la
  tâche de fond qui pilote la connexion.
- **TLS : chiffré, certificat vérifié en `verify-*` et en `require` avec `sslrootcert`** (#247, #259). `db::tls` construit les connecteurs
  rustls (fournisseur `ring`, pas d'OpenSSL, ALPN `postgresql` que PostgreSQL 17 exige en `sslnegotiation=direct`).
  `any_cert`, construit une fois, sert `prefer`, `require` sans fichier de CA et le `cancel_query` de `cancel_on_drop` : son vérificateur
  `AcceptAnyCert` accepte tout certificat (comme libpq, pour qu'un serveur local auto-signé marche) mais vérifie les
  signatures de la poignée de main. `checking` sert `verify-ca` / `verify-full` et `require` avec `sslrootcert` (vérifié comme `verify-ca`) : le vérificateur webpki de rustls sur
  les racines `Roots` (fichier PEM, ou magasin du système lu par `rustls-native-certs`, gardé une fois lu, un échec retenté, qui suit
  `SSL_CERT_FILE`) ; `verify-ca` l'enveloppe dans `IgnoreName`, qui n'accepte qu'un nom d'hôte qui ne correspond pas
  (webpki vérifie le nom après la chaîne). Une demande d'annulation ne vérifie pas le certificat, même en
  `verify-full` : elle ne porte que la clé de la requête. `tokio-postgres` ne connaît ni `allow`, ni `verify-*`, ni
  `sslrootcert` : `parse_config` lit `sslmode` et `sslrootcert` (URL, puis `PGSSLMODE` / `PGSSLROOTCERT` via
  `PgEnv`), les retire de l'URL (`url_options`, `without`) et règle lui-même le mode (`tls_mode` : `verify-*` en
  `require` avec vérification ; `sslrootcert=system` n'accepte que `verify-full`, et le donne par défaut, comme libpq
  16). Un `sslrootcert` vide vaut absent ; sans `sslrootcert`, `roots` prend `~/.postgresql/root.crt`, qui doit
  exister. `require` avec un `sslrootcert` donné vérifie comme `verify-ca`, comme libpq ; mais libpq le fait aussi quand
  seul `root.crt` existe : pas json2sql, pour ne pas changer en silence les connexions `require`. L'écran Setup signale
  un chemin de CA relatif, qui dépendrait du dossier de lancement.
  `fit_tls_to_hosts` : `require` sur des sockets Unix seules, sans `hostaddr`, devient `disable` (libpq l'ignore là) ;
  un `hostaddr` sans `host` reçoit son adresse comme `host`, seul nom que `tokio-postgres` passe à TLS ; `require` avec
  `hostaddr` et un répertoire de socket comme `host` est refusé avec la raison. `sslnegotiation=direct` avec `prefer` est
  refusé comme dans libpq (`refuse_weak_direct`). L'IHM et le worker construisent leurs options TLS avec
  `ipc::tls_query` (`sslrootcert` d'un mode verify, `channel_binding=require` si la case est cochée). Vérifié sur un
  PostgreSQL 17 au certificat signé par la CA de `tests/fixtures/tls`.
- **`prefer` réessaie sans TLS** (#247). `tokio-postgres` s'arrête sur l'erreur d'une poignée de main ratée, là où
  libpq réessaie en clair : `connect` fait une seconde tentative (`attempt`) en `disable` après l'échec d'une
  tentative `prefer`, sauf un délai dépassé ou un mauvais mot de passe (28P01 : il repartirait en clair et compterait
  double contre un verrouillage de compte). Les deux tentatives partagent les 10 s de `CONNECT_TIMEOUT` (`connect_within`) ; en `prefer`, la tentative TLS en a
  les 4/5 (8 s, assez pour un serveur lent qui exige TLS), pour qu'une poignée de main bloquée laisse le temps
  d'essayer en clair. `allow` (dans l'URL ou `PGSSLMODE`) est lu comme `prefer`. `url_options` découpe l'URL comme `tokio-postgres`
  (`uri_options` : identifiants jusqu'au premier `@`, clés et valeurs décodées, la dernière valeur gagne ; `kv_pairs` et
  `kv_unescape` : guillemets, `\`, blancs Unicode), pour qu'aucun caractère d'un mot de passe (`?`, `&`, `=`, `'`,
  espace) ne cache une option ni n'en invente une. L'IHM et le worker écrivent toujours `sslmode` dans l'URL. Sans elle, un serveur qui marchait en clair avant #247 (TLS 1.1 ou moins,
  clé RSA de moins de 2048 bits, que rustls refuse) ne répondrait plus. Les deux causes sont dans le message.
- **Les erreurs de connexion gardent leur cause** : `describe` ajoute à « db error » ou « error performing TLS
  handshake » le message du serveur (`pg_detail`) ou la raison de rustls, que `tokio-postgres` garde dans `source`.
- **`generate_ddl_preview` porte `#[allow(dead_code)]`** : le binaire `json2sql` compile ce module sans l'IHM qui
  l'appelle. Ne pas le supprimer.
- **Les tests PostgreSQL passent au vert sans base.** Sans `TEST_DATABASE_URL`, ils affichent `[SKIP]`. Les tests
  `tc_*` démarrent un PostgreSQL dans Docker.

## 4. Points d'extension

Les fonctions `generate_*` de `ddl.rs` sont pures (du texte SQL, sans base) : chaque changement de DDL commence par
un test unitaire dans `ddl.rs`, comme ceux qui existent.

**Renommer une contrainte, ou en ajouter une.** Les noms `pk_<table>` et `fk_<table>_parent` viennent de `pk_name`
et `fk_name`, la colonne parente de `parent_fk_column` (repli sur `j2s_parent_id`, #147). À faire à la main :

- [ ] `generate_add_pk_sql`, `generate_add_fk_sql`, `generate_validate_fk_sql` ;
- [ ] la suppression de la FK non validée dans `drop_unvalidated_fk` ;
- [ ] pour une nouvelle requête : l'ajouter aussi à l'aperçu `generate_ddl_preview` et au dry-run `print_dry_run_ddl`,
  qui ne recopient pas le SQL mais listent les requêtes ;
- [ ] pour une nouvelle contrainte : sa phase dans `add_constraints`, son compte dans le total de progression,
  fatale ou en `ConstraintWarning` ;
- [ ] passer le nom par `truncate_to_pg_limit`, comme `pk_name` ;
- [ ] un test PostgreSQL (`tc_nested_fk.rs` pose les PK et FK sur un vrai serveur).

**Nouveau réglage temporaire du serveur.** Suivre `raise_max_wal_size` :

- [ ] lire la valeur actuelle, et ne rien faire si elle convient déjà ;
- [ ] écrire le retour arrière dans le marqueur **avant** de changer le serveur (`record_then_raise`), sous une clé
  qui identifie le serveur ou la base, sans mot de passe ;
- [ ] l'appliquer au démarrage dans `restore_pending`, et à la fin dans `run_interruptible`, quel que soit le
  résultat ; puis retirer l'entrée du marqueur (`forget_restore`) ;
- [ ] un manque de droits donne un avertissement, jamais une erreur ;
- [ ] un test dans `tc_pg_tuning.rs`, y compris l'import interrompu.

**Nouveau type PostgreSQL**, côté base : son rendu dans `PgType::as_sql` (le compilateur le signale), une ligne dans
le tableau du § 1 (le test le vérifie), et `parse_pg_type` s'il doit être accepté dans un override TOML (le
compilateur ne le signale pas).

## 5. Vérifier

```bash
cargo test --lib db::
cargo test --test guides_consistency
cargo test --features integration-tests --test tc_pg_tuning --test tc_nested_fk
TEST_DATABASE_URL=postgres://user:pass@localhost/testdb cargo test --test integration_schema
```

Les tests `tc_*` démarrent un PostgreSQL dans Docker (testcontainers) : il faut Docker, pas `TEST_DATABASE_URL`.

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées ; chacune a son issue.

1. ~~**Docs décalées**~~ Réglé par #151 : architecture.md (fonctions de #68, autovacuum après les contraintes),
   modules.md (`ddl.rs`, `connection.rs`, ligne `pg_tuning.rs`).
