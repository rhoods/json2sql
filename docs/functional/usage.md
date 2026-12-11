# json2sql — Utilisation

## Installation

```bash
cargo build --release
# Binaire : ./target/release/json2sql
```

Variable d'environnement : `DATABASE_URL` est lue automatiquement si `--db-url` est absent.

**TLS.** Le chiffrement suit le `sslmode` de l'URL (`?sslmode=...`, #247) : `prefer` (le défaut) chiffre si le serveur le propose et, comme libpq, réessaie sans chiffrement si la tentative chiffrée échoue (sauf après un mauvais mot de passe, qui repartirait en clair), `require` exige le chiffrement, `disable` ne chiffre jamais ; `allow` vaut `prefer`. Comme dans libpq, `prefer` et `require` ne vérifient pas le certificat du serveur : la connexion est chiffrée, mais un intermédiaire qui se ferait passer pour le serveur ne serait pas détecté. `verify-ca` vérifie que le certificat est signé par une autorité de confiance, `verify-full` vérifie aussi qu'il est fait pour ce nom d'hôte : seul `verify-full` protège contre un intermédiaire (#259). Les autorités viennent de `sslrootcert` : un fichier PEM (celui que l'hébergeur fournit), ou `system` pour celles du système (alors seul `verify-full` est accepté, comme dans libpq 16) ; sans `sslrootcert` (ou s'il est vide), `~/.postgresql/root.crt`, qui doit exister. Avec SCRAM, `channel_binding=require` empêche aussi un faux serveur de terminer la connexion, même sans vérifier le certificat. Comme dans libpq, `require` avec un `sslrootcert` donné (URL ou `PGSSLROOTCERT`) vérifie comme `verify-ca` : une CA donnée n'est jamais ignorée, et un fichier absent est une erreur. Différence voulue avec libpq : le seul fait que `~/.postgresql/root.crt` existe ne fait pas passer `require` en `verify-ca`, pour ne pas changer en silence les connexions `require` : demander `verify-full` pour retrouver la vérification. `sslnegotiation=direct` (PostgreSQL 17) demande `sslmode=require`. Sans `sslmode` (ou `sslrootcert`) dans l'URL, la variable d'environnement `PGSSLMODE` (ou `PGSSLROOTCERT`) le donne, comme pour `psql` ; les autres variables `PG*` ne sont pas lues. Sur une socket Unix, `sslmode` est ignoré, comme dans libpq. Un serveur qui n'accepte que les connexions chiffrées (hébergeur managé, `hostssl` seul) demande `?sslmode=require` ; un PostgreSQL local à certificat auto-signé marche comme avant. Dans l'IHM, le choix « SSL mode » de l'écran Setup donne ce `sslmode` ; en `verify-ca` / `verify-full`, le champ « CA certificate » donne `sslrootcert` (fichier ou `system`), et la case « Require channel binding » ajoute `channel_binding=require`.

**Coût du chiffrement.** Avec `prefer`, un PostgreSQL local qui a `ssl = on` (le réglage des paquets Debian et Ubuntu) reçoit un import chiffré. Mesuré le 2026-12-04 sur les 20 000 premières lignes d'OpenFoodFacts, PostgreSQL 16 en conteneur : 79 et 85 s chiffré, 71 et 79 s en clair, soit quelques pour cent, dans le bruit de la mesure. Sur un serveur d'analyse local, `?sslmode=disable` évite ce coût.

## Formats d'entrée

Le format est détecté automatiquement :

| Contenu | Interprétation |
|---|---|
| `[ {...}, {...} ]` | Tableau JSON : un objet = une ligne de la table racine |
| `{...}` puis `{...}` … | NDJSON : **un objet par ligne** (les objets indentés sur plusieurs lignes ne sont pas supportés) |
| `{"produits": [...], "magasins": [...]}` | Conteneur : chaque clé devient une table racine. **Toutes** les valeurs sont des tableaux d'objets (ou vides) |
| `{"type": "FeatureCollection", "bbox": [...], "features": [...]}` | Enveloppe : **un seul** tableau d'objets à côté d'autres valeurs. Le tableau est lu en flux : ses objets sont les lignes de la table racine, nommée par `--table` (ou le nom du fichier), pas par la clé, pour que deux fichiers GeoJSON ne se retrouvent pas dans une même table `features`. Les autres clés (`type`, `bbox`, `crs`, `count`…) ne sont pas importées, et un avertissement les nomme (#83). C'est le premier élément qui dit si un tableau est un tableau d'objets |
| `{...}` seul (même indenté), sans tableau d'objets | Un seul enregistrement, tableaux de scalaires compris (`{"id": 1, "tags": ["a"]}`) |

Un objet qui contient **plusieurs** tableaux d'objets à côté d'autres valeurs (ex. `{"meta": 1, "foods": [...], "shops": [...]}`) est **refusé** car ambigu : on ne sait pas lequel porte les lignes. Pour importer un tel objet, ou une enveloppe, comme **un seul** enregistrement, l'entourer de crochets : `[ {...} ]`. Attention : un fichier qui ne contient qu'un enregistrement (un fichier JSON Lines d'une seule ligne compris) et qui a un tableau d'objets est lu comme une enveloppe, ses autres champs laissés de côté avec l'avertissement ; les crochets le lisent comme un enregistrement.

---

## Sous-commandes

json2sql propose deux modes :

| Commande | Usage |
|---|---|
| *(défaut)* | Import complet : inférence de schéma + chargement dans PostgreSQL |
| `inspect` | Exploration rapide : inférence brute sur un échantillon, sans base de données |

---

## Sous-commande `inspect`

Inspecte les N premiers objets d'un fichier JSON/NDJSON et affiche le schéma inféré brut — sans stratégies de fusion, sans garde-fous de colonnes, sans connexion à une base de données.

**Utilité :** comprendre la structure d'un fichier trop volumineux pour être ouvert, ou diagnostiquer pourquoi json2sql ne détecte pas une architecture particulière.

```bash
# Inspecter les 500 premiers objets (défaut)
json2sql inspect mon_fichier.json

# Limiter à 100 objets pour un aperçu immédiat
json2sql inspect mon_fichier.json --limit 100

# Écrire le schéma dans un fichier (stderr garde les messages de progression)
json2sql inspect mon_fichier.json --limit 200 --output schema.txt

# Extraire l'échantillon JSON dans un fichier NDJSON
json2sql inspect mon_fichier.json --limit 200 --sample-output extrait.ndjson

# Les deux en même temps
json2sql inspect mon_fichier.json --limit 200 --output schema.txt --sample-output extrait.ndjson

# Spécifier un nom de table racine
json2sql inspect mon_fichier.json --limit 200 --table commandes

# Ajuster le seuil TEXT/VARCHAR
json2sql inspect mon_fichier.json --limit 500 --text-threshold 512
```

### Paramètres de `inspect`

| Paramètre | Défaut | Description |
|---|---|---|
| `FILE` | *(requis)* | Fichier JSON ou NDJSON à inspecter |
| `--limit` | 500 | Nombre maximum d'objets racines à scanner |
| `--table` | dérivé du nom de fichier | Nom de la table racine |
| `--text-threshold` | 256 | Longueur max avant TEXT (sinon VARCHAR) |
| `--output` | stdout | Écrit le schéma inféré dans ce fichier |
| `--sample-output` | aucun | Écrit les objets scannés en NDJSON dans ce fichier |

### Exemple de sortie

```
Inspecting 'products.jsonl' (limit: 200 objects)...

Scanned 200 object(s) → 3 table(s) detected

┌─ products (6 columns)
│  id                             INTEGER
│  name                           VARCHAR(64)
│  price                          DOUBLE PRECISION
│  available                      BOOLEAN
│  category                       VARCHAR(32)
│  tags                           TEXT[]

...

⚠ 1 column(s) with mixed types detected (re-run with --schema-report for details)
```

Un tableau de scalaires apparaît comme une colonne tableau de sa table (`tags TEXT[]`), pas comme une table.

### Workflow typique

```bash
# 1. Explorer la structure générale
json2sql inspect fichier.json --limit 50

# 2. Élargir et extraire un échantillon réutilisable
json2sql inspect fichier.json --limit 2000 --sample-output sample.ndjson

# 3. Tester l'import sur l'échantillon avant de lancer sur le fichier complet
json2sql --input sample.ndjson --db-url $DATABASE_URL --dry-run

# 4. Lancer l'import complet
json2sql --input fichier.json --db-url $DATABASE_URL
```

---

## Exemples rapides (mode import)

```bash
# Import basique
json2sql --input data.json --db-url postgres://user:pass@localhost/mydb

# Depuis stdin
cat data.jsonl | json2sql --db-url $DATABASE_URL --table my_root

# Afficher le DDL sans toucher la base
json2sql --input data.json --dry-run --schema staging

# Rapport de types par colonne (validation avant import)
json2sql --input data.json --dry-run --schema-report
json2sql --input data.json --dry-run --schema-report-output stats.txt

# Import complet avec options
json2sql \
  --input data.jsonl \
  --db-url $DATABASE_URL \
  --schema staging \
  --table my_root \
  --drop-existing \
  --transaction \
  --anomaly-output anomalies.json \
  --anomaly-format json \
  --max-anomaly-rate 0.01 \
  --text-threshold 512
```

---

## Tableaux de scalaires

Un tableau de scalaires n'est jamais une table : c'est une colonne tableau de la table qui le contient (`TEXT[]`, `INTEGER[]`, `DOUBLE PRECISION[]`…). Le type des éléments suit les règles d'une colonne ordinaire, sauf pour les chaînes : un tableau de chaînes est toujours `TEXT[]`, jamais `VARCHAR(n)[]` (#87).

| JSON | Cellule |
|---|---|
| `"tags": ["rust", "sql"]` | `{rust,sql}` |
| `"tags": []` | `{}` (tableau vide) |
| `tags` absent, ou `"tags": null` | `NULL` |
| `"tags": "bio"` (champ tantôt scalaire, tantôt tableau) | `{bio}` : une seule colonne tableau, la valeur scalaire y est un tableau à un élément ; le type des éléments est élargi si besoin (entier + texte → texte) |
| `"coordinates": [[0, 0], [1, 0]]` (tableaux imbriqués) | colonne `JSONB[]` dès qu'un élément du champ est un tableau, même si d'autres lignes y mettent des nombres ou des chaînes : chaque élément garde son JSON, et `to_jsonb(coordinates)` redonne le tableau d'origine (`[[0, 0], [1, 0]]`) |

Requêtes, sur l'import de [`examples/products.jsonl`](../../examples/products.jsonl) :

```sql
-- les produits qui ont un tag donné
SELECT name FROM products WHERE 'chocolate' = ANY(tags);

-- contenance et intersection : la colonne est un TEXT[], un littéral ARRAY[...] suffit
SELECT name FROM products WHERE tags @> ARRAY['biscuit'];
SELECT name FROM products WHERE tags && ARRAY['spread', 'biscuit'];

-- une ligne par élément, avec sa position
SELECT p.name, t.tag, t.pos
FROM products p, unnest(p.tags) WITH ORDINALITY AS t(tag, pos)
ORDER BY p.name, t.pos;

-- nombre d'éléments et premier élément
SELECT name, cardinality(tags) AS n, tags[1] AS premier FROM products;
```

**Ordre.** L'ordre d'un tableau de scalaires est l'index dans la colonne. `unnest(...) WITH ORDINALITY` redonne la position que `j2s_order` donnait aux anciennes tables de jonction, avec un décalage : elle commence à **1**, alors que `j2s_order` (toujours présent pour les tableaux d'objets) commence à 0.

**Anomalies.** Un élément qui ne peut pas être stocké (valeur qui n'a pas le type des éléments, octet nul dans un texte, chaîne plus longue que le `VARCHAR(n)` d'une colonne typée à la main dans le TOML…) devient `NULL` dans le tableau, et l'import continue. La cellule compte pour **une seule** anomalie, même si plusieurs éléments sont fautifs : le rapport donne la colonne (le tableau) et le premier élément fautif.

> **Changement (#87).** Un tableau de chaînes est créé en `TEXT[]` au lieu de `VARCHAR(n)[]`, ce qui permet d'écrire `tags @> ARRAY['x']` sans cast. Un élément objet y est gardé sous forme de JSON texte au lieu de devenir une anomalie pour dépassement de longueur, sauf s'il a sa table enfant : il n'est alors écrit que dans cette table, et sa place dans le tableau vaut `NULL` (`[{"name": "a"}, "b"]` donne `{NULL,b}` et une ligne `name = a`, `j2s_order = 0`, #279). Un snapshot de schéma déjà enregistré (`--schema-input`) garde ses anciens types : relancer la Pass 1 pour obtenir `TEXT[]`. Dans une base existante, une table déjà créée garde son type sans `--drop-existing`.

> **Changement (#276, #277, #278).** Sous une table fusionnée (fusion sibling), une clé imbriquée présente sous une seule sœur a maintenant sa table : `{"gcf_001": {"NC_001": {"is_circular": false}}, "gcf_002": {"NC_002": {…}}, …}` écrit `key = gcf_001` dans `t_genomes` et `key = NC_001`, `is_circular` dans `t_genomes_key` ; sur OFF, les langues `no` et `sl` rejoignent `off_images_selected_key`. Ces valeurs disparaissaient sans trace. La table `{table}_key` regroupe les clés de même forme : une clé de forme différente garde sa table au lieu d'empêcher la fusion des autres, et une seconde forme a sa propre table `{table}_key_2`. Un sous-objet qu'aucune table ne reçoit encore laisse une anomalie sur la table fusionnée : un import qui passait avec `--max-anomaly-rate` peut donc échouer là où il perdait des valeurs en silence.

> **Changement (#200).** `--rare-threshold` n'existe plus : les clés rares d'une table coupée par le split vont dans la table clé/valeur au lieu d'être jetées. Un script qui passe encore l'option échoue (`unexpected argument '--rare-threshold' found`, code de sortie 2), comme `--suggest-groups` (devenu `--suggest`) et `--disable-strategy pivot` ou `structured_pivot`. La stratégie TOML `normalize_dynamic_keys` est ignorée avec un avertissement (la fusion `sibling` fait le même travail), et la colonne clé d'une fusion `sibling` s'appelle toujours `key` (`j2s_key` si un champ s'appelle déjà `key`) : les requêtes sur `lang_code` ou `key_id` sont à reprendre.

> **Changement (#267).** Les stratégies portent des noms qui disent ce qu'elles font. Les pivots s'appellent maintenant des unpivots, comme l'`UNPIVOT` de SQL : ils changent des colonnes en lignes.
>
> - **Tables créées en base :** la table compagnon `{table}_pivot` devient `{table}_unpivot`. Une base importée avant garde ses tables `_pivot` : un nouvel import ne les supprime pas, puisqu'elles ne sont plus dans le schéma. Supprimez-les à la main, et changez le nom dans vos requêtes. Un snapshot enregistré avant qui contient déjà ses tables `_pivot` garde leurs noms.
> - **CLI :** `--no-suffix-grids` (puis `--no-suffix-pivots`) devient `--no-suffix-unpivots`, `--no-numbered-pivots` devient `--no-numbered-unpivots` (l'ancien nom échoue en proposant le nouveau) et `--disable-strategy sibling` devient `--no-sibling-merge` (l'ancienne option échoue avec un message qui donne la nouvelle).
> - **TOML :** `strategy = "pivot"` s'écrit `strategy = "unpivot"` et `numbered_pivot = false` s'écrit `numbered_unpivot = false` ; les anciens noms sont encore lus. `strategy = "structured_pivot"`, qui ne faisait rien à côté de `suffix_columns`, est ignorée avec un avertissement. `[group.*] strategy = "keyed_pivot"` s'écrit `sibling_merge` (l'ancien nom est encore lu).
> - **Snapshots et journaux :** `Pivot` devient `Unpivot`, `StructuredPivot` (puis `SuffixPivot`) `SuffixUnpivot`, `SiblingCollapse` `SiblingMerge` et `SiblingCollapseMulti` `SiblingMergeByShape`. Un snapshot enregistré avant se charge toujours.
> - **IHM :** le bouton Pivot devient Unpivot. Le projet enregistre `suffix_unpivots` au lieu de `suffix_grids` (puis `suffix_pivots`), et `numbered_unpivots` au lieu de `numbered_pivots` ; un projet enregistré avant garde ses réglages.

> **Changement.** L'option `--array-as-pg-array` et la case « Arrays as PG arrays » de l'IHM n'existent plus : ce comportement est le seul. Un script qui passe encore l'option échoue (`error: unexpected argument '--array-as-pg-array' found`, code de sortie 2). Un snapshot de schéma ancien qui contient des tables de jonction est refusé avec un message qui demande de relancer la Pass 1 ; un snapshot fait avec l'option est accepté tel quel.

---

## Référence des paramètres CLI

### Paramètres principaux

| Paramètre | Défaut | Description |
|---|---|---|
| `--input` | stdin | Fichier JSON/NDJSON à importer |
| `--db-url` | `DATABASE_URL` | URL de connexion PostgreSQL |
| `--schema` | `public` | Schéma PostgreSQL cible |
| `--table` | dérivé du nom de fichier | Nom de la table racine |
| `--dry-run` | false | Affiche le DDL sans se connecter |
| `--drop-existing` | false | Supprime les tables existantes avant création. Sans elle, une table qui existe déjà garde son ancien schéma (`CREATE TABLE IF NOT EXISTS`) : un réimport dans une base créée par une version d'avant #200 échoue au chargement sur les tables qui changent de forme (colonne `key` au lieu de `lang_code` ou `key_id`, table `_wide` qui reçoit les clés rares, table JSONB devenue split). Passer `--drop-existing`, ou importer dans un autre `--schema`. Rien n'est supprimé si la table racine est introuvable dans le schéma (voir `--schema-input`), si le fichier d'entrée est illisible, si `--parallel` vaut 0 ou si le dossier `--anomaly-dir` ne peut pas être créé |
| `--schema-config` | aucun | Fichier TOML de surcharges manuelles |
| `--schema-output` | aucun | Sauvegarde le schéma de la Pass 1 (JSON), **avant** le TOML et le split (#200) : rechargé par `--schema-input`, il se relance avec un autre TOML et voit toutes les clés. Il ne garde donc plus les surcharges du TOML : repasser `--schema-config` au rechargement |
| `--schema-input` | aucun | Charge un schéma sauvegardé et saute la Pass 1. `--table` doit nommer la table racine du snapshot (celle de l'import qui l'a écrit), sauf pour un fichier enveloppe (`{"clé": [...]}`) dont la racine est la première clé : sinon l'import échoue sur « Root table … not found » avant de toucher la base, même avec `--drop-existing` |
| `--suggest` | aucun | Ancien nom : `--suggest-groups` (#200), qui échoue au lancement en proposant `--suggest`. Au lieu d'importer, propose un découpage de toutes les tables larges en tables 1:1 thématiques, et la grille de suffixes que forment leurs noms : écrit le TOML `column_groups` (une section par table qui a un groupe ou une grille), avec la grille **en commentaire** (`# suffix_columns = [...]`, ou `# prefix_columns = [...]` pour une grille à l'envers, sous `[table]` : enlever le `#` l'applique ; le rapport nomme les suffixes alternatifs écartés, voir [strategies.md](strategies.md#grille-de-suffixes-suffix_columns--des-clés-à-suffixes-en-lignes-typées)), dans le fichier donné et affiche le rapport (Markdown) sur la sortie standard. Une table est éligible si sa stratégie est `Columns`, `AutoSplit` ou `SiblingMerge` (table fusionnée, #238) et qu'elle a au moins 20 colonnes de données. Les propositions suivent la règle des groupes automatiques (#152) : la même vue (les clés présentes dans au moins `--group-floor` des lignes, comme à l'import), le même échantillon de la Pass 1 (le fichier n'est pas relu : quelques secondes depuis un snapshot), les grilles confirmées appliquées d'abord ; le TOML proposé donne donc les groupes que l'import appliquerait. Une table qui a plus de 2000 clés au-dessus du plancher n'est pas proposée (avertissement) ; une table que le TOML a déjà découpée non plus ; les colonnes sans groupe restent dans la table d'origine, qui garde le lien avec les tables enfants issues des objets. Aucune base n'est nécessaire ; incompatible avec `--dry-run`. `--limit 0` éteint les signaux de données ; un autre `--limit` n'y change rien depuis #152 (il ne borne que la Pass 2). Un groupe dont la table existerait déjà (un objet imbriqué `nutrition` donne déjà la table `{table}_nutrition`) est proposé avec le suffixe `_cols` (`nutrition_cols`, puis `nutrition_cols_2` si ce nom est pris aussi), pour que le TOML s'applique tel quel. Les listes numérotées que l'échantillon confirme (#264) sont sorties d'abord, comme à l'import, et listées dans une section « Numbered unpivots » du rapport ; une table que cela laisse sous 20 colonnes n'est plus proposée, et le rapport n'a alors que cette section. Une grille que l'échantillon confirme (#243) est marquée « applied before the groups » dans le rapport, et son `suffix_columns` reste commenté : elle s'applique seule, sauf avec `--no-suffix-unpivots`. Les colonnes d'un groupe sont listées par ordre de nom. Les tableaux de scalaires (`*_tags`…) sont des colonnes de la table analysée, comme les autres. Le TOML se réutilise tel quel avec `--schema-config` (clé `column_groups`, voir plus bas). Incompatible avec `--group-columns` |
| `--no-numbered-unpivots` | désactivé | Ancien nom : `--no-numbered-pivots` (#267). Garde les listes numérotées en colonnes (#264). Par défaut, une famille d'au moins 8 colonnes dont les noms ne diffèrent que par un rang qui se suit à partir de 0 ou 1 (`strIngredient1..20`) sort de sa table vers une table de lignes `{table}_{nom}`, une ligne par rang rempli (`j2s_order` = le rang), quand l'échantillon de la Pass 1 confirme que les rangs remplis viennent d'abord. Les familles remplies ensemble rang par rang (`strMeasure1..20`) partagent cette table. Des nombres qui sont des valeurs (`POP1950..POP2050`) restent des colonnes. `numbered_unpivot = false`, ou une clé `suffix_columns`, `prefix_columns`, `strategy` ou `column_groups`, dans la section d'une table du TOML garde ses colonnes. S'applique avant les grilles et les groupes. Voir [strategies.md](strategies.md#liste-numérotée--des-colonnes-numérotées-en-lignes) |
| `--no-suffix-unpivots` | désactivé | Anciens noms : `--no-suffix-grids`, puis `--no-suffix-pivots` (#267). Laisse les grilles de suffixes proposées par `--suggest` seulement (#243). Par défaut, la grille d'une table enfant large (au moins 20 colonnes) est appliquée avant les groupes quand l'échantillon de la Pass 1 la confirme : au moins deux suffixes remplis ensemble, portés par au moins trois noms, et 30 % des clés de la table ; et ce que la grille laisse dans la table ne doit pas en faire une table large (au plus `--wide-column-threshold` colonnes), car la table d'une grille n'est plus coupée par le split. Une table que le split dépivoterait (valeurs d'un seul type) reçoit aussi sa grille (#249). Une section du TOML avec `suffix_columns`, `prefix_columns`, `strategy` ou ses propres `column_groups` l'emporte. Voir [strategies.md](strategies.md#grille-de-suffixes-suffix_columns--des-clés-à-suffixes-en-lignes-typées) |
| `--no-group-columns` | désactivé | Coupe les groupes de colonnes automatiques, actifs par défaut depuis #238 (voir « Groupes automatiques » plus bas) : les tables larges ne passent plus que par le split |
| `--group-columns` | — | Accepté pour les scripts d'avant #238, sans effet : les groupes sont actifs par défaut. Incompatible avec `--suggest` et `--no-group-columns` |
| `--embedding-model` | aucun | Avec `--suggest` : dossier d'un modèle d'embeddings statiques (Model2Vec à tokenizer WordPiece, par exemple `potion-base-8M` : `model.safetensors` et `tokenizer.json`). Pour chaque colonne laissée dans une table, le rapport donne les deux groupes dont le centre est le plus proche de son nom, avec un score (cosinus). C'est une indication : rien n'est déplacé ni fusionné sur ce signal. Le modèle est fourni par l'utilisateur, json2sql ne le télécharge jamais ; un tokenizer d'un autre type (le modèle multilingue est de type Unigram) est refusé avec un message clair |

### Paramètres d'inférence

| Paramètre | Défaut | Description |
|---|---|---|
| `--text-threshold` | 256 | Longueur max avant TEXT (sinon VARCHAR) |
| `--wide-column-threshold` | 15 | Seuil de détection des tables larges, compté en colonnes **scalaires** : les colonnes tableau ne comptent pas. Une table plus large et creuse passe par le split ([strategies.md](strategies.md#le-split--les-tables-larges-et-creuses)). `0` coupe la détection |
| `--stable-threshold` | 0.10 | Part des lignes où une clé doit apparaître pour compter comme stable, et rester une colonne quand le split coupe la table. Vaut pour toutes les tables larges, racine et enfants (avant #200 : la racine seule) |
| `--group-floor` | 0.01 | Part des lignes où une clé doit apparaître pour que les groupes de colonnes automatiques puissent la prendre (#238) : au-dessus, une clé d'une table large peut rejoindre une table de groupe ; en dessous, elle va dans le `_wide`. Supérieur à 0 et au plus `--stable-threshold`. Sur OFF complet : 268 clés de la racine au lieu des 188 stables, 201 de `nutriments` au lieu de 72 |
| `--sibling-threshold` | 2 | Nb min de tables sœurs pour fusion |
| `--sibling-jaccard` | 0.8 | Similarité min des colonnes sœurs |
| `--depth-limit` | aucun | Avertissement si imbrication dépasse N niveaux |
| `--workers` | 1 | Threads de la Pass 1 (inférence parallèle) |
| `--no-sibling-merge` | désactivé | Coupe la fusion sibling (#267 ; avant : `--disable-strategy sibling`) : les objets sous les clés d'un même parent (`images.front`, `images.back`…) gardent une table chacun, au lieu d'une table avec une colonne `key` (ou d'une table par forme, quand ils n'ont pas tous les mêmes colonnes). Voir `--sibling-threshold` et `--sibling-jaccard`. Le split des tables larges est toujours appliqué ; `strategy = "jsonb"` dans le TOML garde une table entière en JSONB |
| `--disable-strategy` | — | Retirée (#267) : échoue au lancement avec un message qui renvoie à `--no-sibling-merge` |

### Paramètres de chargement

| Paramètre | Défaut | Description |
|---|---|---|
| `--parallel` | 1 | Workers de la Pass 2 (parse + formatage COPY), connexions COPY du flusher et connexions pour l'ajout des contraintes |
| `--no-constraints` | false | N'ajoute pas les PK/FK en fin d'import |
| `--tune-wal` | false | Relève `max_wal_size` à 16 GB pendant la Pass 2 (moins de checkpoints), puis remet l'ancienne valeur. Réglage global au serveur : il faut un rôle superuser, sinon il est ignoré avec un warning |
| `--batch-size` | 100 000 | ⚠️ Sans effet depuis le pipeline diskless (accepté pour compatibilité) |
| `--transaction` | false | ⚠️ Sans effet actuellement (accepté mais non câblé) |
| `--limit` | aucun | Arrête le dispatch Pass 2 après N objets racines. Pass 1 tourne toujours sur le fichier complet. `0` = créer les tables sans lignes. |

**Serveur d'analyse local : `wal_level = minimal`** (#75, #77). Les tables enfants sont chargées en `COPY FREEZE` dans la transaction qui les vide. Avec `wal_level = minimal`, la table racine l'est aussi, et PostgreSQL n'écrit aucune de ces tables dans le WAL. Sur OpenFoodFacts 70 GB, l'import passe de 64 min (`replica`) à 39 min, et le WAL de 64,6 à 0,2 GiB. json2sql affiche un avertissement quand le serveur n'est pas réglé ainsi, mais ne change jamais ce réglage, qui demande un redémarrage :

```sql
ALTER SYSTEM SET wal_level = 'minimal';
ALTER SYSTEM SET max_wal_senders = 0;
-- puis redémarrer PostgreSQL
```

`max_wal_senders = 0`, `archive_mode = off` et, à partir de PG 17, `summarize_wal = off` sont obligatoires avec `minimal`, sinon PostgreSQL refuse de démarrer. À réserver à une base locale d'analyse : la réplication, la restauration à un instant donné (PITR) et `pg_basebackup` ne fonctionnent plus. Pour revenir en arrière : `ALTER SYSTEM RESET wal_level; ALTER SYSTEM RESET max_wal_senders;`, puis redémarrer.

**Sur disque dur** (mesuré le 2026-11-06, #200). OpenFoodFacts 70 GB (4,4 M produits), PostgreSQL 16 en conteneur (`wal_level = minimal`, `shared_buffers = 2GB`), données de la base et fichier source sur le même disque à plateaux, `--parallel 8 --workers 8` : import complet, contraintes comprises, en **2 h 27** (2 h 42 avant #200), dont 8 min de Pass 1. Le disque est saturé du début à la fin ; le `VACUUM (ANALYZE)` des grandes tables et leurs contraintes en prennent la plus grosse part (plus d'une heure pour la seule racine avant #200). Sur SSD, voir les chiffres ci-dessus.

### Paramètres d'anomalies

| Paramètre | Défaut | Description |
|---|---|---|
| `--anomaly-dir` | aucun | Dossier des fichiers NDJSON d'anomalies par table. Chaque import écrit dans son propre sous-dossier `<dir>/<AAAA-MM-JJ_HHMMSS>/` (heure UTC), créé seulement s'il y a des anomalies ; le résumé de fin donne ce sous-dossier. Chaque ligne : `table`, `column`, `row_id`, `expected_type`, `actual_value` (200 caractères au plus), `actual_value_len`, `actual_type`, et `values`, le nombre de valeurs du JSON que l'anomalie représente (1 pour un scalaire, toutes celles d'un objet laissé de côté) |
| `--anomaly-output` | stdout | Fichier du rapport de synthèse des anomalies |
| `--anomaly-format` | json | Format du rapport (`json` ou `csv`) |
| `--max-anomaly-rate` | aucun | Taux max acceptable (0.0–1.0) ; abort si dépassé. Le taux se calcule sur toutes les lignes écrites, toutes tables confondues : les éléments d'un tableau de scalaires ne sont plus des lignes (ils l'étaient dans les anciennes tables de jonction), donc à données égales le taux est plus élevé qu'avant |

### Paramètres de rapport de schéma

| Paramètre | Défaut | Description |
|---|---|---|
| `--schema-report` | false | Affiche le rapport de colonnes sur stderr |
| `--schema-report-output` | stderr | Fichier pour le rapport de colonnes |

---

## Config TOML (`--schema-config`)

Le fichier TOML permet de forcer des stratégies de stockage ou des types de colonnes que l'inférence automatique ne peut pas deviner.

L'IHM lit le même fichier (Setup > Schema config, #217) et l'applique comme la CLI, après la Pass 1 ou le chargement
d'un snapshot et avant le split. Dans l'IHM, ce TOML est le fichier du projet : voir « Le projet dans l'IHM » plus bas,
et l'encadré « TOML ou snapshot » de [strategies.md](strategies.md).

### Format général

```toml
snapshot = "pass1.json"     # la Pass 1 du projet, relative au dossier du TOML (facultatif, voir plus bas)

[nom_table]
strategy = "jsonb"          # jsonb | unpivot | columns | flatten | skip

[nom_table_nutrients]
suffix_columns = ["_100g", "_unit", "_serving"]   # la grille de suffixes (proposée par --suggest, ou appliquée seule, #243)

[nom_table_recettes]
numbered_unpivot = false        # garder strIngredient1..20 en colonnes (par défaut : une table de lignes, #264)

[nom_table_child]
ma_colonne = "INTEGER"      # forcer un type, à plat dans la section de la table : INTEGER | BIGINT | TEXT | VARCHAR(N) | etc.
strategy = "flatten"        # remonter cet objet dans sa table parente
prefix = "child_"           # préfixe des colonnes remontées (flatten)
max_depth = 1               # profondeur remontée (flatten)
```

Ces types sont scalaires : une surcharge de type sur une colonne tableau est ignorée avec un avertissement, la colonne reste un tableau. Un type s'écrit à plat dans `[nom_table]` : une section `[nom_table.columns]` ou une valeur qui n'est pas une chaîne (`age = 5`) ne change rien et donne un avertissement `unknown type`.

**Noms réservés.** Dans une section de table, `strategy`, `suffix_columns`, `prefix_columns`, `id_column`, `prefix`, `max_depth` et `column_groups` sont des clés de configuration : une colonne qui porte un de ces noms ne peut pas être typée. Une table nommée `group` ou `snapshot` ne peut pas être configurée (`[group.*]` décrit les fusions de tables sœurs, `snapshot` le chemin du snapshot).

### Garder la Pass 1 à côté du TOML (`snapshot`)

La clé `snapshot`, en tête du fichier, nomme un snapshot de la Pass 1 (`--schema-output`). Un chemin relatif part du
dossier du TOML : le TOML et son snapshot se déplacent ensemble.

- Si le fichier existe, `--schema-config` le lit au lieu de relancer la Pass 1 ; sinon la Pass 1 tourne, avec un
  message. La CLI ne l'écrit jamais : `--schema-output` le crée. `--schema-input` passe avant la clé.
- Le snapshot garde la taille et la date du JSON lu par la Pass 1. Rechargé avec un autre fichier, il donne un
  avertissement (`WARNING: the snapshot was made from …`) et l'import continue : relancer la Pass 1 si le fichier a
  vraiment changé. Le chemin n'est pas comparé, pour qu'un dossier déplacé ne prévienne pas.
- Une table nommée `snapshot` ne peut pas être configurée (comme `group`).

### Le projet dans l'IHM

Dans l'IHM, un projet est un dossier à son nom : le TOML (les règles et les choix) et `pass1.json` (la Pass 1), que
nomme sa clé `snapshot` (#217).

```
openfoodfacts-products/
  openfoodfacts-products.toml   les stratégies
  openfoodfacts-products-2.toml une variante (Save as…), qui partage la même Pass 1
  pass1.json                    la Pass 1
```

- **Choix** : les boutons de l'écran Strategy (Unpivot, Jsonb, Skip, Reset) et les cases des groupes de colonnes
  écrivent dans le TOML, en gardant ses commentaires ; le schéma affiché est recalculé à chaque clic, hors de l'affichage (environ
  0,7 s sur OpenFoodFacts complet) ; un badge « Recomputing… » le signale, et « Start Import » attend la fin. Une table que le TOML retire (Skip, absorbée par son parent) reste dans la liste, avec son
  badge, pour revenir sur le choix. Une table de groupe ou une table que le découpage crée (`…_wide`) se règle depuis
  sa table d'origine : son panneau le rappelle, sans boutons.
- **Enregistrer** (écran Strategy) : « Save » réécrit le TOML ouvert, sans boîte de dialogue. Sans TOML ouvert, il
  crée le projet : on choisit un dossier et un nom (celui du fichier source par défaut), et l'IHM crée le dossier
  `nom/` avec `nom.toml` dedans ; un projet de ce nom déjà là est refusé (à ouvrir plutôt). « Save as… » enregistre
  les choix dans un autre TOML, une variante : dans le même dossier, elle partage `pass1.json`. `pass1.json` n'est
  écrit que s'il manque ou ne contient pas la Pass 1 en mémoire (nouvelle analyse, snapshot chargé d'ailleurs) : sinon
  seul le TOML change. Tant qu'un choix n'est pas enregistré, « Start Import » est désactivé. Recharger un snapshot (Setup > Schema snapshot) abandonne les choix non enregistrés :
  le TOML revient tel qu'il est sur le disque (vide sans fichier).
- **Ouvrir** : charger un TOML (Setup > Schema config) charge aussi son `pass1.json`, sans Pass 1 ; sans ce fichier,
  « Start Analysis » lance la Pass 1. Un projet ouvert sans fichier source reprend celui de sa Pass 1.
- **Fichier source** : si le JSON n'est plus celui de la Pass 1 (taille ou date), ou si un autre fichier est choisi,
  un bandeau prévient dans Setup et Strategy ; le TOML reste, « Start Analysis » relit le fichier.
- **Ancien snapshot** : un snapshot enregistré par l'IHM avant #217 se charge encore (Load) : ses choix passent dans
  le TOML (à enregistrer), et un bandeau rappelle qu'il est déjà coupé.

### Découper une table en groupes de colonnes (`column_groups`)

La clé `column_groups` d'une table range des colonnes dans des tables filles 1:1, une par groupe. C'est le format que produit `--suggest` ; les noms de colonnes sont ceux de PostgreSQL.

```toml
[openfoodfacts.column_groups]
nutrition = ["nutrition_data", "nutrition_data_per", "nutrition_grades"]
packaging = ["packaging_materials_tags", "packaging_recycling_tags", "packaging_shapes_tags"]
```

- La table du groupe s'appelle `{table}_{groupe}` (53 octets au plus, un hash si c'est plus long). Elle reprend l'identifiant de la table d'origine (`j2s_id`) et une clé étrangère vers elle ; la table d'origine garde les colonnes qui ne sont dans aucun groupe, ainsi que ses autres tables enfants.
- Les groupes sont appliqués après les surcharges de types, de stratégie et `flatten`, dans l'ordre alphabétique de leurs noms, et **avant** le split : un groupe peut prendre des clés que le split aurait envoyées en clé/valeur, et une table de groupe encore large et creuse passe à son tour par le split.
- `column_groups = "auto"` demande les groupes automatiques sur cette table seulement, même avec
  `--no-group-columns`. Une table qui a ses propres groupes, ou `column_groups = {}`, n'en reçoit pas.
- Un groupe est ignoré, avec un avertissement, si une colonne est inconnue, générée par json2sql (`j2s_*`), déjà dans un autre groupe, si le groupe a moins de 3 colonnes ou si le nom de table qu'il aurait existe déjà. Une table dont la stratégie n'est ni `columns` ni `AutoSplit`, ou dont toutes les colonnes partiraient, n'est pas découpée.
- À l'import, la table d'un groupe reçoit une ligne par objet de la table d'origine qui a au moins une valeur dans les colonnes du groupe. Une valeur est tout sauf `null`, `""`, `[]` et `{}` (la règle de `--suggest`). La ligne reprend le `j2s_id` de la ligne d'origine : `LEFT JOIN {table}_{groupe} USING (j2s_id)` redonne la table de départ. Quand toutes les colonnes d'un groupe sont vides, il n'y a pas de ligne et la jointure rend ces colonnes à `NULL`, y compris celles qui contenaient `""` ou `[]`. `--dry-run` affiche le DDL.
- Une valeur de groupe qui ne rentre pas dans le type de sa colonne est une anomalie de la table du groupe (fichier d'anomalies au nom de cette table) ; chaque ligne de groupe écrite compte dans le taux de `--max-anomaly-rate`, au même titre que les lignes des autres tables.
- Le snapshot de `--schema-output` est écrit avant le TOML : il ne contient pas les groupes, qu'on réapplique en repassant `--schema-config` avec `--schema-input`. Un snapshot qui contient des groupes est écrit en version 3 : un json2sql plus ancien le refuse.

#### Groupes automatiques (actifs par défaut, #91, #238)

json2sql trouve les groupes dans les noms des colonnes, confirmés par les données : c'est la stratégie par défaut des tables larges depuis #238. `--no-group-columns` (CLI) ou la case de Setup (IHM) la coupe.

- **Quelles tables** : chaque table large (stratégie effective `Columns`, `AutoSplit` ou `SiblingMerge` : une table fusionnée garde sa colonne `key` et lit ses signaux sous chacun de ses objets sœurs ; au moins 20 colonnes de données) reçoit les groupes que ses noms confirment : une famille de colonnes qui partagent leur premier mot (`allergens`, `allergens_from_user`, `allergens_tags`…), d'au moins 3 colonnes. Une fusion de plusieurs familles (`nutrition_*` et `nutriscore_*`) n'est appliquée que si les données la confirment (voir plus bas) ; sinon `--suggest` la montre « à confirmer ». Une table enfant aux valeurs d'un seul type (devises, langues : les clés sont des données) reste un unpivot et ne reçoit pas de groupe.
- **Quelles clés** : celles présentes dans au moins `--group-floor` des lignes (1 % par défaut), 2 000 au plus. Les plus rares vont dans le `_wide` de la table, comme avant. Une table qui en aurait plus de 2 000 n'est pas groupée (avertissement `too many keys`) : le split seul la coupe.
- **Ordre** : après la Pass 1 (ou le chargement du snapshot), le TOML et les choix Unpivot/Jsonb/Skip, les listes numérotées que l'échantillon confirme (#264, voir `--no-numbered-unpivots`), les grilles de suffixes que l'échantillon confirme (#243, voir `--no-suffix-unpivots`), puis les groupes, sur les clés que la grille laisse, **puis** le split : ce qui reste de la table, et chaque table de groupe encore large et creuse, sont coupés par fréquence. Les clés rares d'un groupe vont dans son propre `{table}_{groupe}_wide` (rattaché à la ligne du groupe), celles du reste dans `{table}_wide`. Un groupe large dont aucune clé n'atteint `--stable-threshold` (une famille de clés dynamiques, `attr_0` … `attr_79`) n'est pas créé : ses clés vont dans `{table}_wide`. `--dry-run` montre le résultat.
- **Le TOML l'emporte** : une table dont la section a une clé `column_groups` garde ceux du TOML, même si tous sont rejetés ; `column_groups = {}` la garde entière. Une table déjà découpée, ou une table de groupe, ne l'est jamais une seconde fois.
- **Snapshot** : le snapshot écrit par `--schema-output` ne contient jamais les groupes automatiques ; ils sont recalculés à chaque chargement (quelques secondes sur OFF), et toujours de la même façon, quel que soit le nombre de workers. Un snapshot écrit avant #238 a son échantillon pris sur les clés stables seulement : ses tables groupées se contentent des noms (avertissement #155).
- **Noms** : `{table}_{mot}`. Si cette table existe déjà (un objet ou un tableau imbriqué du même nom, comme `ingredients`), le groupe devient `{mot}_cols`, puis `{mot}_cols_2`…
- **IHM** : la case « Numbered unpivots » de Setup, cochée par défaut, est l'équivalent du défaut de la CLI pour les listes numérotées (#264) ; décochée, celui de `--no-numbered-unpivots`. La case « Suffix unpivots » de Setup, cochée par défaut, est l'équivalent du défaut de la CLI pour les grilles ; décochée, celui de `--no-suffix-unpivots`. Dans l'écran Strategy, la section « Suffix grid » d'une table montre sa grille (appliquée, proposée et pourquoi, fixée dans le TOML), ses colonnes `_unpivot`, et une case par suffixe : ceux de la grille cochés, ceux écartés (« left out ») décochés ; un champ ajoute un suffixe que la détection n'a pas vu. « Apply » écrit les suffixes cochés dans `suffix_columns`, « Keep as columns » écrit `suffix_columns = []` (pas de grille pour cette table, même confirmée), « Automatic » retire la clé (#199). La case « Column groups » de Setup (Strategy selection), cochée par défaut (comme pour un projet enregistré avant #238 sans ce réglage), est l'équivalent du défaut de la CLI ; décochée, celui de `--no-group-columns`. Toute table découpable reçoit ses groupes. L'écran Strategy garde une case par table, avec l'aperçu des tables de groupe ou la raison de leur absence ; elle écrit dans le TOML du projet (`column_groups = "auto"`, ou `column_groups = {}` pour garder une table entière quand la case de Setup est cochée ; décocher retire aussi des groupes écrits à la main). La règle est la même que celle de la CLI (#217).
- Les avertissements de la stratégie commencent par `group-columns:` (par exemple une table dont toutes les colonnes partiraient n'est pas découpée, ou une table qui a trop de clés au-dessus du plancher).
- **Signaux de données** : chaque Pass 1 garde un échantillon des lignes, au plus 20 000 et 256 Mo, une ligne tous les `taille / 20 000` octets, le même quel que soit le nombre de workers tant que le budget en octets n'est pas atteint (sur un fichier indenté, la Pass 1 parallèle l'atteint plus tôt). Il en tire, pour chaque table large, la présence et les valeurs de ses colonnes, et les range dans le snapshot (champ optionnel `samples`, lu sans erreur par une version antérieure qui l'ignore ; environ 10 Mo de plus sur le snapshot d'OFF). Une table enfant large que le split dépivote (valeurs d'un seul type) est échantillonnée aussi, sur ses clés présentes dans au moins `--group-floor` des lignes : `--suggest` y écarte les fausses grilles de suffixes (#152). Avec ces signaux, la stratégie applique les fusions que les données confirment, comme `--suggest`, sans relire le fichier. Une table dont les colonnes ont changé depuis la Pass 1 (un `flatten` du TOML) ou un snapshot plus ancien se contente des noms : si une fusion restait alors à confirmer, un avertissement le dit, avec la raison (`group-columns: 't': 1 column group(s) that would merge several name families were not created, because the Pass 1 sample cannot be used for this table (…); each family of columns keeps its own group table`, #155). Une table dont il ne reste qu'une partie des colonnes échantillonnées (ce qu'une grille laisse, #199) lit leur part de l'échantillon et n'a pas cet avertissement, et l'aperçu de l'écran Strategy l'indique sous les tables de groupe.
- **Candidats à confirmer** : une colonne laissée dans la table que les données rapprochent nettement d'un groupe (le groupe est rempli avec elle bien plus souvent que la richesse des fiches ne l'explique : lift moyen d'au moins 2, avec 30 % d'avance sur le groupe suivant, sur au moins 1 % des lignes) est signalée, jamais déplacée : dans le rapport `--suggest`, en commentaire sous son groupe dans le TOML (`# might join …, to confirm`), et dans l'aperçu de l'écran Strategy (« might join, to confirm »). Sur OFF complet il y en a 13 (`manufacturing_places`, vitamines et minéraux vers `additives`…), certains discutables : c'est une indication.

### Fusionner des tables sœurs (`[group.*]`)

Une section `[group.<nom>]` remplace plusieurs tables d'objets frères par une seule table `<nom>`, avec une ligne par
objet :

```toml
[group.people_addresses]
strategy = "sibling_merge"               # seule stratégie de groupe (keyed_pivot avant #267, encore lu)
members = ["people_home", "people_work"]
```

- Avec `{"home": {"city": "Paris"}, "work": {"city": "Lyon"}}` dans une ligne de `people`, la table
  `people_addresses` reçoit deux lignes : la colonne `key` donne la clé JSON du membre (`home`, `work`) ; elle s'appelle `j2s_key` si un membre a
  déjà un champ `key`, comme pour une fusion automatique, la clé
  étrangère pointe vers la ligne de `people`, et les autres colonnes sont l'union de celles des membres.

> **Changement (#210).** Cette colonne s'appelait `key_id`. Les requêtes sur `key_id` sont à reprendre, et un réimport
> dans une base existante demande `--drop-existing` (ou un autre `--schema`).
- Les membres sont des noms de tables PostgreSQL. Ce doivent être des objets (pas des tableaux) de la même table
  parente, en stratégie `columns`, sans tables enfants à eux (objet ou tableau imbriqué). Sinon, ou si moins de deux
  membres sont trouvés, la fusion est ignorée avec un avertissement, et les membres restent des tables séparées.
- Sous une table parente en `jsonb` ou `unpivot`, le groupe disparaît avec les autres tables enfants : la table parente
  garde déjà leurs données.
- Ne nommez pas le groupe comme la clé JSON d'un de ses membres (`[group.home]`) : ce membre ne serait pas importé et
  laisserait des anomalies.
- Les groupes sont appliqués après les surcharges de chaque table et avant `column_groups`. L'IHM applique le même TOML
  (Setup > Schema config) ; un snapshot écrit par `--schema-output` est pris avant le TOML et ne garde pas la table
  fusionnée.

### Stratégies disponibles

Exemples de schémas SQL avec et sans chaque stratégie : [strategies.md](strategies.md).

| Stratégie | Résultat |
|---|---|
| `columns` | Une colonne par champ JSON (défaut) |
| `jsonb` | L'objet entier en une colonne JSONB |
| `unpivot` | EAV générique `(parent_id, key, value)` ; `pivot` avant #267, encore lu |
| `suffix_columns = [...]` | La grille de suffixes : les clés à suffixes dans une table `{table}_unpivot` : `(parent_id, name, value, suffixe1, ...)` ; les autres colonnes restent. `suffix_columns = []` garde la table en colonnes, même quand l'échantillon confirme sa grille (#199). Un `_` est ajouté devant un suffixe qui commence par une minuscule ou un chiffre ; `-kcal` ou `Min` (camelCase) sont lus tels quels (#213). L'ancienne ligne `strategy = "structured_pivot"`, qui ne faisait rien, est ignorée avec un avertissement depuis #267 |
| `flatten` | L'objet enfant remonté en colonnes préfixées dans sa table parente (`prefix`, `max_depth`) |
| `skip` | La table n'est pas importée, ni ses tables enfants (et son compagnon `_wide`) ; sa clé ne donne pas d'anomalie sur la table parente. Refusé sur la table racine. Comme Skip dans l'IHM |

### Exemple réel — OpenFoodFacts

```bash
json2sql \
  --input openfoodfacts-products.jsonl \
  --db-url $DATABASE_URL \
  --wide-column-threshold 50 \
  --stable-threshold 0.10 \
  --schema-config openfoodfacts.toml \
  --drop-existing \
  --parallel 4
```

```toml
# openfoodfacts.toml (à créer, non fourni dans le dépôt)

# images: ~2600 tables enfants → stocker tout en JSONB
[openfoodfacts_products_images]
strategy = "jsonb"

# nutriments: pattern calcium_100g / calcium_unit, proposé en commentaire par --suggest
[openfoodfacts_products_nutriments]
suffix_columns = ["_100g", "_serving", "_unit", "_value"]

# ecoscore_extended_data: dépasse la limite 1600 colonnes de PostgreSQL
[openfoodfacts_products_ecoscore_extended_data]
strategy = "jsonb"
```

Résultat : 125 colonnes stables dans la table principale ; toutes les autres clés vont dans `_wide` (EAV), aucune n'est écartée.

---

## Conseils pratiques

**Disque et mémoire** : la Pass 2 n'écrit aucun fichier temporaire, la RAM est bornée (pause des workers au-delà de 512 MiB en attente). Seule exception : une entrée lue sur stdin est d'abord copiée dans `$TMPDIR` (le fichier doit être lu deux fois) — prévoir l'espace correspondant ou passer `--input`.

**Explorer un fichier inconnu** : utiliser `inspect` pour comprendre la structure d'un fichier trop grand à ouvrir, avant tout import :

```bash
json2sql inspect data.json --limit 200
```

**Exploration du schéma avant import** : utiliser `--dry-run --schema-report` pour valider le schéma inféré complet sans connexion à la base :

```bash
json2sql --input data.json --dry-run --schema-report-output schema_report.txt
```

**Taux d'anomalies** : un `--max-anomaly-rate 0.01` (1 %) est une valeur raisonnable pour détecter des données corrompues sans bloquer les petites incohérences attendues.
