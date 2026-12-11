# Contrôles de l'analyse de schéma

Ce document décrit tous les mécanismes de décision appliqués pendant la **Pass 1** (inférence du schéma), dans l'ordre où ils s'exécutent.

---

## 1. Inférence de type par colonne

**Fichier :** `src/schema/type_tracker.rs`

Chaque champ JSON observé dans la Pass 1 alimente un `TypeTracker` qui accumule un histogramme de types. À la fin, le type PostgreSQL définitif est déduit selon des règles de priorité.

### Types inférés

| Valeur JSON | Type inféré |
|---|---|
| `null` | Null |
| `true` / `false` | Boolean |
| Entier dans `[-2^31, 2^31-1]` | Integer |
| Entier hors de cette plage | BigInt |
| Nombre flottant | Float |
| Chaîne UUID (pattern RFC 4122) | Uuid |
| Chaîne date `YYYY-MM-DD` d'un jour qui existe (`2024-13-45` et `2023-02-29` restent des chaînes) | Date |
| Chaîne timestamp : date, `T` ou espace, `HH:MM`, puis secondes, fraction, `Z` ou décalage (`±HH`, `±HHMM`, `±HH:MM`) facultatifs, rien d'autre après | Timestamp |
| Chaîne ≤ `text_threshold` chars | VarChar(N) |
| Chaîne > `text_threshold` chars | Text |
| Objet `{}` | Object (→ table enfant) |
| Tableau `[]` | Array (tableau d'objets → table enfant ; tableau de scalaires → colonne tableau ; tableau dont un élément est un tableau → colonne `JSONB[]`) |

Dans une colonne `TIMESTAMP`, une valeur avec décalage (`±HH`, `±HHMM`, `±HH:MM`) est écrite en heure UTC en Pass 2 : PostgreSQL ignorerait le décalage, et `10:30+02:00` comme `10:30-05:00` vaudraient `10:30` (#194). `Z`, une heure sans fuseau et une date sont écrites telles quelles ; une colonne qui mêle heures sans fuseau et heures avec décalage mêle donc des heures écrites et des heures UTC. Le décalage d'origine n'est pas gardé (un `TIMESTAMPTZ` ne le garderait pas non plus : seul l'instant est stocké).

Un tableau dont au moins un élément est lui-même un tableau (`coordinates` d'un GeoJSON : `[x, y]` pour un point, des tableaux de tableaux pour un polygone) donne une colonne `JSONB[]`, quels que soient les autres éléments : chaque élément y garde son JSON, nombres et chaînes compris (#83). Le type ne dépend donc pas des lignes vues : sans cette règle, un seul point suffisait à typer la colonne en `DOUBLE PRECISION[]`, et chaque polygone devenait `NULL`.

Un tableau qui mêle objets et scalaires (`[{"a":1},"x",2]`) est un tableau d'objets : seuls ses objets ont des lignes dans la table enfant. Ses scalaires n'ont pas de colonne ; la Pass 2 enregistre une anomalie par tableau, avec le premier scalaire comme valeur (#86). Si la table enfant est en stratégie `Jsonb`, chaque scalaire y est gardé comme blob. Si le même champ vaut ailleurs un tableau de scalaires, le parent a aussi une colonne tableau qui garde ces scalaires : pas d'anomalie dans ce cas.

Une clé qui vaut tantôt un objet, tantôt un tableau d'objets donne une table de tableau d'objets (`ObjectArray`, avec `j2s_order`), quel que soit l'ordre des lignes et le nombre de workers de la Pass 1 (#169). En Pass 2, l'objet seul y est écrit comme un tableau d'un élément (`j2s_order` 0). Un snapshot enregistré avant ce correctif peut garder le genre `Object` pour une telle clé : ses tableaux y laissent une anomalie ; relancer la Pass 1 pour les récupérer.

### Règles de résolution (`to_pg_type`)

Le type retenu est le **plus large** parmi ceux observés, pas le plus fréquent, à une exception près : les **chaînes rares**. Si les chaînes JSON représentent moins de 0,1 % des valeurs non nulles de la colonne (`RARE_STRING_RATE`, les `null` ne comptent pas), elles sont ignorées pour le typage, et la Pass 2 les signale comme anomalies (voir plus bas). Les dates, timestamps et UUID comptent comme des chaînes dès qu'ils sont mêlés à autre chose : des chaînes ordinaires, des nombres, des booléens, et, pour les UUID, des dates ou des timestamps, avec lesquels ils n'ont pas de type commun (#116). Mêlés entre eux, dates et timestamps donnent `TIMESTAMP`. La règle ne joue donc que pour une colonne numérique ou booléenne : une colonne `DATE` avec un `"unknown"` rare passe en `VARCHAR`, de même qu'une colonne de dates avec quelques nombres (avant #116, elle devenait `INTEGER` et toutes ses dates passaient en `NULL`). Ordre de priorité :

1. **Des chaînes, au moins 0,1 % des valeurs non nulles** → `VARCHAR(N)` ou `TEXT` (N tient compte de la représentation texte des nombres et des booléens éventuellement mélangés : un `false` tient aussi parmi des chaînes très courtes, #195)
2. Sinon **numérique** : `DOUBLE PRECISION` > `BIGINT` > `INTEGER`
3. Sinon : `BOOLEAN` > `TIMESTAMP` > `DATE` > `UUID`
4. Aucun type observé (que des `null`) → `TEXT`

Exemples : `1000 entiers + 3 chaînes` → `VARCHAR` (0,3 % de chaînes, aucune anomalie, les entiers sont stockés en texte) ; `10 000 flottants + 1 chaîne` → `DOUBLE PRECISION` et 1 anomalie ; `entiers + flottants` → `DOUBLE PRECISION`.

Cas réel : sur OpenFoodFacts, 2 produits sur 4,4 M ont une valeur nutritionnelle en chaîne (`"energy-kcal_100g": "10000000000000000000"`, `"vitamin-c_100g": "9223372036854779904"`). Avant ce seuil, ces deux chaînes faisaient passer en `TEXT` les colonnes `_100g`, `value` et `norm_value` de l'unpivot de suffixes.

### Détection d'anomalie

Une anomalie est détectée en **Pass 2**, quand une valeur ne peut pas être convertie vers le type retenu (`src/pass2/coercer.rs`) : par exemple un booléen dans une colonne `INTEGER` (entiers + booléens → `INTEGER`), une chaîne rare dans une colonne numérique, une chaîne plus longue que le `VARCHAR(N)` inféré, ou, dans une colonne `UUID`, `DATE` ou `TIMESTAMP` (type inféré ou forcé), une chaîne que la Pass 1 ne typerait pas ainsi (`string_invalid_format`, #116 ; avant, le COPY échouait). La valeur est insérée en `NULL` et enregistrée dans le rapport d'anomalies.

### Chaînes qui s'écrivent comme un nombre (#211)

Dans une colonne `INTEGER`, `BIGINT` ou `DOUBLE PRECISION`, une chaîne rare qui s'écrit **sans doute possible** comme un nombre est convertie, à condition de rester **dans l'échelle de la colonne** (`coerce_with_scale`, lecture dans `src/pass2/numeric_string.rs`). Sinon, elle devient `NULL` + anomalie, avec la raison du refus. Avant #211, aucune chaîne n'était convertie : `"30"` devenait `NULL` + anomalie `string`.

**Écritures acceptées** (aucun espace autour, un `-` permis devant, pas de `+`) :

| Écriture | Lue comme | Exemple |
|---|---|---|
| chiffres seuls | entier | `"30"` → 30, `"-0"` → 0 |
| un seul point | décimal, comme en JSON | `"1.36"` → 1,36 ; `"1.234"` → 1,234 |
| une seule virgule | décimale | `"1,36"` → 1,36 ; `"0,500"` → 0,5 |
| point et virgule | le **dernier** est décimal, l'autre groupe les milliers par 3 | `"1.234,56"` et `"1,234.56"` → 1234,56 |
| le même séparateur répété | milliers, par groupes de 3 | `"1.234.567"` et `"1,234,567"` → 1234567 |
| exposant `e`/`E` | seulement sans virgule ni séparateur de milliers | `"1e3"` → 1000, `"2.5E-4"` → 0,00025 |

**Refus**, chacun avec son type d'anomalie :

- `string_ambiguous_separator` : une seule virgule suivie d'exactement 3 chiffres, après 1 à 3 chiffres qui ne commencent pas par 0 (`"1,000"`, `"-1,000"`). On ne peut pas savoir s'il s'agit de mille ou de un. `"0,500"` (un groupe de milliers ne commence pas par 0) et `"1234,567"` (plus de 3 chiffres avant) ne sont pas ambigus. Un seul point suivi de 3 chiffres (`"1.234"`) est lu comme décimal, l'écriture d'un nombre JSON ;
- `string_leading_zero` : une partie entière de plusieurs chiffres qui commence par 0 (`"007"`, `"01234"`, `"00.5"`). C'est sans doute un code (code postal, référence), pas un nombre. `"0"`, `"0.5"` et `"0,25"` passent ;
- `string_number_out_of_scale` : le nombre lu dépasse **10 fois la plus grande valeur absolue** des nombres JSON de la colonne, ou a **plus de décimales** qu'eux (`SCALE_FACTOR`). Cette plus grande valeur compte pour au moins 1 (`SCALE_FLOOR`) : dans une colonne dont les nombres valent tous 0, comme un drapeau 0/1 où la Pass 1 n'a vu que des 0, `"1"` passe, mais pas `"11"`. Par exemple `"30000000000"` dans une colonne qui monte à 120, `"1.3678"` dans une colonne à 2 décimales au plus, `"1.5"` dans une colonne d'entiers. Une lecture qui se tromperait de séparateur (×1000, ÷1000) est le plus souvent arrêtée là ;
- `string` : tout le reste (`"N/A"`, `""`, `" 30"`, `"+5"`, `".5"`, `"5."`, `"NaN"`, `"1,5e3"`, groupes de milliers irréguliers comme `"12,34,567"`, deux séparateurs décimaux comme `"1,234.567,8"`).

Le nombre converti passe ensuite par les mêmes contrôles qu'un nombre JSON : `"3000000000"` dans un `INTEGER` donne `number_out_of_range`. Un entier écrit en chaîne garde tous ses chiffres dans un `BIGINT`, même au-delà de la précision d'un `f64`.

**L'échelle vient de la Pass 1**, qui lit tout le fichier avant la Pass 2 : pour chaque colonne, la plus grande valeur absolue et le plus grand nombre de décimales des **nombres JSON** (`TypeTracker::numeric_scale`, gardée dans `ColumnSchema::numeric_scale`). Les chaînes n'y comptent pas. La place d'une chaîne dans le fichier ne change donc rien : la Pass 2 connaît déjà l'échelle complète. Avec `--limit` sur la Pass 1, l'échelle ne vient que des lignes lues, comme les types.

Les colonnes gardent leur échelle à travers le découpage, les groupes de colonnes et le Flatten (copies de la colonne). Quand des tables sœurs fusionnent (`SiblingMerge`, pivots de la cascade), chaque colonne prend la plus grande valeur absolue et le plus grand nombre de décimales des tables fusionnées (`NumericScale::union`).

**Pas d'échelle, pas de conversion** : la chaîne reste une anomalie `string`, comme avant #211, dans ces cas :

- un **snapshot enregistré avant #211** (`--schema-input`, la clé `snapshot` du TOML, le projet de l'IHM) n'a pas l'échelle : il faut **relancer la Pass 1** pour en profiter ;
- une colonne dont la Pass 1 n'a vu aucun nombre, même si son type est forcé en numérique par surcharge (§ 12) ;
- la colonne `value` d'une ligne de table large (unpivot, compagnon `_wide`), construite à partir des statistiques plutôt que d'une colonne observée ;
- les éléments d'une colonne tableau (`INTEGER[]`, `DOUBLE PRECISION[]`).

Le taux d'anomalie est comparé à `--max-anomaly-rate` pour faire échouer l'import si les données sont trop incohérentes.

Le rapport de schéma (`--schema-report`) signale en `MIXED` les colonnes ayant plusieurs types observés, avec leur histogramme : utile pour repérer en amont les colonnes qui vont basculer en texte.

---

## 2. Longueur des chaînes et seuil text

**Paramètre CLI :** `--text-threshold` (défaut : 256)

Si la longueur maximale observée d'un champ texte dépasse ce seuil, le type passe de `VARCHAR(N)` à `TEXT`. Cela évite des colonnes `VARCHAR(10000)` inefficaces.

---

## 3. Détection des tables larges

**Fichier :** `src/schema/registry.rs`
**Paramètre CLI :** `--wide-column-threshold` (défaut : 15)

Une table est dite **large** si le nombre de ses colonnes **scalaires** (hors colonnes générées `j2s_*` et hors colonnes tableau) dépasse ce seuil. Les colonnes tableau ne comptent pas : elles restent sur la table quelle que soit la stratégie, et ne sont jamais envoyées dans une table EAV. Une fois détectée comme large, plusieurs stratégies peuvent s'appliquer.

---

## 4. Garde ratio_stable (P1)

**Fichier :** `src/schema/finalizer/wide_strategy.rs` — `apply_wide_strategy()`, `stable_ratio()`

Avant d'appliquer une stratégie wide, on vérifie :

```
ratio_stable = fraction des colonnes scalaires présentes dans >= stable_threshold % des lignes
```

Les colonnes tableau, et les champs tantôt scalaires, tantôt tableau, n'entrent pas dans ce ratio.

Si `ratio_stable > 0.5` **et** que la table contient au moins 10 lignes, le schéma est un schéma dense légitime : la stratégie `Columns` est conservée, sans unpivot ni AutoSplit.

Cela permet aux schémas réellement denses (ex. table de métriques avec 200 indicateurs tous remplis) de ne pas être faussement identifiés comme "trop larges".

Une table dense gardée en `Columns` (ou en `AutoSplit`) peut ensuite être découpée en tables 1:1 thématiques : `--suggest` propose les groupes pour les tables d'au moins 20 colonnes de données, et la clé `column_groups` de la config les applique (§12) ; les groupes automatiques, actifs par défaut (#91, #238), appliquent directement ceux que les noms et les données confirment, **avant** le split (§12).

---

## 5. AutoSplit : les clés fréquentes en colonnes, les autres en clé/valeur

**Fichier :** `src/schema/finalizer/wide_strategy.rs` — `apply_autosplit_strategy()`
**Paramètre CLI :** `--stable-threshold` (défaut : 0.10)

S'applique à une table large et creuse (§ 4) : toujours à la **table racine**, dont les lignes sont les enregistrements du fichier et les clés des champs, à une **table fusionnée** (§ 7, #137), et à une **table enfant** dont les valeurs mélangent plusieurs types (§ 8). Chaque clé va dans l'une des deux zones, selon sa fréquence d'apparition :

| Zone | Critère | Destination |
|---|---|---|
| **Stable** | fréquence ≥ `stable_threshold` | colonne dans la table principale |
| **Autre** | fréquence < `stable_threshold`, même une seule ligne | ligne dans la table `{nom}_wide` (EAV : `key`, `value`) |

La table `_wide` est une table EAV synthétique générée automatiquement avec les colonnes `j2s_id`, `j2s_parent_id`, `j2s_order`, `key`, `value`. Elle est liée à la table principale via une clé étrangère.

Les colonnes tableau restent toujours dans la table principale.

**Exemple OpenFoodFacts :** 189 881 clés observées → 125 stables, les 189 756 autres dans `{nom}_wide`.

> Aucune clé n'est écartée (#200) : jusqu'à la version précédente, les clés présentes dans moins de `--rare-threshold` des lignes (0,1 % par défaut) n'étaient pas importées. L'option n'existe plus ; un script qui la passe échoue au lancement.

---

## 5 bis. Listes numérotées : des colonnes numérotées en table de lignes (#264)

Avant les grilles et les groupes, `grouping::auto::apply_confirmed_lists` (sauf `--no-numbered-unpivots`) cherche, dans chaque table encore `Columns` et non fusionnée, les familles de `names::numbered_families` (au moins 8 colonnes, mêmes mots, un numéro). `grouping::numbered::numbered_unpivots` n'en garde une que si trois signaux sont d'accord :

- **le nom** : chaque nom, JSON et PG, n'a qu'un nombre (au plus 4 chiffres), et le reste est le même pour tous (`split_rank` : `strIngredient12` → `strIngredient`, `item_3_name` → `item_name`) ;
- **les nombres** : ils se suivent à partir de 0 ou 1, sans trou ni doublon (`item1` et `item01` sont refusés) ; des années (`POP1950`, `POP1955`) ne passent pas ;
- **le remplissage** (`fills_in_order`), dans l'échantillon de la Pass 1 : parmi les lignes où la famille est en partie remplie (au moins `MIN_EVIDENCE_ROWS`, 10), 95 % ont leurs rangs remplis d'abord. Une famille toujours pleine ou toujours vide ne prouve rien.

La présence de l'échantillon compte une chaîne faite d'espaces comme absente (`sample::has_content`) : TheMealDB met `" "` dans ses mesures inutilisées. Ce changement vaut aussi pour les signaux des groupes de colonnes ; la Pass 2, elle, écrit une valeur `" "` telle quelle.

Deux familles aux mêmes rangs partagent une liste quand elles sont remplies ensemble (`pairs_with`) : parmi les cases (ligne, rang) où l'une est remplie, 90 % ont les deux. Le taux se compte sur tous les rangs à la fois, pour qu'un rang qui diverge ne coupe pas la paire.

`schema::numbered_unpivots::apply_numbered_unpivots` crée alors la table de lignes (`{table}_{nom}`, enfant `ObjectArray` avec `j2s_order` = le rang, une colonne par famille au type élargi de ses membres, `rank_keys`), retire les membres de la table et somme leurs statistiques en une par colonne : le split, qui ne lit que les statistiques, ne les voit plus, et ne les envoie jamais dans `_wide`. La Pass 2 (`write_ranked_rows`) écrit une ligne par rang dont une valeur simple au moins a du contenu (un objet ou un tableau a sa propre table). `split_with_groups` rend un avis `ConfigWarning::NumberedList` par table de lignes, que la CLI affiche en `numbered-unpivots:` et l'IHM avec ses avertissements.

Mesuré sur deux jeux réels : TheMealDB (790 recettes, `strIngredient1..20` et `strMeasure1..20`) donne une table de 8 152 lignes, les rangs remplis dans l'ordre pour 778 et 773 lignes sur 778, et les deux familles remplies ensemble à 99,6 % ; Natural Earth (lieux, `POP1950..POP2050`) garde ses colonnes. Le snapshot garde la Pass 1 et son échantillon : la liste est sortie de nouveau à chaque relecture (`--schema-input`), comme les grilles. Limites : une table sans échantillon (moins de 20 colonnes de données, ou sous un tableau d'objets) n'est jamais dépivotée ; une colonne issue d'un `flatten` n'entre dans aucune famille.

## 6. Grille de suffixes (SuffixUnpivot) : proposée, appliquée seule quand les données la confirment

**Fichier :** `src/schema/suffix_detector.rs`

Les colonnes d'une table large peuvent suivre un pattern `{base}_{suffixe}` (ex. `calcium_100g`, `calcium_unit`, `calcium_serving`). Depuis #200, la grille n'est plus appliquée seule : les noms trouvent une grille dans n'importe quel domaine, absurde parfois (`user_id`, `created_at`, `user_name`). `--suggest` la cherche (algorithme ci-dessous) dans chaque table d'au moins 20 colonnes de données et l'écrit en commentaire (`# suffix_columns = [...]` sous `[table]`) ; `suffix_columns` du TOML l'applique, avant le split.

Une grille à l'envers (`prefix_columns`) n'est jamais appliquée seule, seulement proposée (#250) : sur OFF, le seul cas hors racine, `owner_fields` (`product_name_fr`, `generic_name_nl`… vers des horodatages), est une table dont les clés sont des données, que l'unpivot range bien.

Depuis #243, les données tranchent : une grille que l'échantillon de la Pass 1 confirme s'applique seule, avant les groupes de colonnes (`grouping::auto::apply_confirmed_grids`, sauf `--no-suffix-unpivots`). Confirmée veut dire : sans ses suffixes alternatifs (jamais remplis avec le suffixe le plus rempli, `split_alternatives`), au moins deux suffixes, et au moins trois bases qui en portent deux ou plus (`CheckedGrid::confirm_repeated`, `MIN_REPEATED_BASES`), toujours 30 % des clés ; et les colonnes que la grille laisse ne font pas une table large (`wide_rest`, au plus `--wide-column-threshold` : la table d'identité d'une grille n'est plus coupée, #249). Une grille confirmée mais refusée garde son motif (`CheckedGrid::refused`, #269) : `--suggest` écrit « Suffix grid confirmed by the sample, not applied (it would leave 26 columns, more than --wide-column-threshold (15)) », ou « (--no-suffix-unpivots) », et l'IHM dit la même chose ; « to confirm » ne sert plus qu'aux grilles que l'échantillon ne confirme pas. La décision est unique pour l'import et `--suggest` (`grouping::auto::grid_decisions`), lue sur `sample_view` : une table que le split dépivote (valeurs d'un seul type) reçoit aussi sa grille, cherchée sur ses clés au plancher (`keys_read`, #249). Mesuré sur trois jeux : OFF `nutriments` passe (12 aspects, 2 275 bases : une table `_unpivot` au lieu de 30 groupes) ; les `forks_url`, `tags_url` des événements GitHub (un seul suffixe par base) et la grille partielle d'OWID COVID (`_per_million`, `_smoothed_per_million` : deux bases seulement) ne passent pas. Elle passe par `apply_config`, comme le TOML : même refus à la racine (#172), mêmes noms. Une table sans échantillon, ou dont la section du TOML a `suffix_columns`, `prefix_columns`, `strategy` ou ses propres `column_groups`, garde la grille proposée seulement.

Appliquée, la table n'est pas vidée : seules les clés de la grille (clés suffixées et clés nues qui en sont les bases) partent dans un compagnon `{table}_unpivot` (`unique_companion_name`), une ligne par base. La table garde son nom, ses scalaires hors grille, ses colonnes PG array et ses vraies tables filles ; elle prend `AutoSplit` avec les clés de la grille en `medium_keys` et le compagnon en `wide_table_name`, comme le split Unpivot (§ 8). En Pass 2, `write_autosplit_rows` voit que le compagnon est un `SuffixUnpivot` et regroupe les clés par base (#163).

### Algorithme

1. Seules les clés scalaires comptent (ni objet, ni tableau, ni colonne PG array)
2. Candidats : tous les découpages `(base, suffixe)` sur `_` (`split_points`) ; un suffixe est retenu s'il a au moins 3 bases distinctes (`MIN_BASES`). Si `_` ne donne aucune grille, la détection recommence avec aussi `-` et les frontières camelCase (une majuscule après une minuscule ou un chiffre, #213) : une table qui a une grille sur `_` ne change pas. `GridSide::base_of` ne coupe une clé sur un suffixe camelCase qu'à une frontière (`tempMin`, pas `ADMin`), en Pass 1 comme en Pass 2
3. Chaque clé va au suffixe le plus long qui la termine ; un suffixe qui retombe sous 3 bases, ou sous 30 % de toutes les bases, est retiré et l'attribution recommence, jusqu'à ce que plus rien ne bouge
4. La grille doit couvrir au moins 30 % des colonnes scalaires de la table (`SUFFIX_MIN_COVERAGE`)
5. Construction d'un `SuffixSchema` (noms de colonnes : `suffix_col_name`, sans `_` ni `-`, en minuscules ; deux parties du même nom reçoivent `_2`, `dedupe_col_names`) : chaque colonne de suffixe est l'élargissement (`widen_pg_types`) des types de ses clés (une clé qui ne vaut que `null` ne compte pas), `value` d'après les clés nues seules ; pas de colonne `value` sans clé nue

> **Limite.** L'élargissement se fait colonne par colonne. Une colonne de suffixe très creuse avec une chaîne (par exemple 3 valeurs, dont 1 chaîne : 33 %) reste en `VARCHAR`, et toute la colonne de l'unpivot passe en `TEXT`. Les unions de tables sœurs (`wide_strategies.rs`) suivent la même règle.

Le TOML l'applique avec `suffix_columns = ["_100g", "_unit"]` (`strategy = "structured_pivot"`, qui ne faisait rien, est ignorée avec un avertissement depuis #267). L'override passe par `apply_suffix_unpivot_split`, avant le split : une table large et creuse qui a une grille garde ses colonnes de suffixes ; le rejouer sur un snapshot qui a déjà le compagnon ne change rien. Les colonnes de suffixe sont typées d'après les types déjà résolus des clés : un `VARCHAR(n)` garde sa longueur, avec la marge de 20 % (#117) ; les colonnes tableau PG et `JSONB` restent sur la table d'identité.

---

## 7. Détection de tables sœurs (SiblingMerge)

**Fichier :** `src/schema/cascading/` — `finalize_cascading()` (détection par vagues dans `cascading/detection/`, détails dans [finalisation.md](../guides/finalisation.md))
**Paramètres CLI :** `--sibling-threshold` (défaut : 2), `--sibling-jaccard` (défaut : 0.8)

Quand une table parent a ≥ `sibling_threshold` tables enfants directes avec des colonnes similaires (similarité de Jaccard ≥ `sibling_jaccard`), ces tables sœurs sont fusionnées. Deux types d'enfants sont détectés :

- **Object** : chaque clé JSON est un objet (`"fr": {...}, "en": {...}`)
- **ObjectArray** : chaque clé JSON est un tableau d'objets (`"fr": [{...}, {...}], "en": [{...}]`)

### Conditions d'éligibilité

- En général, la table parent n'a pas de colonne de données propre (toutes ses données sont dans les enfants) ; des clés numériques font exception (`should_skip_parent`, `cascading/detection/wave0.rs`)
- Les tables enfants ont des structures suffisamment proches (similarité de Jaccard ≥ seuil, calculée sans les tables de routage)

### Résultat

Les tables sœurs sont supprimées. La table parent devient une table **`SiblingMerge`**, une ligne par sœur, avec :

- Une colonne clé `key`, quelle que soit la forme des clés (`j2s_key` si un champ des sœurs s'appelle déjà `key`)
- L'union des colonnes de données des sœurs : un champ absent d'une sœur vaut `NULL` sur sa ligne (l'union peut être vide si les sœurs sont des conteneurs purs)
- Pour les ObjectArray : une colonne `j2s_order BIGINT` pour conserver l'ordre des éléments

Il n'y a pas de colonne JSONB de l'objet brut : les objets imbriqués sous les sœurs passent par les vagues suivantes de la cascade ([finalisation.md](../guides/finalisation.md)).

Quand les clés sont pour partie numériques et pour partie du texte, aux objets différents, le parent devient `SiblingMergeByShape` : deux tables pivot, une par forme de clé.

### Table fusionnée large (#137)

Une table fusionnée peut être large : l'union des colonnes de ses sœurs. Le split des tables larges (§ 3 à 5) la traite comme une autre, sur les statistiques de ses tables d'origine additionnées : la cascade les note dans `merged_from`, et ses lignes sont celles de ces tables (une par sœur). Une table `SiblingMerge` large et creuse est coupée par fréquence seulement : elle garde sa stratégie, sa colonne clé et ses clés fréquentes ; les autres vont dans `{nom}_wide` (EAV : `key`, `value`), une ligne par clé rare et par ligne fusionnée. Les tables synthétiques que les vagues suivantes créent pour les objets imbriqués sous les sœurs (`Columns`) sont coupées de la même façon. Un snapshot d'avant #137 n'a pas `merged_from` : ses tables fusionnées restent entières.

### Conteneurs purs

Quand les tables sœurs sont elles-mêmes des conteneurs purs (ex. `genome → contig → is_circular`, où `contig` n'a pas de champ scalaire direct), l'union des colonnes est vide : la table fusionnée ne garde que la clé, et la structure imbriquée passe par les vagues suivantes de la cascade. Une clé imbriquée présente sous une seule sœur (`NC_001` sous `gcf_001` seulement) est rattachée à la table fusionnée par une route ; la vague 0 bis fusionne ensuite celles qui ont la même forme (`{table}_key` : `key = NC_001`, `is_circular` ; une seconde forme donne `{table}_key_2`), et une clé qui ne ressemble à aucune autre garde sa table, #276.

### Types de clés détectés (`KeyShape`)

La forme des clés ne change pas le nom de la colonne clé (#200) : elle sert aux journaux et à la coupure des clés
numériques et texte en deux tables.

| Forme | Exemple |
|---|---|
| Numeric | `0`, `1`, `2` |
| IsoLang | `fr`, `en`, `de` |
| Slug | `en:organic`, `fr:bio` |
| Mixed | mélange |

---

## 8. Stratégies wide alternatives (Unpivot, Jsonb)

**Fichier :** `src/schema/wide_strategies.rs` — `suggest_wide_strategy()`

Une table enfant large et creuse, sans grille `suffix_columns` dans le TOML (§ 6), est coupée selon les types de ses valeurs :

| Stratégie | Critère | Stockage |
|---|---|---|
| **Unpivot** | toutes les valeurs d'un seul type : les clés sont des données (devises, langues…) | toutes les clés dans le compagnon `{nom}_unpivot` (EAV : `key`, `value`) |
| **AutoSplit** | types mélangés : les clés sont des champs | clés fréquentes en colonnes, les autres dans `{nom}_wide` (§ 5) |

JSONB n'est plus choisi automatiquement (#200), sauf au-delà de 1 600 colonnes ; il se demande dans le TOML (`strategy = "jsonb"`), comme `unpivot`.

---

## 9. Sanitisation des noms d'identifiants

**Fichier :** `src/schema/naming.rs`

Tous les noms de tables et colonnes issus des clés JSON sont sanitisés avant utilisation :

1. Mise en minuscules
2. Remplacement des caractères non-alphanumériques par `_`
3. Élimination des `_` consécutifs
4. Préfixe `c_` si le nom commence par un chiffre
5. **Longueur** :
   - un nom de **table** tient en 53 octets (`PG_TABLE_MAX_IDENT`), pour que les noms qui en dérivent (`pk_…`, `fk_…_parent`, `j2s_…_id`) restent sous la limite de 63 octets de PostgreSQL. Un nom trop long perd d'abord les premiers segments de son chemin JSON (`openfoodfacts_products_ecoscore_extended_data_impact_likeliest_recipe` → `ecoscore_extended_data_impact_likeliest_recipe`) ; en dernier recours, il garde le parent direct et la feuille, coupés, suivis d'un hash 7 hex. Les tables dérivées d'une autre (`_unpivot`, `_key`, table fusionnée de la cascade…) suivent la même règle (`derived_table_name`, #180) ; une table de groupe de colonnes est coupée à 53 octets avec un hash (`group_table_name`) ;
   - un nom de **colonne** tient en 63 octets : au-delà, ses derniers caractères sont remplacés par `_` + un hash 7 hex du nom d'origine. Les noms de contraintes `pk_…` et `fk_…_parent` suivent la même règle (#179).
6. **Détection de collision** : si plusieurs clés JSON produisent le même identifiant SQL (deux chemins pour un nom de table, deux champs pour un nom de colonne), un suffixe de hash les départage

Les noms tronqués et les collisions résolues sont rapportés dans les logs en avertissement.

---

## 10. Déduplication des tables

**Fichier :** `src/schema/finalizer/orchestrator.rs` — `dedup_and_sort()`, après la cascade

Après la construction de toutes les `TableSchema`, une déduplication par nom PG est appliquée. Si deux chemins JSON différents produisent le même nom de table (cas rare de collision non détectée par le registre de nommage), seule la première occurrence est conservée. Les tables pivot de la cascade n'y arrivent plus en double : avant #136, deux parents longs pouvaient tirer le même nom de pivot, et la seconde table était retirée ici avec ses lignes ; la finalisation les départage désormais à leur création ([finalisation.md](../guides/finalisation.md) § 3).

---

## 11. Passe d'exclusion des tables absorbées

**Fichier :** `src/schema/finalizer/guard.rs` — `exclude_absorbed_children()`

Les stratégies **Unpivot**, **Jsonb**, **SuffixUnpivot** et **SiblingMerge** absorbent leurs tables enfants (les données sont inline). Une table à grille de suffixes n'est pas concernée : elle prend `AutoSplit`, et seul son compagnon `_unpivot` est en `SuffixUnpivot` (#163). La fonction `exclude_absorbed_children` supprime toutes les tables enfants (et leurs descendants) dont le parent a une stratégie absorbante.

`AutoSplit` n'absorbe **pas** ses enfants : les tables enfants (ex. `_nutriments`, `_ingredients`) restent indépendantes. Le compagnon `_wide` d'une table `SiblingMerge` coupée (§ 7) est gardé avec elle (#137).

Cette passe est exécutée **deux fois** :
1. Dans `apply_overrides_complete()` (`src/schema/config.rs`) — après les stratégies définies manuellement dans le TOML
2. Dans `SchemaFinalizer::split()` — après le split des tables larges et la garde des 1600 colonnes

---

## 12. Surcharges manuelles (TOML de config)

**Fichier :** `src/schema/config.rs`
**Paramètre CLI :** `--schema-config <fichier.toml>`

Le fichier TOML permet de forcer des décisions que l'inférence automatique ne peut pas prendre :

```toml
[nom_table]
strategy = "jsonb"          # forcer une stratégie
# strategy = "unpivot"
# strategy = "columns"
# strategy = "flatten"
# strategy = "skip"         # la table et ses enfants ne sont pas importés (comme Skip dans l'IHM)
suffix_columns = ["_100g", "_unit"]  # la grille de suffixes (proposée par --suggest)
ma_colonne = "INTEGER"      # forcer un type de colonne, à plat dans la section de la table
```

Une section `[nom_table.columns]`, ou une valeur qui n'est pas une chaîne, ne change rien et donne un avertissement (`ConfigWarning::UnknownType`, #131).

Les types forçables sont scalaires : une surcharge sur une colonne tableau est ignorée avec un avertissement. Forcer un type numérique sur une colonne de chaînes n'est pas une conversion : chaque chaîne devient `NULL` + anomalie (§ 1).

Les surcharges sont appliquées après la Pass 1 et la sauvegarde du snapshot, **avant** le split des tables larges (#200), et suivies d'une nouvelle passe d'exclusion. Une table que le TOML règle (`strategy`, y compris `columns`) n'est pas coupée par le split. `skip` passe en dernier,
après `flatten`, par la même cascade que le Skip de l'IHM (`remove_skipped`). Une clé `snapshot` en tête du fichier
nomme la Pass 1 à relire (relative au dossier du TOML, lecture seule).

### Groupes de colonnes (`column_groups`, #78)

**Fichier :** `src/schema/column_groups.rs` (application), `src/pass2/insert.rs` (écriture)

```toml
[nom_table.column_groups]
nutrition = ["energie", "graisses", "sucres"]
```

Une table à stratégie `Columns`, `AutoSplit` ou `SiblingMerge` (table fusionnée, une ligne par objet sœur ; sa colonne `key` reste sur la table, #238) range chaque groupe dans une table fille 1:1 `{table}_{groupe}` (53 octets au plus, hash au-delà). Le groupe est appliqué après les types, la stratégie et `flatten`, dans l'ordre alphabétique des noms. La table fille est un enfant `Object` : `j2s_id` (clé primaire), clé étrangère vers le parent, puis les colonnes déplacées dans l'ordre du parent, avec leurs `flatten_sources`. Le parent garde les autres colonnes, ses autres tables enfants et la liste de ses tables de groupe (`TableSchema.column_groups`).

Un groupe est ignoré avec un avertissement (`ConfigWarning::ColumnGroup*`) pour une colonne inconnue, générée ou déjà dans un autre groupe, un groupe de moins de 3 colonnes, un nom de table déjà pris ou un parent qui n'aurait plus de colonne de données. Réappliquer la même config ne change rien ; une table de groupe existante avec d'autres colonnes est une erreur. Un snapshot qui contient des groupes est écrit en version 3 (`load` accepte 2 et 3).

**Groupes automatiques (#91, actifs par défaut depuis #238).** Après la sauvegarde du snapshot, le TOML, les overrides de l'IHM et les grilles confirmées (§ 6, #243), et **avant** le split, `grouping::auto::split_with_groups` propose les groupes de chaque table éligible sur la vue des groupes (`registry::group_view` : le split décidé au vrai seuil, chaque table coupée gardant ses clés au-dessus de `--group-floor`, 1 %), retire un groupe large dont aucune clé n'est stable (il ne serait qu'un `_wide`), applique les autres au schéma d'avant le split par le même chemin qu'une config, puis lance le split : le reste de chaque table et chaque table de groupe encore large et creuse sont coupés par fréquence, chacun avec son `_wide` (`{table}_{groupe}_wide` pour un groupe). `--no-group-columns` les coupe. Sans signaux de données (pas d'échantillon de la Pass 1, colonnes changées depuis), une fusion qui restait à confirmer donne l'avertissement `ColumnGroupFusionUnconfirmed`, avec la raison (#155). Elle saute les tables déjà découpées (relancer la proposition sur le reste d'une table donnerait d'autres groupes : les seuils des noms dépendent des colonnes de la table), les tables de groupe (la Pass 2 ne remplit que les groupes d'une table écrite depuis son objet) et les tables dont le TOML a une clé `column_groups`. Les colonnes sont triées par nom avant la proposition, si bien que le résultat ne dépend pas de l'ordre des colonnes (#90). Le snapshot n'en contient jamais le résultat, seulement les tables cochées dans l'IHM (`SchemaSnapshot.group_columns`).

**Signaux de données depuis le snapshot (#91, phase 2).** Pendant la Pass 1, le thread de lecture garde un échantillon borné et déterministe des lignes racine (`pass1/row_sample.rs`) ; après la finalisation, `grouping::suggest::samples_of_rows` en tire la présence et les valeurs de chaque table éligible, colonnes triées par nom, lignes analysées une à une, et les range dans `Pass1Result.samples` puis dans le snapshot. La stratégie construit les `DataSignals` d'une table depuis cet échantillon si ses colonnes sont celles du Pass 1 : la règle des deux signaux confirme alors les fusions de familles, comme `--suggest`. Les colonnes laissées dans la table qu'un lift ajusté par richesse rapproche d'un groupe sont des candidats (`TableProposal.attachments`), affichés et jamais appliqués : sur OFF, la co-présence (φ) ne rattachait rien, les colonnes orphelines étant rares.

**Pass 2.** `insert_object` écrit la ligne du parent, puis, pour chaque table de groupe, une ligne dont `j2s_id` et la clé étrangère valent l'id de la ligne du parent. La ligne n'est écrite que si une colonne du groupe a une valeur (`is_present` : ni `null`, ni `""`, ni `[]`, ni `{}`) ; chaque ligne écrite compte dans le taux d'anomalies. Les enfants ordinaires restent rattachés à la ligne d'origine. Cela vaut pour la racine, un enfant objet et les éléments d'un tableau d'objets.

---

## 13. Rapport de statistiques du schéma

**Fichier :** `src/schema/stats.rs`
**Paramètre CLI :** `--schema-report`, `--schema-report-output <fichier>`

Après la construction du schéma, un rapport peut être généré listant toutes les colonnes avec leur type PostgreSQL inféré, leur taux de nullité, et le marqueur `MIXED` si plusieurs types JSON ont été observés pour la même colonne.
