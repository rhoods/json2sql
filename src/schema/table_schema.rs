//! Core domain types for the finalized schema produced by Pass 1.
//!
//! The two central types are [`TableSchema`] (one SQL table and its materialization strategy)
//! and [`ColumnSchema`] (one column with inferred `PostgreSQL` type). Both are serialized to the
//! inspect JSON written between Pass 1 and Pass 2.
//!
//! ## `InferredStrategy` and `UserOverride`
//!
//! Each [`TableSchema`] carries an [`InferredStrategy`] that determines how Pass 2 materializes
//! the table in `PostgreSQL`. The strategy is inferred by `finalize()` at the end of Pass 1.
//! The user can override it through the IHM via [`UserOverride`] before running Pass 2.
//!
//! | Strategy | Kind | When used | Output shape |
//! |---|---|---|---|
//! | `Columns` | inferred | default | one column per JSON key |
//! | `Unpivot` | inferred / user | homogeneous values, dynamic keys | `(key TEXT, value T)` EAV |
//! | `Jsonb` | inferred / user | heterogeneous / irregular structure | single `JSONB` column |
//! | `SuffixUnpivot` | inferred (grid confirmed by the sample, #243) / user (TOML `suffix_columns`) | keys share a base + typed suffixes | one row per base (`StructuredPivot` before #267) |
//! | `SiblingMerge` | inferred / user (TOML `[group.*]`) | N sibling tables, same schema | merged table with key column (`SiblingCollapse` before #267) |
//! | `SiblingMergeByShape` | inferred | siblings of several shapes (numeric and text keys, or disjoint columns) | one merged table per shape (`SiblingCollapseMulti` before #267) |
//! | `AutoSplit` | inferred | root table with bi-modal key frequency | main table + `_wide` companion |
//! | `Ignore` | internal | set from a user `Skip` override | excluded from schema (rare `AutoSplit` keys are dropped by `AutoSplit` itself) |
//! | `Skip` | user | user wants table removed | table excluded from DDL and Pass 2 |
//! | `Flatten` | TOML-only | inline child fields into parent | child table removed |
//!
//! See each variant's doc comment for a concrete JSON → SQL example.
//!
//! Fonctions :
//! - struct `SuffixColumn` — une colonne de suffixe dans une table `SuffixUnpivot`.
//! - enum `GridSide` — le bout des clés où sont les parties d'une grille : suffixe ou préfixe (#199).
//! - fn `GridSide::base_of` — la base d'une clé qui a une partie à ce bout.
//! - struct `SuffixSchema` — décomposition de suffixes (ou de préfixes) pour une table `SuffixUnpivot`.
//! - enum `KeyShape` — forme des clés sibling (Numeric/`IsoLang`/Slug/Mixed), nomme la colonne clé.
//! - struct `SiblingSchema` — métadonnées d'une table `SiblingMerge`.
//! - struct `SiblingGroup` — un sous-groupe de forme de clé au sein d'un parent `SiblingMergeByShape`.
//! - enum `InferredStrategy` — stratégie système de matérialisation d'une table wide.
//! - enum `UserOverride` — override utilisateur (IHM/TOML) d'une `InferredStrategy`.
//! - fn `InferredStrategy::from` — implémente `From<&UserOverride>`, projette un override utilisateur
//!   vers la stratégie inférée équivalente.
//! - struct `NumericScale` — échelle des nombres JSON d'une colonne vue en Pass 1 (#211).
//! - fn `NumericScale::union` — échelle d'une colonne fusionnée de deux : le plus grand de chaque.
//! - struct `ColumnSchema` — une colonne dans un schéma de table finalisé.
//! - fn `ColumnSchema::generated` — construit une colonne générée (`j2s_id`, `j2s_order`...).
//! - fn `ColumnSchema::data` — construit une colonne de données (non générée) nommée d'après sa clé JSON.
//! - fn `ColumnSchema::parent_fk` — construit la colonne FK vers le parent (`j2s_{parent}_id`).
//! - enum `ChildKind` — nature de la relation enfant (Object/`ObjectArray`).
//! - struct `RankKeys` — une ligne d'une table de liste numérotée : son rang et la clé JSON de chaque colonne à ce rang (#264).
//! - struct `TableSchema` — schéma de table pleinement résolu, prêt pour le DDL et le chargement.
//! - fn `TableSchema::new` — crée un schéma vide, stratégie `Columns` par défaut.
//! - fn `TableSchema::column_keys` — les clés qui mènent à la valeur d'une colonne dans l'objet de sa table (#153).
//! - fn `TableSchema::stat_sources` — les tables dont les statistiques décrivent ses lignes : `merged_from`, ou elle-même (#137).
//! - fn `TableSchema::effective_strategy` — résout la priorité `ui_override` > `toml_override` > `inferred_strategy`.
//! - fn `TableSchema::is_root` — vrai si la table n'a pas de parent.
//! - fn `TableSchema::ui_override` — accesseur de l'override IHM courant.
//! - fn `TableSchema::toml_override` — accesseur de l'override TOML courant.
//! - fn `TableSchema::set_ui_override` — mutateur de l'override IHM.
//! - fn `TableSchema::set_toml_override` — mutateur de l'override TOML.
//! - fn `TableSchema::absorbs_children` — délègue à `effective_strategy().absorbs_children()`.
//! - fn `TableSchema::takes_column_groups` — vrai si la stratégie effective (`Columns`, `AutoSplit` ou `SiblingMerge`, #238) permet de découper la table en groupes.
//! - fn `TableSchema::sibling_key_column` — la colonne de la clé sœur d'une table `SiblingMerge` (ni clé des lignes, ni colonne de groupe).
//! - fn `TableSchema::has_order_column` — vrai si Pass 2 doit émettre une colonne `j2s_order`.
//! - fn `TableSchema::data_columns` — itère les colonnes hors `j2s_*` générées.
//! - fn `TableSchema::column_names` — tous les noms de colonnes (en-tête COPY).
//! - fn `TableSchema::find_by_original` — cherche une colonne par nom JSON original.
//! - fn `InferredStrategy::is_wide` — vrai si différent de `Columns`.
//! - fn `InferredStrategy::absorbed_names` — noms absorbés (seul `SiblingMergeByShape` en a).
//! - fn `InferredStrategy::absorbs_children` — vrai si les enfants doivent être exclus du schéma.
//! - fn `KeyShape::fmt` — implémente `std::fmt::Display`, libellé majuscule (`NUMERIC`, `SLUG`...).

use std::collections::HashMap;
use std::sync::Arc;

use super::naming::PG_TABLE_MAX_IDENT;
use super::type_tracker::PgType;

/// One suffix column in a `SuffixUnpivot` table.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SuffixColumn {
    /// The raw suffix string as it appears in JSON keys, e.g. "_100g"
    pub suffix: String,
    /// The `PostgreSQL` column name derived from the suffix, e.g. "`c_100g`"
    pub col_name: String,
    /// The inferred `PostgreSQL` type for this suffix column
    pub pg_type: PgType,
}

/// Which end of the keys holds the parts of a grid (#199): `fat_100g` (`_100g`, a suffix) or `min_temperature`
/// (`min_`, a prefix). What is left of a key is its base, the `name` of its row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GridSide {
    #[default]
    Suffix,
    Prefix,
}

impl GridSide {
    /// The base of `key` when it has `part` at this end, with something left: `fat` for `fat_100g` and `_100g`. A
    /// camelCase suffix (`Min`, #213) only ends a key at a camelCase boundary: `tempMin`, not `ADMin`.
    #[must_use]
    pub fn base_of<'k>(self, key: &'k str, part: &str) -> Option<&'k str> {
        match self {
            Self::Suffix => key.strip_suffix(part).filter(|base| {
                !part.starts_with(char::is_uppercase)
                    || base.ends_with(|c: char| c.is_lowercase() || c.is_ascii_digit())
            }),
            Self::Prefix => key.strip_prefix(part),
        }
        .filter(|base| !base.is_empty())
    }
}

/// Describes the suffix decomposition detected for a `SuffixUnpivot` table.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SuffixSchema {
    /// Detected suffix columns, sorted by suffix string; prefixes when `side` is `Prefix`
    pub suffix_cols: Vec<SuffixColumn>,
    /// `PostgreSQL` type for the "base value" column (key with no suffix)
    pub value_type: PgType,
    /// The end of the keys `suffix_cols` match (#199); a snapshot written before has suffixes.
    #[serde(default)]
    pub side: GridSide,
}

/// Shape of the sibling keys — used to name the key column semantically.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum KeyShape {
    /// All keys are pure integers: "1", "2", "42"
    Numeric,
    /// All keys are 2-3 char alpha codes (ISO language/country): "fr", "en", "deu"
    IsoLang,
    /// Keys are slugs or compound strings: "`en_glass`", "`palm_oil`"
    Slug,
    /// Mix of numeric and ISO codes
    Mixed,
}

/// Metadata for a `SiblingMerge` table (sibling tables collapsed into one).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SiblingSchema {
    /// Name of the column that holds the original sibling key: `key`, or `j2s_key` when a sibling already has a `key`
    /// field
    pub key_col_name: String,
    /// Detected shape of the sibling keys
    pub key_shape: KeyShape,
    /// True when the collapsed siblings were `ObjectArray` children (each key maps to an array of
    /// objects). Pass 2 iterates the array and emits one row per element with `j2s_order`.
    #[serde(default)]
    pub array_children: bool,
    /// The `_wide` companion the split gave this table when it was too wide (#137): Pass 2 writes there, as EAV
    /// rows, every scalar of a sibling object that is not a column. `None` when not split.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wide_table_name: Option<String>,
}

/// One key-shape subgroup within a `SiblingMergeByShape` parent.
/// Each group produces its own synthetic pivot table in the schema.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SiblingGroup {
    /// Name of the synthetic pivot table (e.g. "`products_images_num`").
    pub pivot_table: String,
    /// If true, this group handles numeric-keyed children; false = non-numeric.
    pub key_is_numeric: bool,
    /// Unpivot column metadata (key column name, key shape, etc.).
    pub sibling_schema: SiblingSchema,
    /// Names of the original child tables absorbed into this group.
    /// Used by `exclude_absorbed_children` to remove them from the schema.
    pub absorbed_names: Vec<String>,
    /// Path segment used for this group in the schema path and `path_map` lookup
    /// (e.g. `"num"`, `"key"`, `"cluster_0"`). Empty in old snapshots — Pass 2 falls
    /// back to the `key_is_numeric` heuristic when this is empty.
    #[serde(default)]
    pub path_segment: String,
    /// Path last-segments of the child schemas absorbed into this cluster
    /// (i.e. the JSON keys seen in Pass 1). Used at Pass 2 to route runtime keys
    /// to the correct cluster when multiple non-numeric groups exist.
    /// Empty in old snapshots — falls back to `key_is_numeric` heuristic.
    #[serde(default)]
    pub absorbed_path_segments: Vec<String>,
}

/// System-inferred strategy for handling "wide" tables — tables with many dynamic keys.
///
/// Set by `finalize()` at the end of Pass 1. Not directly editable by the user; the user
/// chooses a [`UserOverride`] instead, which is applied before Pass 2 via `apply_user_overrides`.
///
/// See the [module-level table](self) for a quick comparison and each variant's
/// doc comment for a concrete JSON → SQL example.
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize)]
pub enum InferredStrategy {
    /// Default: one SQL column per JSON key.
    ///
    /// Trigger: fewer than `wide_column_threshold` distinct keys observed across all rows.
    ///
    /// JSON input:
    /// `[{"name":"Alice","age":30}, {"name":"Bob","age":25}]`
    ///
    /// DDL:
    /// ```text
    /// CREATE TABLE users (
    ///     j2s_id  BIGINT PRIMARY KEY,
    ///     name    TEXT,
    ///     age     INTEGER
    /// );
    /// -- 2 rows: ("Alice",30), ("Bob",25)
    /// ```
    #[default]
    Columns,

    /// EAV unpivot: rotates dynamic keys into rows — `(key TEXT, value <type>)` instead of one column per key.
    ///
    /// Trigger: a child table with more than `wide_column_threshold` scalar columns (default **15**, CLI flag
    /// `--wide-column-threshold`), sparse, whose values all share one `PostgreSQL` type category (detected by
    /// `suggest_wide_strategy`; mixed types → `AutoSplit` by key frequency instead, #200).
    ///
    /// JSON input (3 products, each with the same nutrient keys):
    /// `[{"name":"Nutella","nutrients":{"energy":250,"fat":12,"salt":0.3}}, ...]`
    ///
    /// Without unpivot, Pass 1 would produce one column per nutrient key (hundreds for real datasets).
    /// With Unpivot, the columns are rotated into rows:
    ///
    /// ```text
    /// CREATE TABLE products_nutrients (
    ///     j2s_parent_id  BIGINT,          -- FK to products.j2s_id
    ///     key            TEXT NOT NULL,   -- the nutrient key ("energy", "fat", …)
    ///     value          DOUBLE PRECISION -- the nutrient value
    /// );
    /// -- 3 rows per product (one per nutrient key):
    /// -- ("energy",250), ("fat",12), ("salt",0.3)
    /// ```
    /// Named `Pivot` before #267: the alias reads the snapshots saved then.
    #[serde(alias = "Pivot")]
    Unpivot,

    /// Store the entire object as a single `JSONB` column.
    ///
    /// Never chosen by the split of the wide tables (#200). Two paths:
    /// - `strategy = "jsonb"` in the TOML, or the user's choice in the UI.
    /// - Any table exceeding the `PostgreSQL` hard limit of **1600** total columns after `finalize()`
    ///   → forced by `apply_column_limit_guard` regardless of the wide threshold.
    ///
    /// JSON input:
    /// `[{"name":"Nutella","meta":{"v":2,"tags":["a","b"],"active":true}}, ...]`
    ///
    /// DDL:
    /// ```text
    /// CREATE TABLE products_meta (
    ///     j2s_parent_id  BIGINT,  -- FK to products.j2s_id
    ///     data           JSONB    -- the whole object stored as-is
    /// );
    /// -- 1 row per product: ('{"v":2,"tags":["a","b"],"active":true}')
    /// ```
    Jsonb,

    /// Suffix unpivot: keys share a `{base}_{suffix}` pattern; suffixes become typed columns.
    ///
    /// Trigger: the TOML `suffix_columns` of the table, never the detection, which only proposes
    /// a grid when `SUFFIX_MIN_COVERAGE` (30%) of the keys follow a `{base}` / `{base}_{suffix}`
    /// pattern (e.g. `energy`, `energy_100g`, `energy_unit`; `--suggest`, #200). One row
    /// per base group.
    ///
    /// JSON input (flat object with prefixed keys):
    /// ```text
    /// { "energy":250, "energy_100g":1046, "energy_unit":"kcal",
    ///   "fat":12,     "fat_100g":50,      "fat_unit":"g" }
    /// ```
    ///
    /// DDL — one column per detected suffix, one row per base:
    /// ```text
    /// CREATE TABLE products_nutrients (
    ///     j2s_parent_id  BIGINT,
    ///     name           TEXT NOT NULL,    -- the base name ("energy", "fat")
    ///     value          INTEGER,          -- bare key value
    ///     per_100g       DOUBLE PRECISION, -- "_100g" suffix
    ///     unit           TEXT              -- "_unit" suffix
    /// );
    /// -- 2 rows: ("energy",250,1046,"kcal"), ("fat",12,50,"g")
    /// ```
    ///
    /// Named `StructuredPivot` before #267, then `SuffixPivot` (PR #268): the aliases read the snapshots saved then.
    #[serde(alias = "StructuredPivot", alias = "SuffixPivot")]
    SuffixUnpivot(SuffixSchema),

    /// Sibling merge: N child tables with the same schema merged into one, with a key column
    /// identifying the origin. The original data columns are **preserved** (not rotated into EAV).
    ///
    /// Trigger: ≥ `sibling_threshold` child tables under the same parent whose column sets have
    /// pairwise Jaccard similarity ≥ `min_jaccard`. The sibling tables disappear from the schema.
    ///
    /// JSON input — N objects under the same parent key, same fields:
    /// ```text
    /// { "images": {
    ///     "front": {"url":"a.jpg","w":100,"h":50},
    ///     "back":  {"url":"b.jpg","w":80, "h":40},
    ///     "top":   {"url":"c.jpg","w":90        }
    /// } }
    /// ```
    /// Pass 1 creates 3 sibling tables: `images_front`, `images_back`, `images_top`.
    /// `SiblingMerge` merges them — columns are the **union** of all siblings, missing fields → NULL:
    ///
    /// ```text
    /// CREATE TABLE images (
    ///     j2s_parent_id  BIGINT,
    ///     key            TEXT NOT NULL, -- "front" | "back" | "top"
    ///     url            TEXT,
    ///     w              INTEGER,
    ///     h              INTEGER        -- NULL for "top" (field absent in that sibling)
    /// );
    /// -- 3 rows: ("front","a.jpg",100,50), ("back","b.jpg",80,40), ("top","c.jpg",90,NULL)
    /// ```
    ///
    /// Named `SiblingCollapse` before #267: the alias reads the snapshots saved then.
    #[serde(alias = "SiblingCollapse")]
    SiblingMerge(SiblingSchema),

    /// Sibling merge by shape: like `SiblingMerge`, but the sibling objects do not all have the same shape, so they
    /// are merged into one table per shape. The parent becomes a routing table (no rows, only `j2s_id`).
    ///
    /// Trigger: the siblings of one parent mix numeric keys ("1", "2") and text keys ("front", "back"), or their text
    /// keys form groups of disjoint column sets (Jaccard). Numeric keys go to `{parent}_num` (`key INTEGER`), text
    /// keys to `{parent}_key`, or to `{parent}_cluster_0`, `{parent}_cluster_1`… when they form several groups
    /// (`key TEXT`).
    ///
    /// JSON input — same parent key, mixed numeric + text child keys:
    /// ```text
    /// { "media": {
    ///     "1":     {"url":"a.jpg","size":1200},
    ///     "2":     {"url":"b.jpg","size":800 },
    ///     "front": {"url":"c.jpg","size":950 }
    /// } }
    /// ```
    /// Pass 1 creates 3 siblings. `SiblingMergeByShape` splits them into 2 synthetic tables:
    ///
    /// ```text
    /// -- Parent: routing only, no data rows
    /// CREATE TABLE media (j2s_id BIGINT PRIMARY KEY);
    ///
    /// -- Numeric group
    /// CREATE TABLE media_num (
    ///     j2s_parent_id  BIGINT,
    ///     key            INTEGER NOT NULL, -- 1, 2
    ///     url            TEXT,
    ///     size           INTEGER
    /// );
    /// -- 2 rows: (1,"a.jpg",1200), (2,"b.jpg",800)
    ///
    /// -- Text group
    /// CREATE TABLE media_key (
    ///     j2s_parent_id  BIGINT,
    ///     key            TEXT NOT NULL,   -- "front"
    ///     url            TEXT,
    ///     size           INTEGER
    /// );
    /// -- 1 row: ("front","c.jpg",950)
    /// ```
    ///
    /// Named `SiblingCollapseMulti` before #267: the alias reads the snapshots saved then.
    #[serde(alias = "SiblingCollapseMulti")]
    SiblingMergeByShape(Vec<SiblingGroup>),

    /// Root table split: bi-modal key frequency → main table (stable columns) + `{name}_wide`
    /// EAV companion (every other scalar key, however rare: none is dropped, #200).
    ///
    /// Trigger: root table (no parent) with > `wide_column_threshold` scalar columns (default
    /// **15**), where key frequencies form two clusters: many always-present
    /// keys + many rarely-present keys.
    /// - freq ≥ `stable_threshold` → regular column on main table
    /// - freq < `stable_threshold` → EAV row in `{name}_wide`
    ///
    /// JSON input (1000 products; "name" in 100% rows, "desc" in 60%, "`promo_code`" in 0.3%):
    /// ```text
    /// {"name":"Nutella","desc":"Chocolate spread","promo_code":"SAVE10", ...}
    /// {"name":"Oreo",   "desc":"Cookies",                               ...}
    /// ...
    /// ```
    ///
    /// DDL — two tables produced:
    /// ```text
    /// -- Main table: stable keys become regular columns
    /// CREATE TABLE products (
    ///     j2s_id  UUID PRIMARY KEY,
    ///     name    TEXT,   -- 100% frequency → stable column
    ///     desc    TEXT    -- 60% frequency  → stable column (above stable_threshold)
    /// );
    ///
    /// -- Companion: the other keys stored as EAV rows
    /// CREATE TABLE products_wide (
    ///     j2s_anchor  UUID,        -- FK to products.j2s_id
    ///     key         TEXT NOT NULL,
    ///     value       TEXT
    /// );
    /// -- 1 row: ('promo_code', 'SAVE10')
    /// ```
    AutoSplit {
        stable_threshold: f64,
        /// Pre-computed set of the keys written to the _wide table in Pass 2.
        medium_keys: std::sync::Arc<std::collections::HashSet<String>>,
        /// `PostgreSQL` name of the companion wide table, e.g. "`products_wide`".
        wide_table_name: String,
    },

    /// A table left out of the import: a sibling table absorbed by `SiblingMerge`/`SiblingMergeByShape`,
    /// or a table the user Skip-ped.
    ///
    /// No DDL produced — the table or key is silently omitted from the schema.
    Ignore,

    /// Flatten nested object: inlines the child's scalar fields as columns in the parent table.
    ///
    /// Applied manually via the IHM. The child table is removed from the schema.
    /// Each inlined column is prefixed with `prefix` to avoid name collisions.
    ///
    /// JSON input — nested object whose fields should land directly on the parent:
    /// `[{"name":"Nutella","nutrients":{"calories":250,"fat":12}}, ...]`
    ///
    /// DDL — child table `product_nutrients` is removed, its columns appear on `products`:
    /// ```text
    /// CREATE TABLE products (
    ///     j2s_id              BIGINT PRIMARY KEY,
    ///     name                TEXT,
    ///     nutrients_calories  INTEGER, -- prefix "nutrients_" + field "calories"
    ///     nutrients_fat       INTEGER  -- prefix "nutrients_" + field "fat"
    /// );
    /// -- 1 row: ("Nutella",250,12)
    /// ```
    Flatten {
        /// Prefix prepended to inlined column names (e.g. `"nutrients_"`).
        ///
        /// `Arc<str>` rather than `String`: `effective_strategy()` clones this value on every
        /// call in the Pass 2 hot path whenever an override is active. An `Arc` clone is a
        /// refcount bump; a `String` clone is a heap allocation per row.
        prefix: Arc<str>,
        /// Maximum nesting depth to flatten. Currently only depth = 1 is implemented.
        max_depth: u8,
    },
}

/// User-facing override for a table's materialization strategy.
///
/// Applied by `apply_user_overrides` between Pass 1 and Pass 2.
/// Converts to [`InferredStrategy`] via `From<&UserOverride>` for use in Pass 2.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum UserOverride {
    /// Force standard column layout — equivalent to [`InferredStrategy::Columns`].
    Columns,
    /// Force EAV unpivot layout — equivalent to [`InferredStrategy::Unpivot`].
    /// Named `Pivot` before #267: the alias reads the snapshots saved then.
    #[serde(alias = "Pivot")]
    Unpivot,
    /// Force JSONB storage — equivalent to [`InferredStrategy::Jsonb`].
    Jsonb,
    /// Remove the table from the schema and skip it in Pass 2.
    ///
    /// `#[serde(alias = "Ignore")]` provides backward-compat for snapshots saved before this
    /// variant was renamed.
    #[serde(alias = "Ignore")]
    Skip,
    /// Inline child's scalar fields as prefixed columns on the parent.
    Flatten { prefix: Arc<str>, max_depth: u8 },
}

impl From<&UserOverride> for InferredStrategy {
    fn from(ov: &UserOverride) -> Self {
        match ov {
            UserOverride::Columns => Self::Columns,
            UserOverride::Unpivot => Self::Unpivot,
            UserOverride::Jsonb => Self::Jsonb,
            UserOverride::Skip => Self::Ignore,
            UserOverride::Flatten { prefix, max_depth } => Self::Flatten {
                prefix: prefix.clone(),
                max_depth: *max_depth,
            },
        }
    }
}

/// Scale of the numbers Pass 1 saw in a column: a string that reads as a number is converted only within it
/// (#211).
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NumericScale {
    /// Largest absolute value of the JSON numbers of the column.
    pub max_abs: f64,
    /// Largest number of decimals of those numbers (0 for integers).
    pub max_decimals: u32,
}

impl NumericScale {
    /// The scale of a column merged from two (sibling tables): the larger of each, or the one known.
    #[must_use]
    pub fn union(a: Option<Self>, b: Option<Self>) -> Option<Self> {
        match (a, b) {
            (Some(a), Some(b)) => Some(Self {
                max_abs: a.max_abs.max(b.max_abs),
                max_decimals: a.max_decimals.max(b.max_decimals),
            }),
            (a, b) => a.or(b),
        }
    }
}

/// A column in a finalized table schema.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ColumnSchema {
    /// Sanitized `PostgreSQL` column name (<= 63 chars)
    pub name: String,
    /// Original JSON field name
    pub original_name: String,
    pub pg_type: PgType,
    pub not_null: bool,
    /// True for `j2s_id`, j2s_{parent}_id, `j2s_order` — these are never in the JSON
    pub is_generated: bool,
    /// True only for the FK column pointing to the parent table (j2s_{parent}_id).
    /// Allows reliable identification independent of the column name.
    #[serde(default)]
    pub is_parent_fk: bool,
    /// Scale of the JSON numbers of the column, from Pass 1; `None` when unknown (snapshot saved before #211, a
    /// column built from statistics): a string is then never converted to a number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numeric_scale: Option<NumericScale>,
}

impl ColumnSchema {
    /// Create a generated j2s column.
    #[must_use]
    pub fn generated(name: &str, pg_type: PgType) -> Self {
        Self {
            name: name.to_string(),
            original_name: name.to_string(),
            pg_type,
            not_null: true,
            is_generated: true,
            is_parent_fk: false,
            numeric_scale: None,
        }
    }

    /// Create a data column (not generated), named after its JSON key.
    #[must_use]
    pub fn data(name: &str, pg_type: PgType, not_null: bool) -> Self {
        Self {
            name: name.to_string(),
            original_name: name.to_string(),
            pg_type,
            not_null,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        }
    }

    /// Create the FK column pointing to the parent table.
    /// Column name: `j2s_{parent_name}_id`, truncated so the total is ≤ 63 chars.
    #[must_use]
    pub fn parent_fk(parent_name: &str) -> Self {
        // NamingRegistry guarantees table names ≤ PG_TABLE_MAX_IDENT (53), so
        // "j2s_" (4) + name (≤53) + "_id" (3) = ≤60 — always within PG's 63-byte limit.
        debug_assert!(
            parent_name.len() <= PG_TABLE_MAX_IDENT,
            "parent_name '{}' is {} chars — NamingRegistry should have truncated it to ≤{}",
            parent_name,
            parent_name.len(),
            PG_TABLE_MAX_IDENT
        );
        let col_name = format!("j2s_{parent_name}_id");
        Self {
            name: col_name.clone(),
            original_name: col_name,
            pg_type: PgType::Uuid,
            not_null: true,
            is_generated: true,
            is_parent_fk: true,
            numeric_scale: None,
        }
    }
}

/// Describes the kind of child relationship.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ChildKind {
    /// Nested JSON object → one-to-one or one-to-many relationship
    Object,
    /// Array of objects → one-to-many
    ObjectArray,
}

/// One row of the table of a numbered list (#264): its rank, written in `j2s_order`, and the JSON key of the parent
/// object each data column reads at that rank, in the order of the data columns (`None` when that family has no
/// member at that rank).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RankKeys {
    pub rank: i64,
    pub keys: Vec<Option<String>>,
}

/// A fully resolved table schema ready for DDL generation and data loading.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TableSchema {
    /// `PostgreSQL` table name (sanitized, <= 63 chars)
    pub name: String,
    /// Original path segments, e.g. `["users", "orders", "items"]`
    pub path: Vec<String>,
    /// Columns in declaration order (generated j2s_ columns come first)
    pub columns: Vec<ColumnSchema>,
    /// Name of the parent table (None for root table)
    pub parent_table: Option<String>,
    /// How this table relates to its parent
    pub child_kind: Option<ChildKind>,
    /// Depth in the hierarchy (root = 0)
    pub depth: usize,
    /// How wide-table keys are materialized — set by `finalize()`, then by the split
    /// and the 1600-column guard (`apply_wide_strategy_columns` writes `Unpivot`, `Jsonb` and `SuffixUnpivot`); the
    /// overrides that call it put the previous value back.
    #[serde(alias = "wide_strategy", default)]
    pub inferred_strategy: InferredStrategy,
    /// Strategy override from config.toml — takes precedence over `inferred_strategy`.
    /// Private: mutate only via `set_toml_override()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    toml_override: Option<UserOverride>,
    /// Strategy override from the IHM — takes precedence over `toml_override` and `inferred_strategy`.
    /// Private: mutate only via `set_ui_override()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ui_override: Option<UserOverride>,
    /// Maps prefixed column name → source JSON field for columns inlined via Flatten strategy.
    /// e.g. `nutrients_calories` → `nutrients` means: look up `obj["nutrients"]["calories"]`.
    /// Empty for tables that have no flattened children.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub flatten_sources: HashMap<String, String>,
    /// Cascaded routing: maps a JSON sub-key found inside a sibling pivot row to the child
    /// table that should receive that sub-object. Populated by `finalize_cascading` for three cases:
    ///   1. Co-sibling children merged into a synthetic pivot T (`child_routes["k"]` = T.name)
    ///   2. Independent children re-parented from an absorbed sibling to this pivot table
    ///   3. Keyed post-pass: many keys (`fr`, `en`…) → one sub-pivot whose path ends in `key`;
    ///      the routed key is the key of the target's row, not its JSON key (#173)
    ///      Empty for all non-cascaded tables (routing falls back to `path_map` in Pass 2).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub child_routes: HashMap<String, String>,
    /// Number of rows observed for this table during Pass 1. Zero for tables built from
    /// snapshots that predate this field, or for tables created synthetically during finalization.
    #[serde(default)]
    pub row_count: u64,
    /// Names of the 1:1 child tables that hold column groups split off this table (#78), in the order they were
    /// applied. Each of them lists this table as `parent_table`. Empty for a table that was not split.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_groups: Vec<String>,
    /// Names of the tables of rows that hold the numbered lists taken out of this table (#264): each lists this table
    /// as `parent_table`. Empty for a table without one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub numbered_unpivots: Vec<String>,
    /// For the table of a numbered list (#264): the JSON keys of its rows, one entry per rank, read in the object of
    /// `parent_table`. Empty for any other table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rank_keys: Vec<RankKeys>,
    /// Last path segment of each child table the user Skip-ed (#167). Pass 2 drops these keys on purpose; any
    /// other object or array key without a table leaves an anomaly. Kept in snapshots: they are saved after the Skip.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_children: Vec<String>,
    /// The Pass 1 tables whose rows the cascade merged into this one (#137): the split reads their statistics
    /// summed, as this table has none under its own name. Empty for a table Pass 1 observed, or saved before #137.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merged_from: Vec<String>,
}

impl TableSchema {
    /// Create a new table schema with default (`Columns`) strategy and no columns.
    #[must_use]
    pub fn new(name: String, path: Vec<String>, depth: usize) -> Self {
        Self {
            name,
            path,
            columns: Vec::new(),
            parent_table: None,
            child_kind: None,
            depth,
            inferred_strategy: InferredStrategy::default(),
            toml_override: None,
            ui_override: None,
            flatten_sources: HashMap::new(),
            child_routes: HashMap::new(),
            row_count: 0,
            column_groups: Vec::new(),
            numbered_unpivots: Vec::new(),
            rank_keys: Vec::new(),
            skipped_children: Vec::new(),
            merged_from: Vec::new(),
        }
    }

    /// The keys that lead to the value of `column` in the object of this table: the field it was flattened from, if
    /// any, then its original name. The only reading rule, shared by Pass 2 and the sample of the column groups (#153).
    pub fn column_keys<'a>(&'a self, column: &'a ColumnSchema) -> impl Iterator<Item = &'a str> {
        self.flatten_sources
            .get(column.name.as_str())
            .map(String::as_str)
            .into_iter()
            .chain(std::iter::once(column.original_name.as_str()))
    }

    /// The tables whose statistics describe the rows of these: `merged_from` for a table the cascade merged, else
    /// the table itself (#137).
    #[must_use]
    pub fn stat_sources(&self) -> Vec<String> {
        if self.merged_from.is_empty() {
            vec![self.name.clone()]
        } else {
            self.merged_from.clone()
        }
    }

    /// Returns the effective strategy applying priority: `ui_override` > `toml_override` > `inferred_strategy`.
    ///
    /// `Flatten` carries its `String` payload as `Arc<str>`, so the
    /// `Cow::Owned` clone below is a refcount bump, not a heap allocation — cheap enough to
    /// compute fresh on every call in the Pass 2 hot path, with no cache to keep in sync.
    #[must_use]
    pub fn effective_strategy(&self) -> std::borrow::Cow<'_, InferredStrategy> {
        if let Some(ov) = &self.ui_override {
            return std::borrow::Cow::Owned(InferredStrategy::from(ov));
        }
        if let Some(ov) = &self.toml_override {
            return std::borrow::Cow::Owned(InferredStrategy::from(ov));
        }
        std::borrow::Cow::Borrowed(&self.inferred_strategy)
    }

    #[must_use]
    pub const fn is_root(&self) -> bool {
        self.parent_table.is_none()
    }

    /// Current IHM-level strategy override, if any.
    #[must_use]
    pub const fn ui_override(&self) -> Option<&UserOverride> {
        self.ui_override.as_ref()
    }

    /// Current config.toml-level strategy override, if any.
    #[must_use]
    pub const fn toml_override(&self) -> Option<&UserOverride> {
        self.toml_override.as_ref()
    }

    /// Sets the IHM-level strategy override.
    pub fn set_ui_override(&mut self, ov: Option<UserOverride>) {
        self.ui_override = ov;
    }

    /// Sets the config.toml-level strategy override.
    pub fn set_toml_override(&mut self, ov: Option<UserOverride>) {
        self.toml_override = ov;
    }

    /// Returns true if this table absorbs its children, considering all override levels.
    #[must_use]
    pub fn absorbs_children(&self) -> bool {
        self.effective_strategy().absorbs_children()
    }

    /// True when the effective strategy lets the table be split into column groups: `Columns`, `AutoSplit`, or
    /// `SiblingMerge`, whose rows are written one per sibling object (#238). Any other strategy rebuilds the columns
    /// or does not write the table row by row from its object.
    #[must_use]
    pub fn takes_column_groups(&self) -> bool {
        matches!(
            &*self.effective_strategy(),
            InferredStrategy::Columns
                | InferredStrategy::AutoSplit { .. }
                | InferredStrategy::SiblingMerge(_)
        )
    }

    /// The column of a `SiblingMerge` table that holds the sibling key: json2sql writes it from the JSON key, so
    /// it is neither a key of the rows (#137) nor a column a group can take (#238).
    #[must_use]
    pub const fn sibling_key_column(&self) -> Option<&str> {
        match &self.inferred_strategy {
            InferredStrategy::SiblingMerge(sibling) => Some(sibling.key_col_name.as_str()),
            _ => None,
        }
    }

    /// Returns true if Pass 2 should emit a `j2s_order` column for positional ordering.
    ///
    /// True for `ObjectArray` children — a child that comes from a JSON array of objects, where
    /// the position of each element is semantically meaningful. (An array of scalars is a column
    /// of its parent: its order is the array index.)
    #[must_use]
    pub const fn has_order_column(&self) -> bool {
        matches!(self.child_kind, Some(ChildKind::ObjectArray))
    }

    /// Return only user-facing data columns, excluding all generated `j2s_*` columns
    /// (`j2s_id`, `j2s_{parent}_id`, `j2s_order`). Used for Jaccard scoring and DDL output.
    pub fn data_columns(&self) -> impl Iterator<Item = &ColumnSchema> {
        self.columns.iter().filter(|c| !c.is_generated)
    }

    /// Return all column names in order (for COPY FROM STDIN header).
    #[allow(dead_code)]
    #[must_use]
    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|c| c.name.as_str()).collect()
    }

    /// Find a column by its original JSON field name.
    #[must_use]
    pub fn find_by_original(&self, original: &str) -> Option<&ColumnSchema> {
        self.columns.iter().find(|c| c.original_name == original)
    }
}

impl InferredStrategy {
    /// Returns true if this strategy changes the default column-per-key layout.
    #[allow(dead_code)]
    #[must_use]
    pub const fn is_wide(&self) -> bool {
        !matches!(self, Self::Columns)
    }

    /// Returns the names of child tables explicitly absorbed by this strategy.
    ///
    /// Only `SiblingMergeByShape` carries an explicit absorbed-names list (one per `SiblingGroup`).
    /// For `SiblingMerge`, absorbed siblings are removed from schemas via `exclude_absorbed_children`
    /// — returns empty here.
    #[must_use]
    pub fn absorbed_names(&self) -> Vec<&str> {
        match self {
            Self::SiblingMergeByShape(groups) => groups
                .iter()
                .flat_map(|g| g.absorbed_names.iter().map(std::string::String::as_str))
                .collect(),
            _ => vec![],
        }
    }

    /// Returns true if child tables should be excluded from the schema because their
    /// data is absorbed into this table's wide column (Unpivot / Jsonb / etc.).
    /// `AutoSplit` does NOT absorb children — they remain as separate tables.
    /// Flatten absorbs its child tables.
    #[must_use]
    pub const fn absorbs_children(&self) -> bool {
        matches!(
            self,
            Self::Unpivot
                | Self::Jsonb
                | Self::SuffixUnpivot(_)
                | Self::SiblingMerge(_)
                | Self::Flatten { .. }
        )
        // SiblingMergeByShape: absorption handled via SiblingGroup.absorbed_names,
        // not through this flag — the parent itself absorbs nothing directly.
    }
}

impl std::fmt::Display for KeyShape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Numeric => write!(f, "NUMERIC"),
            Self::IsoLang => write!(f, "ISO_LANG"),
            Self::Slug => write!(f, "SLUG"),
            Self::Mixed => write!(f, "MIXED"),
        }
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use crate::schema::naming::PG_TABLE_MAX_IDENT;

    fn make_schema(name: &str) -> TableSchema {
        TableSchema::new(name.to_string(), vec![name.to_string()], 0)
    }

    #[test]
    fn child_routes_empty_by_default() {
        let s = make_schema("root");
        assert!(s.child_routes.is_empty());
    }

    #[test]
    fn child_routes_round_trip_json() {
        let mut s = make_schema("root");
        s.child_routes
            .insert("k1".to_string(), "root_pivot_k1".to_string());
        s.child_routes
            .insert("k2".to_string(), "root_pivot_k2".to_string());

        let json = serde_json::to_string(&s).unwrap();
        let back: TableSchema = serde_json::from_str(&json).unwrap();
        assert_eq!(
            back.child_routes.get("k1").map(std::string::String::as_str),
            Some("root_pivot_k1")
        );
        assert_eq!(
            back.child_routes.get("k2").map(std::string::String::as_str),
            Some("root_pivot_k2")
        );
    }

    #[test]
    fn child_routes_skipped_when_empty_in_json() {
        let s = make_schema("root");
        let json = serde_json::to_string(&s).unwrap();
        // Empty map must not appear in the serialised form (skip_serializing_if)
        assert!(!json.contains("child_routes"));
    }

    #[test]
    fn parent_fk_short_name() {
        let col = ColumnSchema::parent_fk("users");
        assert_eq!(col.name, "j2s_users_id");
        assert!(col.is_parent_fk);
        assert!(col.is_generated);
    }

    #[test]
    fn parent_fk_max_budget_name_fits_pg_limit() {
        // A parent name at the PG_TABLE_MAX_IDENT budget (53 chars) must produce
        // a column name ≤ 63 chars: "j2s_" (4) + 53 + "_id" (3) = 60 ≤ 63.
        let parent_name = "a".repeat(PG_TABLE_MAX_IDENT);
        let col = ColumnSchema::parent_fk(&parent_name);
        assert_eq!(col.name.len(), 4 + PG_TABLE_MAX_IDENT + 3);
        assert!(col.name.len() <= 63);
    }

    #[test]
    fn child_routes_absent_in_old_json_deserialises_as_empty() {
        // Simulate a schema snapshot that predates the child_routes field.
        let json = r#"{"name":"root","path":["root"],"columns":[],"depth":0,"wide_strategy":"Columns","flatten_sources":{}}"#;
        let s: TableSchema = serde_json::from_str(json).unwrap();
        assert!(s.child_routes.is_empty());
    }

    #[test]
    fn strategies_renamed_by_267_read_back_from_their_old_names() {
        // Snapshots saved before #267 name the suffix unpivot `StructuredPivot`...
        let suffix = InferredStrategy::SuffixUnpivot(SuffixSchema {
            suffix_cols: Vec::new(),
            value_type: PgType::Text,
            side: GridSide::Suffix,
        });
        let old =
            serde_json::to_string(&suffix)
                .unwrap()
                .replacen("SuffixUnpivot", "StructuredPivot", 1);
        assert!(old.contains("StructuredPivot"), "test setup: {old}");
        assert_eq!(
            serde_json::from_str::<InferredStrategy>(&old).unwrap(),
            suffix
        );
        // ... and the sibling merges `SiblingCollapse` and `SiblingCollapseMulti`.
        let merged = r#"{"key_col_name":"key","key_shape":"Slug"}"#;
        for (old, json, new) in [
            ("SiblingCollapse", merged, "SiblingMerge"),
            ("SiblingCollapseMulti", "[]", "SiblingMergeByShape"),
        ] {
            let back: InferredStrategy = serde_json::from_str(&format!(r#"{{"{old}":{json}}}"#))
                .unwrap_or_else(|e| panic!("{old}: {e}"));
            assert!(format!("{back:?}").starts_with(new), "{old} → {back:?}");
        }
    }

    #[test]
    fn the_unpivot_reads_back_from_its_old_name_pivot() {
        // Named `Pivot` in both enums before #267.
        assert_eq!(
            serde_json::from_str::<InferredStrategy>(r#""Pivot""#).unwrap(),
            InferredStrategy::Unpivot
        );
        assert_eq!(
            serde_json::from_str::<UserOverride>(r#""Pivot""#).unwrap(),
            UserOverride::Unpivot
        );
        // The suffix unpivot was `SuffixPivot` on master for a day (PR #268).
        let suffix = InferredStrategy::SuffixUnpivot(SuffixSchema {
            suffix_cols: Vec::new(),
            value_type: PgType::Text,
            side: GridSide::Suffix,
        });
        let old =
            serde_json::to_string(&suffix)
                .unwrap()
                .replacen("SuffixUnpivot", "SuffixPivot", 1);
        assert_eq!(
            serde_json::from_str::<InferredStrategy>(&old).unwrap(),
            suffix
        );
    }

    #[test]
    fn user_override_skip_deserializes_from_ignore() {
        let v: UserOverride = serde_json::from_str(r#""Ignore""#).unwrap();
        assert_eq!(v, UserOverride::Skip);
    }

    #[test]
    fn user_override_round_trip() {
        let variants = [
            UserOverride::Unpivot,
            UserOverride::Jsonb,
            UserOverride::Skip,
            UserOverride::Flatten {
                prefix: "p_".into(),
                max_depth: 1,
            },
        ];
        for v in variants {
            let json = serde_json::to_string(&v).unwrap();
            let back: UserOverride = serde_json::from_str(&json).unwrap();
            assert_eq!(back, v);
        }
    }

    #[test]
    fn from_user_override_unpivot() {
        assert_eq!(
            InferredStrategy::from(&UserOverride::Unpivot),
            InferredStrategy::Unpivot
        );
    }

    #[test]
    fn from_user_override_jsonb() {
        assert_eq!(
            InferredStrategy::from(&UserOverride::Jsonb),
            InferredStrategy::Jsonb
        );
    }

    #[test]
    fn from_user_override_skip_becomes_ignore() {
        assert_eq!(
            InferredStrategy::from(&UserOverride::Skip),
            InferredStrategy::Ignore
        );
    }

    #[test]
    fn from_user_override_flatten() {
        let ov = UserOverride::Flatten {
            prefix: "img_".into(),
            max_depth: 2,
        };
        assert_eq!(
            InferredStrategy::from(&ov),
            InferredStrategy::Flatten {
                prefix: "img_".into(),
                max_depth: 2
            }
        );
    }

    #[test]
    fn effective_strategy_returns_inferred_when_no_override() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Unpivot;
        assert_eq!(*s.effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn effective_strategy_toml_overrides_inferred() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Columns;
        s.toml_override = Some(UserOverride::Jsonb);
        assert_eq!(*s.effective_strategy(), InferredStrategy::Jsonb);
    }

    #[test]
    fn effective_strategy_ui_overrides_toml_and_inferred() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Columns;
        s.toml_override = Some(UserOverride::Jsonb);
        s.ui_override = Some(UserOverride::Unpivot);
        assert_eq!(*s.effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn effective_strategy_ui_overrides_inferred_without_toml() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Columns;
        s.ui_override = Some(UserOverride::Jsonb);
        assert_eq!(*s.effective_strategy(), InferredStrategy::Jsonb);
    }

    #[test]
    fn table_schema_new_override_fields_absent_in_json() {
        let s = make_schema("t");
        let json = serde_json::to_string(&s).unwrap();
        assert!(
            !json.contains("toml_override"),
            "toml_override should be absent when None"
        );
        assert!(
            !json.contains("ui_override"),
            "ui_override should be absent when None"
        );
    }

    #[test]
    fn table_schema_override_fields_roundtrip() {
        let mut s = make_schema("t");
        s.toml_override = Some(UserOverride::Jsonb);
        s.ui_override = Some(UserOverride::Unpivot);
        let json = serde_json::to_string(&s).unwrap();
        let back: TableSchema = serde_json::from_str(&json).unwrap();
        assert_eq!(back.toml_override, Some(UserOverride::Jsonb));
        assert_eq!(back.ui_override, Some(UserOverride::Unpivot));
    }

    #[test]
    fn set_ui_override_none_falls_back_to_toml_override() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Columns;
        s.set_toml_override(Some(UserOverride::Jsonb));
        s.set_ui_override(Some(UserOverride::Unpivot));
        assert_eq!(*s.effective_strategy(), InferredStrategy::Unpivot);

        s.set_ui_override(None);

        assert_eq!(*s.effective_strategy(), InferredStrategy::Jsonb);
    }

    #[test]
    fn set_ui_override_still_takes_priority_over_toml_override() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Columns;
        s.set_toml_override(Some(UserOverride::Jsonb));
        s.set_ui_override(Some(UserOverride::Unpivot));
        assert_eq!(*s.effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn override_getters_return_current_value() {
        let mut s = make_schema("t");
        assert_eq!(s.ui_override(), None);
        assert_eq!(s.toml_override(), None);
        s.set_toml_override(Some(UserOverride::Jsonb));
        s.set_ui_override(Some(UserOverride::Unpivot));
        assert_eq!(s.toml_override(), Some(&UserOverride::Jsonb));
        assert_eq!(s.ui_override(), Some(&UserOverride::Unpivot));
    }

    /// Exhaustively walks every combination and every order of `set_ui_override()`/
    /// `set_toml_override()` mutations (including clearing back to `None`) and asserts
    /// `effective_strategy()` matches the documented priority after *every single* call.
    #[test]
    fn effective_strategy_never_diverges_across_setter_sequences() {
        let overrides = [
            None,
            Some(UserOverride::Unpivot),
            Some(UserOverride::Jsonb),
            Some(UserOverride::Columns),
        ];
        let inferred = InferredStrategy::Flatten {
            prefix: "k".into(),
            max_depth: 1,
        };

        for ui in &overrides {
            for toml in &overrides {
                // Two independent schemas to cover both mutation orders (ui-then-toml and
                // toml-then-ui).
                let mut ui_then_toml = make_schema("t");
                ui_then_toml.inferred_strategy = inferred.clone();
                ui_then_toml.set_ui_override(ui.clone());
                assert_expected_effective_strategy(&ui_then_toml, ui.as_ref(), None);
                ui_then_toml.set_toml_override(toml.clone());
                assert_expected_effective_strategy(&ui_then_toml, ui.as_ref(), toml.as_ref());

                let mut toml_then_ui = make_schema("t");
                toml_then_ui.inferred_strategy = inferred.clone();
                toml_then_ui.set_toml_override(toml.clone());
                assert_expected_effective_strategy(&toml_then_ui, None, toml.as_ref());
                toml_then_ui.set_ui_override(ui.clone());
                assert_expected_effective_strategy(&toml_then_ui, ui.as_ref(), toml.as_ref());

                // Clearing back to None must also recompute correctly, in both orders.
                toml_then_ui.set_ui_override(None);
                assert_expected_effective_strategy(&toml_then_ui, None, toml.as_ref());
                toml_then_ui.set_toml_override(None);
                assert_expected_effective_strategy(&toml_then_ui, None, None);
            }
        }
    }

    /// Helper for `effective_strategy_never_diverges_across_setter_sequences`: computes the
    /// expected strategy from the same `ui_override` > `toml_override` > `inferred_strategy` priority
    /// documented on `effective_strategy()`.
    fn assert_expected_effective_strategy(
        s: &TableSchema,
        ui: Option<&UserOverride>,
        toml: Option<&UserOverride>,
    ) {
        let expected = match (ui, toml) {
            (Some(ov), _) | (None, Some(ov)) => InferredStrategy::from(ov),
            (None, None) => s.inferred_strategy.clone(),
        };
        assert_eq!(*s.effective_strategy(), expected);
    }

    #[test]
    fn effective_strategy_borrows_when_no_override() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Unpivot;
        assert!(matches!(
            s.effective_strategy(),
            std::borrow::Cow::Borrowed(_)
        ));
    }

    #[test]
    fn table_schema_old_json_without_overrides_deserialises_as_none() {
        let json = r#"{"name":"root","path":["root"],"columns":[],"depth":0,"inferred_strategy":"Columns","flatten_sources":{}}"#;
        let s: TableSchema = serde_json::from_str(json).unwrap();
        assert_eq!(s.toml_override, None);
        assert_eq!(s.ui_override, None);
    }

    #[test]
    fn table_schema_absorbs_children_via_inferred_strategy() {
        let mut s = make_schema("t");
        s.inferred_strategy = InferredStrategy::Flatten {
            prefix: "p_".into(),
            max_depth: 1,
        };
        assert!(
            s.absorbs_children(),
            "Flatten (inferred) must absorb children"
        );
    }

    #[test]
    fn table_schema_does_not_absorb_children_without_override() {
        let s = make_schema("t"); // Columns, no override
        assert!(!s.absorbs_children());
    }

    #[test]
    fn table_schema_inferred_strategy_old_json_alias() {
        // Old snapshots serialise the field as "wide_strategy" — must still load.
        let json = r#"{"name":"root","path":["root"],"columns":[],"depth":0,"wide_strategy":"Columns","flatten_sources":{}}"#;
        let s: TableSchema = serde_json::from_str(json).unwrap();
        assert_eq!(s.inferred_strategy, InferredStrategy::Columns);
    }
}
