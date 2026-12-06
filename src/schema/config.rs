//! TOML configuration file: user-defined type and strategy overrides applied before Pass 2.
//!
//! The config is optional. When present, `apply_overrides` validates each override against
//! the finalized schema and mutates the relevant [`TableSchema`] entries in place.
//! Unknown table or column names, types and strategies produce a warning (`ConfigWarning`) rather than silently
//! doing nothing: the import goes on without them.
//!
//! Fonctions :
//! - struct `GroupConfig` — définition d'un groupe de fusion (`SiblingMerge` manuel).
//! - struct `SchemaConfig` — config TOML complète (groupes de fusion + overrides par table).
//! - fn `SchemaConfig::from_file` — charge et parse le fichier TOML.
//! - fn `SchemaConfig::snapshot_path` — le snapshot de la clé `snapshot`, relatif au dossier du TOML (217b).
//! - enum `ConfigWarning` — warning non-fatal (table/colonne/type/stratégie/groupe inconnu).
//! - fn `ConfigWarning::to_message` — message lisible pour chaque variante de warning.
//! - struct `DeferredFlatten` — override `flatten` en attente (mutation globale).
//! - fn `apply_overrides` — point d'entrée par table : dispatch strategy/`suffix_columns`/types,
//!   reporte `flatten` en différé (nécessitent une mutation globale).
//! - fn `flatten_refusal` — pourquoi une table ne peut pas être aplatie (`FlattenRefused`) : racine, tableau d'objets,
//!   stratégie autre que `Columns`, tables, routes ou colonnes aplaties à elle, qui seraient perdues (#170).
//! - fn `toml_str` — helper de lecture d'une clé TOML en `String`.
//! - fn `has_nonempty_suffix_columns` — vrai si `suffix_columns` ou `prefix_columns` est un array TOML non vide.
//! - fn `conflicting_strategy_override` — détecte un conflit `strategy` vs `suffix_columns`
//!   (#31, `suffix_columns` gagne toujours).
//! - fn `apply_strategy_override` — applique la clé `strategy` (`unpivot`/`jsonb`/`columns`/`flatten`/`skip`, ces deux
//!   derniers reportés après la boucle) ; une valeur retirée (`normalize_dynamic_keys`, #200 ; `structured_pivot`,
//!   #267) donne son avertissement.
//! - fn `refused_at_root` — vrai si la stratégie demande à la racine une ligne par clé (#172).
//! - fn `suffix_list_of` — les `suffix_columns` (ou `prefix_columns`, #199) d'une table dans la config, avec leur côté.
//! - fn `apply_suffix_columns_override` — applique `suffix_columns` : la grille part dans un compagnon `_unpivot` (#163).
//! - fn `suffix_columns_already_applied` — vrai si la table est déjà l'identité de ces `suffix_columns` (#129).
//! - fn `require_columns_strategy` — refuse un override qui suppose une table encore en `Columns`.
//! - fn `type_map_of` — observations factices tirées des types des colonnes d'un schéma figé (sans tableaux PG ni JSONB).
//! - fn `apply_column_type_overrides` — applique les overrides de type par colonne.
//! - fn `override_column_type` — change le type d'une colonne, ou dit pourquoi c'est impossible.
//! - fn `apply_group_overrides` — applique les groupes de fusion (`[group.*]`, stratégie `sibling_merge`, ou
//!   `keyed_pivot`, son nom avant #267).
//! - fn `build_merged_keyed_pivot_schema` — construit le schéma fusionné (colonnes union + clé `key`, ou `j2s_key`, comme une fusion `sibling`).
//! - fn `apply_keyed_pivot_merge` — fusionne N tables membres en une seule `SiblingMerge`, routée depuis leur parent
//!   (#171) ; refuse un membre qu'une ligne du groupe ne peut pas garder.
//! - enum `TomlStrategy` — la valeur `strategy` d'une section, lue une fois (#132).
//! - fn `TomlStrategy::name` — le nom TOML de la valeur.
//! - fn `TomlStrategy::parse` — lit une valeur, quelle que soit sa casse ; une inconnue revient en chaîne.
//! - fn `TomlStrategy::of` — la `strategy` d'une section, si c'est une chaîne.
//! - fn `TomlStrategy::refused_on_root` — refusée sur la racine : une ligne par clé (#172), ou `skip` (217b).
//! - fn `TomlStrategy::rebuilds_columns` — reconstruit ou déplace les colonnes de la table (#78).
//! - fn `TomlStrategy::conflicts_with_suffix_columns` — incompatible avec `suffix_columns` (#31).
//! - fn `TomlStrategy::user_override` — l'override que la valeur pose sur la table, s'il y en a un.
//! - fn `already_overridden` — une table qui a déjà un override (IHM, ou TOML gardé par le snapshot) ignore
//!   `strategy`/`suffix_columns` : sans bruit si c'est le même, avec `AlreadyOverridden` sinon (#129).
//! - fn `rebuilds_columns` — vrai si les overrides d'une table reconstruisent ou déplacent ses colonnes (`unpivot`, `jsonb`, `flatten`, `suffix_columns`).
//! - fn `apply_overrides_complete` — enchaîne overrides + groupes de fusion + groupes de colonnes + `exclude_absorbed_children`.
//! - fn `apply_config_file` — lit le TOML et l'applique (`apply_overrides_complete`, puis `reindex_stats`) : le même
//!   appel pour la CLI et l'IHM (#217).
//! - fn `apply_config` — applique une `SchemaConfig` déjà lue (overrides puis statistiques des groupes) :
//!   `apply_config_file`, et l'IHM qui garde son TOML en mémoire (#217).
//! - struct `SkipCascadeWarning` — table retirée par `Skip` ayant entraîné de vrais enfants en cascade.
//! - fn `apply_user_overrides` — applique les overrides IHM (`Unpivot`/`Jsonb`/`Skip`) après chargement
//!   d'un snapshot ; `Skip` retire aussi la table `_wide` compagnon d'un `AutoSplit` et tout vrai
//!   enfant cascadant depuis l'un ou l'autre, à toute profondeur ; retire enfin les tables enfants
//!   absorbées (`exclude_absorbed_children`), comme le chemin TOML (#130).
//! - fn `remove_skipped` — retire les tables `Skip`, leurs compagnons `_wide` et vrais enfants, et note leurs clés sur
//!   les parents restants (#167) : commun au Skip de l'IHM et au `skip` du TOML (217b).
//! - fn `apply_single_user_override` — dispatch `Unpivot`/`Jsonb`/`Columns` pour une seule table.
//! - fn `kept_toml_rebuild` — garde l'override TOML d'un run précédent qui a déjà reconstruit les colonnes,
//!   contre un `Unpivot`/`Columns` de l'IHM (#129).
//! - fn `wide_companions_of_skipped` — compagnons `_wide` des tables `AutoSplit` skip-ées.
//! - fn `close_over_real_children` — fermeture transitive d'un ensemble de tables sur leurs
//!   vrais enfants (`parent_table`), en une passe (schémas triés topologiquement).
//! - fn `compute_skip_cascade` — ensemble complet des tables à retirer pour `Skip` + un
//!   `SkipCascadeWarning` par racine ayant réellement cascadé (`pub` : requête pure réutilisable
//!   par l'IHM pour afficher la cascade avant application).
//! - fn `record_skipped_children` — note sur chaque parent survivant la clé de ses enfants `Skip` (#167), et ses clés de `child_routes` vers eux.
//! - fn `skip_cascade_warning` — avertissement d'une table `Skip` : les vrais enfants emportés avec elle.
//! - fn `prime_tracker_from_pg_type` — reconstruit un `TypeTracker` représentatif depuis un `PgType`
//!   déjà résolu (pour réutiliser `build_suffix_schema_from_list` après finalisation), jamais plus
//!   étroit : `VARCHAR(n)` garde sa longueur, les autres textes donnent `TEXT` (#117).
//! - fn `parse_pg_type` — parse une chaîne de type SQL (avec alias) en `PgType`.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde::Deserialize;

use crate::error::{J2sError, Result};
use crate::schema::column_groups::{
    apply_column_groups, dissolve_column_groups, prune_missing_groups, strategy_name,
};
use crate::schema::finalizer::apply_suffix_unpivot_split;
use crate::schema::suffix_detector::{build_suffix_schema_from_list, declared_suffixes};
use crate::schema::table_schema::{
    ChildKind, ColumnSchema, GridSide, InferredStrategy, KeyShape, SiblingSchema, TableSchema,
    UserOverride,
};
use crate::schema::type_tracker::PgType;
use crate::schema::wide_strategies::{
    apply_flatten, apply_wide_strategy_columns, build_union_columns,
};

/// TOML config file for manual type overrides.
///
/// ```toml
/// [users]
/// age = "INTEGER"
/// created_at = "TIMESTAMP"
///
/// [nutrients]
/// suffix_columns = ["_100g", "_unit", "_label"]
///
/// [users_orders]
/// amount = "DOUBLE PRECISION"
/// ```
///
/// Keys are the `PostgreSQL` column names (sanitized). Values are SQL type strings.
/// Special keys: `strategy`, `suffix_columns`.
/// Définition d'un groupe de fusion (`SiblingMerge` manuel).
#[derive(Debug, Deserialize)]
pub struct GroupConfig {
    pub strategy: String,
    pub members: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct SchemaConfig {
    /// Groupes de fusion : `nom_résultant` → { strategy, members }
    #[serde(default)]
    pub group: HashMap<String, GroupConfig>,
    /// The Pass 1 of the project (217b), read instead of running it again: relative to the folder of the TOML, see
    /// `snapshot_path`. A table named `snapshot` cannot be configured, as one named `group`.
    #[serde(default)]
    pub snapshot: Option<std::path::PathBuf>,
    /// Overrides par table : `table_name` → { `colonne_ou_strategy` → valeur }
    #[serde(flatten)]
    pub tables: HashMap<String, HashMap<String, toml::Value>>,
}

impl SchemaConfig {
    /// The snapshot of the `snapshot` key, relative to the folder of the TOML at `toml_path` (an absolute path is kept):
    /// the folder of the project moves with its files (217b).
    pub fn snapshot_path(&self, toml_path: &Path) -> Option<std::path::PathBuf> {
        let snapshot = self.snapshot.as_ref()?;
        Some(
            toml_path
                .parent()
                .map_or_else(|| snapshot.clone(), |dir| dir.join(snapshot)),
        )
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path).map_err(J2sError::Io)?;
        toml::from_str(&content).map_err(|e| {
            J2sError::InvalidInput(format!(
                "Failed to parse schema config '{}': {}",
                path.display(),
                e
            ))
        })
    }
}

/// Non-fatal warning emitted when a TOML config override references an unknown table,
/// column, type, strategy, or group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigWarning {
    UnknownTable(String),
    UnknownColumn {
        table: String,
        column: String,
    },
    UnknownType {
        table: String,
        column: String,
        type_str: String,
    },
    UnknownStrategy {
        table: String,
        strategy: String,
    },
    /// A `strategy` value that no longer exists (#200, #267): the table keeps the schema the detection gave it.
    RemovedStrategy {
        table: String,
        strategy: String,
    },
    UnknownGroupStrategy {
        group: String,
        strategy: String,
    },
    GroupMergeFailed {
        group: String,
        found: usize,
        expected: usize,
    },
    /// A `sibling_merge` group member that one row of the group can not hold (#171): not an object of the same parent as the
    /// other members, columns rebuilt by a strategy, or child tables of its own. The merge is ignored.
    GroupMemberUnsupported {
        group: String,
        member: String,
    },
    /// Override to `to_strategy` is incompatible with the table's current column layout
    /// (inferred as `from_strategy`). Column names were lost during finalization and cannot
    /// be reconstructed.
    InvalidOverride {
        table: String,
        from_strategy: String,
        to_strategy: String,
    },
    /// Both `strategy` and `suffix_columns` were set for the same table. `suffix_columns`
    /// takes precedence — `strategy` is ignored entirely (see #31).
    ConflictingOverride {
        table: String,
        ignored_strategy: String,
    },
    /// Both `suffix_columns` and `prefix_columns` were set for the same table (#199): `suffix_columns` is applied.
    BothGrids {
        table: String,
    },
    /// A type override targets a PG array column. `parse_pg_type` only builds scalar types, so applying
    /// it would turn the column into a scalar one that Pass 2 fills with NULL: it is ignored (#84).
    ArrayColumnOverride {
        table: String,
        column: String,
        type_str: String,
    },
    /// `strategy` asks the root table for a strategy that writes one row per key (`unpivot`):
    /// the root has no parent row to tie those rows to, so they could not be traced back to their line (#172).
    RootOverride {
        table: String,
        strategy: String,
    },
    /// `column_groups` of a table is not a table of lists of column names (#78).
    ColumnGroupsMalformed {
        table: String,
    },
    /// One group of `column_groups` is not a list of column names (#78).
    ColumnGroupMalformed {
        table: String,
        group: String,
    },
    /// A group lists a column the table does not have (#78): the group is ignored.
    ColumnGroupUnknownColumn {
        table: String,
        group: String,
        column: String,
    },
    /// A column is listed twice, or is already in `other`, an earlier group (#78): the group is ignored.
    ColumnGroupColumnRepeated {
        table: String,
        group: String,
        column: String,
        other: String,
    },
    /// A group lists a column that json2sql generates (`j2s_*`) (#78): the group is ignored.
    ColumnGroupGeneratedColumn {
        table: String,
        group: String,
        column: String,
    },
    /// A group has fewer columns than `minimum` (#78): the group is ignored.
    ColumnGroupTooSmall {
        table: String,
        group: String,
        found: usize,
        minimum: usize,
    },
    /// The table the group would become already exists, or another group of the config gets the same name (#78).
    ColumnGroupNameTaken {
        table: String,
        group: String,
        name: String,
    },
    /// The table already has an override (`by`, from the IHM or an earlier run of the TOML) that rebuilt its
    /// columns: the TOML key `ignored` would rebuild them again from the result (#129), it is ignored.
    AlreadyOverridden {
        table: String,
        by: String,
        ignored: String,
    },
    /// The table's effective strategy is not `Columns` or `AutoSplit` (#78): its groups are ignored.
    ColumnGroupParentStrategy {
        table: String,
        strategy: String,
    },
    /// The groups of the table would take all its data columns (#78): they are ignored.
    ColumnGroupEmptiesParent {
        table: String,
    },
    /// The automatic groups of the table have `fusions` fusions of families to confirm that its data signals could
    /// not judge, because they are off for `reason` (no Pass 1 sample, columns the sample does not hold…): the table is
    /// grouped by its names alone, the fusions are not applied (#155). The message says it in plain words (#199).
    ColumnGroupFusionUnconfirmed {
        table: String,
        fusions: usize,
        reason: String,
    },
    /// The table has `keys` keys above the group floor, more than the lexical grouping reads (`MAX_COLUMNS`): it gets
    /// no automatic group, the split alone cuts it (#238).
    ColumnGroupTooManyKeys {
        table: String,
        keys: usize,
    },
    /// `flatten` keeps only the scalar fields of one object (#170): `reason` says what of the table it would lose (an
    /// array of objects, columns that are not its fields, tables of its own…). The table stays as it is.
    FlattenRefused {
        table: String,
        reason: String,
    },
    /// Not a problem, a notice (#264): the numbered list of `table` the sample confirms left it for the table of rows
    /// `list`, one row per filled rank.
    NumberedList {
        table: String,
        list: String,
    },
}

impl ConfigWarning {
    #[allow(clippy::too_many_lines)] // one message per variant
    pub fn to_message(&self) -> String {
        match self {
            Self::UnknownTable(t) =>
                format!("schema-config: table '{t}' not found in inferred schema"),
            Self::UnknownColumn { table, column } =>
                format!("schema-config: column '{table}.{column}' not found"),
            Self::UnknownType { table, column, type_str } =>
                format!("schema-config: unknown type '{type_str}' for '{table}.{column}', ignored"),
            Self::UnknownStrategy { table, strategy } =>
                format!("schema-config: unknown strategy '{strategy}' for '{table}', ignored"),
            Self::RemovedStrategy { table, strategy } => {
                let hint = if strategy == "structured_pivot" {
                    "suffix_columns alone applies the suffix grid, remove the strategy line"
                } else {
                    "objects under dynamic keys are fused automatically (sibling); tune it with --sibling-threshold / \
                     --sibling-jaccard"
                };
                format!("schema-config: strategy '{strategy}' for '{table}' no longer exists, ignored: {hint}")
            }
            Self::UnknownGroupStrategy { group, strategy } =>
                format!("schema-config: unknown group strategy '{strategy}' for group '{group}', ignored: the group strategy is sibling_merge"),
            Self::GroupMergeFailed { group, found, expected } =>
                format!("group '{group}': {found}/{expected} member(s) found, merge ignored"),
            Self::GroupMemberUnsupported { group, member } =>
                format!("group '{group}': member '{member}' must be an object of the same parent as the others, in columns, without child tables — merge ignored"),
            Self::InvalidOverride { table, from_strategy, to_strategy } =>
                format!("schema-config: cannot override '{table}' from {from_strategy} to {to_strategy} — column names are lost after finalization, ignored"),
            Self::ConflictingOverride { table, ignored_strategy } =>
                format!("schema-config: table '{table}' has both 'strategy' and 'suffix_columns' set — suffix_columns takes precedence, ignoring strategy = '{ignored_strategy}'"),
            Self::ArrayColumnOverride { table, column, type_str } =>
                format!("schema-config: '{table}.{column}' is a PG array column, its type cannot be overridden (got '{type_str}'), ignored"),
            Self::RootOverride { table, strategy } if strategy == "skip" =>
                format!("schema-config: '{table}' is the root table, skipping it would import nothing, ignored"),
            Self::RootOverride { table, strategy } =>
                format!("schema-config: '{table}' is the root table, strategy '{strategy}' would cut its rows from the line they come from, ignored"),
            Self::ColumnGroupsMalformed { table } =>
                format!("schema-config: '{table}.column_groups' must be a table of lists of column names, ignored"),
            Self::ColumnGroupMalformed { table, group } =>
                format!("schema-config: group '{group}' of '{table}' must be a list of column names, group ignored"),
            Self::ColumnGroupUnknownColumn { table, group, column } =>
                format!("schema-config: group '{group}' of '{table}': column '{column}' not found, group ignored"),
            Self::ColumnGroupColumnRepeated { table, group, column, other } =>
                format!("schema-config: group '{group}' of '{table}': column '{column}' is already in '{other}', group ignored"),
            Self::ColumnGroupGeneratedColumn { table, group, column } =>
                format!("schema-config: group '{group}' of '{table}': column '{column}' is generated by json2sql and cannot be moved, group ignored"),
            Self::ColumnGroupTooSmall { table, group, found, minimum } =>
                format!("schema-config: group '{group}' of '{table}' has {found} column(s), at least {minimum} are needed, group ignored"),
            Self::ColumnGroupNameTaken { table, group, name } =>
                format!("schema-config: group '{group}' of '{table}' would be the table '{name}', which already exists, group ignored"),
            Self::AlreadyOverridden { table, by, ignored } =>
                format!("schema-config: table '{table}' already has the {by} override, its columns are rebuilt — ignoring {ignored}"),
            Self::ColumnGroupParentStrategy { table, strategy } =>
                format!("schema-config: table '{table}' is {strategy}: only Columns and AutoSplit tables can be split, its column groups are ignored"),
            Self::ColumnGroupEmptiesParent { table } =>
                format!("schema-config: the column groups of '{table}' would take all its data columns, they are ignored"),
            Self::ColumnGroupTooManyKeys { table, keys } =>
                format!("schema-config: '{table}' has {keys} keys above the group floor, more than the column groups read: not grouped, the split alone cuts it"),
            Self::ColumnGroupFusionUnconfirmed { table, fusions, reason } =>
                format!("schema-config: '{table}': {fusions} column group(s) that would merge several name families were not created, because the Pass 1 sample cannot be used for this table ({reason}); each family of columns keeps its own group table"),
            Self::BothGrids { table } =>
                format!("schema-config: table '{table}' has both 'suffix_columns' and 'prefix_columns' set — suffix_columns is applied, prefix_columns ignored"),
            Self::FlattenRefused { table, reason } =>
                format!("schema-config: '{table}' cannot be flattened, {reason}: it stays a table of its own"),
            Self::NumberedList { table, list } => format!(
                "schema-config: numbered list of '{table}' taken out into '{list}', one row per filled rank \
                 (--no-numbered-unpivots, or numbered_unpivot = false in its section, keeps the columns)"
            ),
        }
    }
}

struct DeferredFlatten {
    table_name: String,
    prefix: String,
    max_depth: u8,
}

/// Apply type overrides from `config` to the finalized schemas.
/// Matches by table name and column name (both sanitized `PostgreSQL` identifiers).
/// Unknown tables, columns, types, or strategies are returned as `ConfigWarning` values
/// rather than written to stderr — the caller decides how to display them.
#[allow(clippy::too_many_lines)] // exhaustive dispatch over override kinds; see apply_strategy_override below for same pattern
pub fn apply_overrides(
    schemas: &mut Vec<TableSchema>,
    config: &SchemaConfig,
) -> crate::error::Result<Vec<ConfigWarning>> {
    let mut warnings: Vec<ConfigWarning> = Vec::new();
    let mut deferred_flatten: Vec<DeferredFlatten> = Vec::new();
    let mut deferred_skip: HashMap<String, UserOverride> = HashMap::new();
    // `suffix_columns` creates a `_unpivot` companion: its name must be unique among all tables.
    let mut existing_names: HashSet<String> = schemas.iter().map(|s| s.name.clone()).collect();
    let mut companions: Vec<TableSchema> = Vec::new();

    for (table_name, col_overrides) in &config.tables {
        let already = schemas
            .iter()
            .find(|s| &s.name == table_name)
            .and_then(|s| already_overridden(s, table_name, col_overrides));
        let suffix_applied = suffix_columns_already_applied(schemas, table_name, col_overrides);
        let refused = schemas
            .iter()
            .find(|s| &s.name == table_name)
            .is_some_and(|s| refused_at_root(s, col_overrides));
        if already.is_none() && !suffix_applied && !refused && rebuilds_columns(col_overrides) {
            dissolve_column_groups(schemas, table_name);
        }
        match schemas.iter_mut().find(|s| &s.name == table_name) {
            None => warnings.push(ConfigWarning::UnknownTable(table_name.clone())),
            Some(schema) if already.is_some() => {
                warnings.extend(already.into_iter().flatten());
                warnings.extend(apply_column_type_overrides(
                    schema,
                    table_name,
                    col_overrides,
                ));
            }
            Some(schema) => {
                // suffix_columns always wins over a conflicting `strategy` key (see #31):
                // it's the more specific override and already does the real column work
                // (apply_suffix_columns_override below). A genuinely invalid/misspelled
                // strategy value still runs through apply_strategy_override so its own
                // UnknownStrategy warning fires, as a removed one its RemovedStrategy warning —
                // only a strategy that still exists counts as a real conflict here.
                match conflicting_strategy_override(col_overrides) {
                    Some(ignored_strategy) => warnings.push(ConfigWarning::ConflictingOverride {
                        table: table_name.clone(),
                        ignored_strategy,
                    }),
                    None => warnings.extend(apply_strategy_override(
                        schema,
                        table_name,
                        col_overrides,
                        &mut deferred_flatten,
                        &mut deferred_skip,
                    )),
                }
                if !suffix_applied {
                    let (warns, companion) = apply_suffix_columns_override(
                        schema,
                        table_name,
                        col_overrides,
                        &existing_names,
                    );
                    warnings.extend(warns);
                    if let Some(companion) = companion {
                        existing_names.insert(companion.name.clone());
                        companions.push(companion);
                    }
                }
                warnings.extend(apply_column_type_overrides(
                    schema,
                    table_name,
                    col_overrides,
                ));
            }
        }
    }

    schemas.extend(companions);
    // Checked once the other overrides are applied, in the order of the TOML: the tables a flatten would lose are the
    // ones left by then (#170). shortcut: a refused table has already given back its column groups (nothing is lost);
    // move the check before `dissolve_column_groups` if they must stay.
    for op in deferred_flatten {
        match flatten_refusal(schemas, &op.table_name) {
            Some(refused) => warnings.push(refused),
            None => apply_flatten(schemas, &op.table_name, &op.prefix, op.max_depth)?,
        }
    }
    // Last: a table flattened into a skipped parent goes with it, a skipped one is no longer there to flatten.
    for w in remove_skipped(schemas, &deferred_skip) {
        eprintln!(
            "  Override strategy: {} → Skip, with its tables {}",
            w.removed_table,
            w.cascaded_children.join(", ")
        );
    }
    Ok(warnings)
}

/// Why `table` can not be flattened, if it can not (#170). `apply_flatten` copies its columns into its parent, which
/// reads them from the object of its key, and removes the table and every table under it: an array of objects, columns
/// that are not the object's own fields (Unpivot, Jsonb…), tables, routes or flattened columns of its own would be lost
/// without an anomaly.
fn flatten_refusal(schemas: &[TableSchema], table: &str) -> Option<ConfigWarning> {
    let child = schemas.iter().find(|s| s.name == table)?;
    let own_tables: Vec<&str> = schemas
        .iter()
        .filter(|s| s.parent_table.as_deref() == Some(table))
        .map(|s| s.name.as_str())
        .collect();
    let reason = if child.parent_table.is_none() {
        "it is the root table".to_string()
    } else if child.child_kind == Some(ChildKind::ObjectArray) {
        "it is an array of objects".to_string()
    } else if !matches!(*child.effective_strategy(), InferredStrategy::Columns) {
        format!("its strategy is {}, not Columns", strategy_name(child))
    } else if !own_tables.is_empty() {
        format!("its own tables would be lost ({})", own_tables.join(", "))
    } else if !child.child_routes.is_empty() {
        "it routes keys to other tables".to_string()
    } else if !child.flatten_sources.is_empty() {
        "it already has flattened columns".to_string()
    } else {
        return None;
    };
    Some(ConfigWarning::FlattenRefused {
        table: table.to_string(),
        reason,
    })
}

/// The keys of a table section that are not column names (#132). `id_column` belonged to the removed
/// `normalize_dynamic_keys` (#200): an older TOML that still has it is not taken for a column.
const RESERVED_KEYS: [&str; 9] = [
    "strategy",
    "suffix_columns",
    "prefix_columns",
    "id_column",
    "prefix",
    "max_depth",
    "column_groups",
    "numbered_unpivot",
    // `numbered_unpivot` before #267, still read.
    "numbered_pivot",
];

/// The `strategy` value of a table section, read once (#132): each rule below is a `match` with no default arm, so a new
/// value does not compile until every rule says what it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TomlStrategy {
    Unpivot,
    Jsonb,
    Columns,
    /// Removed (#267): it did nothing, `suffix_columns` alone applies the grid; kept to give its own warning.
    StructuredPivot,
    Flatten,
    /// The table and its children are not imported, as the IHM Skip (217b).
    Skip,
    /// Removed (#200): kept to give its own warning.
    NormalizeDynamicKeys,
}

impl TomlStrategy {
    const ALL: [Self; 7] = [
        Self::Unpivot,
        Self::Jsonb,
        Self::Columns,
        Self::StructuredPivot,
        Self::Flatten,
        Self::Skip,
        Self::NormalizeDynamicKeys,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::Unpivot => "unpivot",
            Self::Jsonb => "jsonb",
            Self::Columns => "columns",
            Self::StructuredPivot => "structured_pivot",
            Self::Flatten => "flatten",
            Self::Skip => "skip",
            Self::NormalizeDynamicKeys => "normalize_dynamic_keys",
        }
    }

    /// The value, whatever its case; an unknown one comes back lowercased, for its warning.
    fn parse(value: &str) -> std::result::Result<Self, String> {
        let value = value.to_lowercase();
        // `pivot` before #267, still read.
        let value = if value == "pivot" {
            "unpivot".to_string()
        } else {
            value
        };
        Self::ALL
            .into_iter()
            .find(|s| s.name() == value)
            .ok_or(value)
    }

    /// The `strategy` of a section, if it is a string.
    fn of(
        col_overrides: &HashMap<String, toml::Value>,
    ) -> Option<std::result::Result<Self, String>> {
        toml_str(col_overrides, "strategy").map(|s| Self::parse(&s))
    }

    /// Refused on the root: one row per key has no parent row to tie them to (#172), and a skipped root would
    /// leave nothing to import.
    const fn refused_on_root(self) -> bool {
        match self {
            Self::Unpivot | Self::Skip => true,
            Self::Jsonb
            | Self::Columns
            | Self::StructuredPivot
            | Self::Flatten
            | Self::NormalizeDynamicKeys => false,
        }
    }

    /// Rebuilds the columns of the table or takes them to another table: a table split into column groups gets them
    /// back first, or the columns now in the group tables would be missing from the result (#78).
    const fn rebuilds_columns(self) -> bool {
        match self {
            Self::Unpivot | Self::Jsonb | Self::Flatten => true,
            // the group tables of a skipped table go with it (real children)
            Self::Columns | Self::StructuredPivot | Self::Skip | Self::NormalizeDynamicKeys => {
                false
            }
        }
    }

    /// Cannot be combined with `suffix_columns`, which always wins (#31).
    const fn conflicts_with_suffix_columns(self) -> bool {
        match self {
            Self::Unpivot | Self::Jsonb | Self::Columns | Self::Flatten | Self::Skip => true,
            Self::StructuredPivot | Self::NormalizeDynamicKeys => false,
        }
    }

    /// The override this value records on the table, when it records one.
    const fn user_override(self) -> Option<UserOverride> {
        match self {
            Self::Unpivot => Some(UserOverride::Unpivot),
            Self::Jsonb => Some(UserOverride::Jsonb),
            Self::Columns => Some(UserOverride::Columns),
            Self::Skip => Some(UserOverride::Skip),
            Self::StructuredPivot | Self::Flatten | Self::NormalizeDynamicKeys => None,
        }
    }
}

/// #129: the table already has an override, the IHM's first (as in `effective_strategy`), then one of an earlier run
/// of the TOML that the snapshot kept; its columns are rebuilt, and a second override would rebuild them from the
/// result. `Some` skips the `strategy` and `suffix_columns` keys: silently when they ask for the same override (a
/// snapshot loaded with the TOML that wrote it), with a warning otherwise. `None` lets them apply.
fn already_overridden(
    schema: &TableSchema,
    table_name: &str,
    col_overrides: &HashMap<String, toml::Value>,
) -> Option<Vec<ConfigWarning>> {
    let (by, prev) = match (schema.ui_override(), schema.toml_override()) {
        (Some(ov), _) => ("IHM", ov),
        (None, Some(ov)) => ("TOML", ov),
        (None, None) => return None,
    };
    let suffix_columns = has_nonempty_suffix_columns(col_overrides);
    let strategy = toml_str(col_overrides, "strategy").map(|s| s.to_lowercase());
    if !suffix_columns && strategy.is_none() {
        return None;
    }
    let asked = TomlStrategy::of(col_overrides)
        .and_then(std::result::Result::ok)
        .and_then(TomlStrategy::user_override);
    let same = !suffix_columns && asked.as_ref() == Some(prev);
    let warning = (!same).then(|| ConfigWarning::AlreadyOverridden {
        table: table_name.to_string(),
        by: format!("{by} {prev:?}"),
        ignored: strategy.map_or_else(
            || "suffix_columns".to_string(),
            |s| format!("strategy = '{s}'"),
        ),
    });
    Some(warning.into_iter().collect())
}

/// True when `strategy` asks the root `schema` for one row per key, which has no parent row to be tied to (#172).
fn refused_at_root(schema: &TableSchema, col_overrides: &HashMap<String, toml::Value>) -> bool {
    schema.parent_table.is_none()
        && matches!(TomlStrategy::of(col_overrides), Some(Ok(s)) if s.refused_on_root())
}

/// True when the overrides of a table rebuild its columns or take them to another table (`suffix_columns`, or a
/// `strategy` that does, `TomlStrategy::rebuilds_columns`).
fn rebuilds_columns(col_overrides: &HashMap<String, toml::Value>) -> bool {
    has_nonempty_suffix_columns(col_overrides)
        || matches!(TomlStrategy::of(col_overrides), Some(Ok(s)) if s.rebuilds_columns())
}

fn toml_str(map: &HashMap<String, toml::Value>, key: &str) -> Option<String> {
    map.get(key).and_then(|v| {
        if let toml::Value::String(s) = v {
            Some(s.clone())
        } else {
            None
        }
    })
}

/// True when the table has a non-empty `suffix_columns` or `prefix_columns` (#199): a grid to apply.
fn has_nonempty_suffix_columns(col_overrides: &HashMap<String, toml::Value>) -> bool {
    suffix_list_of(col_overrides).is_some()
}

/// Returns the `strategy` value to ignore if this table's config combines a recognized
/// `strategy` with a non-empty `suffix_columns` — a real conflict per #31 (`suffix_columns`
/// always wins). Returns `None` for: no `strategy` key, a non-string value, a removed value
/// such as `"structured_pivot"` or an unrecognized one (left to `apply_strategy_override`'s
/// own `RemovedStrategy` / `UnknownStrategy` warning), or no `suffix_columns`.
fn conflicting_strategy_override(col_overrides: &HashMap<String, toml::Value>) -> Option<String> {
    if !has_nonempty_suffix_columns(col_overrides) {
        return None;
    }
    let strategy_str = toml_str(col_overrides, "strategy")?;
    TomlStrategy::parse(&strategy_str)
        .is_ok_and(TomlStrategy::conflicts_with_suffix_columns)
        .then_some(strategy_str)
}

#[allow(clippy::too_many_lines)] // exhaustive dispatch over all override strategy variants
fn apply_strategy_override(
    schema: &mut TableSchema,
    table_name: &str,
    col_overrides: &HashMap<String, toml::Value>,
    deferred_flatten: &mut Vec<DeferredFlatten>,
    deferred_skip: &mut HashMap<String, UserOverride>,
) -> Vec<ConfigWarning> {
    let Some(toml::Value::String(strategy_str)) = col_overrides.get("strategy") else {
        return vec![];
    };
    if refused_at_root(schema, col_overrides) {
        return vec![ConfigWarning::RootOverride {
            table: table_name.to_string(),
            strategy: strategy_str.to_lowercase(),
        }];
    }
    let strategy = match TomlStrategy::parse(strategy_str) {
        Ok(strategy) => strategy,
        Err(other) => {
            return vec![ConfigWarning::UnknownStrategy {
                table: table_name.to_string(),
                strategy: other,
            }]
        }
    };
    match strategy {
        TomlStrategy::Unpivot => {
            let original = schema.inferred_strategy.clone();
            eprintln!("  Override strategy: {table_name} → Unpivot");
            apply_wide_strategy_columns(schema, InferredStrategy::Unpivot);
            schema.inferred_strategy = original;
            schema.set_toml_override(Some(UserOverride::Unpivot));
        }
        TomlStrategy::Jsonb => {
            let original = schema.inferred_strategy.clone();
            eprintln!("  Override strategy: {table_name} → Jsonb");
            apply_wide_strategy_columns(schema, InferredStrategy::Jsonb);
            schema.inferred_strategy = original;
            schema.set_toml_override(Some(UserOverride::Jsonb));
        }
        TomlStrategy::Columns => {
            if let Some(warning) =
                require_columns_strategy(schema, table_name, TomlStrategy::Columns.name())
            {
                return vec![warning];
            }
            eprintln!("  Override strategy: {table_name} → Columns (no-op, already inferred)");
            schema.set_toml_override(Some(UserOverride::Columns));
        }
        // Removed: the sibling fusion does the same, sub-objects and the table's own fields included (#200);
        // `suffix_columns` alone applies a grid, this value did nothing (#267).
        TomlStrategy::StructuredPivot | TomlStrategy::NormalizeDynamicKeys => {
            return vec![ConfigWarning::RemovedStrategy {
                table: table_name.to_string(),
                strategy: strategy.name().to_string(),
            }]
        }
        TomlStrategy::Skip => {
            eprintln!("  Override strategy: {table_name} → Skip");
            deferred_skip.insert(table_name.to_string(), UserOverride::Skip);
        }
        TomlStrategy::Flatten => {
            let prefix =
                toml_str(col_overrides, "prefix").unwrap_or_else(|| format!("{table_name}_"));
            let max_depth = col_overrides
                .get("max_depth")
                .and_then(|v| {
                    if let toml::Value::Integer(n) = v {
                        u8::try_from(*n).ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(1);
            deferred_flatten.push(DeferredFlatten {
                table_name: table_name.to_string(),
                prefix,
                max_depth,
            });
        }
    }
    vec![]
}

/// The grid of a table's config and its side: `suffix_columns`, else `prefix_columns` (#199); `None` when there is
/// none.
fn suffix_list_of(col_overrides: &HashMap<String, toml::Value>) -> Option<(Vec<String>, GridSide)> {
    let list_of = |key: &str| {
        let Some(toml::Value::Array(arr)) = col_overrides.get(key) else {
            return None;
        };
        let list: Vec<String> = arr
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect();
        (!list.is_empty()).then_some(list)
    };
    list_of("suffix_columns")
        .map(|l| (l, GridSide::Suffix))
        .or_else(|| list_of("prefix_columns").map(|l| (l, GridSide::Prefix)))
}

/// Moves the suffix grid of `schema` to a `_unpivot` companion, returned to be added to the
/// schemas, as the wide-table detection does (#163).
fn apply_suffix_columns_override(
    schema: &mut TableSchema,
    table_name: &str,
    col_overrides: &HashMap<String, toml::Value>,
    existing_names: &HashSet<String>,
) -> (Vec<ConfigWarning>, Option<TableSchema>) {
    let Some((suffix_list, side)) = suffix_list_of(col_overrides) else {
        return (vec![], None);
    };
    let both =
        (side == GridSide::Suffix && col_overrides.contains_key("prefix_columns")).then(|| {
            ConfigWarning::BothGrids {
                table: table_name.to_string(),
            }
        });
    if let Some(warning) = require_columns_strategy(schema, table_name, "suffix_unpivot") {
        return (vec![warning], None);
    }
    let (suffix_schema, grid) =
        build_suffix_schema_from_list(&suffix_list, side, &type_map_of(schema));
    eprintln!("  Override strategy: {table_name} → SuffixUnpivot ({side:?}: {suffix_list:?})");
    let stable = crate::schema::registry::RegistryConfig::default().stable_threshold;
    let companion = apply_suffix_unpivot_split(schema, suffix_schema, grid, stable, existing_names);
    (both.into_iter().collect(), Some(companion))
}

/// #129: `table_name` is already the identity table of these `suffix_columns` (a snapshot saved
/// after the override, loaded with the same TOML): its `AutoSplit` companion is a
/// `SuffixUnpivot` with the same suffixes.
fn suffix_columns_already_applied(
    schemas: &[TableSchema],
    table_name: &str,
    col_overrides: &HashMap<String, toml::Value>,
) -> bool {
    let Some((wanted, side)) =
        suffix_list_of(col_overrides).map(|(l, side)| (declared_suffixes(&l, side), side))
    else {
        return false;
    };
    let strategy = schemas
        .iter()
        .find(|s| s.name == table_name)
        .map(|s| &s.inferred_strategy);
    let Some(InferredStrategy::AutoSplit {
        wide_table_name, ..
    }) = strategy
    else {
        return false;
    };
    schemas
        .iter()
        .find(|s| &s.name == wide_table_name)
        .is_some_and(|c| {
            matches!(&c.inferred_strategy, InferredStrategy::SuffixUnpivot(ss)
            if ss.side == side && ss.suffix_cols.iter().map(|sc| &sc.suffix).eq(wanted.iter()))
        })
}

/// Same compatibility guard for the `columns` strategy and `suffix_columns`: once a table is
/// no longer Columns (SiblingMerge/AutoSplit/Unpivot via cascade/wide-table detection), its
/// column names are gone and the override can't be applied safely — reject rather than
/// silently overwrite (#31).
fn require_columns_strategy(
    schema: &TableSchema,
    table_name: &str,
    to_strategy: &str,
) -> Option<ConfigWarning> {
    if matches!(schema.inferred_strategy, InferredStrategy::Columns) {
        return None;
    }
    let from = format!("{:?}", schema.inferred_strategy);
    Some(ConfigWarning::InvalidOverride {
        table: table_name.to_string(),
        from_strategy: from.split('(').next().unwrap_or("Unknown").to_string(),
        to_strategy: to_strategy.to_string(),
    })
}

/// At config-apply time the schema is already finalized (columns are resolved): one observation
/// per scalar data column, typed by a dummy `TypeTracker` primed from its type, lets
/// `build_suffix_schema_from_list` widen types correctly.
fn type_map_of(schema: &TableSchema) -> crate::schema::stats::ObservedKeys {
    let mut type_map = indexmap::IndexMap::new();
    // PG array and JSONB columns hold arrays and objects, which Pass 2 never sends to the
    // pivot: they stay on the identity table, as the detection's `scalar_keys` keeps them out.
    for col in schema
        .data_columns()
        .filter(|c| !matches!(c.pg_type, PgType::Array(_) | PgType::Jsonb))
    {
        let mut tracker = crate::schema::type_tracker::TypeTracker::new(256);
        prime_tracker_from_pg_type(&mut tracker, &col.pg_type);
        let observed = crate::schema::stats::ColumnStats {
            table_name: schema.name.clone(),
            column_name: col.name.clone(),
            original_name: col.original_name.clone(),
            pg_type: tracker.to_pg_type(),
            total_count: tracker.total_count,
            null_count: tracker.null_count,
            type_histogram: Vec::new(),
        };
        type_map.insert(col.original_name.clone(), observed);
    }
    type_map
}

fn apply_column_type_overrides(
    schema: &mut TableSchema,
    table_name: &str,
    col_overrides: &HashMap<String, toml::Value>,
) -> Vec<ConfigWarning> {
    let mut warnings = Vec::new();
    for (col_name, value) in col_overrides {
        if RESERVED_KEYS.contains(&col_name.as_str()) {
            // `numbered_unpivot` is read as a boolean only (#264): said, so that `"false"` does not do nothing unseen
            if matches!(col_name.as_str(), "numbered_unpivot" | "numbered_pivot")
                && !value.is_bool()
            {
                warnings.push(ConfigWarning::UnknownType {
                    table: table_name.to_string(),
                    column: col_name.clone(),
                    type_str: value.to_string(),
                });
            }
            continue;
        }
        let toml::Value::String(type_str) = value else {
            // Said, not skipped: `[t.columns]` or `age = 5` would otherwise do nothing unseen (#131).
            warnings.push(ConfigWarning::UnknownType {
                table: table_name.to_string(),
                column: col_name.clone(),
                type_str: value.to_string(),
            });
            continue;
        };
        warnings.extend(override_column_type(schema, table_name, col_name, type_str));
    }
    warnings
}

/// Set the type of column `col_name` to `type_str`, or say why it can't be.
fn override_column_type(
    schema: &mut TableSchema,
    table_name: &str,
    col_name: &str,
    type_str: &str,
) -> Option<ConfigWarning> {
    let (table, column) = (table_name.to_string(), col_name.to_string());
    let Some(col) = schema.columns.iter_mut().find(|c| c.name == col_name) else {
        return Some(ConfigWarning::UnknownColumn { table, column });
    };
    let type_str = type_str.to_string();
    // checked first: any type override would turn the array into a scalar column (#84)
    if matches!(col.pg_type, PgType::Array(_)) {
        return Some(ConfigWarning::ArrayColumnOverride {
            table,
            column,
            type_str,
        });
    }
    let Some(pg_type) = parse_pg_type(&type_str) else {
        return Some(ConfigWarning::UnknownType {
            table,
            column,
            type_str,
        });
    };
    let (from, to) = (col.pg_type.as_sql(), pg_type.as_sql());
    eprintln!("  Override: {table_name}.{col_name} {from} → {to}");
    col.pg_type = pg_type;
    None
}

/// Appliquer les groupes de fusion définis dans la config.
/// Doit être appelé APRÈS `apply_overrides` et AVANT la sauvegarde du snapshot.
pub fn apply_group_overrides(
    schemas: &mut Vec<TableSchema>,
    config: &SchemaConfig,
) -> Vec<ConfigWarning> {
    let mut warnings = Vec::new();
    for (group_name, group_cfg) in &config.group {
        match group_cfg.strategy.to_lowercase().as_str() {
            // `keyed_pivot` before #267, still read
            "sibling_merge" | "keyed_pivot" => {
                if let Some(w) = apply_keyed_pivot_merge(schemas, group_name, &group_cfg.members) {
                    warnings.push(w);
                }
            }
            other => warnings.push(ConfigWarning::UnknownGroupStrategy {
                group: group_name.clone(),
                strategy: other.to_string(),
            }),
        }
    }
    warnings
}

/// Apply all config overrides in sequence, then re-run child exclusion.
///
/// Strategy overrides may change a parent table from `Columns` to `Jsonb`/`Unpivot`, which
/// means its former child tables would receive no data. `exclude_absorbed_children` removes
/// them so Pass 2 never tries to insert into non-existent tables.
pub fn apply_overrides_complete(
    schemas: &mut Vec<TableSchema>,
    config: &SchemaConfig,
) -> crate::error::Result<Vec<ConfigWarning>> {
    let mut warnings = apply_overrides(schemas, config)?;
    warnings.extend(apply_group_overrides(schemas, config));
    warnings.extend(apply_column_groups(schemas, config)?);
    crate::schema::finalizer::exclude_absorbed_children(schemas);
    Ok(warnings)
}

/// Read the TOML at `path` and apply it with `apply_overrides_complete`, then move the statistics of the columns
/// that went to a group table: what the CLI (`--schema-config`) and the UI both do, before the split (#200, #217).
pub fn apply_config_file(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<crate::schema::stats::ColumnStats>,
    path: &Path,
) -> Result<Vec<ConfigWarning>> {
    apply_config(schemas, stats, &SchemaConfig::from_file(path)?)
}

/// Apply `config` with `apply_overrides_complete`, then move the statistics of the columns that went to a group table:
/// `apply_config_file` once the TOML is read, and the UI on the TOML it keeps in memory (#217).
pub fn apply_config(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<crate::schema::stats::ColumnStats>,
    config: &SchemaConfig,
) -> Result<Vec<ConfigWarning>> {
    let warnings = apply_overrides_complete(schemas, config)?;
    crate::schema::column_groups::reindex_stats(schemas, stats);
    Ok(warnings)
}

#[allow(clippy::too_many_lines)] // struct construction pipeline: generated cols → key col → union cols → strategy
fn build_merged_keyed_pivot_schema(group_name: &str, cloned: &[TableSchema]) -> TableSchema {
    let refs: Vec<&TableSchema> = cloned.iter().collect();
    let first = &cloned[0];
    let mut merged = TableSchema::new(
        group_name.to_string(),
        vec![group_name.to_string()],
        first.depth,
    );
    merged.parent_table.clone_from(&first.parent_table);
    merged.child_kind.clone_from(&first.child_kind);
    merged
        .columns
        .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
    if let Some(ref parent) = first.parent_table {
        merged.columns.push(ColumnSchema::parent_fk(parent));
    }
    if first.has_order_column() {
        merged
            .columns
            .push(ColumnSchema::generated("j2s_order", PgType::BigInt));
    }
    let union_cols = build_union_columns(&refs);
    // Same name as an automatic `sibling` fusion (#210).
    let key_col_name = crate::schema::cascading::detection::key_column_name(&union_cols);
    merged.columns.push(ColumnSchema {
        name: key_col_name.clone(),
        original_name: key_col_name.clone(),
        pg_type: PgType::Text,
        not_null: true,
        is_generated: false,
        is_parent_fk: false,
        numeric_scale: None,
    });
    merged.columns.extend(union_cols);
    merged.inferred_strategy = InferredStrategy::SiblingMerge(SiblingSchema {
        key_col_name,
        key_shape: KeyShape::Mixed,
        array_children: false,
        wide_table_name: None,
    });
    merged
}

#[allow(clippy::too_many_lines)] // one merge: member guard, merged table, then the parent's routes (#171)
fn apply_keyed_pivot_merge(
    schemas: &mut Vec<TableSchema>,
    group_name: &str,
    members: &[String],
) -> Option<ConfigWarning> {
    let mut indices: Vec<usize> = members
        .iter()
        .filter_map(|name| schemas.iter().position(|s| &s.name == name))
        .collect();

    if indices.len() < 2 {
        return Some(ConfigWarning::GroupMergeFailed {
            group: group_name.to_string(),
            found: indices.len(),
            expected: members.len(),
        });
    }
    indices.sort_unstable();
    let insert_pos = indices[0];
    let parent = schemas[insert_pos].parent_table.clone();
    // Une ligne du groupe ne garde que les colonnes d'un objet : un tableau, un autre parent, des colonnes reconstruites
    // ou des tables enfants seraient perdus (#171). Les membres restent alors séparés.
    if let Some(m) = indices.iter().map(|&i| &schemas[i]).find(|m| {
        m.child_kind != Some(ChildKind::Object)
            || m.parent_table != parent
            || !matches!(*m.effective_strategy(), InferredStrategy::Columns)
            || schemas
                .iter()
                .any(|s| s.parent_table.as_ref() == Some(&m.name))
    }) {
        return Some(ConfigWarning::GroupMemberUnsupported {
            group: group_name.to_string(),
            member: m.name.clone(),
        });
    }

    // Cloner les membres avant toute mutation
    let cloned: Vec<TableSchema> = indices.iter().map(|&i| schemas[i].clone()).collect();
    let merged = build_merged_keyed_pivot_schema(group_name, &cloned);

    // Retirer les membres du plus grand index au plus petit pour éviter le décalage
    for &i in indices.iter().rev() {
        schemas.remove(i);
    }
    // Le parent route la clé JSON de chaque membre vers le groupe : la Pass 2 y écrit une ligne de cette clé (#171).
    // Un parent qui absorbe ses enfants (Jsonb, Unpivot…) garde leurs données : sans route, le groupe part avec eux.
    if let Some(p) = schemas
        .iter_mut()
        .find(|s| Some(&s.name) == parent.as_ref() && !s.absorbs_children())
    {
        for key in cloned.iter().filter_map(|m| m.path.last()) {
            p.child_routes.insert(key.clone(), group_name.to_string());
        }
    }
    schemas.insert(insert_pos, merged);

    eprintln!(
        "  Groupe '{}' : {} tables → 1 (SiblingMerge)",
        group_name,
        indices.len()
    );
    None
}

/// Recorded when a `Skip` (direct, or via an `AutoSplit` `_wide` companion) cascades onto
/// real children (`parent_table` pointing at a removed table, at any depth).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkipCascadeWarning {
    pub removed_table: String,
    pub cascaded_children: Vec<String>,
}

/// Apply IHM strategy overrides (`Unpivot | Jsonb | Skip`) to a mutable schema slice.
///
/// Called by the CLI after loading a snapshot that includes `strategy_overrides`.
/// `Skip` removes the table — and if it had `AutoSplit`, also removes the companion
/// `_wide` table, along with any real children cascading transitively from either
/// (see [`SkipCascadeWarning`]). `Unpivot` and `Jsonb` rebuild the columns and set `ui_override`
/// (`inferred_strategy` is left as it was); the child tables they absorb are then removed, as the
/// TOML path does in [`apply_overrides_complete`] (#130).
pub fn apply_user_overrides(
    schemas: &mut Vec<TableSchema>,
    overrides: &HashMap<String, UserOverride>,
) -> Vec<SkipCascadeWarning> {
    for (table_name, ov) in overrides {
        let is_root = schemas
            .iter()
            .any(|s| &s.name == table_name && s.parent_table.is_none());
        if is_root && matches!(ov, UserOverride::Unpivot) {
            // No parent row to tie one row per key to: they could not be traced back to their line (#172).
            eprintln!(
                "WARNING: '{table_name}' is the root table, the IHM Unpivot override is ignored"
            );
            continue;
        }
        if matches!(ov, UserOverride::Unpivot | UserOverride::Jsonb) {
            dissolve_column_groups(schemas, table_name);
        }
        if let Some(s) = schemas.iter_mut().find(|s| &s.name == table_name) {
            apply_single_user_override(s, ov);
        }
    }

    let warnings = remove_skipped(schemas, overrides);
    crate::schema::finalizer::exclude_absorbed_children(schemas);
    prune_missing_groups(schemas);
    warnings
}

/// Remove the tables `Skip` in `overrides`, their `_wide` companions and real children (`compute_skip_cascade`), and
/// note their keys on the parents left (#167): the same for the IHM Skip and the TOML `skip` (217b).
fn remove_skipped(
    schemas: &mut Vec<TableSchema>,
    overrides: &HashMap<String, UserOverride>,
) -> Vec<SkipCascadeWarning> {
    let (removed, warnings) = compute_skip_cascade(schemas, overrides);
    record_skipped_children(schemas, &removed);
    schemas.retain(|s| !removed.contains(&s.name));
    prune_missing_groups(schemas);
    warnings
}

/// Mutate a single schema in place for the `Unpivot`/`Jsonb`/`Columns` branches of
/// `apply_user_overrides`. `Skip` and the remaining variants are no-ops here — `Skip` is
/// handled separately by [`compute_skip_cascade`].
fn apply_single_user_override(s: &mut TableSchema, ov: &UserOverride) {
    if kept_toml_rebuild(s, ov) {
        return;
    }

    match ov {
        UserOverride::Unpivot | UserOverride::Jsonb => {
            let strategy = if matches!(ov, UserOverride::Unpivot) {
                InferredStrategy::Unpivot
            } else {
                InferredStrategy::Jsonb
            };
            let original = s.inferred_strategy.clone();
            apply_wide_strategy_columns(s, strategy);
            s.inferred_strategy = original;
            if s.ui_override().is_none() {
                s.set_ui_override(Some(ov.clone()));
            }
        }
        UserOverride::Columns => {
            if matches!(s.inferred_strategy, InferredStrategy::Columns) && s.ui_override().is_none()
            {
                s.set_ui_override(Some(UserOverride::Columns));
            }
        }
        UserOverride::Skip | UserOverride::Flatten { .. } => {}
    }
}

/// #129: true when a TOML override of an earlier run (kept by the snapshot) already rebuilt the columns of `s`, and
/// `ov` is then fully handled here.
fn kept_toml_rebuild(s: &mut TableSchema, ov: &UserOverride) -> bool {
    // The same override keeps the columns; Jsonb rebuilds them right from any columns; Unpivot or Columns would read
    // key/value or data as the table's own columns, so the TOML one stays (`load` may have set `ui_override`: cleared).
    let rebuilt_by_toml = s
        .toml_override()
        .filter(|t| matches!(t, UserOverride::Unpivot | UserOverride::Jsonb));
    if let Some(toml) = rebuilt_by_toml.cloned() {
        if &toml == ov {
            s.set_ui_override(Some(ov.clone()));
            return true;
        }
        if matches!(ov, UserOverride::Unpivot | UserOverride::Columns) {
            eprintln!(
                "WARNING: '{}': the TOML {toml:?} override already rebuilt its columns, the IHM {ov:?} override is ignored",
                s.name
            );
            s.set_ui_override(None);
            return true;
        }
    }
    false
}

/// Companion `_wide` table for each `AutoSplit` table being skipped, keyed by the Skip root
/// name. Unlike a real child, the companion isn't reachable via `parent_table` — it's a
/// sibling table generated by the `AutoSplit` strategy, so it must be seeded explicitly.
fn wide_companions_of_skipped(
    schemas: &[TableSchema],
    overrides: &HashMap<String, UserOverride>,
) -> HashMap<String, String> {
    overrides
        .iter()
        .filter_map(|(name, ov)| {
            if !matches!(ov, UserOverride::Skip) {
                return None;
            }
            schemas.iter().find(|s| &s.name == name).and_then(|s| {
                if let InferredStrategy::AutoSplit {
                    wide_table_name, ..
                } = &s.inferred_strategy
                {
                    Some((name.clone(), wide_table_name.clone()))
                } else {
                    None
                }
            })
        })
        .collect()
}

/// Every table reachable from `seed` through `parent_table`, at any depth, plus `seed` itself.
/// `schemas` must be topologically sorted (parent before child) — a single forward pass then
/// suffices, same technique as `collect_surviving_route_targets` in `finalizer/guard.rs`.
fn close_over_real_children(schemas: &[TableSchema], seed: HashSet<String>) -> HashSet<String> {
    let mut closure = seed;
    for schema in schemas {
        if let Some(ref parent) = schema.parent_table {
            if closure.contains(parent) {
                closure.insert(schema.name.clone());
            }
        }
    }
    closure
}

/// Note on each surviving parent the key of its children in `removed`, so Pass 2 knows they were dropped on purpose
/// (#167).
fn record_skipped_children(schemas: &mut [TableSchema], removed: &HashSet<String>) {
    let mut skipped: Vec<(String, String)> = schemas
        .iter()
        .filter(|s| removed.contains(&s.name))
        .filter_map(|s| Some((s.parent_table.clone()?, s.path.last()?.clone())))
        .collect();
    // A route key is not always the path segment of its target (`fr` → `…_selected_key`).
    skipped.extend(schemas.iter().flat_map(|s| {
        s.child_routes
            .iter()
            .filter(|(_, target)| removed.contains(*target))
            .map(|(key, _)| (s.name.clone(), key.clone()))
    }));
    for (parent, segment) in skipped {
        if let Some(p) = schemas
            .iter_mut()
            .find(|s| s.name == parent && !removed.contains(&s.name))
        {
            if !p.skipped_children.contains(&segment) {
                p.skipped_children.push(segment);
            }
        }
    }
}

/// Compute the full set of tables to remove for `Skip` (direct roots, their wide companions,
/// and every real child cascading transitively from either), plus one [`SkipCascadeWarning`]
/// per direct root that actually took a real child down with it.
///
/// A table the user Skip-ed directly is always reported as its own root, never folded into
/// another root's `cascaded_children` — even if it's also reachable by cascade from that root.
///
/// Public so callers that need to *display* the cascade (e.g. the GUI, before the user commits
/// to an import) can query it without mutating `schemas`, the way [`apply_user_overrides`] does.
pub fn compute_skip_cascade(
    schemas: &[TableSchema],
    overrides: &HashMap<String, UserOverride>,
) -> (HashSet<String>, Vec<SkipCascadeWarning>) {
    let wide_companion = wide_companions_of_skipped(schemas, overrides);
    let direct_skip_roots: HashSet<String> = overrides
        .iter()
        .filter(|(name, ov)| {
            matches!(ov, UserOverride::Skip) && schemas.iter().any(|s| &s.name == *name)
        })
        .map(|(name, _)| name.clone())
        .collect();

    let mut seed = direct_skip_roots.clone();
    seed.extend(wide_companion.values().cloned());
    let removed = close_over_real_children(schemas, seed);

    let mut warnings: Vec<SkipCascadeWarning> = direct_skip_roots
        .iter()
        .filter_map(|root| skip_cascade_warning(schemas, root, &wide_companion, &direct_skip_roots))
        .collect();
    warnings.sort_by(|a, b| a.removed_table.cmp(&b.removed_table));

    (removed, warnings)
}

/// The warning for one Skip-ed table `root`: the real children it takes down with it (through
/// its wide companion too), other directly Skip-ed tables left out. `None` when there are none.
fn skip_cascade_warning(
    schemas: &[TableSchema],
    root: &String,
    wide_companion: &HashMap<String, String>,
    direct_skip_roots: &HashSet<String>,
) -> Option<SkipCascadeWarning> {
    let mut own_seed = HashSet::from([root.clone()]);
    if let Some(wide_name) = wide_companion.get(root) {
        own_seed.insert(wide_name.clone());
    }
    let mut cascaded: Vec<String> = close_over_real_children(schemas, own_seed)
        .into_iter()
        .filter(|name| name != root && !direct_skip_roots.contains(name))
        .collect();
    if cascaded.is_empty() {
        return None;
    }
    cascaded.sort();
    Some(SkipCascadeWarning {
        removed_table: root.clone(),
        cascaded_children: cascaded,
    })
}

/// Prime a `TypeTracker` with a representative observation so `to_pg_type()` returns the
/// given `PgType` or a wider one, never a narrower one. Used when rebuilding type maps from
/// already-resolved column schemas: `VARCHAR(n)` keeps its length (plus the margin of
/// `to_pg_type`), the other text types come back as `TEXT` (#117: they were `VARCHAR(1)`).
const fn prime_tracker_from_pg_type(
    tracker: &mut crate::schema::type_tracker::TypeTracker,
    pg_type: &PgType,
) {
    use crate::schema::type_tracker::InferredType;
    let inferred = match pg_type {
        PgType::Integer => InferredType::Integer,
        PgType::BigInt => InferredType::BigInt,
        PgType::DoublePrecision => InferredType::Float,
        PgType::Boolean => InferredType::Boolean,
        PgType::Uuid => InferredType::Uuid,
        PgType::Date => InferredType::Date,
        PgType::Timestamp => InferredType::Timestamp,
        PgType::VarChar(n) => {
            tracker.max_len = *n;
            InferredType::Varchar
        }
        // JSONB and arrays never reach a grid (`type_map_of`); TEXT would hold them anyway.
        PgType::Text | PgType::Jsonb | PgType::Array(_) => {
            tracker.max_len = u32::MAX; // above any `text_threshold`
            InferredType::Text
        }
    };
    tracker.type_counts[inferred as usize] += 1;
    tracker.total_count += 1;
}

/// Parse a SQL type string into a `PgType`.
/// Supports common aliases (case-insensitive).
fn parse_pg_type(s: &str) -> Option<PgType> {
    match s.trim().to_uppercase().as_str() {
        "INTEGER" | "INT" | "INT4" => Some(PgType::Integer),
        "BIGINT" | "INT8" => Some(PgType::BigInt),
        "DOUBLE PRECISION" | "FLOAT" | "FLOAT8" | "REAL" | "FLOAT4" => {
            Some(PgType::DoublePrecision)
        }
        "BOOLEAN" | "BOOL" => Some(PgType::Boolean),
        "UUID" => Some(PgType::Uuid),
        "DATE" => Some(PgType::Date),
        "TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE" => Some(PgType::Timestamp),
        "TEXT" => Some(PgType::Text),
        // VARCHAR(N), CHARACTER VARYING(N)
        other => ["VARCHAR(", "CHARACTER VARYING("]
            .iter()
            .find_map(|prefix| {
                let inner = other.strip_prefix(prefix)?.strip_suffix(')')?;
                inner.trim().parse::<u32>().ok()
            })
            .map(PgType::VarChar),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods, clippy::too_many_lines))]
mod tests {
    use super::*;

    #[test]
    fn a_toml_that_does_not_parse_is_an_error_naming_the_file_and_changes_nothing() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), "[items\nstrategy = \"jsonb\"\n").unwrap();
        let mut schemas = vec![TableSchema::new(
            "items".to_string(),
            vec!["items".to_string()],
            0,
        )];
        let err = apply_config_file(&mut schemas, &mut Vec::new(), tmp.path()).unwrap_err();
        assert!(
            err.to_string().contains(&tmp.path().display().to_string()),
            "{err}"
        );
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].inferred_strategy, InferredStrategy::Columns);
    }

    /// `[items.columns]` is a nested table, not a type: it is reported, and no column changes (#131).
    #[test]
    fn a_column_type_that_is_not_a_string_is_reported() {
        let mut schema = TableSchema::new("items".to_string(), vec!["items".to_string()], 0);
        schema
            .columns
            .push(ColumnSchema::data("age", PgType::Text, false));
        let mut schemas = vec![schema];
        let config: SchemaConfig =
            toml::from_str("[items.columns]\nage = \"INTEGER\"\n\n[items]\nsize = 5\n").unwrap();
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        let columns: Vec<&str> = warnings
            .iter()
            .filter_map(|w| match w {
                ConfigWarning::UnknownType { column, .. } => Some(column.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(columns.len(), 2, "{warnings:?}");
        assert!(
            columns.contains(&"columns") && columns.contains(&"size"),
            "{warnings:?}"
        );
        assert_eq!(schemas[0].columns[0].pg_type, PgType::Text);
    }

    /// #264: `numbered_unpivot` is read as a boolean only; `"false"` is said, not silently taken for "on".
    #[test]
    fn a_numbered_unpivots_key_that_is_not_a_boolean_is_reported() {
        let mut schemas = vec![TableSchema::new(
            "items".to_string(),
            vec!["items".to_string()],
            0,
        )];
        // `numbered_pivot` before #267, still read: the same check.
        for key in ["numbered_unpivot", "numbered_pivot"] {
            let config: SchemaConfig =
                toml::from_str(&format!("[items]\n{key} = \"false\"\n")).unwrap();
            let warnings = apply_overrides(&mut schemas, &config).unwrap();
            assert!(
                matches!(&warnings[..], [ConfigWarning::UnknownType { column, .. }] if column == key),
                "{key}: {warnings:?}"
            );
        }
        let config: SchemaConfig = toml::from_str("[items]\nnumbered_unpivot = false\n").unwrap();
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(warnings, []);
    }

    #[test]
    fn test_parse_pg_type() {
        assert_eq!(parse_pg_type("INTEGER"), Some(PgType::Integer));
        assert_eq!(parse_pg_type("int"), Some(PgType::Integer));
        assert_eq!(parse_pg_type("BIGINT"), Some(PgType::BigInt));
        assert_eq!(
            parse_pg_type("double precision"),
            Some(PgType::DoublePrecision)
        );
        assert_eq!(parse_pg_type("float"), Some(PgType::DoublePrecision));
        assert_eq!(parse_pg_type("BOOLEAN"), Some(PgType::Boolean));
        assert_eq!(parse_pg_type("bool"), Some(PgType::Boolean));
        assert_eq!(parse_pg_type("UUID"), Some(PgType::Uuid));
        assert_eq!(parse_pg_type("DATE"), Some(PgType::Date));
        assert_eq!(parse_pg_type("TIMESTAMP"), Some(PgType::Timestamp));
        assert_eq!(parse_pg_type("TEXT"), Some(PgType::Text));
        assert_eq!(parse_pg_type("VARCHAR(128)"), Some(PgType::VarChar(128)));
        assert_eq!(
            parse_pg_type("CHARACTER VARYING(64)"),
            Some(PgType::VarChar(64))
        );
        assert_eq!(parse_pg_type("NONSENSE"), None);
    }

    // --- ConfigWarning ---

    #[test]
    fn config_warning_to_message_unknown_table() {
        let w = ConfigWarning::UnknownTable("orders".to_string());
        assert!(w.to_message().contains("orders"));
        assert!(w.to_message().contains("not found"));
    }

    #[test]
    fn config_warning_to_message_unknown_column() {
        let w = ConfigWarning::UnknownColumn {
            table: "users".to_string(),
            column: "age".to_string(),
        };
        let msg = w.to_message();
        assert!(msg.contains("users"));
        assert!(msg.contains("age"));
    }

    #[test]
    fn config_warning_to_message_unknown_type() {
        let w = ConfigWarning::UnknownType {
            table: "users".to_string(),
            column: "age".to_string(),
            type_str: "BADTYPE".to_string(),
        };
        let msg = w.to_message();
        assert!(msg.contains("BADTYPE"));
        assert!(msg.contains("users"));
        assert!(msg.contains("age"));
    }

    #[test]
    fn config_warning_to_message_unknown_strategy() {
        let w = ConfigWarning::UnknownStrategy {
            table: "tags".to_string(),
            strategy: "magic".to_string(),
        };
        let msg = w.to_message();
        assert!(msg.contains("magic"));
        assert!(msg.contains("tags"));
    }

    #[test]
    fn config_warning_to_message_group_merge_failed() {
        let w = ConfigWarning::GroupMergeFailed {
            group: "merged".to_string(),
            found: 1,
            expected: 3,
        };
        let msg = w.to_message();
        assert!(msg.contains("merged"));
        assert!(msg.contains('1'));
        assert!(msg.contains('3'));
    }

    #[test]
    fn config_warning_clone_and_eq() {
        let w = ConfigWarning::UnknownTable("t".to_string());
        assert_eq!(w, ConfigWarning::UnknownTable("t".to_string()));
        assert_ne!(w, ConfigWarning::UnknownTable("other".to_string()));
    }

    // --- apply_overrides + helpers (return Vec<ConfigWarning>) ---

    #[test]
    fn apply_overrides_unknown_table_returns_warning() {
        let mut schemas = vec![simple_table("users")];
        let mut tables = HashMap::new();
        tables.insert("ghost".to_string(), HashMap::new());
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            vec![ConfigWarning::UnknownTable("ghost".to_string())]
        );
    }

    #[test]
    fn apply_overrides_unknown_column_returns_warning() {
        use crate::schema::table_schema::{ColumnSchema, TableSchema};
        let mut schemas = vec![{
            let mut s = TableSchema::new("users".to_string(), vec!["users".to_string()], 0);
            s.columns.push(ColumnSchema {
                name: "name".to_string(),
                original_name: "name".to_string(),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
            s
        }];
        let mut tables = HashMap::new();
        let mut cols = HashMap::new();
        cols.insert(
            "ghost_col".to_string(),
            toml::Value::String("TEXT".to_string()),
        );
        tables.insert("users".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            vec![ConfigWarning::UnknownColumn {
                table: "users".to_string(),
                column: "ghost_col".to_string(),
            }]
        );
    }

    #[test]
    fn apply_overrides_unknown_type_returns_warning() {
        use crate::schema::table_schema::{ColumnSchema, TableSchema};
        let mut schemas = vec![{
            let mut s = TableSchema::new("users".to_string(), vec!["users".to_string()], 0);
            s.columns.push(ColumnSchema {
                name: "age".to_string(),
                original_name: "age".to_string(),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
            s
        }];
        let mut tables = HashMap::new();
        let mut cols = HashMap::new();
        cols.insert(
            "age".to_string(),
            toml::Value::String("NONSENSE".to_string()),
        );
        tables.insert("users".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            vec![ConfigWarning::UnknownType {
                table: "users".to_string(),
                column: "age".to_string(),
                type_str: "NONSENSE".to_string(),
            }]
        );
    }

    #[test]
    fn apply_overrides_type_on_array_column_returns_warning_and_keeps_the_column() {
        // `tags = "text"` used to turn a TEXT[] column into a scalar one that Pass 2 fills with NULL,
        // with no anomaly and no warning (#84).
        use crate::schema::table_schema::{ColumnSchema, TableSchema};
        let array_type = PgType::Array(Box::new(PgType::Text));
        let mut schemas = vec![{
            let mut s = TableSchema::new("users".to_string(), vec!["users".to_string()], 0);
            s.columns.push(ColumnSchema {
                name: "tags".to_string(),
                original_name: "tags".to_string(),
                pg_type: array_type.clone(),
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
            s
        }];
        let mut tables = HashMap::new();
        let mut cols = HashMap::new();
        cols.insert("tags".to_string(), toml::Value::String("text".to_string()));
        tables.insert("users".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            vec![ConfigWarning::ArrayColumnOverride {
                table: "users".to_string(),
                column: "tags".to_string(),
                type_str: "text".to_string(),
            }]
        );
        assert_eq!(
            schemas[0].columns[0].pg_type, array_type,
            "the column must stay an array"
        );
    }

    #[test]
    fn config_warning_to_message_array_column_override() {
        let w = ConfigWarning::ArrayColumnOverride {
            table: "users".to_string(),
            column: "tags".to_string(),
            type_str: "text".to_string(),
        };
        let msg = w.to_message();
        assert!(
            msg.contains("users.tags") && msg.contains("array") && msg.contains("text"),
            "got {msg}"
        );
    }

    #[test]
    fn apply_overrides_unknown_strategy_returns_warning() {
        let mut schemas = vec![simple_table("tags")];
        let mut tables = HashMap::new();
        let mut cols = HashMap::new();
        cols.insert(
            "strategy".to_string(),
            toml::Value::String("magic".to_string()),
        );
        tables.insert("tags".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            vec![ConfigWarning::UnknownStrategy {
                table: "tags".to_string(),
                strategy: "magic".to_string(),
            }]
        );
    }

    #[test]
    fn apply_overrides_valid_override_no_warnings() {
        use crate::schema::table_schema::{ColumnSchema, TableSchema};
        let mut schemas = vec![{
            let mut s = TableSchema::new("users".to_string(), vec!["users".to_string()], 0);
            s.columns.push(ColumnSchema {
                name: "age".to_string(),
                original_name: "age".to_string(),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
            s
        }];
        let mut tables = HashMap::new();
        let mut cols = HashMap::new();
        cols.insert(
            "age".to_string(),
            toml::Value::String("INTEGER".to_string()),
        );
        tables.insert("users".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(warnings, []);
    }

    #[test]
    fn test_apply_overrides() {
        use crate::schema::table_schema::{ColumnSchema, TableSchema};

        let mut schemas = vec![{
            let mut s = TableSchema::new("users".to_string(), vec!["users".to_string()], 0);
            s.columns.push(ColumnSchema {
                name: "age".to_string(),
                original_name: "age".to_string(),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
            s
        }];

        let mut tables = HashMap::new();
        let mut cols = HashMap::new();
        cols.insert(
            "age".to_string(),
            toml::Value::String("INTEGER".to_string()),
        );
        tables.insert("users".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert!(
            warnings.is_empty(),
            "valid override must produce no warnings"
        );

        let col = schemas[0].columns.iter().find(|c| c.name == "age").unwrap();
        assert_eq!(col.pg_type, PgType::Integer);
    }

    fn toml_strategy(strategy: &str) -> HashMap<String, toml::Value> {
        let mut m = HashMap::new();
        m.insert(
            "strategy".to_string(),
            toml::Value::String(strategy.to_string()),
        );
        m
    }

    #[test]
    fn toml_columns_on_columns_table_sets_toml_override() {
        let mut schemas = vec![simple_table("flat")];
        // inferred as Columns (default for simple_table)
        let mut tables = HashMap::new();
        tables.insert("flat".to_string(), toml_strategy("columns"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert!(
            warnings.is_empty(),
            "no warning when inferred is already Columns"
        );
        assert_eq!(schemas[0].toml_override(), Some(&UserOverride::Columns));
        assert_eq!(schemas[0].inferred_strategy, InferredStrategy::Columns);
    }

    #[test]
    fn toml_columns_on_pivot_table_returns_invalid_override_warning() {
        use crate::schema::wide_strategies::apply_wide_strategy_columns;
        let mut schemas = vec![simple_table("metrics")];
        apply_wide_strategy_columns(&mut schemas[0], InferredStrategy::Unpivot);
        schemas[0].inferred_strategy = InferredStrategy::Unpivot;
        let mut tables = HashMap::new();
        tables.insert("metrics".to_string(), toml_strategy("columns"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(warnings.len(), 1);
        assert!(
            matches!(&warnings[0], ConfigWarning::InvalidOverride { table, .. } if table == "metrics")
        );
        assert_eq!(
            schemas[0].toml_override(),
            None,
            "toml_override must not be set on invalid override"
        );
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Unpivot,
            "inferred_strategy must be unchanged"
        );
    }

    #[test]
    fn toml_columns_on_jsonb_table_returns_invalid_override_warning() {
        use crate::schema::wide_strategies::apply_wide_strategy_columns;
        let mut schemas = vec![simple_table("events")];
        apply_wide_strategy_columns(&mut schemas[0], InferredStrategy::Jsonb);
        schemas[0].inferred_strategy = InferredStrategy::Jsonb;
        let mut tables = HashMap::new();
        tables.insert("events".to_string(), toml_strategy("columns"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(warnings.len(), 1);
        assert!(
            matches!(&warnings[0], ConfigWarning::InvalidOverride { table, .. } if table == "events")
        );
    }

    #[test]
    fn toml_pivot_sets_toml_override_and_preserves_inferred() {
        let mut schemas = vec![child_table("tags")];
        schemas[0].inferred_strategy = InferredStrategy::Columns;
        let mut tables = HashMap::new();
        tables.insert("tags".to_string(), toml_strategy("unpivot"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Columns,
            "inferred_strategy must not be mutated"
        );
        assert_eq!(schemas[0].toml_override(), Some(&UserOverride::Unpivot));
        assert_eq!(*schemas[0].effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn toml_jsonb_sets_toml_override_and_preserves_inferred() {
        let mut schemas = vec![simple_table("blob")];
        schemas[0].inferred_strategy = InferredStrategy::Columns;
        let mut tables = HashMap::new();
        tables.insert("blob".to_string(), toml_strategy("jsonb"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Columns,
            "inferred_strategy must not be mutated"
        );
        assert_eq!(schemas[0].toml_override(), Some(&UserOverride::Jsonb));
        assert_eq!(*schemas[0].effective_strategy(), InferredStrategy::Jsonb);
    }

    // --- Guard 1: strategy + suffix_columns conflict (#31) ---

    fn cols_with_strategy_and_suffix(strategy: &str) -> HashMap<String, toml::Value> {
        let mut cols = HashMap::new();
        cols.insert(
            "strategy".to_string(),
            toml::Value::String(strategy.to_string()),
        );
        cols.insert(
            "suffix_columns".to_string(),
            toml::Value::Array(vec![toml::Value::String("_100g".to_string())]),
        );
        cols
    }

    #[test]
    fn toml_conflicting_strategy_and_suffix_columns_ignores_strategy() {
        let mut schemas = vec![simple_table("nutrients")];
        let mut tables = HashMap::new();
        tables.insert(
            "nutrients".to_string(),
            cols_with_strategy_and_suffix("unpivot"),
        );
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        assert_eq!(
            warnings,
            vec![ConfigWarning::ConflictingOverride {
                table: "nutrients".to_string(),
                ignored_strategy: "unpivot".to_string(),
            }]
        );
        assert_eq!(
            schemas[0].toml_override(),
            None,
            "strategy must be ignored, not applied"
        );
        assert!(
            has_structured_companion(&schemas, "nutrients"),
            "suffix_columns must still apply normally"
        );
    }

    #[test]
    fn toml_suffix_unpivot_strategy_is_removed_and_the_grid_still_applies() {
        let mut schemas = vec![simple_table("nutrients")];
        let mut tables = HashMap::new();
        // Mixed case must match the .to_lowercase() comparison used by apply_strategy_override.
        tables.insert(
            "nutrients".to_string(),
            cols_with_strategy_and_suffix("Structured_Pivot"),
        );
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        // #267: the value did nothing, `suffix_columns` does the work; a removed value, not a conflict
        assert_eq!(
            warnings,
            [ConfigWarning::RemovedStrategy {
                table: "nutrients".to_string(),
                strategy: "structured_pivot".to_string(),
            }]
        );
        assert!(warnings[0].to_message().contains("suffix_columns alone"));
        assert!(has_structured_companion(&schemas, &schemas[0].name));
    }

    #[test]
    fn toml_unknown_strategy_with_suffix_columns_still_emits_unknown_strategy() {
        let mut schemas = vec![simple_table("nutrients")];
        let mut tables = HashMap::new();
        tables.insert(
            "nutrients".to_string(),
            cols_with_strategy_and_suffix("pvot"),
        );
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        assert_eq!(
            warnings,
            vec![ConfigWarning::UnknownStrategy {
                table: "nutrients".to_string(),
                strategy: "pvot".to_string(),
            }],
            "a genuine typo must not be masked by the conflict guard"
        );
        assert!(
            has_structured_companion(&schemas, "nutrients"),
            "suffix_columns must still apply even though strategy was invalid"
        );
    }

    #[test]
    fn toml_non_string_strategy_with_suffix_columns_is_not_a_conflict() {
        let mut schemas = vec![simple_table("nutrients")];
        let mut cols = HashMap::new();
        cols.insert("strategy".to_string(), toml::Value::Integer(42));
        cols.insert(
            "suffix_columns".to_string(),
            toml::Value::Array(vec![toml::Value::String("_100g".to_string())]),
        );
        let mut tables = HashMap::new();
        tables.insert("nutrients".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        assert!(
            warnings.is_empty(),
            "a non-string strategy value is a no-op, not a real conflict"
        );
        assert!(has_structured_companion(&schemas, &schemas[0].name));
    }

    #[test]
    fn the_strategy_pivot_is_still_read_as_unpivot() {
        // `pivot` before #267, as in the TOML files written then.
        for value in ["pivot", "Pivot", "unpivot"] {
            assert_eq!(
                TomlStrategy::parse(value),
                Ok(TomlStrategy::Unpivot),
                "{value}"
            );
        }
    }

    #[test]
    fn config_warning_conflicting_override_to_message() {
        let w = ConfigWarning::ConflictingOverride {
            table: "nutrients".to_string(),
            ignored_strategy: "unpivot".to_string(),
        };
        let msg = w.to_message();
        assert!(msg.contains("nutrients"));
        assert!(msg.contains("unpivot"));
        assert!(msg.contains("suffix_columns"));
    }

    fn simple_table(name: &str) -> TableSchema {
        TableSchema::new(name.to_string(), vec![name.to_string()], 0)
    }

    /// A table under a `root` table: the root refuses the strategies that write one row per key (#172).
    fn child_table(name: &str) -> TableSchema {
        let mut t = simple_table(name);
        t.parent_table = Some("root".to_string());
        t
    }

    // --- 217b: the `snapshot` key, relative to the folder of the TOML ---

    #[test]
    fn the_snapshot_key_is_relative_to_the_folder_of_the_toml_and_is_not_a_table() {
        let config: SchemaConfig =
            toml::from_str("snapshot = \"pass1.json\"\n\n[items]\nage = \"INTEGER\"\n").unwrap();
        assert_eq!(
            config.snapshot_path(Path::new("/proj/off/json2sql.toml")),
            Some(std::path::PathBuf::from("/proj/off/pass1.json"))
        );
        assert_eq!(config.tables.keys().collect::<Vec<_>>(), ["items"]);
        let absolute: SchemaConfig = toml::from_str("snapshot = \"/data/p.json\"\n").unwrap();
        assert_eq!(
            absolute.snapshot_path(Path::new("/proj/off/json2sql.toml")),
            Some(std::path::PathBuf::from("/data/p.json"))
        );
        let none: SchemaConfig = toml::from_str("[items]\nage = \"INTEGER\"\n").unwrap();
        assert_eq!(none.snapshot_path(Path::new("json2sql.toml")), None);
    }

    // --- 217b: `strategy = "skip"` in the TOML, as the IHM Skip ---

    /// `root` → `root_a` → `root_a_b`, and `root_c`.
    fn skip_tree() -> Vec<TableSchema> {
        let root = simple_table("root");
        let mut a = TableSchema::new("root_a".to_string(), vec!["root".into(), "a".into()], 1);
        a.parent_table = Some("root".to_string());
        let mut b = TableSchema::new(
            "root_a_b".to_string(),
            vec!["root".into(), "a".into(), "b".into()],
            2,
        );
        b.parent_table = Some("root_a".to_string());
        vec![root, a, b, child_table("root_c")]
    }

    #[test]
    fn toml_skip_removes_the_table_and_its_children_and_leaves_its_key_on_the_parent() {
        let mut schemas = skip_tree();
        let config: SchemaConfig = toml::from_str("[root_a]\nstrategy = \"skip\"\n").unwrap();
        let warnings = apply_overrides_complete(&mut schemas, &config).unwrap();
        assert_eq!(warnings, []);
        let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["root", "root_c"]);
        assert_eq!(
            schemas[0].skipped_children,
            ["a"],
            "#167: no anomaly for the skipped key"
        );
    }

    #[test]
    fn toml_skip_on_the_root_is_refused() {
        let mut schemas = skip_tree();
        let config: SchemaConfig = toml::from_str("[root]\nstrategy = \"Skip\"\n").unwrap();
        let warnings = apply_overrides_complete(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            [ConfigWarning::RootOverride {
                table: "root".to_string(),
                strategy: "skip".to_string()
            }]
        );
        assert_eq!(schemas.len(), 4);
    }

    #[test]
    fn toml_skip_gives_way_to_an_ihm_override() {
        let mut schemas = skip_tree();
        schemas[1].set_ui_override(Some(UserOverride::Jsonb));
        let config: SchemaConfig = toml::from_str("[root_a]\nstrategy = \"skip\"\n").unwrap();
        let warnings = apply_overrides_complete(&mut schemas, &config).unwrap();
        assert!(
            matches!(
                warnings.as_slice(),
                [ConfigWarning::AlreadyOverridden { .. }]
            ),
            "{warnings:?}"
        );
        assert!(schemas.iter().any(|s| s.name == "root_a"));
    }

    // --- #163: suffix_columns moves only the grid to a `_unpivot` companion ---

    /// `nutrients`: the grid `fat`/`salt`/`sugars` × (`_100g`, `_unit`), plus `brand` and the
    /// array `tags`; `bare` adds the bare `fat`, `salt`, `sugars` keys.
    fn nutrients_table(bare: bool) -> TableSchema {
        let mut t = simple_table("nutrients");
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        for base in ["fat", "salt", "sugars"] {
            if bare {
                t.columns
                    .push(ColumnSchema::data(base, PgType::DoublePrecision, false));
            }
            t.columns.push(ColumnSchema::data(
                &format!("{base}_100g"),
                PgType::DoublePrecision,
                false,
            ));
            t.columns.push(ColumnSchema::data(
                &format!("{base}_unit"),
                PgType::VarChar(4),
                false,
            ));
        }
        t.columns
            .push(ColumnSchema::data("brand", PgType::Text, false));
        t.columns.push(ColumnSchema::data(
            "tags",
            PgType::Array(Box::new(PgType::Text)),
            false,
        ));
        t
    }

    fn suffix_config(suffixes: &[&str]) -> SchemaConfig {
        let list = suffixes
            .iter()
            .map(|s| toml::Value::String((*s).to_string()))
            .collect();
        let cols = HashMap::from([("suffix_columns".to_string(), toml::Value::Array(list))]);
        SchemaConfig {
            snapshot: None,
            tables: HashMap::from([("nutrients".to_string(), cols)]),
            group: HashMap::new(),
        }
    }

    fn data_names(t: &TableSchema) -> Vec<&str> {
        t.data_columns().map(|c| c.name.as_str()).collect()
    }

    /// `nutrients` with `min_{m}` / `max_{m}` keys for three measures, and `brand`.
    fn prefixed_table() -> TableSchema {
        let mut t = TableSchema::new("nutrients".to_string(), vec!["nutrients".to_string()], 1);
        t.parent_table = Some("root".to_string());
        for prefix in ["min_", "max_"] {
            for measure in ["temp", "wind", "rain"] {
                let key = format!("{prefix}{measure}");
                t.columns
                    .push(ColumnSchema::data(&key, PgType::DoublePrecision, false));
            }
        }
        t.columns
            .push(ColumnSchema::data("brand", PgType::Text, false));
        t
    }

    fn grid_config(entries: &[(&str, &[&str])]) -> SchemaConfig {
        let cols = entries
            .iter()
            .map(|(key, list)| {
                let list = list
                    .iter()
                    .map(|s| toml::Value::String((*s).to_string()))
                    .collect();
                ((*key).to_string(), toml::Value::Array(list))
            })
            .collect();
        SchemaConfig {
            snapshot: None,
            tables: HashMap::from([("nutrients".to_string(), cols)]),
            group: HashMap::new(),
        }
    }

    #[test]
    fn toml_prefix_columns_give_one_column_per_prefix() {
        let mut schemas = vec![prefixed_table()];
        let config = grid_config(&[("prefix_columns", &["min_", "max"])]);
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert!(warnings.is_empty(), "{warnings:?}");
        assert_eq!(data_names(&schemas[0]), ["brand"]);
        let pivot = schemas
            .iter()
            .find(|s| s.name == "nutrients_unpivot")
            .expect("companion");
        assert_eq!(data_names(pivot), ["name", "min", "max"]);
        assert!(matches!(
            &pivot.inferred_strategy,
            InferredStrategy::SuffixUnpivot(ss) if ss.side == GridSide::Prefix
        ));
        // Applied again on its own result (a snapshot reloaded with the same TOML, #129): nothing moves.
        let again = apply_overrides(&mut schemas, &config).unwrap();
        assert!(again.is_empty(), "{again:?}");
        assert_eq!(schemas.len(), 2);
    }

    #[test]
    fn toml_suffix_columns_win_over_prefix_columns() {
        let mut schemas = vec![nutrients_table(true)];
        let config = grid_config(&[
            ("suffix_columns", &["_100g", "_unit"]),
            ("prefix_columns", &["min_"]),
        ]);
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            [ConfigWarning::BothGrids {
                table: "nutrients".to_string()
            }]
        );
        let pivot = schemas
            .iter()
            .find(|s| s.name == "nutrients_unpivot")
            .expect("companion");
        assert_eq!(data_names(pivot), ["name", "value", "_100g", "unit"]);
    }

    #[test]
    fn toml_suffix_columns_moves_only_the_grid_to_a_companion() {
        let mut schemas = vec![nutrients_table(true)];
        let warnings = apply_overrides(&mut schemas, &suffix_config(&["_100g", "_unit"])).unwrap();
        assert!(warnings.is_empty(), "{warnings:?}");

        let identity = &schemas[0];
        assert_eq!(data_names(identity), ["brand", "tags"]);
        let InferredStrategy::AutoSplit {
            medium_keys,
            wide_table_name,
            ..
        } = &identity.inferred_strategy
        else {
            panic!(
                "identity must be AutoSplit, got {:?}",
                identity.inferred_strategy
            );
        };
        assert_eq!(wide_table_name, "nutrients_unpivot");
        assert_eq!(medium_keys.len(), 9);

        let pivot = schemas
            .iter()
            .find(|s| s.name == "nutrients_unpivot")
            .expect("companion");
        assert!(matches!(
            pivot.inferred_strategy,
            InferredStrategy::SuffixUnpivot(_)
        ));
        assert_eq!(pivot.parent_table.as_deref(), Some("nutrients"));
        assert_eq!(data_names(pivot), ["name", "value", "_100g", "unit"]);
        let value = pivot.find_by_original("value").unwrap();
        assert_eq!(
            value.pg_type,
            PgType::DoublePrecision,
            "typed from the bare keys only"
        );
        let unit = &pivot.find_by_original("_unit").unwrap().pg_type;
        assert!(
            matches!(unit, PgType::VarChar(n) if *n >= 4),
            "unit holds the VARCHAR(4) of the *_unit keys (#117), got {unit:?}"
        );
    }

    #[test]
    fn toml_suffix_columns_without_bare_keys_has_no_value_column() {
        let mut schemas = vec![nutrients_table(false)];
        apply_overrides(&mut schemas, &suffix_config(&["_100g", "_unit"])).unwrap();
        let pivot = schemas
            .iter()
            .find(|s| s.name == "nutrients_unpivot")
            .expect("companion");
        assert_eq!(data_names(pivot), ["name", "_100g", "unit"]);
    }

    #[test]
    fn toml_suffix_columns_applied_again_to_its_own_result_changes_nothing() {
        // A snapshot saved after the override, loaded again with the same TOML (#129).
        let config = suffix_config(&["_100g", "_unit"]);
        let mut schemas = vec![nutrients_table(true)];
        apply_overrides(&mut schemas, &config).unwrap();
        let once = schemas.clone();
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert!(warnings.is_empty(), "{warnings:?}");
        // TableSchema has no PartialEq; a clone keeps the HashSet order, so Debug compares.
        assert_eq!(format!("{schemas:?}"), format!("{once:?}"));
    }

    // --- #117: the grid is typed from the resolved column types ---

    /// The type a tracker primed from `pg_type` resolves to.
    fn primed(pg_type: &PgType) -> PgType {
        let mut tracker = crate::schema::type_tracker::TypeTracker::new(256);
        prime_tracker_from_pg_type(&mut tracker, pg_type);
        tracker.to_pg_type()
    }

    #[test]
    fn a_primed_tracker_is_never_narrower_than_its_type() {
        // max_len stayed at 0: every text type came back as VARCHAR(1).
        for same in [
            PgType::Integer,
            PgType::BigInt,
            PgType::DoublePrecision,
            PgType::Boolean,
            PgType::Uuid,
            PgType::Date,
            PgType::Timestamp,
            PgType::Text,
        ] {
            assert_eq!(primed(&same), same);
        }
        for n in [1, 4, 255] {
            let t = primed(&PgType::VarChar(n));
            assert!(
                matches!(t, PgType::VarChar(m) if m >= n),
                "VARCHAR({n}) → {t:?}"
            );
        }
        for wide in [
            PgType::VarChar(300),
            PgType::Jsonb,
            PgType::Array(Box::new(PgType::Text)),
        ] {
            assert_eq!(primed(&wide), PgType::Text, "{wide:?}");
        }
    }

    #[test]
    fn toml_suffix_columns_leave_a_jsonb_column_on_the_identity_table() {
        // Pass 2 sends only scalars to the pivot: in the grid, the objects of a JSONB column
        // would be lost. A column typed JSONB can come from a mixed-type key.
        let mut schemas = vec![nutrients_table(false)];
        schemas[0]
            .columns
            .push(ColumnSchema::data("labels_unit", PgType::Jsonb, false));
        apply_overrides(&mut schemas, &suffix_config(&["_100g", "_unit"])).unwrap();
        assert_eq!(data_names(&schemas[0]), ["brand", "tags", "labels_unit"]);
    }

    // --- Guard 2: suffix_columns requires inferred_strategy == Columns (#31) ---

    /// True when `suffix_columns` gave `table` its structured `_unpivot` companion (#163).
    fn has_structured_companion(schemas: &[TableSchema], table: &str) -> bool {
        let companion = format!("{table}_unpivot");
        schemas.iter().any(|s| {
            s.name == companion && matches!(s.inferred_strategy, InferredStrategy::SuffixUnpivot(_))
        })
    }

    fn suffix_columns_only(suffix: &str) -> HashMap<String, toml::Value> {
        let mut cols = HashMap::new();
        cols.insert(
            "suffix_columns".to_string(),
            toml::Value::Array(vec![toml::Value::String(suffix.to_string())]),
        );
        cols
    }

    #[test]
    fn toml_suffix_columns_on_pivot_table_returns_invalid_override_warning() {
        use crate::schema::wide_strategies::apply_wide_strategy_columns;
        let mut schemas = vec![simple_table("metrics")];
        apply_wide_strategy_columns(&mut schemas[0], InferredStrategy::Unpivot);
        schemas[0].inferred_strategy = InferredStrategy::Unpivot;
        let column_names_before: Vec<String> =
            schemas[0].columns.iter().map(|c| c.name.clone()).collect();
        let mut tables = HashMap::new();
        tables.insert("metrics".to_string(), suffix_columns_only("_100g"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        assert_eq!(warnings.len(), 1);
        assert!(matches!(&warnings[0],
            ConfigWarning::InvalidOverride { table, from_strategy, to_strategy }
            if table == "metrics" && from_strategy == "Unpivot" && to_strategy == "suffix_unpivot"
        ));
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Unpivot,
            "strategy must be unchanged"
        );
        let column_names_after: Vec<String> =
            schemas[0].columns.iter().map(|c| c.name.clone()).collect();
        assert_eq!(
            column_names_after, column_names_before,
            "columns must be unchanged"
        );
    }

    #[test]
    fn toml_suffix_columns_on_columns_table_no_warning_non_regression() {
        // Non-regression for #28: suffix_columns alone on a freshly-inferred Columns table
        // must still be accepted with no warning.
        let mut schemas = vec![simple_table("nutrients")];
        let mut tables = HashMap::new();
        tables.insert("nutrients".to_string(), suffix_columns_only("_100g"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        assert_eq!(warnings, []);
        assert!(has_structured_companion(&schemas, &schemas[0].name));
    }

    #[test]
    fn toml_conflicting_strategy_and_suffix_columns_on_non_columns_table_stacks_both_warnings() {
        // Both guards target the same table config in one pass: guard 1 (strategy vs.
        // suffix_columns conflict) and guard 2 (suffix_columns requires Columns) fire
        // independently — see #31 "Questions ouvertes". Decision: no dedup, both warnings
        // surface, and the table keeps its original (non-Columns) layout untouched.
        use crate::schema::wide_strategies::apply_wide_strategy_columns;
        let mut schemas = vec![simple_table("metrics")];
        apply_wide_strategy_columns(&mut schemas[0], InferredStrategy::Unpivot);
        schemas[0].inferred_strategy = InferredStrategy::Unpivot;
        let column_names_before: Vec<String> =
            schemas[0].columns.iter().map(|c| c.name.clone()).collect();
        let mut tables = HashMap::new();
        tables.insert(
            "metrics".to_string(),
            cols_with_strategy_and_suffix("unpivot"),
        );
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        assert_eq!(
            warnings,
            vec![
                ConfigWarning::ConflictingOverride {
                    table: "metrics".to_string(),
                    ignored_strategy: "unpivot".to_string()
                },
                ConfigWarning::InvalidOverride {
                    table: "metrics".to_string(),
                    from_strategy: "Unpivot".to_string(),
                    to_strategy: "suffix_unpivot".to_string(),
                },
            ]
        );
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Unpivot,
            "table keeps its original layout"
        );
        let column_names_after: Vec<String> =
            schemas[0].columns.iter().map(|c| c.name.clone()).collect();
        assert_eq!(
            column_names_after, column_names_before,
            "columns must be unchanged"
        );
    }

    #[test]
    fn toml_suffix_columns_survives_apply_overrides_complete() {
        let mut schemas = vec![simple_table("nutrients")];
        let mut cols = HashMap::new();
        cols.insert(
            "suffix_columns".to_string(),
            toml::Value::Array(vec![toml::Value::String("_100g".to_string())]),
        );
        let mut tables = HashMap::new();
        tables.insert("nutrients".to_string(), cols);
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        apply_overrides_complete(&mut schemas, &config).unwrap();

        let nutrients = &schemas[0];
        assert!(has_structured_companion(&schemas, "nutrients"));
        assert_eq!(
            nutrients.toml_override(),
            None,
            "suffix_columns has no UserOverride variant to set"
        );
        assert!(matches!(
            *nutrients.effective_strategy(),
            InferredStrategy::AutoSplit { .. }
        ));
    }

    // --- apply_group_overrides (return Vec<ConfigWarning>) ---

    #[test]
    fn apply_group_overrides_merge_failure_returns_warning() {
        // `sibling_merge` since #267 (`keyed_pivot`, its old name, is still read: see the other group tests)
        let mut schemas = vec![simple_table("a")];
        let mut group = HashMap::new();
        group.insert(
            "merged".to_string(),
            GroupConfig {
                strategy: "sibling_merge".to_string(),
                members: vec!["a".to_string(), "b".to_string()],
            },
        );
        let config = SchemaConfig {
            snapshot: None,
            tables: HashMap::new(),
            group,
        };
        let warnings = apply_group_overrides(&mut schemas, &config);
        assert_eq!(
            warnings,
            vec![ConfigWarning::GroupMergeFailed {
                group: "merged".to_string(),
                found: 1,
                expected: 2,
            }]
        );
    }

    #[test]
    fn apply_group_overrides_unknown_strategy_returns_warning() {
        let mut schemas = vec![simple_table("a"), simple_table("b")];
        let mut group = HashMap::new();
        group.insert(
            "merged".to_string(),
            GroupConfig {
                strategy: "magic".to_string(),
                members: vec!["a".to_string(), "b".to_string()],
            },
        );
        let config = SchemaConfig {
            snapshot: None,
            tables: HashMap::new(),
            group,
        };
        let warnings = apply_group_overrides(&mut schemas, &config);
        assert_eq!(
            warnings,
            vec![ConfigWarning::UnknownGroupStrategy {
                group: "merged".to_string(),
                strategy: "magic".to_string(),
            }]
        );
    }

    /// The object `root.<key>` (table `root_<key>`): a member a `sibling_merge` group takes (#171).
    fn object_child(key: &str) -> TableSchema {
        let mut t = TableSchema::new(
            format!("root_{key}"),
            vec!["root".to_string(), key.to_string()],
            1,
        );
        t.parent_table = Some("root".to_string());
        t.child_kind = Some(ChildKind::Object);
        t
    }

    const MERGED_AB: &str =
        "[group.merged]\nstrategy = \"keyed_pivot\"\nmembers = [\"root_a\", \"root_b\"]\n";

    #[test]
    fn apply_group_overrides_valid_merge_no_warnings() {
        let mut schemas = vec![simple_table("root"), object_child("a"), object_child("b")];
        let config: SchemaConfig = toml::from_str(MERGED_AB).unwrap();
        let warnings = apply_group_overrides(&mut schemas, &config);
        assert_eq!(warnings, []);
        assert_eq!(schemas.len(), 2);
        assert_eq!(schemas[1].name, "merged");
        let routes = |key: &str| schemas[0].child_routes.get(key).map(String::as_str);
        assert_eq!(
            (routes("a"), routes("b")),
            (Some("merged"), Some("merged")),
            "root routes a and b to the group (#171)"
        );
    }

    /// The key column of a group has the name of an automatic `sibling` fusion (#210): `key`, or `j2s_key` when a
    /// member already has a `key` field.
    #[test]
    fn a_keyed_pivot_group_names_its_key_column_like_a_sibling_fusion() {
        let key_column = |field: &str| {
            let mut schemas = vec![simple_table("root"), object_child("a"), object_child("b")];
            schemas[1]
                .columns
                .push(ColumnSchema::data(field, PgType::Text, false));
            let config: SchemaConfig = toml::from_str(MERGED_AB).unwrap();
            assert_eq!(apply_group_overrides(&mut schemas, &config), []);
            match &schemas[1].inferred_strategy {
                InferredStrategy::SiblingMerge(s) => s.key_col_name.clone(),
                other => panic!("not a sibling table: {other:?}"),
            }
        };
        assert_eq!(
            (key_column("city"), key_column("key")),
            ("key".to_string(), "j2s_key".to_string())
        );
    }

    /// Under a parent that absorbs its children, the group gets no route and leaves with them, as before #171: a route
    /// would keep it, and Pass 2 would write its rows on top of the parent's blob (#130).
    #[test]
    fn a_keyed_pivot_group_under_a_jsonb_parent_leaves_with_its_children() {
        let mut schemas = vec![simple_table("root"), object_child("a"), object_child("b")];
        let text = format!("[root]\nstrategy = \"jsonb\"\n{MERGED_AB}");
        let config: SchemaConfig = toml::from_str(&text).unwrap();
        assert_eq!(apply_overrides_complete(&mut schemas, &config).unwrap(), []);
        let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["root"]);
    }

    /// A member a row of the group can not hold leaves the group unmerged (#171): an array, another parent, columns
    /// rebuilt by a strategy, or a child table the row would drop without a trace.
    #[test]
    fn a_keyed_pivot_member_a_row_cannot_hold_leaves_the_group_unmerged() {
        let cases: [fn(&mut Vec<TableSchema>); 4] = [
            |s| s[2].child_kind = Some(ChildKind::ObjectArray),
            |s| s[2].parent_table = Some("other".to_string()),
            |s| s[2].inferred_strategy = InferredStrategy::Unpivot,
            |s| {
                let mut c = simple_table("root_b_c");
                c.parent_table = Some("root_b".to_string());
                s.push(c);
            },
        ];
        let config: SchemaConfig = toml::from_str(MERGED_AB).unwrap();
        for (i, case) in cases.iter().enumerate() {
            let mut schemas = vec![simple_table("root"), object_child("a"), object_child("b")];
            case(&mut schemas);
            let names = |s: &[TableSchema]| s.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
            let before = names(&schemas);
            let warnings = apply_group_overrides(&mut schemas, &config);
            assert_eq!(
                warnings,
                [ConfigWarning::GroupMemberUnsupported {
                    group: "merged".to_string(),
                    member: "root_b".to_string(),
                }],
                "case {i}"
            );
            assert_eq!(names(&schemas), before, "case {i}: members kept");
            assert!(schemas[0].child_routes.is_empty(), "case {i}: no route");
        }
    }

    #[test]
    fn config_warning_to_message_unknown_group_strategy() {
        let w = ConfigWarning::UnknownGroupStrategy {
            group: "g1".to_string(),
            strategy: "magic".to_string(),
        };
        let msg = w.to_message();
        assert!(msg.contains("magic"));
        assert!(msg.contains("g1"));
    }

    #[test]
    fn config_warning_invalid_override_to_message() {
        let w = ConfigWarning::InvalidOverride {
            table: "metrics".to_string(),
            from_strategy: "Unpivot".to_string(),
            to_strategy: "columns".to_string(),
        };
        let msg = w.to_message();
        assert!(msg.contains("metrics"));
        assert!(msg.contains("Unpivot"));
        assert!(msg.contains("columns"));
    }

    #[test]
    fn config_warning_invalid_override_clone_and_eq() {
        let w = ConfigWarning::InvalidOverride {
            table: "t".to_string(),
            from_strategy: "Jsonb".to_string(),
            to_strategy: "columns".to_string(),
        };
        assert_eq!(w.clone(), w);
        let w2 = ConfigWarning::InvalidOverride {
            table: "other".to_string(),
            from_strategy: "Jsonb".to_string(),
            to_strategy: "columns".to_string(),
        };
        assert_ne!(w, w2);
    }

    // --- apply_overrides_complete (aggregates both warning sources) ---

    #[test]
    fn apply_overrides_complete_aggregates_both_sources() {
        let mut schemas = vec![simple_table("users")];
        let mut tables = HashMap::new();
        tables.insert("ghost".to_string(), HashMap::new());
        let mut group = HashMap::new();
        group.insert(
            "g".to_string(),
            GroupConfig {
                strategy: "keyed_pivot".to_string(),
                members: vec!["a".to_string(), "b".to_string()],
            },
        );
        let config = SchemaConfig {
            group,
            snapshot: None,
            tables,
        };
        let warnings = apply_overrides_complete(&mut schemas, &config).unwrap();
        assert!(warnings
            .iter()
            .any(|w| matches!(w, ConfigWarning::UnknownTable(_))));
        assert!(warnings
            .iter()
            .any(|w| matches!(w, ConfigWarning::GroupMergeFailed { .. })));
    }

    #[test]
    fn apply_overrides_complete_no_warnings_clean_config() {
        let mut schemas = vec![simple_table("users")];
        let config = SchemaConfig {
            snapshot: None,
            tables: HashMap::new(),
            group: HashMap::new(),
        };
        let warnings = apply_overrides_complete(&mut schemas, &config).unwrap();
        assert_eq!(warnings, []);
    }

    /// A `toml_override` applied via `apply_overrides_complete()`, after `finalize()` already ran,
    /// must be visible in `effective_strategy()`.
    #[test]
    fn full_pipeline_toml_override_after_finalize_is_visible_in_effective_strategy() {
        use crate::schema::registry::{RegistryConfig, SchemaRegistry};

        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = serde_json::json!({"name": "Alice", "age": 30});
        reg.observe_root("users", obj.as_object().unwrap());
        let mut schemas = reg.finalize();

        let mut tables = HashMap::new();
        tables.insert("users".to_string(), toml_strategy("jsonb"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };
        apply_overrides_complete(&mut schemas, &config).unwrap();

        let users = schemas.iter().find(|s| s.name == "users").unwrap();
        assert_eq!(
            *users.effective_strategy(),
            InferredStrategy::Jsonb,
            "toml_override applied after finalize() must be visible in effective_strategy() after the full pipeline"
        );
    }

    /// `exclude_absorbed_children()` (called inside `apply_overrides_complete`) reads
    /// `absorbs_children()` → `effective_strategy()`, so a `toml_override` applied earlier in the
    /// same call that flips `absorbs_children()` to true must already be visible to it.
    #[test]
    fn apply_overrides_complete_excludes_children_absorbed_by_a_new_override() {
        let mut parent = child_table("images");
        parent.inferred_strategy = InferredStrategy::Columns;
        let mut child = simple_table("images_items");
        child.parent_table = Some("images".to_string());
        let mut schemas = vec![parent, child];

        let mut tables = HashMap::new();
        tables.insert("images".to_string(), toml_strategy("jsonb"));
        let config = SchemaConfig {
            snapshot: None,
            tables,
            group: HashMap::new(),
        };

        apply_overrides_complete(&mut schemas, &config).unwrap();

        assert!(
            schemas.iter().all(|s| s.name != "images_items"),
            "images_items must be excluded once images' toml_override=Jsonb makes it absorb children"
        );
    }

    // --- column_groups (#78, T3a) ---

    /// `name`: `j2s_id`, three columns for each of two groups (`x*`, `y*`) and one that stays.
    fn splittable(name: &str) -> TableSchema {
        let mut t = child_table(name);
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        for c in ["x1", "x2", "x3", "y1", "y2", "y3", "z1"] {
            t.columns.push(ColumnSchema {
                name: c.to_string(),
                original_name: c.to_string(),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
        }
        t
    }

    const TWO_GROUPS: &str = "[items.column_groups]\nalpha = [\"x1\", \"x2\", \"x3\"]\nbeta = [\"y1\", \"y2\", \"y3\"]\n";

    fn split_items() -> Vec<TableSchema> {
        let mut schemas = vec![splittable("items")];
        let config: SchemaConfig = toml::from_str(TWO_GROUPS).unwrap();
        apply_overrides_complete(&mut schemas, &config).unwrap();
        schemas
    }

    #[test]
    fn column_groups_apply_after_the_type_overrides() {
        let mut schemas = vec![splittable("items")];
        let text =
            "[items]\nx1 = \"INTEGER\"\n[items.column_groups]\nalpha = [\"x1\", \"x2\", \"x3\"]\n";
        let config: SchemaConfig = toml::from_str(text).unwrap();
        assert_eq!(apply_overrides_complete(&mut schemas, &config).unwrap(), []);
        assert_eq!(schemas.len(), 2);
        let moved = schemas[1].columns.iter().find(|c| c.name == "x1").unwrap();
        assert_eq!(
            moved.pg_type,
            PgType::Integer,
            "the override reached the column before it moved"
        );
    }

    #[test]
    fn column_groups_of_a_table_that_the_config_turns_into_a_pivot_are_ignored() {
        let mut schemas = vec![splittable("items")];
        let text = "[items]\nstrategy = \"unpivot\"\n[items.column_groups]\nalpha = [\"x1\", \"x2\", \"x3\"]\n";
        let config: SchemaConfig = toml::from_str(text).unwrap();
        let warnings = apply_overrides_complete(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            [ConfigWarning::ColumnGroupParentStrategy {
                table: "items".to_string(),
                strategy: "Unpivot".to_string()
            }]
        );
        assert!(schemas.iter().all(|s| s.column_groups.is_empty()));
    }

    #[test]
    fn a_strategy_override_on_a_table_that_is_already_split_leaves_no_group_behind() {
        let mut schemas = split_items();
        assert_eq!(schemas.len(), 3);
        let config: SchemaConfig = toml::from_str("[items]\nstrategy = \"jsonb\"\n").unwrap();
        apply_overrides_complete(&mut schemas, &config).unwrap();
        assert_eq!(
            schemas.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            ["items"]
        );
        assert!(
            schemas[0].column_groups.is_empty(),
            "no name of a table that is gone"
        );
    }

    /// `items` split in two groups, all its columns `INTEGER` but `x1`, which is `TEXT` and leaves with `alpha`.
    fn split_items_with_a_text_column_in_a_group() -> Vec<TableSchema> {
        let mut parent = splittable("items");
        for c in parent.columns.iter_mut().filter(|c| !c.is_generated) {
            c.pg_type = if c.name == "x1" {
                PgType::Text
            } else {
                PgType::Integer
            };
        }
        let mut schemas = vec![parent];
        let config: SchemaConfig = toml::from_str(TWO_GROUPS).unwrap();
        apply_overrides_complete(&mut schemas, &config).unwrap();
        schemas
    }

    fn type_of(table: &TableSchema, column: &str) -> PgType {
        table
            .columns
            .iter()
            .find(|c| c.name == column)
            .unwrap()
            .pg_type
            .clone()
    }

    #[test]
    fn a_strategy_that_rebuilds_the_columns_of_a_split_table_sees_the_columns_that_were_moved() {
        // `suffix_columns` too dissolves the groups first; it is checked on its own below (#163).
        let mut schemas = split_items_with_a_text_column_in_a_group();
        let config: SchemaConfig = toml::from_str("[items]\nstrategy = \"unpivot\"\n").unwrap();
        apply_overrides_complete(&mut schemas, &config).unwrap();
        assert_eq!(
            schemas.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            ["items"]
        );
        assert!(schemas[0].column_groups.is_empty(), "no group left");
        assert_eq!(
            type_of(&schemas[0], "value"),
            PgType::Text,
            "widened over the moved text column"
        );
        let mut schemas = split_items_with_a_text_column_in_a_group();
        let pivot = HashMap::from([("items".to_string(), UserOverride::Unpivot)]);
        apply_user_overrides(&mut schemas, &pivot);
        assert_eq!(
            type_of(&schemas[0], "value"),
            PgType::Text,
            "the same through the user overrides"
        );
    }

    #[test]
    fn suffix_columns_on_a_split_table_gets_the_moved_columns_back_first() {
        // No key ends with `_100g`: the grid is empty, every column stays on `items` (#163).
        let mut schemas = split_items_with_a_text_column_in_a_group();
        let config: SchemaConfig =
            toml::from_str("[items]\nsuffix_columns = [\"_100g\"]\n").unwrap();
        apply_overrides_complete(&mut schemas, &config).unwrap();
        assert_eq!(
            schemas.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            ["items", "items_unpivot"]
        );
        assert!(
            schemas[0].column_groups.is_empty(),
            "groups dissolved first"
        );
        assert_eq!(
            type_of(&schemas[0], "x1"),
            PgType::Text,
            "back from its group"
        );
    }

    #[test]
    fn flattening_a_split_table_keeps_the_columns_that_were_moved() {
        let mut parent = simple_table("root");
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        let mut child = splittable("root_child");
        child.parent_table = Some("root".to_string());
        child.child_kind = Some(crate::schema::table_schema::ChildKind::Object);
        child.path = vec!["root".to_string(), "child".to_string()];
        let mut schemas = vec![parent, child];
        let groups: SchemaConfig =
            toml::from_str("[root_child.column_groups]\nalpha = [\"x1\", \"x2\", \"x3\"]\n")
                .unwrap();
        apply_overrides_complete(&mut schemas, &groups).unwrap();
        assert_eq!(schemas.len(), 3);
        let flatten: SchemaConfig =
            toml::from_str("[root_child]\nstrategy = \"flatten\"\n").unwrap();
        apply_overrides_complete(&mut schemas, &flatten).unwrap();
        assert_eq!(schemas.len(), 1, "the child and its group table are gone");
        assert!(
            type_of_exists(&schemas[0], "root_child_x1"),
            "a moved column is inlined too"
        );
    }

    fn type_of_exists(table: &TableSchema, column: &str) -> bool {
        table.columns.iter().any(|c| c.name == column)
    }

    #[test]
    fn flattening_an_object_and_its_child_gives_the_same_tables_in_both_orders() {
        // t → t_n (kcal) → t_n_sub (x): the TOML tables come in any order (#170).
        let tables = || {
            let table = |name: &str, path: &[&str], parent: Option<&str>, column: &str| {
                let mut t = simple_table(name);
                t.path = path.iter().map(|p| (*p).to_string()).collect();
                t.columns
                    .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
                if let Some(parent) = parent {
                    t.parent_table = Some(parent.to_string());
                    t.child_kind = Some(crate::schema::table_schema::ChildKind::Object);
                    t.columns.push(ColumnSchema::parent_fk(parent));
                }
                t.columns.push(ColumnSchema {
                    name: column.to_string(),
                    original_name: column.to_string(),
                    pg_type: PgType::BigInt,
                    not_null: false,
                    is_generated: false,
                    is_parent_fk: false,
                    numeric_scale: None,
                });
                t
            };
            vec![
                table("t", &["t"], None, "id"),
                table("t_n", &["t", "n"], Some("t"), "kcal"),
                table("t_n_sub", &["t", "n", "sub"], Some("t_n"), "x"),
            ]
        };
        for order in [["t_n", "t_n_sub"], ["t_n_sub", "t_n"]] {
            let mut schemas = tables();
            let mut warnings = Vec::new();
            for table in order {
                let config: SchemaConfig =
                    toml::from_str(&format!("[{table}]\nstrategy = \"flatten\"\n")).unwrap();
                warnings.extend(apply_overrides(&mut schemas, &config).unwrap());
            }
            let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
            assert_eq!(
                names,
                ["t", "t_n"],
                "t_n_sub goes into t_n, t_n stays: {order:?}"
            );
            assert_eq!(warnings.len(), 1, "t_n is refused: {order:?} {warnings:?}");
            assert_eq!(
                schemas[1]
                    .flatten_sources
                    .get("t_n_sub_x")
                    .map(String::as_str),
                Some("sub"),
                "{order:?}"
            );
        }
    }

    #[test]
    fn user_overrides_keep_the_group_names_of_a_table_consistent() {
        let mut schemas = split_items();
        let skip = HashMap::from([("items_beta".to_string(), UserOverride::Skip)]);
        apply_user_overrides(&mut schemas, &skip);
        assert_eq!(
            schemas[0].column_groups,
            ["items_alpha"],
            "a skipped group leaves the list"
        );
        let pivot = HashMap::from([("items".to_string(), UserOverride::Unpivot)]);
        apply_user_overrides(&mut schemas, &pivot);
        assert_eq!(schemas.len(), 1, "a Unpivot parent has no group tables");
        assert_eq!(schemas[0].column_groups.len(), 0);
    }

    #[test]
    fn apply_user_overrides_skip_removes_table() {
        let mut schemas = vec![simple_table("a"), simple_table("b")];
        let mut overrides = HashMap::new();
        overrides.insert("a".to_string(), UserOverride::Skip);
        apply_user_overrides(&mut schemas, &overrides);
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].name, "b");
    }

    #[test]
    fn apply_user_overrides_skip_leaves_the_child_key_on_its_parent() {
        let parent = simple_table("a");
        let mut child = TableSchema::new("a_b".to_string(), vec!["a".into(), "b".into()], 1);
        child.parent_table = Some("a".to_string());
        let mut grandchild = TableSchema::new(
            "a_b_c".to_string(),
            vec!["a".into(), "b".into(), "c".into()],
            2,
        );
        grandchild.parent_table = Some("a_b".to_string());
        let mut schemas = vec![parent, child, grandchild];
        let overrides = HashMap::from([("a_b".to_string(), UserOverride::Skip)]);

        apply_user_overrides(&mut schemas, &overrides);

        assert_eq!(schemas.len(), 1);
        assert_eq!(
            schemas[0].skipped_children,
            ["b"],
            "seul le parent survivant (#167)"
        );
        // CLI snapshots are saved after the Skip, without the overrides: the trace must survive serde.
        let json = serde_json::to_string(&schemas[0]).unwrap();
        let back: TableSchema = serde_json::from_str(&json).unwrap();
        assert_eq!(back.skipped_children, ["b"]);
    }

    #[test]
    fn skipping_a_keyed_route_target_records_its_route_keys() {
        let mut parent = simple_table("a");
        for key in ["fr", "en"] {
            parent
                .child_routes
                .insert(key.to_string(), "a_key".to_string());
        }
        let mut target = TableSchema::new("a_key".to_string(), vec!["a".into(), "key".into()], 1);
        target.parent_table = Some("a".to_string());
        let mut schemas = vec![parent, target];
        let overrides = HashMap::from([("a_key".to_string(), UserOverride::Skip)]);

        apply_user_overrides(&mut schemas, &overrides);

        let mut skipped = schemas[0].skipped_children.clone();
        skipped.sort();
        assert_eq!(
            skipped,
            ["en", "fr", "key"],
            "a route key is dropped on purpose too"
        );
    }

    #[test]
    fn apply_user_overrides_skip_removes_autosplit_companion() {
        let mut t = simple_table("products");
        t.inferred_strategy = InferredStrategy::AutoSplit {
            stable_threshold: 0.8,
            medium_keys: std::sync::Arc::default(),
            wide_table_name: "products_wide".to_string(),
        };
        let mut schemas = vec![t, simple_table("products_wide"), simple_table("orders")];
        let mut overrides = HashMap::new();
        overrides.insert("products".to_string(), UserOverride::Skip);
        apply_user_overrides(&mut schemas, &overrides);
        assert!(
            !schemas.iter().any(|s| s.name == "products"),
            "main table removed"
        );
        assert!(
            !schemas.iter().any(|s| s.name == "products_wide"),
            "companion _wide removed"
        );
        assert!(
            schemas.iter().any(|s| s.name == "orders"),
            "unrelated table kept"
        );
    }

    #[test]
    fn apply_user_overrides_skip_cascades_one_level_real_child() {
        let parent = simple_table("commandes");
        let mut child = simple_table("commandes_lignes");
        child.parent_table = Some("commandes".to_string());
        let mut schemas = vec![parent, child];
        let mut overrides = HashMap::new();
        overrides.insert("commandes".to_string(), UserOverride::Skip);

        let warnings = apply_user_overrides(&mut schemas, &overrides);

        assert!(
            schemas.is_empty(),
            "parent and its real child must both be removed"
        );
        assert_eq!(
            warnings,
            vec![SkipCascadeWarning {
                removed_table: "commandes".to_string(),
                cascaded_children: vec!["commandes_lignes".to_string()],
            }]
        );
    }

    #[test]
    fn apply_user_overrides_skip_cascades_multiple_levels() {
        let a = simple_table("a");
        let mut b = simple_table("b");
        b.parent_table = Some("a".to_string());
        let mut c = simple_table("c");
        c.parent_table = Some("b".to_string());
        let mut schemas = vec![a, b, c];
        let mut overrides = HashMap::new();
        overrides.insert("a".to_string(), UserOverride::Skip);

        let warnings = apply_user_overrides(&mut schemas, &overrides);

        assert!(schemas.is_empty(), "all three levels must cascade");
        assert_eq!(
            warnings,
            vec![SkipCascadeWarning {
                removed_table: "a".to_string(),
                cascaded_children: vec!["b".to_string(), "c".to_string()],
            }]
        );
    }

    #[test]
    fn apply_user_overrides_skip_cascades_via_autosplit_wide_companion() {
        let mut t = simple_table("products");
        t.inferred_strategy = InferredStrategy::AutoSplit {
            stable_threshold: 0.8,
            medium_keys: std::sync::Arc::default(),
            wide_table_name: "products_wide".to_string(),
        };
        let mut wide_child = simple_table("products_wide_tags");
        wide_child.parent_table = Some("products_wide".to_string());
        let mut schemas = vec![
            t,
            simple_table("products_wide"),
            wide_child,
            simple_table("orders"),
        ];
        let mut overrides = HashMap::new();
        overrides.insert("products".to_string(), UserOverride::Skip);

        let warnings = apply_user_overrides(&mut schemas, &overrides);

        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].name, "orders");
        assert_eq!(
            warnings,
            vec![SkipCascadeWarning {
                removed_table: "products".to_string(),
                cascaded_children: vec![
                    "products_wide".to_string(),
                    "products_wide_tags".to_string()
                ],
            }]
        );
    }

    #[test]
    fn apply_user_overrides_skip_without_real_children_emits_no_warning() {
        let mut schemas = vec![simple_table("logs")];
        let mut overrides = HashMap::new();
        overrides.insert("logs".to_string(), UserOverride::Skip);

        let warnings = apply_user_overrides(&mut schemas, &overrides);

        assert!(schemas.is_empty());
        assert!(
            warnings.is_empty(),
            "a Skip with no real children must not produce a cascade warning"
        );
    }

    #[test]
    fn apply_user_overrides_skip_root_table_cascades_without_blocking() {
        let root = simple_table("root");
        let mut child_d = simple_table("d");
        child_d.parent_table = Some("root".to_string());
        let mut child_e = simple_table("e");
        child_e.parent_table = Some("root".to_string());
        let mut schemas = vec![root, child_d, child_e];
        let mut overrides = HashMap::new();
        overrides.insert("root".to_string(), UserOverride::Skip);

        let warnings = apply_user_overrides(&mut schemas, &overrides);

        assert!(
            schemas.is_empty(),
            "skipping the root table is not blocked, even though it empties the schema"
        );
        assert_eq!(
            warnings,
            vec![SkipCascadeWarning {
                removed_table: "root".to_string(),
                cascaded_children: vec!["d".to_string(), "e".to_string()],
            }]
        );
    }

    #[test]
    fn apply_user_overrides_skip_direct_and_cascaded_on_same_table_no_duplicate() {
        let a = simple_table("a");
        let mut b = simple_table("b");
        b.parent_table = Some("a".to_string());
        let mut schemas = vec![a, b];
        let mut overrides = HashMap::new();
        overrides.insert("a".to_string(), UserOverride::Skip);
        overrides.insert("b".to_string(), UserOverride::Skip);

        let warnings = apply_user_overrides(&mut schemas, &overrides);

        assert!(schemas.is_empty());
        assert!(
            warnings.is_empty(),
            "b was directly Skip-ed by the user, not a hidden cascade side effect of a — no warning to emit"
        );
    }

    #[test]
    fn apply_user_overrides_skip_cascade_warnings_are_deterministically_sorted() {
        let z = simple_table("z");
        let mut z_child = simple_table("z_child");
        z_child.parent_table = Some("z".to_string());
        let a = simple_table("a");
        let mut a_child = simple_table("a_child");
        a_child.parent_table = Some("a".to_string());
        // Deliberately not sorted alphabetically nor grouped by root.
        let mut schemas = vec![z, z_child, a, a_child];
        let mut overrides = HashMap::new();
        overrides.insert("z".to_string(), UserOverride::Skip);
        overrides.insert("a".to_string(), UserOverride::Skip);

        let warnings = apply_user_overrides(&mut schemas, &overrides);

        assert_eq!(
            warnings,
            vec![
                SkipCascadeWarning { removed_table: "a".to_string(), cascaded_children: vec!["a_child".to_string()] },
                SkipCascadeWarning { removed_table: "z".to_string(), cascaded_children: vec!["z_child".to_string()] },
            ],
            "warnings must be sorted by removed_table regardless of HashMap/schemas insertion order"
        );
    }

    // --- #129: an override is applied once; a second one never rebuilds the rebuilt columns ---

    /// `addr`: two VARCHAR(2) data columns, so a first Unpivot gives `value VARCHAR(2)`.
    fn addr_table() -> TableSchema {
        let mut t = child_table("addr");
        for name in ["city", "zip"] {
            t.columns.push(ColumnSchema {
                name: name.to_string(),
                original_name: name.to_string(),
                pg_type: PgType::VarChar(2),
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
        }
        t
    }

    /// The root with one data column `a`.
    fn root_with_a_column() -> TableSchema {
        let mut root = simple_table("root");
        root.columns
            .push(ColumnSchema::data("a", PgType::Text, false));
        root
    }

    #[test]
    fn the_ui_pivot_override_on_the_root_is_ignored() {
        let mut schemas = vec![root_with_a_column()];
        apply_user_overrides(
            &mut schemas,
            &HashMap::from([("root".to_string(), UserOverride::Unpivot)]),
        );
        assert_eq!(schemas[0].ui_override(), None);
        assert_eq!(
            data_columns_of(&schemas[0]),
            data_columns_of(&root_with_a_column()),
            "the root keeps its columns (#172)"
        );
    }

    #[test]
    fn a_toml_strategy_of_one_row_per_key_on_the_root_is_ignored_with_a_warning() {
        let mut schemas = vec![root_with_a_column()];
        let warnings =
            apply_overrides(&mut schemas, &toml_config("root", toml_strategy("unpivot"))).unwrap();
        assert_eq!(
            warnings,
            vec![ConfigWarning::RootOverride {
                table: "root".to_string(),
                strategy: "unpivot".to_string(),
            }]
        );
        assert_eq!(schemas[0].toml_override(), None);
        assert_eq!(
            data_columns_of(&schemas[0]),
            data_columns_of(&root_with_a_column())
        );
    }

    #[test]
    fn normalize_dynamic_keys_is_removed_and_leaves_the_table_as_it_is() {
        // #200: the sibling fusion does the same; the TOML value gets a warning, the schema does not change.
        let mut schemas = vec![simple_table("items")];
        let before = data_columns_of(&schemas[0]);
        let config: SchemaConfig =
            toml::from_str("[items]\nstrategy = \"normalize_dynamic_keys\"\nid_column = \"k\"\n")
                .unwrap();
        let warnings = apply_overrides(&mut schemas, &config).unwrap();
        assert_eq!(
            warnings,
            [ConfigWarning::RemovedStrategy {
                table: "items".to_string(),
                strategy: "normalize_dynamic_keys".to_string(),
            }]
        );
        assert_eq!(data_columns_of(&schemas[0]), before);
        assert_eq!(schemas[0].toml_override(), None);
    }

    #[test]
    fn every_toml_strategy_reads_back_from_its_name_whatever_the_case() {
        // #132: the `strategy` values are read once, into one enum; an unknown one stays a string for its warning.
        for s in TomlStrategy::ALL {
            assert_eq!(TomlStrategy::parse(s.name()), Ok(s));
            assert_eq!(TomlStrategy::parse(&s.name().to_uppercase()), Ok(s));
        }
        assert_eq!(TomlStrategy::parse("ignore"), Err("ignore".to_string()));
    }

    fn toml_config(table: &str, keys: HashMap<String, toml::Value>) -> SchemaConfig {
        SchemaConfig {
            snapshot: None,
            tables: HashMap::from([(table.to_string(), keys)]),
            group: HashMap::new(),
        }
    }

    /// What a snapshot does to the schema between two runs: a JSON round trip.
    fn snapshot_round_trip(schemas: &[TableSchema]) -> Vec<TableSchema> {
        serde_json::from_str(&serde_json::to_string(schemas).unwrap()).unwrap()
    }

    fn data_columns_of(t: &TableSchema) -> Vec<(String, PgType)> {
        t.data_columns()
            .map(|c| (c.name.clone(), c.pg_type.clone()))
            .collect()
    }

    fn is_already_overridden(w: &[ConfigWarning]) -> bool {
        matches!(w, [ConfigWarning::AlreadyOverridden { table, .. }] if table == "addr")
    }

    #[test]
    fn toml_pivot_reapplied_on_snapshot_is_a_no_op() {
        let config = toml_config("addr", toml_strategy("unpivot"));
        let mut schemas = vec![addr_table()];
        apply_overrides(&mut schemas, &config).unwrap();
        let first = data_columns_of(&schemas[0]);
        assert_eq!(first[1], ("value".to_string(), PgType::VarChar(2)));

        let mut schemas = snapshot_round_trip(&schemas);
        let warnings = apply_overrides(&mut schemas, &config).unwrap();

        assert!(warnings.is_empty(), "same TOML again: {warnings:?}");
        assert_eq!(data_columns_of(&schemas[0]), first);
        assert_eq!(*schemas[0].effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn toml_suffix_columns_on_toml_pivoted_table_warns() {
        let mut schemas = vec![addr_table()];
        apply_overrides(&mut schemas, &toml_config("addr", toml_strategy("unpivot"))).unwrap();
        let pivoted = data_columns_of(&schemas[0]);

        let mut schemas = snapshot_round_trip(&schemas);
        let warnings = apply_overrides(
            &mut schemas,
            &toml_config("addr", suffix_columns_only("_x")),
        )
        .unwrap();

        assert!(is_already_overridden(&warnings), "{warnings:?}");
        assert_eq!(data_columns_of(&schemas[0]), pivoted);
        assert_eq!(*schemas[0].effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn toml_pivot_after_ui_jsonb_warns_and_keeps_jsonb() {
        let mut schemas = vec![addr_table()];
        apply_user_overrides(
            &mut schemas,
            &HashMap::from([("addr".to_string(), UserOverride::Jsonb)]),
        );

        let warnings =
            apply_overrides(&mut schemas, &toml_config("addr", toml_strategy("unpivot"))).unwrap();

        assert!(is_already_overridden(&warnings), "{warnings:?}");
        assert_eq!(
            data_columns_of(&schemas[0]),
            vec![("data".to_string(), PgType::Jsonb)]
        );
        assert_eq!(*schemas[0].effective_strategy(), InferredStrategy::Jsonb);
    }

    /// A CLI snapshot written after a TOML `pivot`, then loaded with an IHM choice for the same table: `load` has
    /// already copied that choice into `ui_override`.
    fn toml_pivoted_then_ui(ov: UserOverride) -> TableSchema {
        let mut schemas = vec![addr_table()];
        apply_overrides(&mut schemas, &toml_config("addr", toml_strategy("unpivot"))).unwrap();
        let mut schemas = snapshot_round_trip(&schemas);
        schemas[0].set_ui_override(Some(ov.clone()));
        apply_user_overrides(&mut schemas, &HashMap::from([("addr".to_string(), ov)]));
        schemas.remove(0)
    }

    #[test]
    fn ui_columns_on_toml_pivoted_table_is_refused() {
        let t = toml_pivoted_then_ui(UserOverride::Columns);
        assert_eq!(t.ui_override(), None);
        assert_eq!(*t.effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn ui_pivot_on_toml_pivoted_table_keeps_columns() {
        let t = toml_pivoted_then_ui(UserOverride::Unpivot);
        assert_eq!(
            data_columns_of(&t)[1],
            ("value".to_string(), PgType::VarChar(2))
        );
        assert_eq!(*t.effective_strategy(), InferredStrategy::Unpivot);
    }

    #[test]
    fn ui_jsonb_on_toml_pivoted_table_rebuilds() {
        let t = toml_pivoted_then_ui(UserOverride::Jsonb);
        assert_eq!(
            data_columns_of(&t),
            vec![("data".to_string(), PgType::Jsonb)]
        );
        assert_eq!(*t.effective_strategy(), InferredStrategy::Jsonb);
    }

    /// #130: like the TOML path, an IHM Jsonb/Unpivot parent absorbs its children, at any depth.
    #[test]
    fn apply_user_overrides_jsonb_or_pivot_excludes_absorbed_children() {
        for ov in [UserOverride::Jsonb, UserOverride::Unpivot] {
            let mut root = simple_table("root");
            root.parent_table = Some("doc".to_string());
            let mut addr = simple_table("root_addr");
            addr.parent_table = Some("root".to_string());
            let mut geo = simple_table("root_addr_geo");
            geo.parent_table = Some("root_addr".to_string());
            let other = simple_table("other");
            let mut schemas = vec![root, addr, geo, other];
            let overrides = HashMap::from([("root".to_string(), ov.clone())]);

            apply_user_overrides(&mut schemas, &overrides);

            let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
            assert_eq!(
                names,
                vec!["root", "other"],
                "{ov:?}: absorbed children must go"
            );
        }
    }

    #[test]
    fn apply_user_overrides_pivot_sets_ui_override_and_preserves_inferred() {
        let mut schemas = vec![child_table("tags")];
        let mut overrides = HashMap::new();
        overrides.insert("tags".to_string(), UserOverride::Unpivot);
        apply_user_overrides(&mut schemas, &overrides);
        assert_eq!(schemas.len(), 1);
        assert_eq!(
            schemas[0].ui_override(),
            Some(&UserOverride::Unpivot),
            "ui_override must be set"
        );
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Columns,
            "inferred_strategy must not be mutated"
        );
        assert_eq!(*schemas[0].effective_strategy(), InferredStrategy::Unpivot);
        // Column layout must have been restructured (EAV: key + value)
        assert!(
            schemas[0].columns.iter().any(|c| c.name == "key"),
            "Unpivot layout: key column expected"
        );
        assert!(
            schemas[0].columns.iter().any(|c| c.name == "value"),
            "Unpivot layout: value column expected"
        );
    }

    #[test]
    fn apply_user_overrides_jsonb_sets_ui_override_and_preserves_inferred() {
        let mut schemas = vec![simple_table("blob")];
        let mut overrides = HashMap::new();
        overrides.insert("blob".to_string(), UserOverride::Jsonb);
        apply_user_overrides(&mut schemas, &overrides);
        assert_eq!(
            schemas[0].ui_override(),
            Some(&UserOverride::Jsonb),
            "ui_override must be set"
        );
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Columns,
            "inferred_strategy must not be mutated"
        );
        assert_eq!(*schemas[0].effective_strategy(), InferredStrategy::Jsonb);
        assert!(
            schemas[0].columns.iter().any(|c| c.name == "data"),
            "Jsonb layout: data column expected"
        );
    }

    #[test]
    fn apply_user_overrides_pivot_does_not_overwrite_existing_ui_override() {
        let mut schemas = vec![simple_table("tags")];
        schemas[0].set_ui_override(Some(UserOverride::Jsonb)); // already set from snapshot
        let mut overrides = HashMap::new();
        overrides.insert("tags".to_string(), UserOverride::Unpivot); // strategy_overrides says Unpivot
        apply_user_overrides(&mut schemas, &overrides);
        // Guard: ui_override.is_none() — existing Jsonb override must be preserved
        assert_eq!(
            schemas[0].ui_override(),
            Some(&UserOverride::Jsonb),
            "existing ui_override must not be overwritten"
        );
    }

    #[test]
    fn apply_user_overrides_columns_on_columns_table_sets_ui_override() {
        let mut schemas = vec![simple_table("flat")];
        // simple_table infers Columns by default
        let mut overrides = HashMap::new();
        overrides.insert("flat".to_string(), UserOverride::Columns);
        apply_user_overrides(&mut schemas, &overrides);
        assert_eq!(schemas[0].ui_override(), Some(&UserOverride::Columns));
        assert_eq!(schemas[0].inferred_strategy, InferredStrategy::Columns);
    }

    #[test]
    fn apply_user_overrides_columns_on_pivot_table_is_no_op() {
        use crate::schema::wide_strategies::apply_wide_strategy_columns;
        let mut schemas = vec![simple_table("metrics")];
        apply_wide_strategy_columns(&mut schemas[0], InferredStrategy::Unpivot);
        schemas[0].inferred_strategy = InferredStrategy::Unpivot;
        let mut overrides = HashMap::new();
        overrides.insert("metrics".to_string(), UserOverride::Columns);
        apply_user_overrides(&mut schemas, &overrides);
        // No ui_override should be set — incompatible layout
        assert_eq!(
            schemas[0].ui_override(),
            None,
            "Columns override on Unpivot must not set ui_override"
        );
        assert_eq!(
            schemas[0].inferred_strategy,
            InferredStrategy::Unpivot,
            "inferred_strategy unchanged"
        );
    }

    #[test]
    fn apply_user_overrides_columns_does_not_overwrite_existing_ui_override() {
        let mut schemas = vec![simple_table("flat")];
        schemas[0].set_ui_override(Some(UserOverride::Jsonb));
        let mut overrides = HashMap::new();
        overrides.insert("flat".to_string(), UserOverride::Columns);
        apply_user_overrides(&mut schemas, &overrides);
        assert_eq!(
            schemas[0].ui_override(),
            Some(&UserOverride::Jsonb),
            "existing ui_override preserved"
        );
    }

    #[test]
    fn apply_user_overrides_no_override_unchanged() {
        let mut schemas = vec![simple_table("unchanged")];
        let overrides: HashMap<String, UserOverride> = HashMap::new();
        apply_user_overrides(&mut schemas, &overrides);
        assert_eq!(schemas.len(), 1);
        assert!(matches!(
            schemas[0].inferred_strategy,
            InferredStrategy::Columns
        ));
    }

    /// TUI (`json2sql-ui`) manual strategy selection must be reflected in `effective_strategy()`.
    #[test]
    fn apply_user_overrides_reflected_in_effective_strategy() {
        let mut schemas = vec![simple_table("blob")];

        let mut overrides = HashMap::new();
        overrides.insert("blob".to_string(), UserOverride::Jsonb);
        apply_user_overrides(&mut schemas, &overrides);

        assert_eq!(
            *schemas[0].effective_strategy(),
            InferredStrategy::Jsonb,
            "manual TUI strategy selection must be reflected in effective_strategy()"
        );
    }
}
