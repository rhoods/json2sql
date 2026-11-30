//! Génération des colonnes pour les stratégies wide-table.
#![allow(clippy::cast_precision_loss)]
//!
//! **Pivot** : chaque clé JSON distincte devient une colonne (`key_fr`, `key_en`…).
//! **Structured pivot** : variante où les colonnes sont groupées par suffixe détecté.
//! **Keyed pivot** : pivot où la clé pivot est une colonne explicite (ex: code langue).
//! **Flatten** : les colonnes de la table enfant remontent dans le parent.
//! **`NormalizeDynamicKeys`** : les clés dynamiques sont normalisées en table EAV.
//!
//! Frontière avec `finalizer/` : ce module génère les colonnes résultantes d'une
//! stratégie donnée. `finalizer/` décide *quelle* stratégie appliquer à chaque table.
//!
//! Fonctions :
//! - fn `suggest_wide_strategy` — Pivot si les valeurs sont homogènes en type, sinon Jsonb, que le split traduit
//!   en `AutoSplit` (#200).
//! - fn `apply_wide_strategy_columns` — dispatch principal : reconstruit les colonnes selon la
//!   stratégie (Pivot/Jsonb/`StructuredPivot` appliqués ici ; les autres le sont ailleurs).
//! - fn `apply_pivot_columns` — colonnes `(key, value)` avec type élargi.
//! - fn `apply_structured_pivot_columns` — colonnes `(name, value, <suffixes>)`.
//! - fn `structured_pivot_companion` — compagnon `_pivot` structuré d'une table d'identité (#163).
//! - fn `push_structured_pivot_columns` — colonnes `name`, `value` (si demandée) et une par suffixe.
//! - fn `array_column_names` — noms des colonnes PG array d'une table, séparés par des virgules.
//! - fn `warn_dropped_arrays` — avertit des colonnes PG array qu'écarte `StructuredPivot` (#85).
//! - fn `widen_union_type` — `widen_pg_types` où un côté pg-array l'emporte (`Array(widen(elem, scalaire))`, #61).
//! - fn `build_union_columns` — union des colonnes de données de plusieurs tables enfants (types et échelles élargis, #211).
//! - fn `classify_key_shape` — classe un ensemble de clés (Numeric/`IsoLang`/Mixed/Slug).
//!   `id_column` + colonnes union.
//! - fn `resolve_child_info` — résout enfant/parent pour `apply_flatten`.
//! - fn `collect_flatten_info` — résout les colonnes à inliner pour `apply_flatten`.
//! - fn `apply_flatten` — inline les colonnes scalaires d'un enfant dans le parent (avec préfixe).

use std::sync::Arc;

use indexmap::IndexMap;

use super::finalizer::exclude_absorbed_children;
use super::stats::ObservedKeys;
use super::table_schema::{
    ChildKind, ColumnSchema, InferredStrategy, KeyShape, NumericScale, SuffixSchema, TableSchema,
};
use super::type_tracker::{widen_pg_types, PgType};
use crate::error::{J2sError, Result};

/// Fraction of keys that must be numeric (or ISO-language codes) to classify a key shape as
/// `KeyShape::Numeric` / `KeyShape::IsoLang` rather than Slug or Mixed.
const KEY_SHAPE_DOMINANT_RATIO: f64 = 0.8;

/// Determine whether a wide table's values are type-homogeneous (→ Pivot) or not (→ Jsonb). The split reads any
/// answer but Pivot as `AutoSplit` (#200).
pub fn suggest_wide_strategy(observed: &ObservedKeys) -> InferredStrategy {
    let mut has_string = false;
    let mut has_numeric = false;
    let mut has_boolean = false;
    let mut has_date_like = false;

    for key in observed.values() {
        match key.pg_type {
            PgType::Text | PgType::VarChar(_) | PgType::Array(_) | PgType::Jsonb => {
                has_string = true;
            }
            PgType::Integer | PgType::BigInt | PgType::DoublePrecision => has_numeric = true,
            PgType::Boolean => has_boolean = true,
            PgType::Uuid | PgType::Date | PgType::Timestamp => has_date_like = true,
        }
    }

    let type_categories = [has_string, has_numeric, has_boolean, has_date_like]
        .iter()
        .filter(|&&x| x)
        .count();

    // Only one type category across all value columns → safe to pivot
    if type_categories <= 1 {
        InferredStrategy::Pivot
    } else {
        InferredStrategy::Jsonb
    }
}

/// Restructure a schema's data columns to match the given `InferredStrategy`.
fn apply_pivot_columns(schema: &mut TableSchema) {
    let value_type = schema
        .data_columns()
        .fold(None::<PgType>, |acc, col| {
            Some(acc.map_or_else(|| col.pg_type.clone(), |a| widen_pg_types(a, &col.pg_type)))
        })
        .unwrap_or(PgType::Text);
    schema.columns.retain(|c| c.is_generated);
    schema.columns.push(ColumnSchema {
        name: "key".to_string(),
        original_name: "key".to_string(),
        pg_type: PgType::Text,
        not_null: true,
        is_generated: false,
        is_parent_fk: false,
        numeric_scale: None,
    });
    schema.columns.push(ColumnSchema {
        name: "value".to_string(),
        original_name: "value".to_string(),
        pg_type: value_type,
        not_null: false,
        is_generated: false,
        is_parent_fk: false,
        numeric_scale: None,
    });
    schema.inferred_strategy = InferredStrategy::Pivot;
}

/// Replaces all non-generated columns with either (key, value) for Pivot
/// or (data JSONB) for Jsonb.
#[allow(clippy::too_many_lines)] // exhaustive match over all InferredStrategy variants
pub fn apply_wide_strategy_columns(schema: &mut TableSchema, strategy: InferredStrategy) {
    match strategy {
        InferredStrategy::Columns
        | InferredStrategy::SiblingCollapse(_)
        | InferredStrategy::AutoSplit { .. }
        | InferredStrategy::Ignore
        | InferredStrategy::Flatten { .. } => {
            // Applied elsewhere: SiblingCollapse via finalize_siblings(), AutoSplit/Ignore inline
            // in finalize(), Flatten via apply_flatten.
        }
        InferredStrategy::Pivot => {
            apply_pivot_columns(schema);
        }
        InferredStrategy::Jsonb => {
            schema.columns.retain(|c| c.is_generated);
            schema.columns.push(ColumnSchema {
                name: "data".to_string(),
                original_name: "data".to_string(),
                pg_type: PgType::Jsonb,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
            schema.inferred_strategy = InferredStrategy::Jsonb;
        }
        InferredStrategy::StructuredPivot(suffix_schema) => {
            apply_structured_pivot_columns(schema, suffix_schema);
        }
        InferredStrategy::SiblingCollapseMulti(_) => {
            // SiblingCollapseMulti: parent keeps only its generated columns (no data columns).
            // The synthetic child pivot tables are created by finalize_siblings().
            schema.columns.retain(|c| c.is_generated);
        }
    }
}

/// Restructure a wide table's columns for `StructuredPivot`:
/// (`j2s_id`, `j2s_parent_id`, name TEXT, value <type>, <`suffix_col`>...)
pub fn apply_structured_pivot_columns(schema: &mut TableSchema, suffix_schema: SuffixSchema) {
    warn_dropped_arrays(schema);
    schema.columns.retain(|c| c.is_generated);
    push_structured_pivot_columns(&mut schema.columns, &suffix_schema, true);
    schema.inferred_strategy = InferredStrategy::StructuredPivot(suffix_schema);
}

/// Companion `name` of the identity table `parent`: an object child holding one row per base
/// of the suffix grid — (`j2s_id`, FK to `parent`, name, [value], <`suffix_col`>...). `value`
/// only exists when the grid has bare keys (#93).
#[must_use]
pub fn structured_pivot_companion(
    parent: &TableSchema,
    name: String,
    suffix_schema: SuffixSchema,
    with_value: bool,
) -> TableSchema {
    let mut companion = TableSchema::new(name.clone(), vec![name], parent.depth + 1);
    companion.parent_table = Some(parent.name.clone());
    companion.child_kind = Some(ChildKind::Object);
    companion
        .columns
        .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
    companion
        .columns
        .push(ColumnSchema::parent_fk(&parent.name));
    push_structured_pivot_columns(&mut companion.columns, &suffix_schema, with_value);
    companion.inferred_strategy = InferredStrategy::StructuredPivot(suffix_schema);
    companion
}

/// `name TEXT NOT NULL`, then `value` when `with_value`, then one column per suffix whose
/// `original_name` is the suffix itself, so Pass 2 can look it up. A `_value` suffix keeps `value`, and the bare keys
/// take `bare_value` (#199, #93): Pass 2 finds them by their original name, `value`.
fn push_structured_pivot_columns(
    columns: &mut Vec<ColumnSchema>,
    suffix_schema: &SuffixSchema,
    with_value: bool,
) {
    columns.push(ColumnSchema::data("name", PgType::Text, true));
    if with_value {
        let taken = suffix_schema
            .suffix_cols
            .iter()
            .any(|sc| sc.col_name == "value");
        let mut bare = ColumnSchema::data("value", suffix_schema.value_type.clone(), false);
        if taken {
            bare.name = "bare_value".to_string();
        }
        columns.push(bare);
    }
    for sc in &suffix_schema.suffix_cols {
        columns.push(ColumnSchema {
            name: sc.col_name.clone(),
            original_name: sc.suffix.clone(),
            pg_type: sc.pg_type.clone(),
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });
    }
}

/// Comma-separated names of the PG array data columns of `schema`, empty when it has none.
#[must_use]
pub fn array_column_names(schema: &TableSchema) -> String {
    let names: Vec<&str> = schema
        .data_columns()
        .filter(|c| matches!(c.pg_type, PgType::Array(_)))
        .map(|c| c.original_name.as_str())
        .collect();
    names.join(", ")
}

/// `StructuredPivot` rows have no place for array columns: name them on stderr so the drop is
/// never silent. Only a forced `suffix_columns` override gets here with arrays (#85).
fn warn_dropped_arrays(schema: &TableSchema) {
    let arrays = array_column_names(schema);
    if !arrays.is_empty() {
        eprintln!(
            "  WARNING: StructuredPivot on '{}' drops its array column(s) {arrays}: they are NOT imported",
            schema.name
        );
    }
}

/// Like `widen_pg_types`, but a pg-array side wins: sibling tables mixing a scalar and an
/// array field merge into one array column, scalars wrapped as `{x}` (issues #48, #61).
fn widen_union_type(a: PgType, b: &PgType) -> PgType {
    match (a, b) {
        (PgType::Array(x), PgType::Array(y)) => PgType::Array(Box::new(widen_pg_types(*x, y))),
        (PgType::Array(x), s) => PgType::Array(Box::new(widen_pg_types(*x, s))),
        (s, PgType::Array(y)) => PgType::Array(Box::new(widen_pg_types(s, y))),
        (a, b) => widen_pg_types(a, b),
    }
}

#[must_use]
pub fn build_union_columns(children: &[&TableSchema]) -> Vec<ColumnSchema> {
    let mut col_map: IndexMap<String, (String, PgType, Option<NumericScale>)> = IndexMap::new();
    for child in children {
        for col in child.data_columns() {
            col_map
                .entry(col.original_name.clone())
                .and_modify(|(_, t, scale)| {
                    *t = widen_union_type(t.clone(), &col.pg_type);
                    *scale = NumericScale::union(*scale, col.numeric_scale);
                })
                .or_insert((col.name.clone(), col.pg_type.clone(), col.numeric_scale));
        }
    }
    col_map
        .into_iter()
        .map(
            |(original_name, (name, pg_type, numeric_scale))| ColumnSchema {
                name,
                original_name,
                pg_type,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale,
            },
        )
        .collect()
}

/// Classify the shape of sibling keys to produce a semantic column name.
#[must_use]
pub fn classify_key_shape<K: AsRef<str>>(keys: &[K]) -> KeyShape {
    let total = keys.len();
    if total == 0 {
        return KeyShape::Slug;
    }
    let numeric = keys
        .iter()
        .map(AsRef::as_ref)
        .filter(|k| !k.is_empty() && k.chars().all(|c| c.is_ascii_digit()))
        .count();
    let isolang = keys
        .iter()
        .map(AsRef::as_ref)
        .filter(|k| (k.len() == 2 || k.len() == 3) && k.chars().all(|c| c.is_ascii_alphabetic()))
        .count();

    let numeric_ratio = numeric as f64 / total as f64;
    let isolang_ratio = isolang as f64 / total as f64;

    if numeric_ratio >= KEY_SHAPE_DOMINANT_RATIO {
        KeyShape::Numeric
    } else if isolang_ratio >= KEY_SHAPE_DOMINANT_RATIO {
        KeyShape::IsoLang
    } else if numeric > 0 && isolang > 0 {
        KeyShape::Mixed
    } else {
        KeyShape::Slug
    }
}

fn resolve_child_info(
    schemas: &[TableSchema],
    child_table_name: &str,
    caller: &str,
) -> Result<(usize, String, String)> {
    let (idx, child) = schemas
        .iter()
        .enumerate()
        .find(|(_, s)| s.name == child_table_name)
        .ok_or_else(|| {
            J2sError::Schema(format!("{caller}: table '{child_table_name}' not found"))
        })?;
    let parent_name = child.parent_table.clone().ok_or_else(|| {
        J2sError::Schema(format!(
            "{caller}: '{child_table_name}' is a root table, cannot flatten into parent"
        ))
    })?;
    let field_name = child
        .path
        .last()
        .cloned()
        .unwrap_or_else(|| child_table_name.to_string());
    Ok((idx, parent_name, field_name))
}

fn collect_flatten_info(
    schemas: &[TableSchema],
    child_table_name: &str,
    prefix: &str,
) -> Result<(String, String, Vec<ColumnSchema>)> {
    let (child_idx, parent_name, field_name) =
        resolve_child_info(schemas, child_table_name, "apply_flatten")?;
    // Build prefixed copies of all data columns (max_depth=1: scalars only)
    let new_cols: Vec<ColumnSchema> = schemas[child_idx]
        .data_columns()
        .map(|col| ColumnSchema {
            name: format!("{prefix}{}", col.name),
            original_name: col.original_name.clone(),
            pg_type: col.pg_type.clone(),
            not_null: false, // flattened columns are always nullable in parent
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: col.numeric_scale,
        })
        .collect();
    Ok((parent_name, field_name, new_cols))
}

/// After this call, `schemas` no longer contains `child_table_name`. The parent table gains
/// new data columns and a populated `flatten_sources` map for Pass 2 lookups.
pub fn apply_flatten(
    schemas: &mut Vec<TableSchema>,
    child_table_name: &str,
    prefix: &str,
    max_depth: u8,
) -> Result<()> {
    // Collect info before any mutations (avoids borrow conflicts)
    let (parent_name, field_name, new_cols) =
        collect_flatten_info(schemas, child_table_name, prefix)?;

    // Mark child as Flatten so absorbs_children() returns true for its descendants
    if let Some(child) = schemas.iter_mut().find(|s| s.name == child_table_name) {
        child.inferred_strategy = InferredStrategy::Flatten {
            prefix: Arc::from(prefix),
            max_depth,
        };
    }

    // Remove descendants of the child (e.g. nutrients.sub_items)
    exclude_absorbed_children(schemas);

    // Add flattened columns + flatten_sources to parent
    let Some(parent) = schemas.iter_mut().find(|s| s.name == parent_name) else {
        return Err(J2sError::Schema(format!(
            "apply_flatten: parent table '{parent_name}' not found for '{child_table_name}'"
        )));
    };
    for col in &new_cols {
        if !parent.columns.iter().any(|c| c.name == col.name) {
            parent
                .flatten_sources
                .insert(col.name.clone(), field_name.clone());
            parent.columns.push(col.clone());
        }
    }
    let n = new_cols.len();
    eprintln!("  Flatten: {parent_name}.{field_name} → {n} columns inlined into {parent_name} (prefix: {prefix:?})");

    // Remove the flattened child table from the schema
    schemas.retain(|s| !matches!(s.inferred_strategy, InferredStrategy::Flatten { .. }));
    Ok(())
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods, clippy::too_many_lines))]
mod tests {
    use super::*;
    use crate::schema::type_tracker::PgType;

    #[test]
    fn apply_wide_strategy_columns_updates_effective_strategy_to_jsonb() {
        let mut schema = TableSchema::new("t".to_string(), vec!["t".to_string()], 1);
        apply_wide_strategy_columns(&mut schema, InferredStrategy::Jsonb);
        assert_eq!(*schema.effective_strategy(), InferredStrategy::Jsonb);
    }

    #[test]
    fn apply_wide_strategy_columns_updates_effective_strategy_to_pivot() {
        let mut schema = TableSchema::new("t".to_string(), vec!["t".to_string()], 1);
        apply_wide_strategy_columns(&mut schema, InferredStrategy::Pivot);
        assert_eq!(*schema.effective_strategy(), InferredStrategy::Pivot);
    }

    #[test]
    fn apply_structured_pivot_columns_updates_effective_strategy() {
        use crate::schema::table_schema::SuffixColumn;
        let mut schema = TableSchema::new("t".to_string(), vec!["t".to_string()], 1);

        let suffix_schema = SuffixSchema {
            suffix_cols: vec![SuffixColumn {
                suffix: "_100g".to_string(),
                col_name: "per_100g".to_string(),
                pg_type: PgType::Integer,
            }],
            value_type: PgType::Integer,
            side: crate::schema::table_schema::GridSide::Suffix,
        };
        apply_structured_pivot_columns(&mut schema, suffix_schema.clone());

        assert_eq!(
            *schema.effective_strategy(),
            InferredStrategy::StructuredPivot(suffix_schema)
        );
    }

    /// `(PG name, original name)` of the pivot columns of a grid of `suffixes` with bare keys.
    fn pivot_columns(suffixes: &[(&str, &str)]) -> Vec<(String, String)> {
        use crate::schema::table_schema::{GridSide, SuffixColumn};
        let ss = SuffixSchema {
            suffix_cols: suffixes
                .iter()
                .map(|(suffix, col)| SuffixColumn {
                    suffix: (*suffix).to_string(),
                    col_name: (*col).to_string(),
                    pg_type: PgType::Integer,
                })
                .collect(),
            value_type: PgType::Integer,
            side: GridSide::Suffix,
        };
        let mut columns = Vec::new();
        push_structured_pivot_columns(&mut columns, &ss, true);
        columns
            .into_iter()
            .map(|c| (c.name, c.original_name))
            .collect()
    }

    /// #199 (#93): with a `_value` suffix, `fat_value` fills `value` and the bare `fat` `bare_value`; without one, the
    /// bare key keeps `value`.
    #[test]
    fn the_bare_column_gives_way_to_a_value_suffix() {
        let pairs = |list: &[(&str, &str)]| -> Vec<(String, String)> {
            list.iter()
                .map(|(a, b)| ((*a).to_string(), (*b).to_string()))
                .collect()
        };
        assert_eq!(
            pivot_columns(&[("_points", "points"), ("_value", "value")]),
            pairs(&[
                ("name", "name"),
                ("bare_value", "value"),
                ("points", "_points"),
                ("value", "_value")
            ])
        );
        assert_eq!(
            pivot_columns(&[("_unit", "unit")]),
            pairs(&[("name", "name"), ("value", "value"), ("unit", "_unit")])
        );
    }

    /// Sibling tables merged into one: each column keeps the larger scale of the two, or the one known (#211).
    #[test]
    fn build_union_columns_keeps_the_larger_scale() {
        let scaled = |max_abs, max_decimals| {
            Some(NumericScale {
                max_abs,
                max_decimals,
            })
        };
        let table = |name: &str, scale| {
            let mut t = TableSchema::new(name.to_string(), vec![name.to_string()], 1);
            t.columns.push(ColumnSchema {
                numeric_scale: scale,
                ..ColumnSchema::data("v", PgType::DoublePrecision, false)
            });
            t
        };
        let (a, b, c) = (
            table("a", scaled(5.0, 2)),
            table("b", scaled(40.0, 1)),
            table("c", None),
        );
        let cols = build_union_columns(&[&a, &b, &c]);
        assert_eq!(cols[0].numeric_scale, scaled(40.0, 2));
    }

    #[test]
    fn widen_union_type_keeps_pg_arrays() {
        let arr = |t: PgType| PgType::Array(Box::new(t));
        assert_eq!(
            widen_union_type(PgType::Text, &arr(PgType::Integer)),
            arr(PgType::Text)
        );
        assert_eq!(
            widen_union_type(arr(PgType::Integer), &PgType::BigInt),
            arr(PgType::BigInt)
        );
        assert_eq!(
            widen_union_type(arr(PgType::Integer), &arr(PgType::DoublePrecision)),
            arr(PgType::DoublePrecision)
        );
        assert_eq!(
            widen_union_type(PgType::Integer, &PgType::BigInt),
            PgType::BigInt
        );
    }

    // apply_flatten (déplacés de registry.rs, #113)

    // -------------------------------------------------------------------------
    // apply_flatten
    // -------------------------------------------------------------------------

    fn make_parent_child(parent_name: &str, child_name: &str) -> Vec<TableSchema> {
        let mut parent =
            TableSchema::new(parent_name.to_string(), vec![parent_name.to_string()], 0);
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        parent.columns.push(ColumnSchema {
            name: "name".to_string(),
            original_name: "name".to_string(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });

        let mut child = TableSchema::new(
            child_name.to_string(),
            vec![parent_name.to_string(), child_name.to_string()],
            1,
        );
        child.parent_table = Some(parent_name.to_string());
        child.child_kind = Some(ChildKind::Object);
        child
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        child.columns.push(ColumnSchema::parent_fk(parent_name));
        child.columns.push(ColumnSchema {
            name: "val".to_string(),
            original_name: "val".to_string(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });

        vec![parent, child]
    }

    #[test]
    fn test_apply_flatten_table_not_found_returns_err() {
        let mut schemas = make_parent_child("users", "addr");
        let result = apply_flatten(&mut schemas, "nonexistent", "", 1);
        assert!(
            result.is_err(),
            "should return Err when child table not found"
        );
    }

    #[test]
    fn test_apply_flatten_root_table_returns_err() {
        let mut schemas = make_parent_child("users", "addr");
        // Try to flatten a root table (no parent)
        let result = apply_flatten(&mut schemas, "users", "", 1);
        assert!(
            result.is_err(),
            "should return Err when flattening a root table"
        );
    }

    #[test]
    fn test_apply_flatten_success() {
        let mut schemas = make_parent_child("users", "addr");
        let result = apply_flatten(&mut schemas, "addr", "", 1);
        assert!(result.is_ok());
        assert!(
            !schemas.iter().any(|s| s.name == "addr"),
            "child should be removed after flatten"
        );
    }
}
