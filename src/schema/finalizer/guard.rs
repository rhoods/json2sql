//! Phase 4 — garde-fou de limite de colonnes `PostgreSQL`, exclusion des enfants absorbés.
//!
//! - struct `OverflowWarning` — enregistré quand une table est auto-convertie en JSONB (> 1600 colonnes).
//! - fn `apply_column_limit_guard` — convertit en Jsonb les tables dépassant 1600 colonnes.
//! - fn `collect_surviving_route_targets` — calcule les cibles de routing protégées, et celles de ces cibles (point fixe).
//! - fn `exclude_absorbed_children` — retire les tables absorbées par une stratégie parente
//!   (sauf cibles de routing survivantes et compagnons `_wide` des tables fusionnées coupées).
//! - fn `sibling_companions` — les tables qu'une table fusionnée écrit elle-même : son compagnon `_wide` (#137) et ses groupes de colonnes (#238), gardées avec elle.

use super::super::table_schema::{InferredStrategy, TableSchema};
use super::super::wide_strategies::apply_wide_strategy_columns;

/// `PostgreSQL` hard limit on columns per table.
pub const PG_MAX_COLUMNS: usize = 1600;

/// Recorded when a table is auto-converted to JSONB by `apply_column_limit_guard`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct OverflowWarning {
    pub table_name: String,
    pub original_column_count: usize,
}

/// Convert any table with more than [`PG_MAX_COLUMNS`] data columns to `InferredStrategy::Jsonb`.
///
/// `Jsonb` absorbs the children of the table: `exclude_absorbed_children`, run right after,
/// removes them from the schema (their data is inside the JSONB column).
///
/// Must be called after `finalize()` (schemas in topological order). Each table is
/// evaluated independently — a child can be converted without its parent being converted.
pub fn apply_column_limit_guard(schemas: &mut [TableSchema]) -> Vec<OverflowWarning> {
    let mut warnings = Vec::new();
    for schema in schemas.iter_mut() {
        let count = schema.data_columns().count();
        let generated = schema.columns.iter().filter(|c| c.is_generated).count();
        // PostgreSQL enforces a hard limit of PG_MAX_COLUMNS total columns per table,
        // which includes both data and generated columns (j2s_id, j2s_parent_id, j2s_order).
        if count + generated > PG_MAX_COLUMNS {
            warnings.push(OverflowWarning {
                table_name: schema.name.clone(),
                original_column_count: count,
            });
            apply_wide_strategy_columns(schema, InferredStrategy::Jsonb);
        }
    }
    warnings
}

/// (Pivot, Jsonb, `StructuredPivot`, `SiblingCollapse`). `AutoSplit` does NOT absorb children.
///
/// The schemas must be topologically sorted (parents before children) for the single-pass
/// transitive exclusion to work correctly. Safe to call multiple times (idempotent).
fn collect_surviving_route_targets<'a>(
    schemas: &'a [TableSchema],
    absorbers: &std::collections::HashSet<&str>,
    partial_absorbed: &std::collections::HashSet<&'a str>,
) -> std::collections::HashSet<&'a str> {
    // Pass 1: preliminary exclusion WITHOUT route_targets protection.
    let mut preliminary_excluded: std::collections::HashSet<&str> = partial_absorbed.clone();
    for schema in schemas {
        if let Some(ref parent) = schema.parent_table {
            if absorbers.contains(parent.as_str()) || preliminary_excluded.contains(parent.as_str())
            {
                preliminary_excluded.insert(schema.name.as_str());
            }
        }
    }
    // Route targets from excluded tables are stale — only surviving tables' routes count. A
    // protected target survives too, so its own routes count (`…_selected_key` → `sizes`, #177).
    let mut targets: std::collections::HashSet<&str> = std::collections::HashSet::new();
    loop {
        let found: Vec<&str> = schemas
            .iter()
            .filter(|s| {
                !preliminary_excluded.contains(s.name.as_str()) || targets.contains(s.name.as_str())
            })
            .flat_map(|s| s.child_routes.values().map(std::string::String::as_str))
            .collect();
        let before = targets.len();
        targets.extend(found);
        if targets.len() == before {
            return targets;
        }
    }
}

/// The children a merged table writes itself: the `_wide` companion the split gave it (#137) and its column groups
/// (#238). Children of a table that absorbs its children, but written by it, so kept with it.
fn sibling_companions(schemas: &[TableSchema]) -> std::collections::HashSet<String> {
    schemas
        .iter()
        .filter_map(|s| match &*s.effective_strategy() {
            InferredStrategy::SiblingCollapse(sibling) => Some(
                sibling
                    .wide_table_name
                    .iter()
                    .chain(&s.column_groups)
                    .cloned()
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

#[allow(clippy::too_many_lines)] // one exclusion loop; the companions of the merged tables joined it (#137)
pub fn exclude_absorbed_children(schemas: &mut Vec<TableSchema>) {
    let absorbers: std::collections::HashSet<&str> = schemas
        .iter()
        .filter(|s| s.absorbs_children())
        .map(|s| s.name.as_str())
        .collect();
    let partial_absorbed: std::collections::HashSet<&str> = schemas
        .iter()
        .flat_map(|s| s.inferred_strategy.absorbed_names())
        .collect();
    if absorbers.is_empty() && partial_absorbed.is_empty() {
        return;
    }
    let route_targets = collect_surviving_route_targets(schemas, &absorbers, &partial_absorbed);
    let companions = sibling_companions(schemas);
    // Pass 2: final exclusion, protecting only valid route targets.
    let mut excluded: std::collections::HashSet<String> = partial_absorbed
        .into_iter()
        .map(std::string::ToString::to_string)
        .collect();
    for schema in schemas
        .iter()
        .filter(|s| !route_targets.contains(s.name.as_str()))
    {
        let Some(parent) = &schema.parent_table else {
            continue;
        };
        let absorbed = absorbers.contains(parent.as_str()) && !companions.contains(&schema.name);
        if absorbed || excluded.contains(parent) {
            excluded.insert(schema.name.clone());
        }
    }
    if !excluded.is_empty() {
        schemas.retain(|s| !excluded.contains(&s.name));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::table_schema::{ChildKind, KeyShape, SiblingSchema};

    fn child(name: &str, parent: &str) -> TableSchema {
        let mut t = TableSchema::new(
            name.to_string(),
            vec![parent.to_string(), name.to_string()],
            1,
        );
        t.parent_table = Some(parent.to_string());
        t.child_kind = Some(ChildKind::Object);
        t
    }

    /// The `_wide` companion of a split merged table stays with it, where the other children of the merged table go
    /// (#137); it goes when the merged table itself goes.
    #[test]
    fn the_companion_of_a_split_merged_table_is_kept() {
        let mut merged = child("p", "root");
        merged.inferred_strategy = InferredStrategy::SiblingCollapse(SiblingSchema {
            key_col_name: "key".to_string(),
            key_shape: KeyShape::Slug,
            array_children: false,
            wide_table_name: Some("p_wide".to_string()),
        });
        let root = TableSchema::new("root".to_string(), vec!["root".to_string()], 0);
        let mut schemas = vec![root, merged, child("p_wide", "p"), child("p_fr", "p")];
        exclude_absorbed_children(&mut schemas);
        let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["root", "p", "p_wide"]);

        // #238: its column groups too (a TOML group is applied before the split, and this exclusion)
        schemas[1].column_groups.push("p_cols".to_string());
        schemas.push(child("p_cols", "p"));
        exclude_absorbed_children(&mut schemas);
        let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["root", "p", "p_wide", "p_cols"]);

        schemas[0].inferred_strategy = InferredStrategy::Jsonb;
        exclude_absorbed_children(&mut schemas);
        let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["root"]);
    }
}
