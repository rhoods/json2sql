//! Application des collapses — transformation des schémas détectés en tables pivot.
//!
//! Extrait de `detection.rs` (voir `super` pour l'orchestration et les types partagés).
//!
//! Fonctions :
//! - struct `ParentCtx` — nom/chemin/profondeur/`array_children` du parent en cours de traitement.
//! - fn `apply_collapses` — dispatch Single/Multi et journalise.
//! - fn `apply_single_collapse` — transforme le parent en table pivot unique.
//! - fn `apply_multi_collapse` — crée les tables pivot synthétiques (une par sous-groupe).
//! - fn `build_multi_group_entry` — construit l'entrée de schéma d'un sous-groupe pivot.
//! - fn `take_rows_of_absorbed` — le parent d'un collapse simple prend les lignes et les statistiques des tables absorbées (#137).
//! - fn `merged_sources` — tables du Pass 1 derrière des tables fusionnées : leurs statistiques sont celles de la fusion (#137).
//! - fn `key_column` — colonne d'une table pivot qui reçoit la clé JSON.
//! - fn `co_sibling_groups` — groupes de tables sœurs (même clé JSON) pour la vague suivante.
//! - fn `subgroup_sibling_schema` — `SiblingSchema` de la table pivot d'un sous-groupe.
//! - fn `make_pivot_preamble` — colonnes générées communes (`j2s_id`, FK, order).

use super::super::super::table_schema::{
    ChildKind, ColumnSchema, InferredStrategy, SiblingSchema, TableSchema,
};
use super::super::super::type_tracker::PgType;
use super::{cascade, CoSiblingGroup, Collapse, CollapseKind, SubgroupData};

fn apply_single_collapse(
    schemas: &mut [TableSchema],
    collapse: &Collapse,
    obj_map: &std::collections::HashMap<String, Vec<usize>>,
    arr_map: &std::collections::HashMap<String, Vec<usize>>,
) -> Vec<CoSiblingGroup> {
    let CollapseKind::Single {
        key_col_name,
        key_shape,
        union_cols,
    } = &collapse.kind
    else {
        return Vec::new();
    };
    let sibling_schema = SiblingSchema {
        key_col_name: key_col_name.clone(),
        key_shape: key_shape.clone(),
        array_children: collapse.array_children,
        wide_table_name: None,
    };
    take_rows_of_absorbed(schemas, collapse);
    let parent = &mut schemas[collapse.parent_idx];
    parent.columns.retain(|c| c.is_generated);
    if collapse.array_children {
        parent
            .columns
            .push(ColumnSchema::generated("j2s_order", PgType::BigInt));
    }
    parent.columns.push(key_column(key_col_name));
    parent.columns.extend(union_cols.iter().cloned());
    parent.inferred_strategy = InferredStrategy::SiblingMerge(sibling_schema);
    let parent_name = schemas[collapse.parent_idx].name.clone();
    let absorbed = &collapse.absorbed_indices;
    co_sibling_groups(schemas, absorbed, obj_map, arr_map, &parent_name)
}

/// The rows of a single-collapse parent are now those of the tables it absorbs, and so are its statistics (#137).
fn take_rows_of_absorbed(schemas: &mut [TableSchema], collapse: &Collapse) {
    let merged_from = merged_sources(schemas, &collapse.absorbed_indices);
    let absorbed = collapse.absorbed_indices.iter();
    let row_count = absorbed.map(|&i| schemas[i].row_count).sum();
    let parent = &mut schemas[collapse.parent_idx];
    parent.merged_from = merged_from;
    // The rows of the root stay the records of the file: the sample of the column groups reads them so.
    if parent.parent_table.is_some() {
        parent.row_count = row_count;
    }
}

/// The Pass 1 tables behind the tables at `indices`, for the statistics of the table they merge into (#137).
pub(super) fn merged_sources(schemas: &[TableSchema], indices: &[usize]) -> Vec<String> {
    indices
        .iter()
        .flat_map(|&i| schemas[i].stat_sources())
        .collect()
}

/// The column of a keyed-pivot table that receives the JSON key.
fn key_column(name: &str) -> ColumnSchema {
    ColumnSchema::data(name, PgType::Text, true)
}

/// Groups of tables sharing a JSON key under the `absorbed` tables: they become siblings of `parent_name` (the pivot
/// table) for the next cascade wave. A key under a single absorbed table is a group too: re-parented and routed
/// (`handle_single_co_sibling`), else its values have no table (`NC_001` under `gcf_001` only, #276).
fn co_sibling_groups(
    schemas: &[TableSchema],
    absorbed: &[usize],
    obj_map: &std::collections::HashMap<String, Vec<usize>>,
    arr_map: &std::collections::HashMap<String, Vec<usize>>,
    parent_name: &str,
) -> Vec<CoSiblingGroup> {
    cascade::collect_children_by_key(schemas, absorbed, obj_map, arr_map)
        .into_iter()
        .map(
            |(json_key, sibling_indices, array_children)| CoSiblingGroup {
                synthetic_parent_name: parent_name.to_string(),
                json_key,
                sibling_indices,
                array_children,
            },
        )
        .collect()
}

/// The `SiblingSchema` of a subgroup's pivot table.
fn subgroup_sibling_schema(g: &SubgroupData, array_children: bool) -> SiblingSchema {
    SiblingSchema {
        key_col_name: g.key_col_name.clone(),
        key_shape: g.key_shape.clone(),
        array_children,
        wide_table_name: None,
    }
}

struct ParentCtx<'a> {
    name: &'a str,
    path: &'a [String],
    depth: usize,
    array_children: bool,
}

pub(super) fn make_pivot_preamble(parent_name: &str, array_children: bool) -> Vec<ColumnSchema> {
    let fk_col = format!("j2s_{parent_name}_id");
    let mut cols = vec![
        ColumnSchema::generated("j2s_id", PgType::Uuid),
        ColumnSchema {
            name: fk_col.clone(),
            original_name: fk_col,
            pg_type: PgType::Uuid,
            not_null: true,
            is_generated: true,
            is_parent_fk: true,
            numeric_scale: None,
        },
    ];
    if array_children {
        cols.push(ColumnSchema::generated("j2s_order", PgType::BigInt));
    }
    cols
}

fn build_multi_group_entry(
    g: &SubgroupData,
    parent: &ParentCtx<'_>,
    schemas: &[TableSchema],
    name_to_idx: &std::collections::HashMap<String, usize>,
    obj_map: &std::collections::HashMap<String, Vec<usize>>,
    arr_map: &std::collections::HashMap<String, Vec<usize>>,
) -> (TableSchema, Vec<CoSiblingGroup>) {
    let mut cols = make_pivot_preamble(parent.name, parent.array_children);
    cols.push(key_column(&g.key_col_name));
    cols.extend(g.union_cols.iter().cloned());
    let mut path = parent.path.to_vec();
    path.push(g.path_segment.clone());
    let pivot_name = g.pivot_table_name.clone();
    let absorbed_idx: Vec<usize> = g
        .absorbed_names
        .iter()
        .filter_map(|n| name_to_idx.get(n.as_str()).copied())
        .collect();
    // Sum absorbed tables' row_count as an approximation for classify_tables.
    let source_row_count: u64 = absorbed_idx.iter().map(|&i| schemas[i].row_count).sum();
    let co_siblings = co_sibling_groups(schemas, &absorbed_idx, obj_map, arr_map, &pivot_name);
    let mut schema = TableSchema::new(pivot_name, path, parent.depth + 1);
    schema.parent_table = Some(parent.name.to_string());
    schema.columns = cols;
    schema.child_kind = Some(ChildKind::Object);
    schema.inferred_strategy =
        InferredStrategy::SiblingMerge(subgroup_sibling_schema(g, parent.array_children));
    schema.row_count = source_row_count;
    schema.merged_from = merged_sources(schemas, &absorbed_idx);
    (schema, co_siblings)
}

pub(super) fn apply_multi_collapse(
    schemas: &mut [TableSchema],
    collapse: &Collapse,
    name_to_idx: &std::collections::HashMap<String, usize>,
    obj_map: &std::collections::HashMap<String, Vec<usize>>,
    arr_map: &std::collections::HashMap<String, Vec<usize>>,
) -> (Vec<TableSchema>, Vec<CoSiblingGroup>) {
    let CollapseKind::Multi { groups } = &collapse.kind else {
        return (Vec::new(), Vec::new());
    };
    let sibling_groups = groups
        .iter()
        .map(|g| crate::schema::table_schema::SiblingGroup {
            pivot_table: g.pivot_table_name.clone(),
            key_is_numeric: g.key_is_numeric,
            sibling_schema: subgroup_sibling_schema(g, collapse.array_children),
            absorbed_names: g.absorbed_names.clone(),
            path_segment: g.path_segment.clone(),
            absorbed_path_segments: g.absorbed_path_segments.clone(),
        })
        .collect();
    schemas[collapse.parent_idx].inferred_strategy =
        InferredStrategy::SiblingMergeByShape(sibling_groups);
    let parent_ctx = ParentCtx {
        name: &schemas[collapse.parent_idx].name.clone(),
        path: &schemas[collapse.parent_idx].path.clone(),
        depth: schemas[collapse.parent_idx].depth,
        array_children: collapse.array_children,
    };
    let (new_schemas, co_siblings): (Vec<TableSchema>, Vec<Vec<CoSiblingGroup>>) = groups
        .iter()
        .map(|g| build_multi_group_entry(g, &parent_ctx, schemas, name_to_idx, obj_map, arr_map))
        .unzip();
    (new_schemas, co_siblings.into_iter().flatten().collect())
}

pub(super) fn apply_collapses(
    schemas: &mut Vec<TableSchema>,
    collapses: &[Collapse],
    name_to_idx: &std::collections::HashMap<String, usize>,
    obj_map: &std::collections::HashMap<String, Vec<usize>>,
    arr_map: &std::collections::HashMap<String, Vec<usize>>,
) -> Vec<CoSiblingGroup> {
    let mut new_schemas: Vec<TableSchema> = Vec::new();
    let mut co_siblings: Vec<CoSiblingGroup> = Vec::new();
    for collapse in collapses {
        eprintln!("{}", collapse.log_msg);
        match &collapse.kind {
            CollapseKind::Single { .. } => {
                co_siblings.extend(apply_single_collapse(schemas, collapse, obj_map, arr_map));
            }
            CollapseKind::Multi { .. } => {
                let (pivot_schemas, pivot_co) =
                    apply_multi_collapse(schemas, collapse, name_to_idx, obj_map, arr_map);
                new_schemas.extend(pivot_schemas);
                co_siblings.extend(pivot_co);
            }
        }
    }
    schemas.extend(new_schemas);
    co_siblings
}

#[cfg(test)]
mod tests {
    use super::super::super::super::table_schema::{ColumnSchema, TableSchema};
    use super::super::super::super::type_tracker::PgType;
    use super::*;

    fn make_parent(name: &str) -> TableSchema {
        TableSchema::new(name.to_string(), vec![name.to_string()], 0)
    }

    fn make_sibling(name: &str, parent: &str, data_keys: &[&str]) -> TableSchema {
        let mut t = TableSchema::new(name.to_string(), vec![name.to_string()], 1);
        t.parent_table = Some(parent.to_string());
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::BigInt));
        t.columns.push(ColumnSchema {
            is_parent_fk: true,
            ..ColumnSchema::generated("j2s_parent_id", PgType::BigInt)
        });
        for &k in data_keys {
            t.columns.push(ColumnSchema::data(k, PgType::Text, false));
        }
        t
    }

    fn make_child_with_key(name: &str, parent: &str, key: &str, data_keys: &[&str]) -> TableSchema {
        let mut t = make_sibling(name, parent, data_keys);
        t.path = vec![parent.to_string(), key.to_string()];
        t
    }

    #[test]
    #[allow(clippy::too_many_lines)] // single test case with verbose setup
    fn build_multi_group_entry_propagates_sum_of_absorbed_row_counts() {
        let mut parent = make_parent("p");
        parent.row_count = 0;
        let mut child_a = make_child_with_key("p_a", "p", "a", &["v"]);
        child_a.row_count = 30_000;
        let mut child_b = make_child_with_key("p_b", "p", "b", &["v"]);
        child_b.row_count = 20_000;
        let schemas = vec![parent, child_a, child_b];

        let mut name_to_idx = std::collections::HashMap::new();
        for (i, s) in schemas.iter().enumerate() {
            name_to_idx.insert(s.name.clone(), i);
        }

        let mut obj_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();
        obj_map.insert("p".to_string(), vec![1, 2]);
        let arr_map = std::collections::HashMap::new();

        let g = SubgroupData {
            pivot_table_name: "p_pivot".to_string(),
            key_col_name: "key".to_string(),
            key_shape: crate::schema::table_schema::KeyShape::Slug,
            key_is_numeric: false,
            path_segment: "pivot".to_string(),
            union_cols: vec![],
            absorbed_names: vec!["p_a".to_string(), "p_b".to_string()],
            absorbed_path_segments: vec![],
        };
        let parent_ctx = ParentCtx {
            name: "p",
            path: &schemas[0].path.clone(),
            depth: 0,
            array_children: false,
        };
        let (schema, _) =
            build_multi_group_entry(&g, &parent_ctx, &schemas, &name_to_idx, &obj_map, &arr_map);
        assert_eq!(
            schema.row_count, 50_000,
            "multi_group row_count must be sum of absorbed row_counts"
        );
        assert_eq!(
            schema.merged_from,
            ["p_a", "p_b"],
            "its statistics are theirs (#137)"
        );
    }
}
