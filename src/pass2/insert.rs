//! Écriture de lignes complètes en base — logique d'insertion par type de table.
//!
//! Ce module sait *quoi* écrire : une ligne root, une ligne wide (unpivot, autosplit…),
//! un objet enfant. Il sélectionne la stratégie via `insert_child_object` qui aiguille
//! (*dispatch*) selon le `InferredStrategy` de la table cible.
//!
//! Frontière avec `traversal.rs` : `insert.rs` gère l'écriture d'une ligne complète
//! dans un contexte `InsertCtx`. `traversal.rs` gère la navigation dans les sous-arbres
//! JSON (pivot, keyed pivot, routing entre tables).
//!
//! Fonctions :
//! - struct `InsertCtx` — contexte mutable du passage d'insertion récursif (sinks + anomalies).
//! - fn `insert_object` — point d'entrée : écrit la ligne (colonnes + générées), gère le cas racine
//!   JSONB, délègue `AutoSplit` et récurse dans les enfants.
//! - fn `write_root_jsonb` — cas spécial racine en stratégie Jsonb : écrit le blob JSON puis recurse ; octet nul →
//!   `NULL` + anomalie, comme `push_jsonb_col` (#192).
//! - fn `insert_child_object` — dispatch un objet vers la fonction d'insertion selon son `InferredStrategy`
//!   (Unpivot, Jsonb, `SuffixUnpivot`, `SiblingMerge`, ou insertion standard récursive) ;
//!   seul aiguillage pour un objet enfant, un élément de tableau et une cible de routage (#172) ; un objet seul dans
//!   une table `ObjectArray` y est un tableau d'un élément, `j2s_order` 0 (#169).
//! - fn `recurse_children` — parcourt les champs de l'objet, route chaque enfant (objet/array) vers
//!   `insert_child_object`/`insert_array`, ou une ligne de sa route par clé (membre d'un groupe TOML, #171) ;
//!   sans table → `record_missing_table` (#167).
//! - fn `child_table` — table d'un champ : sa route d'abord (enfant rattaché sans fusion, #180), puis son chemin.
//! - fn `write_row_of` — écrit la ligne d'une table pour un objet : colonnes générées puis colonnes de données.
//! - fn `write_group_rows` — écrit les lignes des tables de groupes de colonnes d'une table (une par groupe qui a au moins une valeur).
//! - fn `write_ranked_rows` — écrit les lignes des listes numérotées sorties d'une table : une par rang rempli, rang dans `j2s_order` (#264).
//! - fn `write_rank_row` — une ligne d'une table de liste numérotée : nouvel id, parent, rang, puis les valeurs.
//! - fn `column_value` — valeur JSON d'une colonne de données dans l'objet de sa table (via le champ d'origine si elle vient d'un `Flatten`).
//! - fn `write_wide_row` — écrit une ligne EAV (clé, valeur) de la table wide compagnon.
//! - fn `is_scalar` — vrai pour une valeur qui peut aller dans un compagnon (ni objet ni tableau).
//! - fn `written_as_column` — vrai pour une clé écrite en colonne de la table, d'un de ses groupes ou d'une de ses listes numérotées (#264).
//! - fn `write_autosplit_rows` — écrit les paires clé/valeur de fréquence moyenne en lignes EAV
//!   dans la table wide compagnon (stratégie `AutoSplit`), ou la grille de suffixes en lignes par
//!   base quand le compagnon est un `SuffixUnpivot` (#163).
//! - fn `rare_keys` — les clés rares d'une table de groupe coupée par fréquence, et son compagnon `_wide` (#238).
//! - fn `write_companion_rows` — les scalaires d'un objet qui ne sont pas des colonnes, en lignes EAV du compagnon `_wide`
//!   (table `AutoSplit`, ou table fusionnée coupée, #137).
//! - fn `write_eav_rows` — une ligne EAV (clé, valeur) par clé moyenne du compagnon `AutoSplit`.
//! - fn `without_tabled_objects` — la valeur d'une colonne tableau sans les objets qu'une table enfant reçoit (`NULL` à leur place, #279).
//! - fn `push_data_value` — écrit une valeur JSON déjà lue dans une colonne de données (JSONB, objet ou tableau à NULL, coercition).
//! - fn `push_generated_col_insert` — écrit une colonne générée (`j2s_id`, `j2s_parent_id`, `j2s_order`).
//! - fn `push_jsonb_col` — sérialise une valeur JSON brute en colonne JSONB ; octet nul (jsonb refuse `\u0000`) →
//!   `NULL` + anomalie (#192).

use std::collections::HashMap;

use serde_json::Value;
use uuid::Uuid;

use crate::anomaly::collector::{content_values, AnomalyCollect};
use crate::db::copy_sink::RowBuilder;
use crate::db::copy_text::CopyEscaped;
use crate::error::Result;
use crate::pass2::coercer::contains_null_byte;
use crate::pass2::sink::RowSink;
use crate::schema::grouping::sample::{has_content, is_present};
use crate::schema::table_schema::{ChildKind, InferredStrategy, TableSchema};
use crate::schema::PATH_SEP;

use super::traversal::{
    insert_array, insert_jsonb_object, insert_pivot_object, insert_sibling_merge_object,
    insert_suffix_unpivot_object, keeps_scalars_in_array_column, push_coerced, push_coerced_as,
    push_key, push_text, record_missing_table, route_multi_collapse_children,
    write_keyed_route_row, write_row,
};

/// Mutable context for the recursive insert pass.
/// Separates `path_map` (immutable, borrowed independently during child lookups)
/// from the mutable handles so field-level borrows remain valid across recursive calls.
pub struct InsertCtx<'a, S, A> {
    pub(crate) sinks: &'a mut HashMap<String, S>,
    pub(crate) anomalies: &'a mut A,
}

/// The JSON value of a data column in the object of its table, at the keys `TableSchema::column_keys` gives (a column
/// inlined via the Flatten strategy is looked up in the nested object it came from); `null` when absent.
fn column_value<'a>(
    schema: &TableSchema,
    col: &crate::schema::table_schema::ColumnSchema,
    obj: &'a serde_json::Map<String, Value>,
) -> &'a Value {
    let mut keys = schema.column_keys(col).peekable();
    let mut current = obj;
    while let Some(key) = keys.next() {
        let Some(value) = current.get(key) else {
            break;
        };
        if keys.peek().is_none() {
            return value;
        }
        let Some(nested) = value.as_object() else {
            break;
        };
        current = nested;
    }
    &Value::Null
}

/// The value of an array column without the objects a table of `owner` receives (#279): each one becomes `NULL`, so
/// a scalar keeps its index, the `j2s_order` the object gets in that table. Without such a table (Skip, a snapshot
/// from before #169), the TEXT[] keeps the object as JSON text (#87): it is its only place.
fn without_tabled_objects<'v>(
    path_map: &HashMap<String, TableSchema>,
    owner: &TableSchema,
    col: &crate::schema::table_schema::ColumnSchema,
    value: &'v Value,
) -> std::borrow::Cow<'v, Value> {
    let tabled = || {
        let owner_key = owner.path.join(&PATH_SEP.to_string());
        child_table(path_map, owner, &owner_key, &col.original_name)
            .is_some_and(|t| matches!(t.child_kind, Some(ChildKind::ObjectArray)))
    };
    match value {
        Value::Array(items)
            if matches!(col.pg_type, crate::schema::type_tracker::PgType::Array(_))
                && items.iter().any(Value::is_object)
                && tabled() =>
        {
            let kept = items.iter().map(|v| {
                if v.is_object() {
                    Value::Null
                } else {
                    v.clone()
                }
            });
            std::borrow::Cow::Owned(Value::Array(kept.collect()))
        }
        _ => std::borrow::Cow::Borrowed(value),
    }
}

/// Pushes `json_val` into the data column `col` of `table`: raw JSON for a JSONB column, `NULL` for an object or an
/// array that is not a PG array column (they have their own tables), else coerced to the column's type.
fn push_data_value<A: AnomalyCollect>(
    builder: &mut RowBuilder,
    anomalies: &mut A,
    table: &str,
    col: &crate::schema::table_schema::ColumnSchema,
    row_id: Uuid,
    json_val: &Value,
) -> Result<()> {
    // JSONB columns accept any JSON value — serialize the raw value directly.
    if matches!(col.pg_type, crate::schema::type_tracker::PgType::Jsonb) {
        return push_jsonb_col(builder, anomalies, table, &col.name, row_id, json_val);
    }

    // Objects and non-array-typed arrays become child tables, not columns.
    if matches!(json_val, Value::Object(_))
        || (matches!(json_val, Value::Array(_))
            && !matches!(col.pg_type, crate::schema::type_tracker::PgType::Array(_)))
    {
        builder.push_null();
        return Ok(());
    }

    push_coerced(builder, anomalies, table, col, row_id, json_val)
}

pub fn insert_object<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    schema: &TableSchema,
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
    parent_id: Option<Uuid>,
    order: Option<i64>,
) -> Result<()> {
    // Special case: root table with Jsonb strategy — write the full object as a JSONB blob,
    // then still recurse into child tables so they receive their data.
    if matches!(*schema.effective_strategy(), InferredStrategy::Jsonb) && parent_id.is_none() {
        return write_root_jsonb(path_map, ctx, schema, obj, row_id);
    }

    write_row_of(
        path_map,
        ctx,
        (schema, schema),
        obj,
        row_id,
        parent_id,
        order,
    )?;

    // For SiblingMergeByShape, the row above IS the routing row.
    // Delegate child routing using row_id as routing_id (no second emit_routing_row).
    if let InferredStrategy::SiblingMergeByShape(groups) = &*schema.effective_strategy() {
        let groups = groups.clone();
        return route_multi_collapse_children(
            path_map,
            ctx.sinks,
            ctx.anomalies,
            schema,
            obj,
            row_id,
            &groups,
        );
    }

    write_group_rows(path_map, ctx, schema, obj, row_id)?;
    write_ranked_rows(path_map, ctx, schema, obj, row_id)?;
    write_autosplit_rows(path_map, ctx, schema, obj, row_id)?;
    recurse_children(path_map, ctx, schema, obj, row_id)?;
    Ok(())
}

/// Write the row of `schema` for `obj`: its generated columns, then its data columns. It counts as a row written.
/// `owner` is the table whose children receive the objects of `obj`: `schema` itself, or the table a column group
/// was split off.
fn write_row_of<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    (owner, schema): (&TableSchema, &TableSchema),
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
    parent_id: Option<Uuid>,
    order: Option<i64>,
) -> Result<()> {
    let mut builder = RowBuilder::new();
    for col in &schema.columns {
        if col.is_generated {
            push_generated_col_insert(&mut builder, col, row_id, parent_id, order);
            continue;
        }
        let value = without_tabled_objects(path_map, owner, col, column_value(schema, col, obj));
        push_data_value(
            &mut builder,
            ctx.anomalies,
            &schema.name,
            col,
            row_id,
            &value,
        )?;
    }
    write_row(ctx.sinks, ctx.anomalies, &schema.name, builder)
}

/// Write the rows of the column groups split off `schema` (#78): one row per group table that has at least one
/// value in `obj`, none when all its values are empty (null, `""`, `[]`, `{}`: the rule the groups were proposed
/// with). The row takes the id of the row just written for both its `j2s_id` and its foreign key, which is what makes
/// the table 1:1. A group table the path map does not have is skipped: `prune_missing_groups` drops it from
/// `column_groups` after each Skip, so only a hand-edited snapshot gets here.
pub(super) fn write_group_rows<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    schema: &TableSchema,
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
) -> Result<()> {
    for name in &schema.column_groups {
        let Some(group) = path_map.get(name.as_str()) else {
            continue;
        };
        let eff = group.effective_strategy();
        let rare = rare_keys(&eff);
        // the row of a group also holds the foreign key of its `_wide` rows: written when a rare key of it is there
        let has_rare = rare.is_some_and(|(keys, _)| {
            obj.iter()
                .any(|(k, v)| is_scalar(v) && is_present(v) && keys.contains(k.as_str()))
        });
        if has_rare
            || group
                .data_columns()
                .any(|col| is_present(column_value(group, col, obj)))
        {
            let tables = (schema, group);
            write_row_of(path_map, ctx, tables, obj, row_id, Some(row_id), None)?;
            if let Some((keys, wide)) = rare {
                if let Some(companion) = path_map.get(wide) {
                    let mine = obj
                        .iter()
                        .filter(|(k, v)| is_scalar(v) && keys.contains(k.as_str()));
                    write_eav_rows(ctx, companion, wide, mine, row_id)?;
                }
            }
        }
    }
    Ok(())
}

/// Write the rows of the numbered lists taken out of `schema` (#264): for each rank of each list, one row under a new
/// id, child of the row just written (`row_id`), with the rank in `j2s_order`; none for a rank whose values are all
/// empty (null, `""`, spaces: [`has_content`]) or not scalar (an object, an array, which has its own table). A
/// filled value is written as it is, spaces included. A table of rows the path map does not have (Skip-ed) is
/// skipped: its keys are dropped on purpose.
pub(super) fn write_ranked_rows<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    schema: &TableSchema,
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
) -> Result<()> {
    for name in &schema.numbered_unpivots {
        let Some(list) = path_map.get(name.as_str()) else {
            continue;
        };
        for rank in &list.rank_keys {
            let values: Vec<&Value> = rank
                .keys
                .iter()
                .map(|key| {
                    key.as_deref()
                        .and_then(|k| obj.get(k))
                        .unwrap_or(&Value::Null)
                })
                .collect();
            // an object or an array has its own table: alone, it would make a row of NULLs
            if values.iter().any(|v| is_scalar(v) && has_content(v)) {
                write_rank_row(ctx, list, &values, row_id, rank.rank)?;
            }
        }
    }
    Ok(())
}

/// One row of the table of a numbered list: a new id, `parent_id`, the `rank`, then `values` in column order.
fn write_rank_row<S: RowSink, A: AnomalyCollect>(
    ctx: &mut InsertCtx<'_, S, A>,
    list: &TableSchema,
    values: &[&Value],
    parent_id: Uuid,
    rank: i64,
) -> Result<()> {
    let id = Uuid::now_v7();
    let mut builder = RowBuilder::new();
    let mut data = values.iter();
    for col in &list.columns {
        if col.is_generated {
            push_generated_col_insert(&mut builder, col, id, Some(parent_id), Some(rank));
        } else {
            let value = data.next().copied().unwrap_or(&Value::Null);
            push_data_value(&mut builder, ctx.anomalies, &list.name, col, id, value)?;
        }
    }
    write_row(ctx.sinks, ctx.anomalies, &list.name, builder)
}

/// The rare keys of a group table the split cut by frequency, and its `_wide` companion (#238): only those keys go
/// there, the other keys of the object belong to the table or to its other groups.
fn rare_keys(strategy: &InferredStrategy) -> Option<(&std::collections::HashSet<String>, &str)> {
    match strategy {
        InferredStrategy::AutoSplit {
            medium_keys,
            wide_table_name,
            ..
        } => Some((medium_keys, wide_table_name.as_str())),
        _ => None,
    }
}

pub(super) fn push_generated_col_insert(
    builder: &mut RowBuilder,
    col: &crate::schema::table_schema::ColumnSchema,
    row_id: Uuid,
    parent_id: Option<Uuid>,
    order: Option<i64>,
) {
    if col.is_parent_fk {
        match parent_id {
            Some(pid) => builder.push_uuid(pid),
            None => builder.push_null(),
        }
    } else {
        match col.name.as_str() {
            "j2s_id" => builder.push_uuid(row_id),
            "j2s_order" => match order {
                Some(ord) => builder.push_value(&CopyEscaped::from_safe_ascii(ord.to_string())),
                None => builder.push_null(),
            },
            _ => builder.push_null(),
        }
    }
}

/// Push the JSON of `json_val` into a JSONB column, or `NULL` + one anomaly when a string or an object key of it holds
/// a null byte: jsonb refuses `\u0000`, the JSON of a null byte, and would abort the COPY (#192).
pub(super) fn push_jsonb_col<A: AnomalyCollect>(
    builder: &mut RowBuilder,
    anomalies: &mut A,
    table: &str,
    column: &str,
    row_id: Uuid,
    json_val: &Value,
) -> Result<()> {
    if matches!(json_val, Value::Null) {
        builder.push_null();
        return Ok(());
    }
    let json = serde_json::to_string(json_val).unwrap_or_default();
    if contains_null_byte(json_val) {
        builder.push_null();
        return anomalies.record_covering(
            table,
            column,
            &row_id.to_string(),
            "JSONB",
            &json,
            "string_contains_null_byte",
            content_values(json_val),
        );
    }
    push_text(builder, &json);
    Ok(())
}

/// Write the full object as a JSONB blob for a root table with Jsonb strategy, then recurse into child fields so their
/// tables still get populated. The blob is `NULL` + one anomaly when the object holds a null byte, as in
/// `push_jsonb_col` (#192).
fn write_root_jsonb<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    schema: &TableSchema,
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
) -> Result<()> {
    let mut builder = RowBuilder::new();
    builder.push_uuid(row_id); // j2s_id (no j2s_parent_id for root)
    let json = serde_json::to_string(obj).unwrap_or_default();
    if obj
        .iter()
        .any(|(k, v)| k.contains('\0') || contains_null_byte(v))
    {
        builder.push_null();
        // shortcut: counts the whole object, though its child fields still reach their tables; upgrade when a root
        // `Jsonb` table stops writing its children twice (blob and tables, #279).
        ctx.anomalies.record_covering(
            &schema.name,
            "data",
            &row_id.to_string(),
            "JSONB",
            &json,
            "string_contains_null_byte",
            obj.values().map(content_values).sum(),
        )?;
    } else {
        push_text(&mut builder, &json);
    }
    write_row(ctx.sinks, ctx.anomalies, &schema.name, builder)?;
    recurse_children(path_map, ctx, schema, obj, row_id)
}

/// Dispatch an object under `parent_id` to the insertion function of its `InferredStrategy`: the one dispatch for an
/// object child, an array element (`order` is its index) and a routed object (#172). A lone object in an
/// `ObjectArray` table (its key is also an array of objects, #169) is an array of one element: `order` 0. The root
/// never gets here: it can not take a strategy that absorbs its children.
#[allow(clippy::too_many_lines)] // exhaustive dispatch over all InferredStrategy variants
pub(super) fn insert_child_object<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    child_schema: &TableSchema,
    nested: &serde_json::Map<String, Value>,
    value: &Value,
    parent_id: Uuid,
    order: Option<i64>,
) -> Result<()> {
    let order = order.or_else(|| child_schema.has_order_column().then_some(0));
    let (sinks, anomalies) = (&mut *ctx.sinks, &mut *ctx.anomalies);
    match &*child_schema.effective_strategy() {
        InferredStrategy::Unpivot => {
            insert_pivot_object(sinks, anomalies, child_schema, nested, parent_id, order)
        }
        InferredStrategy::Jsonb => insert_jsonb_object(
            path_map,
            sinks,
            anomalies,
            child_schema,
            value,
            parent_id,
            order,
        ),
        InferredStrategy::SuffixUnpivot(suffix_schema) => insert_suffix_unpivot_object(
            sinks,
            anomalies,
            child_schema,
            nested,
            parent_id,
            order,
            suffix_schema,
        ),
        InferredStrategy::SiblingMerge(sibling_schema) => insert_sibling_merge_object(
            path_map,
            sinks,
            anomalies,
            child_schema,
            nested,
            parent_id,
            order,
            sibling_schema,
        ),
        // insert_object writes the routing row of a SiblingMergeByShape table, with its order, then routes its keys.
        InferredStrategy::SiblingMergeByShape(_)
        | InferredStrategy::Columns
        | InferredStrategy::AutoSplit { .. }
        | InferredStrategy::Ignore
        | InferredStrategy::Flatten { .. } => insert_object(
            path_map,
            ctx,
            child_schema,
            nested,
            Uuid::now_v7(),
            Some(parent_id),
            order,
        ),
    }
}

/// Write one EAV row (`j2s_id`, parent, key, value) of the `AutoSplit` companion wide table
/// under `row_id`. Without a known value type the value is `NULL`.
fn write_wide_row<S: RowSink, A: AnomalyCollect>(
    ctx: &mut InsertCtx<'_, S, A>,
    wide_table_name: &str,
    value_type: Option<&crate::schema::type_tracker::PgType>,
    row_id: Uuid,
    key: &str,
    value: &Value,
) -> Result<()> {
    let wide_id = Uuid::now_v7();
    let mut wb = RowBuilder::new();
    wb.push_uuid(wide_id);
    wb.push_uuid(row_id);
    push_key(&mut wb, key);
    match value_type {
        Some(pg_type) => {
            push_coerced_as(
                &mut wb,
                ctx.anomalies,
                wide_table_name,
                "value",
                pg_type,
                // shortcut: a wide row value has no scale (built from statistics), its strings stay anomalies; carry one if they matter
                None,
                wide_id,
                value,
            )?;
        }
        None => wb.push_null(),
    }
    write_row(ctx.sinks, ctx.anomalies, wide_table_name, wb)
}

/// Write the keys of an `AutoSplit` table that are not columns as EAV rows in its companion wide table,
/// or the keys of the grid as one row per base when the companion is a `SuffixUnpivot` (#163). Stable keys were
/// already written as schema columns; objects and arrays are not companion values (#69). An EAV companion takes
/// every other scalar, even one Pass 1 never saw (an older snapshot, a newer file): nothing is lost (#200).
fn write_autosplit_rows<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    schema: &TableSchema,
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
) -> Result<()> {
    let eff = schema.effective_strategy();
    let InferredStrategy::AutoSplit {
        medium_keys,
        wide_table_name,
        ..
    } = &*eff
    else {
        return Ok(());
    };
    // The companion is missing only when the user Skip-ed it alone: its keys are dropped on purpose (#167).
    let Some(companion) = path_map.get(wide_table_name.as_str()) else {
        return Ok(());
    };
    if let InferredStrategy::SuffixUnpivot(ss) = &*companion.effective_strategy() {
        let grid = obj
            .iter()
            .filter(|(k, v)| medium_keys.contains(k.as_str()) && is_scalar(v));
        return insert_suffix_unpivot_object(
            ctx.sinks,
            ctx.anomalies,
            companion,
            grid,
            row_id,
            None,
            ss,
        );
    }
    write_companion_rows(path_map, ctx, schema, companion, obj, row_id)
}

/// Every scalar of `obj` that is not a column of `schema` (or of its groups), as EAV rows of its `_wide`
/// `companion` under `row_id`: an `AutoSplit` table, or a merged table the split cut (#137).
pub(super) fn write_companion_rows<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    schema: &TableSchema,
    companion: &TableSchema,
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
) -> Result<()> {
    let not_columns = obj
        .iter()
        .filter(|(k, v)| is_scalar(v) && !written_as_column(path_map, schema, k));
    write_eav_rows(ctx, companion, &companion.name, not_columns, row_id)
}

/// Objects and arrays have their own tables: they are never companion values (#69).
const fn is_scalar(v: &Value) -> bool {
    !matches!(v, Value::Object(_) | Value::Array(_))
}

/// True when `key` is a column of `schema`, a column or a rare key of one of its column groups (#238), or a member of
/// one of its numbered lists (#264): written there, not in the companion.
fn written_as_column(
    path_map: &HashMap<String, TableSchema>,
    schema: &TableSchema,
    key: &str,
) -> bool {
    let in_group = |g: &TableSchema| {
        g.find_by_original(key).is_some()
            || rare_keys(&g.effective_strategy()).is_some_and(|(keys, _)| keys.contains(key))
    };
    let in_list = |l: &TableSchema| {
        l.rank_keys
            .iter()
            .any(|r| r.keys.iter().flatten().any(|k| k == key))
    };
    schema.find_by_original(key).is_some()
        || schema
            .column_groups
            .iter()
            .filter_map(|g| path_map.get(g.as_str()))
            .any(in_group)
        || schema
            .numbered_unpivots
            .iter()
            .filter_map(|l| path_map.get(l.as_str()))
            .any(in_list)
}

/// One EAV row (`key`, `value`) per medium key of the `AutoSplit` companion `wide_table_name`.
fn write_eav_rows<'a, S: RowSink, A: AnomalyCollect>(
    ctx: &mut InsertCtx<'_, S, A>,
    companion: &TableSchema,
    wide_table_name: &str,
    medium: impl Iterator<Item = (&'a String, &'a Value)>,
    row_id: Uuid,
) -> Result<()> {
    let value_type = companion
        .find_by_original("value")
        .map(|c| c.pg_type.clone());
    for (field, value) in medium {
        write_wide_row(
            ctx,
            wide_table_name,
            value_type.as_ref(),
            row_id,
            field,
            value,
        )?;
    }
    Ok(())
}

/// The table of `field` under `schema`: its route first — a child the cascade re-parented without merging keeps its
/// own path (#180) — then its path.
fn child_table<'a>(
    path_map: &'a HashMap<String, TableSchema>,
    schema: &TableSchema,
    parent_path_key: &str,
    field: &str,
) -> Option<&'a TableSchema> {
    schema
        .child_routes
        .get(field)
        .and_then(|name| path_map.values().find(|s| s.name == *name))
        .or_else(|| path_map.get(&format!("{parent_path_key}{PATH_SEP}{field}")))
}

/// Recurse into child fields of `obj`, routing each to the appropriate insertion function.
#[allow(clippy::too_many_lines)] // one loop: table lookup, keyed route first, then dispatch by value type (#171)
pub(super) fn recurse_children<S: RowSink, A: AnomalyCollect>(
    path_map: &HashMap<String, TableSchema>,
    ctx: &mut InsertCtx<'_, S, A>,
    schema: &TableSchema,
    obj: &serde_json::Map<String, Value>,
    row_id: Uuid,
) -> Result<()> {
    let parent_path_key = schema.path.join(&PATH_SEP.to_string());
    for (field, value) in obj {
        if !matches!(value, Value::Object(_) | Value::Array(_)) {
            continue; // scalar — already handled as a column above
        }
        let Some(child_schema) = child_table(path_map, schema, &parent_path_key, field) else {
            record_missing_table(path_map, ctx.anomalies, schema, field, row_id, value)?;
            continue;
        };
        // A member of a TOML group is routed to the group table, where its key is the key of one row (#171).
        if write_keyed_route_row(
            path_map,
            ctx.sinks,
            ctx.anomalies,
            child_schema,
            field,
            value,
            row_id,
        )? {
            continue;
        }
        match value {
            Value::Object(nested) => {
                insert_child_object(path_map, ctx, child_schema, nested, value, row_id, None)?;
            }
            Value::Array(arr) => insert_array(
                path_map,
                ctx.sinks,
                ctx.anomalies,
                child_schema,
                arr,
                row_id,
                keeps_scalars_in_array_column(schema, field),
            )?,
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods, clippy::too_many_lines))]
mod tests {
    use super::{insert_object, InsertCtx};
    use crate::anomaly::collector::AnomalyCollect;
    use crate::anomaly::collector::AnomalyCollector;
    use crate::error::Result;
    use crate::pass2::test_utils::CaptureSink;
    use crate::schema::table_schema::ChildKind;
    use crate::schema::table_schema::{ColumnSchema, InferredStrategy, TableSchema};
    use crate::schema::type_tracker::PgType;
    use serde_json::Value;
    use std::collections::HashMap;
    use uuid::Uuid;

    // --- column groups (#78, T3b) ---

    /// Records the anomalies and the rows counted per table.
    #[derive(Default)]
    struct Recorder {
        anomalies: Vec<(String, String, String)>,
        totals: HashMap<String, u64>,
    }

    impl AnomalyCollect for Recorder {
        fn record(
            &mut self,
            table: &str,
            column: &str,
            row_id: &str,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<()> {
            self.anomalies
                .push((table.to_string(), column.to_string(), row_id.to_string()));
            Ok(())
        }

        fn inc_total(&mut self, table: &str) {
            *self.totals.entry(table.to_string()).or_default() += 1;
        }
    }

    fn column(name: &str, original: &str, pg_type: PgType) -> ColumnSchema {
        ColumnSchema {
            name: name.to_string(),
            original_name: original.to_string(),
            pg_type,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        }
    }

    /// `t` (`a` TEXT, `y` INTEGER) split in the group `t_g` (`x1` TEXT, `x2` TEXT), in a path map.
    fn split_table() -> HashMap<String, TableSchema> {
        let mut parent = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        parent.columns.push(column("a", "a", PgType::Text));
        parent.columns.push(column("y", "y", PgType::Integer));
        parent.column_groups.push("t_g".to_string());
        let mut group = TableSchema::new("t_g".to_string(), vec!["t_g".to_string()], 1);
        group.parent_table = Some("t".to_string());
        group.child_kind = Some(ChildKind::Object);
        group
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        group.columns.push(ColumnSchema::parent_fk("t"));
        group.columns.push(column("x1", "x1", PgType::Text));
        group.columns.push(column("x2", "x2", PgType::Text));
        HashMap::from([("t".to_string(), parent), ("t_g".to_string(), group)])
    }

    /// Writes `json` as an object of `t` and returns the rows of each table, as cells.
    fn write(
        path_map: &HashMap<String, TableSchema>,
        json: &str,
        recorder: &mut Recorder,
    ) -> HashMap<String, Vec<Vec<String>>> {
        let mut sinks: HashMap<String, CaptureSink> = path_map
            .keys()
            .map(|k| (k.clone(), CaptureSink(Vec::new())))
            .collect();
        let obj: serde_json::Map<String, Value> = serde_json::from_str(json).unwrap();
        let schema = &path_map["t"];
        insert_object(
            path_map,
            &mut InsertCtx {
                sinks: &mut sinks,
                anomalies: recorder,
            },
            schema,
            &obj,
            ID,
            None,
            None,
        )
        .unwrap();
        sinks
            .into_iter()
            .map(|(table, sink)| {
                let rows = sink
                    .0
                    .iter()
                    .map(|r| {
                        String::from_utf8_lossy(r)
                            .trim_end_matches('\n')
                            .split('\t')
                            .map(str::to_string)
                            .collect()
                    })
                    .collect();
                (table, rows)
            })
            .collect()
    }

    const ID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);

    #[test]
    fn a_column_group_gets_one_row_that_shares_the_id_of_the_row_it_was_split_from() {
        let mut recorder = Recorder::default();
        let rows = write(
            &split_table(),
            r#"{"a": "A", "y": 2, "x1": "u", "x2": "v"}"#,
            &mut recorder,
        );
        let id = ID.to_string();
        assert_eq!(rows["t"], [[id.clone(), "A".to_string(), "2".to_string()]]);
        assert_eq!(
            rows["t_g"],
            [[id.clone(), id, "u".to_string(), "v".to_string()]],
            "j2s_id and the foreign key are the parent's id"
        );
        assert_eq!(
            (recorder.totals["t"], recorder.totals["t_g"]),
            (1, 1),
            "a group row counts as a row written"
        );
    }

    /// `t` (`brand` TEXT) whose suffix grid `fat`, `fat_100g`, `fat_prepared_100g`, `salt_100g`
    /// goes to the structured companion `t_unpivot` (#163).
    fn structured_split_table() -> HashMap<String, TableSchema> {
        use crate::schema::table_schema::{SuffixColumn, SuffixSchema};
        let mut parent = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        parent.columns.push(column("brand", "brand", PgType::Text));
        let suffix_col = |suffix: &str, col_name: &str| SuffixColumn {
            suffix: suffix.to_string(),
            col_name: col_name.to_string(),
            pg_type: PgType::Integer,
        };
        let suffix_schema = SuffixSchema {
            suffix_cols: vec![
                suffix_col("_100g", "_100g"),
                suffix_col("_prepared_100g", "prepared_100g"),
            ],
            value_type: PgType::Integer,
            side: crate::schema::table_schema::GridSide::Suffix,
        };
        let companion = crate::schema::wide_strategies::suffix_unpivot_companion(
            &parent,
            "t_unpivot".to_string(),
            suffix_schema,
            true,
        );
        parent.inferred_strategy = InferredStrategy::AutoSplit {
            stable_threshold: 0.1,
            medium_keys: ["fat", "fat_100g", "fat_prepared_100g", "salt_100g"]
                .map(str::to_string)
                .into_iter()
                .collect::<std::collections::HashSet<_>>()
                .into(),
            wide_table_name: "t_unpivot".to_string(),
        };
        HashMap::from([
            ("t".to_string(), parent),
            ("t_unpivot".to_string(), companion),
        ])
    }

    #[test]
    fn a_structured_companion_gets_one_row_per_base_of_the_grid() {
        let mut recorder = Recorder::default();
        let rows = write(
            &structured_split_table(),
            r#"{"brand": "acme", "fat": 1, "fat_100g": 2, "fat_prepared_100g": 3,
                "salt_100g": {"x": 1}, "other": 5}"#,
            &mut recorder,
        );
        let id = ID.to_string();
        assert_eq!(rows["t"], [[id.clone(), "acme".to_string()]]);
        // salt_100g holds an object: not a grid value, no pivot row (#69). This schema has no table for it either,
        // so the object is lost: one anomaly on the identity table (#167).
        let pivot: Vec<&[String]> = rows["t_unpivot"].iter().map(|r| &r[1..]).collect();
        assert_eq!(
            pivot,
            [[id.clone(), "fat".into(), "1".into(), "2".into(), "3".into()]]
        );
        assert_eq!(
            recorder.anomalies,
            [("t".to_string(), "salt_100g".to_string(), id)]
        );
    }

    /// `t` (`a` TEXT) split by frequency: `m` goes to the key/value companion `t_wide` (`key`, `value` TEXT).
    fn eav_split_table() -> HashMap<String, TableSchema> {
        let mut parent = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        parent.columns.push(column("a", "a", PgType::Text));
        parent.inferred_strategy = InferredStrategy::AutoSplit {
            stable_threshold: 0.1,
            medium_keys: std::sync::Arc::new(["m".to_string()].into()),
            wide_table_name: "t_wide".to_string(),
        };
        let mut wide = TableSchema::new("t_wide".to_string(), vec!["t_wide".to_string()], 1);
        wide.parent_table = Some("t".to_string());
        wide.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        wide.columns.push(ColumnSchema::parent_fk("t"));
        wide.columns.push(column("key", "key", PgType::Text));
        wide.columns.push(column("value", "value", PgType::Text));
        wide.inferred_strategy = InferredStrategy::Unpivot;
        HashMap::from([("t".to_string(), parent), ("t_wide".to_string(), wide)])
    }

    #[test]
    fn a_key_unknown_to_pass_1_goes_to_the_key_value_companion() {
        // An older snapshot, or a newer file: `unseen` is neither a column nor a medium key (#200).
        let mut recorder = Recorder::default();
        let rows = write(
            &eav_split_table(),
            r#"{"a": "A", "m": "1", "unseen": "2"}"#,
            &mut recorder,
        );
        let mut keys: Vec<(&str, &str)> = rows["t_wide"]
            .iter()
            .map(|r| (r[2].as_str(), r[3].as_str()))
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, [("m", "1"), ("unseen", "2")]);
        assert_eq!(recorder.anomalies, Vec::new());
    }

    #[test]
    fn an_object_or_array_without_table_records_an_anomaly() {
        let mut recorder = Recorder::default();
        let rows = write(
            &split_table(),
            r#"{"a": "A", "lost": {"k": 1}, "list": [{"k": 1}], "none": [], "empty": {}}"#,
            &mut recorder,
        );
        assert_eq!(rows["t"].len(), 1);
        let mut lost: Vec<&str> = recorder.anomalies.iter().map(|a| a.1.as_str()).collect();
        lost.sort_unstable();
        assert_eq!(lost, ["list", "lost"], "vides : rien de perdu (#167)");
    }

    #[test]
    fn an_array_kept_by_a_column_group_records_no_anomaly() {
        let mut path_map = split_table();
        path_map.get_mut("t_g").unwrap().columns[2] =
            column("x1", "x1", PgType::Array(Box::new(PgType::Text)));
        let mut recorder = Recorder::default();
        let rows = write(&path_map, r#"{"a": "A", "x1": ["v"]}"#, &mut recorder);
        assert_eq!(
            rows["t_g"].len(),
            1,
            "le tableau va dans la table de groupe"
        );
        assert!(recorder.anomalies.is_empty(), "{:?}", recorder.anomalies);
    }

    #[test]
    fn an_object_flattened_into_a_column_group_records_no_anomaly() {
        let mut path_map = split_table();
        let group = path_map.get_mut("t_g").unwrap();
        group
            .flatten_sources
            .insert("x1".to_string(), "m".to_string());
        let mut recorder = Recorder::default();
        let rows = write(&path_map, r#"{"a": "A", "m": {"x1": "v"}}"#, &mut recorder);
        assert_eq!(
            rows["t_g"][0][2], "v",
            "l'objet aplati va dans la table de groupe"
        );
        assert!(recorder.anomalies.is_empty(), "{:?}", recorder.anomalies);
    }

    #[test]
    fn a_companion_skipped_alone_drops_its_keys_without_error() {
        let mut path_map = structured_split_table();
        path_map.remove("t_unpivot");
        let mut recorder = Recorder::default();
        let rows = write(&path_map, r#"{"brand": "acme", "fat": 1}"#, &mut recorder);
        assert_eq!(rows["t"].len(), 1);
        assert!(recorder.anomalies.is_empty(), "{:?}", recorder.anomalies);
        assert_eq!(
            recorder.totals.len(),
            1,
            "seule la ligne de t est comptée (#167)"
        );
    }

    // --- numbered lists (#264) ---

    /// `t` (`a` TEXT) whose numbered list `ing1..3` / `qty1..3` went to `t_ing` (rank keys 1, 2, 3).
    fn listed_table() -> HashMap<String, TableSchema> {
        use crate::schema::table_schema::RankKeys;
        let mut parent = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        parent.columns.push(column("a", "a", PgType::Text));
        parent.numbered_unpivots.push("t_ing".to_string());
        let mut list = TableSchema::new("t_ing".to_string(), vec!["t_ing".to_string()], 1);
        list.parent_table = Some("t".to_string());
        list.child_kind = Some(ChildKind::ObjectArray);
        list.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        list.columns.push(ColumnSchema::parent_fk("t"));
        list.columns
            .push(ColumnSchema::generated("j2s_order", PgType::BigInt));
        list.columns.push(column("ing", "ing", PgType::Text));
        list.columns.push(column("qty", "qty", PgType::Integer));
        list.rank_keys = (1..=3)
            .map(|rank| RankKeys {
                rank,
                keys: vec![Some(format!("ing{rank}")), Some(format!("qty{rank}"))],
            })
            .collect();
        HashMap::from([("t".to_string(), parent), ("t_ing".to_string(), list)])
    }

    #[test]
    fn a_numbered_list_gets_one_row_per_filled_rank_with_its_rank_in_order() {
        let mut recorder = Recorder::default();
        let rows = write(
            &listed_table(),
            r#"{"a": "A", "ing1": "salt", "qty1": 2, "ing2": "oil", "qty2": null, "ing3": " ", "qty3": ""}"#,
            &mut recorder,
        );
        let id = ID.to_string();
        assert_eq!(rows["t"], [[id.clone(), "A".to_string()]]);
        let rows: Vec<Vec<String>> = rows["t_ing"].iter().map(|r| r[1..].to_vec()).collect();
        assert_eq!(
            rows,
            [
                [
                    id.clone(),
                    "1".to_string(),
                    "salt".to_string(),
                    "2".to_string()
                ],
                [id, "2".to_string(), "oil".to_string(), "\\N".to_string()],
            ],
            "rank 3 holds only spaces and an empty string: no row"
        );
        assert_eq!(
            recorder.totals["t_ing"], 2,
            "each row counts as a row written"
        );
        assert!(recorder.anomalies.is_empty(), "{:?}", recorder.anomalies);
    }

    #[test]
    fn a_filled_rank_keeps_its_spaces() {
        let mut recorder = Recorder::default();
        let rows = write(
            &listed_table(),
            r#"{"ing1": "salt", "qty1": 1, "ing2": " ", "qty2": 3}"#,
            &mut recorder,
        );
        assert_eq!(rows["t_ing"][1][3..], [" ".to_string(), "3".to_string()]);
    }

    #[test]
    fn a_rank_holding_only_an_object_gets_no_row() {
        let rows = write(
            &listed_table(),
            r#"{"ing1": "salt", "ing2": {"name": "oil"}, "qty3": [1]}"#,
            &mut Recorder::default(),
        );
        assert_eq!(rows["t_ing"].len(), 1, "only rank 1 holds a scalar");
    }

    #[test]
    fn the_members_of_a_numbered_list_never_go_to_the_wide_companion() {
        let mut path_map = listed_table();
        assert!(super::written_as_column(&path_map, &path_map["t"], "qty2"));
        assert!(!super::written_as_column(&path_map, &path_map["t"], "qty4"));
        path_map.remove("t_ing");
        let rows = write(
            &path_map,
            r#"{"a": "A", "ing1": "salt"}"#,
            &mut Recorder::default(),
        );
        assert_eq!(rows["t"].len(), 1, "a Skip-ed table of rows drops its keys");
    }

    #[test]
    fn a_group_whose_values_are_all_empty_has_no_row() {
        for empty in [
            r#"{"a": "A", "y": 2}"#,
            r#"{"a": "A", "x1": null, "x2": ""}"#,
            r#"{"a": "A", "x1": [], "x2": {}}"#,
        ] {
            let mut recorder = Recorder::default();
            let rows = write(&split_table(), empty, &mut recorder);
            assert_eq!(rows["t"].len(), 1, "{empty}");
            assert!(rows["t_g"].is_empty(), "{empty}");
            assert!(!recorder.totals.contains_key("t_g"), "{empty}");
        }
    }

    #[test]
    fn one_value_is_enough_and_the_others_are_null() {
        let mut recorder = Recorder::default();
        let rows = write(&split_table(), r#"{"x2": "v"}"#, &mut recorder);
        assert_eq!(rows["t_g"][0][2..], ["\\N".to_string(), "v".to_string()]);
    }

    #[test]
    fn a_flattened_column_is_read_from_its_nested_field_in_the_group() {
        let mut path_map = split_table();
        let group = path_map.get_mut("t_g").unwrap();
        group.columns[2] = column("n_q", "q", PgType::Text);
        group
            .flatten_sources
            .insert("n_q".to_string(), "n".to_string());
        let mut recorder = Recorder::default();
        let rows = write(&path_map, r#"{"n": {"q": "deep"}}"#, &mut recorder);
        assert_eq!(rows["t_g"][0][2], "deep");
    }

    #[test]
    fn a_group_column_is_read_by_the_json_key_it_came_from() {
        let mut path_map = split_table();
        path_map.get_mut("t_g").unwrap().columns[2] = column("x_1", "X 1", PgType::Text);
        let mut recorder = Recorder::default();
        let rows = write(&path_map, r#"{"X 1": "v"}"#, &mut recorder);
        assert_eq!(
            rows["t_g"][0][2], "v",
            "the column is x_1 in the table and X 1 in the file"
        );
    }

    #[test]
    fn an_anomaly_in_a_group_column_is_recorded_for_the_group_table() {
        let mut path_map = split_table();
        path_map.get_mut("t_g").unwrap().columns[2] = column("x1", "x1", PgType::Integer);
        let mut recorder = Recorder::default();
        let rows = write(&path_map, r#"{"x1": "text", "x2": "v"}"#, &mut recorder);
        assert_eq!(
            recorder.anomalies,
            [("t_g".to_string(), "x1".to_string(), ID.to_string())]
        );
        assert_eq!(
            rows["t_g"][0][2], "\\N",
            "the value that cannot be coerced is null"
        );
    }

    #[test]
    fn a_group_table_the_path_map_does_not_have_is_skipped() {
        let mut path_map = split_table();
        path_map
            .get_mut("t")
            .unwrap()
            .column_groups
            .insert(0, "t_gone".to_string());
        let mut recorder = Recorder::default();
        let rows = write(&path_map, r#"{"a": "A", "x1": "u"}"#, &mut recorder);
        assert_eq!(rows["t"].len(), 1);
        assert_eq!(
            rows["t_g"].len(),
            1,
            "the groups that come after the missing one are still written"
        );
    }

    fn make_jsonb_root_schema() -> TableSchema {
        let mut schema = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        schema.inferred_strategy = InferredStrategy::Jsonb;
        schema.columns.push(ColumnSchema {
            name: "j2s_id".to_string(),
            original_name: "j2s_id".to_string(),
            pg_type: PgType::Uuid,
            not_null: true,
            is_generated: true,
            is_parent_fk: false,
            numeric_scale: None,
        });
        schema.columns.push(ColumnSchema {
            name: "data".to_string(),
            original_name: "data".to_string(),
            pg_type: PgType::Jsonb,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });
        schema
    }

    /// `write_root_jsonb` must serialize the full object as valid JSONB.
    /// Guards against regressions on the no-clone serialization path.
    #[test]
    fn write_root_jsonb_produces_valid_json_blob() {
        let schema = make_jsonb_root_schema();
        let path_map: HashMap<String, TableSchema> = HashMap::new();
        let mut anomalies = AnomalyCollector::new(None);
        let mut sinks: HashMap<String, CaptureSink> = HashMap::new();
        sinks.insert("t".to_string(), CaptureSink(Vec::new()));

        let obj: serde_json::Map<String, Value> =
            serde_json::from_str(r#"{"name":"Widget","count":3}"#).unwrap();

        insert_object(
            &path_map,
            &mut InsertCtx {
                sinks: &mut sinks,
                anomalies: &mut anomalies,
            },
            &schema,
            &obj,
            Uuid::nil(),
            None,
            None,
        )
        .unwrap();

        let rows = &sinks["t"].0;
        assert_eq!(rows.len(), 1);

        // Row format: uuid\tJSON\n — extract the JSONB column
        let row = std::str::from_utf8(&rows[0]).unwrap();
        let json_part = row.split_once('\t').unwrap().1.trim_end_matches('\n');
        let v: Value = serde_json::from_str(json_part).expect("JSONB blob must be valid JSON");
        assert_eq!(v["name"], "Widget");
        assert_eq!(v["count"], 3);
    }

    /// #84: a PG array cell with several unconvertible elements is still written (bad elements as
    /// NULL) and records ONE anomaly, on the array column, carrying the first faulty element.
    #[test]
    fn array_cell_with_bad_elements_records_one_anomaly() {
        let mut schema = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        schema.columns.push(ColumnSchema {
            name: "j2s_id".to_string(),
            original_name: "j2s_id".to_string(),
            pg_type: PgType::Uuid,
            not_null: true,
            is_generated: true,
            is_parent_fk: false,
            numeric_scale: None,
        });
        schema.columns.push(ColumnSchema {
            name: "tags".to_string(),
            original_name: "tags".to_string(),
            pg_type: PgType::Array(Box::new(PgType::VarChar(2))),
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });
        let path_map: HashMap<String, TableSchema> = HashMap::new();
        let mut anomalies = AnomalyCollector::new(None);
        let mut sinks: HashMap<String, CaptureSink> = HashMap::new();
        sinks.insert("t".to_string(), CaptureSink(Vec::new()));
        let obj: serde_json::Map<String, Value> =
            serde_json::from_str(r#"{"tags":["ab","abc","abcd"]}"#).unwrap();

        insert_object(
            &path_map,
            &mut InsertCtx {
                sinks: &mut sinks,
                anomalies: &mut anomalies,
            },
            &schema,
            &obj,
            Uuid::nil(),
            None,
            None,
        )
        .unwrap();

        let row = std::str::from_utf8(&sinks["t"].0[0]).unwrap();
        assert!(
            row.ends_with("\t{\"ab\",NULL,NULL}\n"),
            "the cell is written with NULL elements, got {row:?}"
        );
        let summaries = anomalies.summaries();
        assert_eq!(
            summaries.len(),
            1,
            "one (table, column) pair: {summaries:?}"
        );
        let s = &summaries[0];
        assert_eq!(
            (s.column.as_str(), s.expected_type.as_str(), s.anomaly_count),
            ("tags", "VARCHAR(2)[]", 1)
        );
        assert_eq!(
            s.examples[0].actual_value, "\"abc\"",
            "the first faulty element is the example"
        );
    }

    #[test]
    fn write_root_jsonb_via_ui_override_routes_correctly() {
        use crate::schema::table_schema::UserOverride;
        // Schema has inferred_strategy=Columns but ui_override=Jsonb — effective_strategy() returns Jsonb.
        let mut schema = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        schema.inferred_strategy = InferredStrategy::Columns;
        schema.set_ui_override(Some(UserOverride::Jsonb));
        schema.columns.push(ColumnSchema {
            name: "j2s_id".to_string(),
            original_name: "j2s_id".to_string(),
            pg_type: PgType::Uuid,
            not_null: true,
            is_generated: true,
            is_parent_fk: false,
            numeric_scale: None,
        });
        schema.columns.push(ColumnSchema {
            name: "data".to_string(),
            original_name: "data".to_string(),
            pg_type: PgType::Jsonb,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });
        let path_map: HashMap<String, TableSchema> = HashMap::new();
        let mut anomalies = AnomalyCollector::new(None);
        let mut sinks: HashMap<String, CaptureSink> = HashMap::new();
        sinks.insert("t".to_string(), CaptureSink(Vec::new()));
        let obj: serde_json::Map<String, Value> = serde_json::from_str(r#"{"x":1}"#).unwrap();
        insert_object(
            &path_map,
            &mut InsertCtx {
                sinks: &mut sinks,
                anomalies: &mut anomalies,
            },
            &schema,
            &obj,
            Uuid::nil(),
            None,
            None,
        )
        .unwrap();
        // Root Jsonb path writes exactly 1 row with a JSONB blob
        assert_eq!(
            sinks["t"].0.len(),
            1,
            "ui_override=Jsonb on root must produce one JSONB row"
        );
    }

    /// Schemas Pass 1 produces for `tests/fixtures/{name}`, by path, as Pass 2 looks them up.
    fn pass1_path_map(name: &str) -> HashMap<String, TableSchema> {
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name);
        let config = crate::pass1::runner::Pass1Config {
            root_table: "p".to_string(),
            registry: crate::schema::registry::RegistryConfig::default(),
            num_workers: None,
        };
        let sep = crate::schema::PATH_SEP.to_string();
        crate::pass1::runner::run(&path, &config, None)
            .unwrap()
            .schemas
            .into_iter()
            .map(|s| (s.path.join(&sep), s))
            .collect()
    }

    /// `selected.<type>.<lang>` (#173): the keyed post-pass routes each lang code to the
    /// `selected_key` table. The lang code is the key of the row, `imgid`/`rev` its columns,
    /// and `sizes` hangs off that row.
    #[test]
    fn a_route_to_a_keyed_table_writes_one_row_keyed_by_the_routed_key() {
        let path_map = pass1_path_map("keyed_route_selected_images.jsonl");
        let by_name = |n: &str| path_map.values().find(|s| s.name == n).unwrap();
        let selected = by_name("p_images_selected");
        let key_table = by_name("p_images_selected_key");
        assert!(
            matches!(&*key_table.effective_strategy(), InferredStrategy::SiblingMerge(s) if s.key_col_name == "key"),
            "the fixture must reach the keyed post-pass: {:?}",
            key_table.inferred_strategy
        );
        for lang in ["fr", "en", "de"] {
            assert_eq!(selected.child_routes[lang], key_table.name);
        }

        let mut sinks: HashMap<String, CaptureSink> = path_map
            .values()
            .map(|s| (s.name.clone(), CaptureSink(Vec::new())))
            .collect();
        let mut recorder = Recorder::default();
        let root = by_name("p");
        let line = std::fs::read_to_string(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/keyed_route_selected_images.jsonl"),
        )
        .unwrap();
        let obj: serde_json::Map<String, Value> =
            serde_json::from_str(line.lines().next().unwrap()).unwrap();
        let ctx = &mut InsertCtx {
            sinks: &mut sinks,
            anomalies: &mut recorder,
        };
        insert_object(&path_map, ctx, root, &obj, ID, None, None).unwrap();

        assert_eq!(recorder.anomalies, [], "imgid and rev have a column");
        let cells = |table: &str| -> Vec<Vec<String>> {
            sinks[table]
                .0
                .iter()
                .map(|r| {
                    String::from_utf8_lossy(r)
                        .trim_end_matches('\n')
                        .split('\t')
                        .map(str::to_string)
                        .collect()
                })
                .collect()
        };
        let col = |schema: &TableSchema, name: &str| {
            schema.columns.iter().position(|c| c.name == name).unwrap()
        };
        let key_rows = cells(&key_table.name);
        assert_eq!(key_rows.len(), 9, "3 image types × 3 lang codes");
        let (lang, imgid, rev) = (
            col(key_table, "key"),
            col(key_table, "imgid"),
            col(key_table, "rev"),
        );
        for row in &key_rows {
            assert!(["fr", "en", "de"].contains(&row[lang].as_str()), "{row:?}");
            assert!(row[imgid] != "\\N" && row[rev] != "\\N", "{row:?}");
        }
        let key_ids: Vec<&String> = key_rows.iter().map(|r| &r[0]).collect();
        let sizes_rows = cells(&key_table.child_routes["sizes"]);
        assert!(!sizes_rows.is_empty(), "sizes is written");
        for row in &sizes_rows {
            assert!(
                key_ids.contains(&&row[1]),
                "sizes hangs off a lang row: {row:?}"
            );
        }
    }

    /// The merged `nutriscore.data` table (#180): only 2023 has `components`, so the cascade re-parents that table to
    /// it without merging, keeping its path (`nutriscore.2023.data.components`). Pass 2 finds it by `child_routes`.
    #[test]
    fn a_child_re_parented_by_the_cascade_is_found_by_its_route() {
        let path_map = pass1_path_map("derived_names_nutriscore_collision.jsonl");
        let by_path = |p: &[&str]| path_map.values().find(|s| s.path == p).unwrap();
        let data = by_path(&["p", "nutriscore", "data"]);
        let components = by_path(&["p", "nutriscore", "2023", "data", "components"]);
        assert_eq!(
            data.child_routes["components"], components.name,
            "the fixture re-parents components"
        );

        let mut sinks: HashMap<String, CaptureSink> = path_map
            .values()
            .map(|s| (s.name.clone(), CaptureSink(Vec::new())))
            .collect();
        let mut recorder = Recorder::default();
        let line = std::fs::read_to_string(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/derived_names_nutriscore_collision.jsonl"),
        )
        .unwrap();
        let obj: serde_json::Map<String, Value> =
            serde_json::from_str(line.lines().next().unwrap()).unwrap();
        let root = path_map.values().find(|s| s.path == ["p"]).unwrap();
        let ctx = &mut InsertCtx {
            sinks: &mut sinks,
            anomalies: &mut recorder,
        };
        insert_object(&path_map, ctx, root, &obj, ID, None, None).unwrap();

        assert_eq!(recorder.anomalies, [], "components has a table");
        let rows = |table: &str| sinks[table].0.len();
        assert_eq!(rows(&data.name), 3, "one data row per year");
        assert_eq!(rows(&components.name), 1, "2023 only");
    }

    /// Every table of `keyed_route_selected_images` receives rows (#182): the cascade no longer
    /// merges the `SiblingMergeByShape` pivots of `sizes` into tables no JSON key reaches.
    #[test]
    fn every_table_of_the_selected_images_fixture_receives_rows() {
        let path_map = pass1_path_map("keyed_route_selected_images.jsonl");
        let mut sinks: HashMap<String, CaptureSink> = path_map
            .values()
            .map(|s| (s.name.clone(), CaptureSink(Vec::new())))
            .collect();
        let mut recorder = Recorder::default();
        let root = path_map.values().find(|s| s.path == ["p"]).unwrap();
        let text = std::fs::read_to_string(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/keyed_route_selected_images.jsonl"),
        )
        .unwrap();
        for line in text.lines() {
            let obj: serde_json::Map<String, Value> = serde_json::from_str(line).unwrap();
            let ctx = &mut InsertCtx {
                sinks: &mut sinks,
                anomalies: &mut recorder,
            };
            insert_object(&path_map, ctx, root, &obj, ID, None, None).unwrap();
        }
        let mut empty: Vec<&String> = sinks
            .iter()
            .filter(|(_, s)| s.0.is_empty())
            .map(|(n, _)| n)
            .collect();
        empty.sort();
        assert!(empty.is_empty(), "tables without rows: {empty:?}");
    }

    /// Under a `SiblingMergeByShape` routing table (#193), a key with its own `ObjectArray` table, always an array of
    /// objects (`tags`) or an object in one row and an array in the other (`links`, #169), gets one row per element; so
    /// does an array under a sibling key, which `dispatch_child_routes` routes (`sizes`). The scalars of `labels` are
    /// kept by its array column on the routing table, a `TEXT[]`; its object element goes to `p_images_labels` only,
    /// `NULL` in its place in the `TEXT[]` (#279): no anomaly, no double write.
    #[test]
    fn an_array_of_objects_under_a_routing_table_reaches_its_table() {
        let fixture = "multi_collapse_object_array.jsonl";
        let path_map = pass1_path_map(fixture);
        let by_name = |n: &str| path_map.values().find(|s| s.name == n).unwrap();
        assert!(
            matches!(
                &*by_name("p_images").effective_strategy(),
                InferredStrategy::SiblingMergeByShape(_)
            ),
            "the fixture must reach a routing table"
        );
        for name in ["p_images_tags", "p_images_links"] {
            let table = by_name(name);
            assert_eq!(table.parent_table.as_deref(), Some("p_images"), "{name}");
            assert!(
                matches!(table.child_kind, Some(ChildKind::ObjectArray)),
                "{name}"
            );
        }

        let mut sinks: HashMap<String, CaptureSink> = path_map
            .values()
            .map(|s| (s.name.clone(), CaptureSink(Vec::new())))
            .collect();
        let mut recorder = Recorder::default();
        let root = by_name("p");
        let text = std::fs::read_to_string(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures")
                .join(fixture),
        )
        .unwrap();
        for line in text.lines() {
            let obj: serde_json::Map<String, Value> = serde_json::from_str(line).unwrap();
            let ctx = &mut InsertCtx {
                sinks: &mut sinks,
                anomalies: &mut recorder,
            };
            insert_object(&path_map, ctx, root, &obj, ID, None, None).unwrap();
        }

        let lost: Vec<(&str, &str)> = recorder
            .anomalies
            .iter()
            .map(|(t, c, _)| (t.as_str(), c.as_str()))
            .collect();
        assert_eq!(lost, [], "no anomaly: the object of labels has its table");
        // The object element of `labels` goes to its table only (#279): its place in the TEXT[] is NULL, so a scalar
        // keeps its index, the one `j2s_order` gives the object in p_images_labels.
        let images = by_name("p_images");
        let at = images
            .columns
            .iter()
            .position(|c| c.name == "labels")
            .unwrap();
        let mut labels: Vec<String> = sinks["p_images"]
            .0
            .iter()
            .map(|r| {
                String::from_utf8_lossy(r)
                    .trim_end_matches('\n')
                    .split('\t')
                    .nth(at)
                    .unwrap()
                    .to_owned()
            })
            .collect();
        labels.sort();
        assert_eq!(labels, [r#"{"c","d"}"#, r#"{NULL,"b"}"#]);
        // (value, j2s_order) of each row
        for (table, column, expected) in [
            ("p_images_tags", "name", &["a 0", "b 1", "c 0"][..]),
            ("p_images_links", "url", &["x 0", "y 0", "z 1"]),
            ("p_images_labels", "name", &["a 0"]),
            (
                "p_images_key_sizes",
                "w",
                &["100 0", "200 1", "300 0", "400 0"],
            ),
        ] {
            let schema = by_name(table);
            let position = |name: &str| schema.columns.iter().position(|c| c.name == name).unwrap();
            let (value, order) = (position(column), position("j2s_order"));
            let mut rows: Vec<String> = sinks[table]
                .0
                .iter()
                .map(|r| {
                    let text = String::from_utf8_lossy(r);
                    let cells: Vec<&str> = text.trim_end_matches('\n').split('\t').collect();
                    format!("{} {}", cells[value], cells[order])
                })
                .collect();
            rows.sort();
            assert_eq!(rows, expected, "{table}: value and j2s_order");
        }
    }

    /// `x` is an object in one row and an array of objects in the other (#169), in both orders: its table has a row
    /// for every element, and the lone object is an array of one element (`j2s_order` 0: the column is NOT NULL).
    #[test]
    fn a_key_seen_as_object_and_as_array_of_objects_keeps_every_element() {
        for fixture in ["object_or_array.jsonl", "array_or_object.jsonl"] {
            let path_map = pass1_path_map(fixture);
            let mut sinks: HashMap<String, CaptureSink> = path_map
                .values()
                .map(|s| (s.name.clone(), CaptureSink(Vec::new())))
                .collect();
            let mut recorder = Recorder::default();
            let root = path_map.values().find(|s| s.path == ["p"]).unwrap();
            let text = std::fs::read_to_string(
                std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/fixtures")
                    .join(fixture),
            )
            .unwrap();
            for line in text.lines() {
                let obj: serde_json::Map<String, Value> = serde_json::from_str(line).unwrap();
                let ctx = &mut InsertCtx {
                    sinks: &mut sinks,
                    anomalies: &mut recorder,
                };
                insert_object(&path_map, ctx, root, &obj, ID, None, None).unwrap();
            }

            assert_eq!(recorder.anomalies, [], "{fixture}");
            assert_eq!(sinks["p_x"].0.len(), 3, "{fixture}: one row per element");
            let x = path_map.values().find(|s| s.name == "p_x").unwrap();
            let position = |name: &str| x.columns.iter().position(|c| c.name == name).unwrap();
            let (a, order) = (position("a"), position("j2s_order"));
            let mut rows: Vec<(String, String)> = sinks["p_x"]
                .0
                .iter()
                .map(|r| {
                    let text = String::from_utf8_lossy(r);
                    let cells: Vec<&str> = text.trim_end_matches('\n').split('\t').collect();
                    (cells[a].to_string(), cells[order].to_string())
                })
                .collect();
            rows.sort();
            let expected =
                [("1", "0"), ("2", "0"), ("3", "1")].map(|(a, o)| (a.to_string(), o.to_string()));
            assert_eq!(rows, expected, "{fixture}: (a, j2s_order)");
        }
    }
}
