//! Application of the numbered lists (#264) to the pre-split schema: each list leaves its table for a table of rows.
//!
//! A numbered list ([`NumberedList`], detected by [`crate::schema::grouping::numbered`]) is taken out of its table, which
//! keeps its other columns and lists the new table in `numbered_unpivots`. The table of rows is `{table}_{name}` (53 bytes
//! at most, a hash when longer; `_2`, `_3`… when the name is taken), an array-of-objects child of the table: a
//! `j2s_id`, the foreign key to the table, `j2s_order` (the rank, the number of the name: 1 for `strIngredient1`)
//! and one column per family, whose type is that of its members widened. Its `rank_keys` say which key of the parent
//! object each column reads at each rank. The statistics of the members are summed into one per column of the table
//! of rows, so that the split never sees the members again.
//!
//! A list whose table is missing, or no longer has all its members (a snapshot where it is already applied), changes
//! nothing: applying the lists again to a saved schema is a no-op.
//!
//! Fonctions :
//! - fn `apply_numbered_unpivots` — sort chaque liste de sa table vers une table de lignes, statistiques comprises.
//! - fn `apply_one` — sort une liste de sa table, si la table a encore tous ses membres.
//! - fn `list_table` — la table de lignes d'une liste : colonnes générées, une colonne par famille, clés par rang.
//! - fn `family_column` — la colonne d'une famille dans la table de lignes : type et échelle élargis de ses membres.
//! - fn `rank_keys` — la clé JSON de chaque colonne à chaque rang de la liste.
//! - fn `unique_name` — le nom de la table de lignes, unique parmi les tables du schéma.
//! - fn `column_named` — la colonne d'une table qui porte un nom PG.
//! - fn `move_stats` — remplace les statistiques des membres par une statistique sommée par colonne de la table de lignes.
//! - fn `take_member_stats` — retire les statistiques des membres et rend leurs sommes, une par colonne de la table de lignes.

use std::collections::{BTreeSet, HashMap};

use crate::schema::grouping::numbered::NumberedList;
use crate::schema::naming::group_table_name;
use crate::schema::stats::ColumnStats;
use crate::schema::table_schema::{ChildKind, ColumnSchema, NumericScale, RankKeys, TableSchema};
use crate::schema::type_tracker::{widen_pg_types, PgType};

/// Takes each of `lists` out of its table into a table of rows, inserted right after it, and moves the statistics
/// of its members to that table. Returns the names of the tables of rows created.
pub fn apply_numbered_unpivots(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<ColumnStats>,
    lists: &[NumberedList],
) -> Vec<String> {
    lists
        .iter()
        .filter_map(|list| apply_one(schemas, stats, list))
        .collect()
}

/// Takes `list` out of its table, when the table still has every member; the name of its table of rows.
fn apply_one(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<ColumnStats>,
    list: &NumberedList,
) -> Option<String> {
    let at = schemas.iter().position(|t| t.name == list.table)?;
    let members: BTreeSet<&str> = list
        .columns
        .iter()
        .flat_map(|c| c.members.iter().map(|(_, name)| name.as_str()))
        .collect();
    let parent = &schemas[at];
    if members.iter().any(|m| column_named(parent, m).is_none()) {
        return None;
    }
    let name = unique_name(schemas, &parent.name, &list.name);
    let table = list_table(parent, name.clone(), list);
    move_stats(stats, parent, &table, list);
    let parent = &mut schemas[at];
    parent
        .columns
        .retain(|c| c.is_generated || !members.contains(c.name.as_str()));
    parent.numbered_unpivots.push(name.clone());
    let offset = parent.column_groups.len() + parent.numbered_unpivots.len();
    schemas.insert((at + offset).min(schemas.len()), table);
    Some(name)
}

/// The table of rows of `list`, named `name`, child of `parent`.
fn list_table(parent: &TableSchema, name: String, list: &NumberedList) -> TableSchema {
    let mut table = TableSchema::new(name.clone(), vec![name], parent.depth + 1);
    table.parent_table = Some(parent.name.clone());
    table.child_kind = Some(ChildKind::ObjectArray);
    table.row_count = parent.row_count;
    table
        .columns
        .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
    table.columns.push(ColumnSchema::parent_fk(&parent.name));
    table
        .columns
        .push(ColumnSchema::generated("j2s_order", PgType::BigInt));
    let mut taken: BTreeSet<String> = table.columns.iter().map(|c| c.name.clone()).collect();
    for family in &list.columns {
        let mut column = family_column(parent, family);
        let base = column.name.clone();
        for n in 2.. {
            if taken.insert(column.name.clone()) {
                break;
            }
            column.name = format!("{base}_{n}");
        }
        table.columns.push(column);
    }
    table.rank_keys = rank_keys(parent, list);
    table
}

/// The column of `family` in the table of rows: its name without the number, the type and scale of its members
/// widened.
fn family_column(
    parent: &TableSchema,
    family: &crate::schema::grouping::numbered::RankedColumn,
) -> ColumnSchema {
    let members: Vec<&ColumnSchema> = family
        .members
        .iter()
        .filter_map(|(_, name)| column_named(parent, name))
        .collect();
    let pg_type = members
        .iter()
        .map(|c| c.pg_type.clone())
        .reduce(|a, b| widen_pg_types(a, &b))
        .unwrap_or(PgType::Text);
    let numeric_scale = members
        .iter()
        .map(|c| c.numeric_scale)
        .fold(None, NumericScale::union);
    ColumnSchema {
        name: family.column.clone(),
        original_name: family.original.clone(),
        pg_type,
        not_null: false,
        is_generated: false,
        is_parent_fk: false,
        numeric_scale,
    }
}

/// The JSON key each column of `list` reads at each of its ranks, ranks in order.
fn rank_keys(parent: &TableSchema, list: &NumberedList) -> Vec<RankKeys> {
    let ranks: BTreeSet<i64> = list
        .columns
        .iter()
        .flat_map(|c| c.members.iter().map(|(rank, _)| *rank))
        .collect();
    let key = |name: &str| column_named(parent, name).map(|c| c.original_name.clone());
    ranks
        .into_iter()
        .map(|rank| RankKeys {
            rank,
            keys: list
                .columns
                .iter()
                .map(|c| {
                    let member = c.members.iter().find(|(r, _)| *r == rank)?;
                    key(&member.1)
                })
                .collect(),
        })
        .collect()
}

/// `{parent}_{list}` capped at 53 bytes, or with `_2`, `_3`… when a table of the schema already has that name.
fn unique_name(schemas: &[TableSchema], parent: &str, list: &str) -> String {
    let taken = |name: &str| schemas.iter().any(|t| t.name == name);
    let first = group_table_name(parent, list);
    if !taken(&first) {
        return first;
    }
    // one of the first `schemas.len() + 1` numbers is free
    (2..=schemas.len() + 2)
        .map(|n| group_table_name(parent, &format!("{list}_{n}")))
        .find(|name| !taken(name))
        .unwrap_or(first)
}

/// The column of `table` named `name` (its PG name).
fn column_named<'t>(table: &'t TableSchema, name: &str) -> Option<&'t ColumnSchema> {
    table.columns.iter().find(|c| c.name == name)
}

/// Replaces the statistics of the members of `list` (under `parent`) with one per data column of `table`, summed over
/// its members, placed after the last statistic of `parent`.
fn move_stats(
    stats: &mut Vec<ColumnStats>,
    parent: &TableSchema,
    table: &TableSchema,
    list: &NumberedList,
) {
    let summed = take_member_stats(stats, parent, table, list);
    let after = stats
        .iter()
        .rposition(|s| s.table_name == parent.name)
        .map_or(stats.len(), |at| at + 1);
    stats.splice(after..after, summed);
}

/// Removes the statistics of the members of `list` from `stats` and returns their sums, one per data column of
/// `table`, named after it.
fn take_member_stats(
    stats: &mut Vec<ColumnStats>,
    parent: &TableSchema,
    table: &TableSchema,
    list: &NumberedList,
) -> Vec<ColumnStats> {
    let column_of: HashMap<&str, usize> = list
        .columns
        .iter()
        .enumerate()
        .flat_map(|(i, c)| c.members.iter().map(move |(_, name)| (name.as_str(), i)))
        .collect();
    let columns: Vec<&ColumnSchema> = table.data_columns().collect();
    let mut summed: Vec<Option<ColumnStats>> = vec![None; columns.len()];
    stats.retain(|stat| {
        let Some(&i) = (stat.table_name == parent.name)
            .then(|| column_of.get(stat.column_name.as_str()))
            .flatten()
        else {
            return true;
        };
        match &mut summed[i] {
            Some(sum) => sum.add(stat),
            slot @ None => {
                let mut first = stat.clone();
                first.table_name.clone_from(&table.name);
                first.column_name.clone_from(&columns[i].name);
                first.original_name.clone_from(&columns[i].original_name);
                *slot = Some(first);
            }
        }
        false
    });
    summed.into_iter().flatten().collect()
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods, clippy::too_many_lines))]
mod tests {
    use super::*;
    use crate::schema::grouping::numbered::RankedColumn;

    fn column(name: &str, pg_type: PgType) -> ColumnSchema {
        ColumnSchema {
            name: name.to_lowercase(),
            original_name: name.to_string(),
            pg_type,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        }
    }

    fn stat(table: &str, column: &str, non_null: u64) -> ColumnStats {
        ColumnStats {
            table_name: table.to_string(),
            column_name: column.to_string(),
            original_name: column.to_string(),
            pg_type: PgType::Text,
            total_count: 10,
            null_count: 10 - non_null,
            type_histogram: vec![("string".to_string(), non_null)],
        }
    }

    /// `meals` (strMeal, strIngredient1..3, strMeasure1..3) and the list of its two families.
    fn meals() -> (Vec<TableSchema>, Vec<ColumnStats>, NumberedList) {
        let mut t = TableSchema::new("meals".to_string(), vec!["meals".to_string()], 0);
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        t.columns.push(column("strMeal", PgType::Text));
        let mut stats = vec![stat("meals", "strmeal", 10)];
        for family in ["strIngredient", "strMeasure"] {
            for rank in 1..=3 {
                let pg_type = if rank == 2 {
                    PgType::VarChar(4)
                } else {
                    PgType::VarChar(9)
                };
                t.columns.push(column(&format!("{family}{rank}"), pg_type));
                stats.push(stat(
                    "meals",
                    &format!("{}{rank}", family.to_lowercase()),
                    4 - rank,
                ));
            }
        }
        let family = |stem: &str| RankedColumn {
            column: stem.to_lowercase(),
            original: stem.to_string(),
            members: (1..=3)
                .map(|r| (r, format!("{}{r}", stem.to_lowercase())))
                .collect(),
        };
        let list = NumberedList {
            table: "meals".to_string(),
            name: "strIngredient".to_string(),
            columns: vec![family("strIngredient"), family("strMeasure")],
        };
        (vec![t], stats, list)
    }

    #[test]
    fn a_list_leaves_its_table_for_a_table_of_rows() {
        let (mut schemas, mut stats, list) = meals();
        let created = apply_numbered_unpivots(&mut schemas, &mut stats, &[list]);
        assert_eq!(created, ["meals_stringredient"]);
        let parent = &schemas[0];
        let kept: Vec<&str> = parent.data_columns().map(|c| c.name.as_str()).collect();
        assert_eq!(kept, ["strmeal"]);
        assert_eq!(parent.numbered_unpivots, ["meals_stringredient"]);
        let rows = &schemas[1];
        assert_eq!(rows.parent_table.as_deref(), Some("meals"));
        assert_eq!(rows.child_kind, Some(ChildKind::ObjectArray));
        assert!(rows.has_order_column());
        let columns: Vec<(&str, &str)> = rows
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.original_name.as_str()))
            .collect();
        assert_eq!(
            columns,
            [
                ("j2s_id", "j2s_id"),
                ("j2s_meals_id", "j2s_meals_id"),
                ("j2s_order", "j2s_order"),
                ("stringredient", "strIngredient"),
                ("strmeasure", "strMeasure"),
            ]
        );
        assert_eq!(
            rows.columns[3].pg_type,
            PgType::Text,
            "VARCHAR(4) and VARCHAR(9) widened, as widen_pg_types does"
        );
        assert_eq!(
            rows.rank_keys[1],
            RankKeys {
                rank: 2,
                keys: vec![
                    Some("strIngredient2".to_string()),
                    Some("strMeasure2".to_string())
                ],
            }
        );
    }

    #[test]
    fn the_members_statistics_become_one_per_column_of_the_table_of_rows() {
        let (mut schemas, mut stats, list) = meals();
        apply_numbered_unpivots(&mut schemas, &mut stats, &[list]);
        let shape: Vec<(&str, &str, u64)> = stats
            .iter()
            .map(|s| {
                (
                    s.table_name.as_str(),
                    s.column_name.as_str(),
                    s.non_null_count(),
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("meals", "strmeal", 10),
                ("meals_stringredient", "stringredient", 6),
                ("meals_stringredient", "strmeasure", 6),
            ]
        );
    }

    #[test]
    fn applying_again_changes_nothing() {
        let (mut schemas, mut stats, list) = meals();
        apply_numbered_unpivots(&mut schemas, &mut stats, std::slice::from_ref(&list));
        let (tables, count) = (schemas.len(), stats.len());
        assert_eq!(
            apply_numbered_unpivots(&mut schemas, &mut stats, &[list]),
            Vec::<String>::new()
        );
        assert_eq!((schemas.len(), stats.len()), (tables, count));
    }

    #[test]
    fn a_taken_name_gets_a_number() {
        let (mut schemas, mut stats, list) = meals();
        schemas.push(TableSchema::new(
            "meals_stringredient".to_string(),
            vec!["x".to_string()],
            0,
        ));
        let created = apply_numbered_unpivots(&mut schemas, &mut stats, &[list]);
        assert_eq!(created, ["meals_stringredient_2"]);
    }
}
