//! Numbered lists (#264): a family of columns whose names differ only by a rank (`strIngredient1..20`) is a list laid
//! out flat, which the import turns into a table of rows, one per filled rank.
//!
//! A family is a numbered list when three signals agree:
//! - **the names**: the family [`numbered_families`] finds, whose names are the same once their one number is taken
//!   out (`strIngredient7` → `strIngredient`);
//! - **the numbers**: they follow each other from 0 or 1, each once (`1, 2, 3…`); spaced or large numbers are values,
//!   not ranks (`POP1950, POP1955…` are years), and stay columns;
//! - **the filling**: in the Pass 1 sample, the filled ranks of a row come first, the empty ones last. Only the rows
//!   with some ranks filled and some empty say anything, and at least [`MIN_EVIDENCE_ROWS`] of them must; a set
//!   that is always full (`x1..x8`) proves nothing and stays columns.
//!
//! Two lists with the same ranks, filled together rank by rank in the sample (`strIngredient3` and `strMeasure3`),
//! give ONE table, one column per family: the share is taken over all the ranks at once, so that a few ranks that
//! disagree do not split the pair.
//!
//! Fonctions :
//! - const `MIN_EVIDENCE_ROWS` — lignes de l'échantillon, en partie remplies, qu'il faut pour juger une famille.
//! - struct `RankedColumn` — une colonne d'une liste : son nom dans la table de lignes et ses membres par rang.
//! - struct `NumberedList` — une liste numérotée d'une table : son nom et ses colonnes, appariées par rang.
//! - fn `numbered_unpivots` — les listes numérotées d'une table que confirme son échantillon.
//! - struct `Family` — une famille numérotée candidate : radicaux et membres par rang.
//! - fn `candidate_families` — les familles numérotées d'une table dont les rangs se suivent depuis 0 ou 1.
//! - fn `family_of` — la famille d'un jeu de colonnes, si leurs noms ne diffèrent que par un rang qui se suit.
//! - fn `split_rank` — un nom sans son seul nombre, et ce nombre.
//! - fn `fills_in_order` — les colonnes de l'échantillon d'une famille, si ses rangs s'y remplissent dans l'ordre.
//! - fn `pairs_with` — vrai si deux familles de mêmes rangs sont remplies ensemble, rang par rang.
//! - fn `lists_of` — réunit les familles appariées en listes.

use crate::schema::table_schema::{ColumnSchema, TableSchema};
use crate::schema::type_tracker::PgType;

use super::names::numbered_families;
use super::presence::Presence;
use super::sample::StoredSample;

/// The sample rows with some ranks filled and some empty that a family needs before it is judged.
pub const MIN_EVIDENCE_ROWS: usize = 10;
/// Percentage of those rows whose filled ranks come first.
const MIN_ORDERED_PERCENT: usize = 95;
/// Percentage of the (row, rank) cells where one of two families is filled that have both or neither filled.
const MIN_PAIRED_PERCENT: usize = 90;
/// A rank has at most this many digits: a longer number is an identifier, not a rank.
const MAX_RANK_DIGITS: usize = 4;

/// One column of a numbered list: one family.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RankedColumn {
    /// Its name in the table of rows: the PG name of the members without their number.
    pub column: String,
    /// Its JSON name: the key of the members without their number.
    pub original: String,
    /// The members, by rank: (rank, PG name of the column in the table).
    pub members: Vec<(i64, String)>,
}

/// A numbered list of a table: one or several families filled together, rank by rank.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NumberedList {
    /// The table the list is read from.
    pub table: String,
    /// The JSON name of its first family without the number (`strIngredient`), which names its table of rows.
    pub name: String,
    /// One column per family, the first family first.
    pub columns: Vec<RankedColumn>,
}

/// A numbered family whose ranks follow each other from 0 or 1.
struct Family {
    column: RankedColumn,
    ranks: Vec<i64>,
}

/// The numbered lists of `table` that its sample in `samples` confirms; none without a sample.
#[must_use]
pub fn numbered_unpivots(table: &TableSchema, samples: &[StoredSample]) -> Vec<NumberedList> {
    let Some(sample) = samples.iter().find(|s| s.table == table.name) else {
        return Vec::new();
    };
    let confirmed: Vec<(Family, Vec<usize>)> = candidate_families(table)
        .into_iter()
        .filter_map(|family| {
            let at = fills_in_order(&family, sample)?;
            Some((family, at))
        })
        .collect();
    lists_of(&table.name, confirmed, &sample.sample.presence)
}

/// The numbered families of `table` whose ranks follow each other from 0 or 1: its scalar data columns, without the
/// sibling key of a merged table nor a column flattened from a child (whose key is not one of the object).
fn candidate_families(table: &TableSchema) -> Vec<Family> {
    let sibling_key = table.sibling_key_column();
    let columns: Vec<&ColumnSchema> = table
        .data_columns()
        .filter(|c| Some(c.original_name.as_str()) != sibling_key)
        .filter(|c| !matches!(c.pg_type, PgType::Array(_)))
        .filter(|c| !table.flatten_sources.contains_key(&c.name))
        .collect();
    let names: Vec<&str> = columns.iter().map(|c| c.original_name.as_str()).collect();
    numbered_families(&names)
        .into_iter()
        .filter_map(|members| family_of(members.iter().map(|&i| columns[i])))
        .collect()
}

/// The family of `columns` when their JSON names and their PG names are each the same without their one number, the
/// numbers are all different and follow each other from 0 or 1.
fn family_of<'c>(columns: impl Iterator<Item = &'c ColumnSchema>) -> Option<Family> {
    let mut members: Vec<(i64, String, String, String)> = columns
        .map(|c| {
            let (original, rank) = split_rank(&c.original_name)?;
            let (column, _) = split_rank(&c.name)?;
            Some((rank, original, column, c.name.clone()))
        })
        .collect::<Option<_>>()?;
    members.sort_by_key(|m| m.0);
    let (_, original, column, _) = members.first()?.clone();
    let first = members[0].0;
    let follows = (0_i64..).zip(&members).all(|(i, m)| m.0 == first + i);
    let same = members.iter().all(|m| m.1 == original && m.2 == column);
    if !(follows && same && (first == 0 || first == 1)) {
        return None;
    }
    let ranks = members.iter().map(|m| m.0).collect();
    let members = members.into_iter().map(|m| (m.0, m.3)).collect();
    Some(Family {
        column: RankedColumn {
            column,
            original,
            members,
        },
        ranks,
    })
}

/// `name` without its one number (and one of the two separators around it, or the separator at an end), with that
/// number: `strIngredient12` → (`strIngredient`, 12), `item_3_name` → (`item_name`, 3). `None` for a name with no
/// number, two numbers, a number too long to be a rank, or nothing left once the number is out.
fn split_rank(name: &str) -> Option<(String, i64)> {
    let runs: Vec<(usize, usize)> = name
        .char_indices()
        .filter(|(i, c)| c.is_ascii_digit() && !name[..*i].ends_with(|p: char| p.is_ascii_digit()))
        .map(|(start, _)| {
            let len = name[start..]
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(name.len() - start);
            (start, start + len)
        })
        .collect();
    let [(start, end)] = runs[..] else {
        return None;
    };
    if end - start > MAX_RANK_DIGITS {
        return None;
    }
    let rank = name[start..end].parse().ok()?;
    let is_sep = |c: char| !c.is_alphanumeric();
    let (before, mut after) = (&name[..start], &name[end..]);
    if before.ends_with(is_sep) && after.starts_with(is_sep) {
        after = &after[after.chars().next().map_or(0, char::len_utf8)..];
    }
    let stem = format!("{before}{after}").trim_matches(is_sep).to_string();
    (!stem.is_empty()).then_some((stem, rank))
}

/// The columns of `sample` that hold the members of `family`, by rank, when its sample confirms the list: at least
/// [`MIN_EVIDENCE_ROWS`] rows have some ranks filled and some empty, and in [`MIN_ORDERED_PERCENT`] of them the filled
/// ranks come first. `None` when a member is not in the sample.
fn fills_in_order(family: &Family, sample: &StoredSample) -> Option<Vec<usize>> {
    let at: Vec<usize> = family
        .column
        .members
        .iter()
        .map(|(_, name)| sample.columns.iter().position(|c| c == name))
        .collect::<Option<_>>()?;
    let presence = &sample.sample.presence;
    let (mut evidence, mut ordered) = (0, 0);
    for row in 0..presence.rows() {
        let filled: Vec<bool> = at.iter().map(|&c| presence.is_set(c, row)).collect();
        let count = filled.iter().filter(|&&f| f).count();
        if count > 0 && count < filled.len() {
            evidence += 1;
            ordered += usize::from(filled[..count].iter().all(|&f| f));
        }
    }
    (evidence >= MIN_EVIDENCE_ROWS && ordered * 100 >= evidence * MIN_ORDERED_PERCENT).then_some(at)
}

/// True when the families at `a` and `b` (sample columns, rank by rank) are filled together: of the (row, rank) cells
/// where one of them is filled, [`MIN_PAIRED_PERCENT`] have both.
fn pairs_with(a: &[usize], b: &[usize], presence: &Presence) -> bool {
    let (mut either, mut both) = (0, 0);
    for row in 0..presence.rows() {
        for (&x, &y) in a.iter().zip(b) {
            let (x, y) = (presence.is_set(x, row), presence.is_set(y, row));
            either += usize::from(x || y);
            both += usize::from(x && y);
        }
    }
    either > 0 && both * 100 >= either * MIN_PAIRED_PERCENT
}

/// The lists of `table` from its `confirmed` families (with their sample columns), in column order: a family joins
/// the first list with the same ranks whose first family it [`pairs_with`], else starts its own.
fn lists_of(
    table: &str,
    confirmed: Vec<(Family, Vec<usize>)>,
    presence: &Presence,
) -> Vec<NumberedList> {
    let mut lists: Vec<(Vec<i64>, Vec<usize>, NumberedList)> = Vec::new();
    for (family, at) in confirmed {
        let joined = lists
            .iter_mut()
            .find(|(ranks, first, _)| *ranks == family.ranks && pairs_with(first, &at, presence));
        if let Some((_, _, list)) = joined {
            list.columns.push(family.column);
        } else {
            let list = NumberedList {
                table: table.to_string(),
                name: family.column.original.clone(),
                columns: vec![family.column],
            };
            lists.push((family.ranks, at, list));
        }
    }
    lists.into_iter().map(|(_, _, list)| list).collect()
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use crate::schema::grouping::sample::{empty_sample, has_content, SampleTarget, TableSample};

    fn column(name: &str) -> ColumnSchema {
        ColumnSchema {
            name: name.to_lowercase(),
            original_name: name.to_string(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        }
    }

    fn table(names: &[String]) -> TableSchema {
        let mut t = TableSchema::new("meals".to_string(), vec!["meals".to_string()], 0);
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        t.columns.extend(names.iter().map(|n| column(n)));
        t
    }

    /// The sample of `t` over `rows`, as Pass 1 keeps it: columns sorted by name.
    fn sample_of(t: &TableSchema, rows: &[serde_json::Value]) -> StoredSample {
        let mut columns: Vec<&ColumnSchema> = t.data_columns().collect();
        columns.sort_by(|a, b| a.original_name.cmp(&b.original_name));
        let keys: Vec<Vec<String>> = columns
            .iter()
            .map(|c| vec![c.original_name.clone()])
            .collect();
        let target = SampleTarget {
            path: &[],
            columns: &keys,
        };
        let mut sample: TableSample = empty_sample(&target, 1);
        for row in rows {
            let object = row.as_object().unwrap();
            sample.presence.push_row(
                keys.iter()
                    .map(|k| object.get(&k[0]).is_some_and(has_content)),
            );
        }
        StoredSample {
            table: t.name.clone(),
            columns: columns.iter().map(|c| c.name.clone()).collect(),
            sample,
        }
    }

    fn names(stem: &str, ranks: std::ops::RangeInclusive<i64>) -> Vec<String> {
        ranks.map(|r| format!("{stem}{r}")).collect()
    }

    /// Recipes with `filled(i)` ingredients and measures, the unused ones blank as in `TheMealDB`.
    fn recipes(count: usize, filled: impl Fn(usize) -> usize) -> Vec<serde_json::Value> {
        (0..count)
            .map(|i| {
                let mut row = serde_json::Map::new();
                row.insert("strMeal".into(), serde_json::json!(format!("meal {i}")));
                for rank in 1..=10 {
                    let on = rank <= filled(i);
                    row.insert(
                        format!("strIngredient{rank}"),
                        serde_json::json!(if on { "salt" } else { "" }),
                    );
                    row.insert(
                        format!("strMeasure{rank}"),
                        serde_json::json!(if on { "1 tsp" } else { " " }),
                    );
                }
                serde_json::Value::Object(row)
            })
            .collect()
    }

    fn meal_table() -> TableSchema {
        let mut all = vec!["strMeal".to_string()];
        all.extend(names("strIngredient", 1..=10));
        all.extend(names("strMeasure", 1..=10));
        table(&all)
    }

    #[test]
    fn ingredients_and_measures_filled_in_order_make_one_list_of_two_columns() {
        let t = meal_table();
        let sample = sample_of(&t, &recipes(40, |i| 1 + i % 7));
        let lists = numbered_unpivots(&t, &[sample]);
        assert_eq!(lists.len(), 1, "{lists:?}");
        let list = &lists[0];
        assert_eq!(list.name, "strIngredient");
        let columns: Vec<(&str, &str)> = list
            .columns
            .iter()
            .map(|c| (c.column.as_str(), c.original.as_str()))
            .collect();
        assert_eq!(
            columns,
            [
                ("stringredient", "strIngredient"),
                ("strmeasure", "strMeasure")
            ]
        );
        assert_eq!(list.columns[1].members[2], (3, "strmeasure3".to_string()));
    }

    #[test]
    fn a_family_filled_with_gaps_stays_columns() {
        let t = meal_table();
        // every second rank only: the filled ranks never come first
        let rows: Vec<serde_json::Value> = (0..40)
            .map(|i| {
                let mut row = serde_json::Map::new();
                for rank in 1..=10 {
                    let on = rank % 2 == 0 || (i % 3 == 0 && rank == 1);
                    row.insert(
                        format!("strIngredient{rank}"),
                        serde_json::json!(if on { "x" } else { "" }),
                    );
                }
                serde_json::Value::Object(row)
            })
            .collect();
        assert!(numbered_unpivots(&t, &[sample_of(&t, &rows)])
            .iter()
            .all(|l| l.name != "strIngredient"));
    }

    #[test]
    fn years_are_values_not_ranks() {
        let mut all: Vec<String> = (0..10).map(|i| format!("POP{}", 1950 + 5 * i)).collect();
        all.push("NAME".to_string());
        let t = table(&all);
        assert!(candidate_families(&t).is_empty());
    }

    #[test]
    fn a_set_always_full_proves_nothing() {
        let t = meal_table();
        let sample = sample_of(&t, &recipes(40, |_| 10));
        assert_eq!(numbered_unpivots(&t, &[sample]), Vec::<NumberedList>::new());
    }

    #[test]
    fn too_few_partly_filled_rows_prove_nothing() {
        let t = meal_table();
        let sample = sample_of(
            &t,
            &recipes(40, |i| if i < MIN_EVIDENCE_ROWS - 1 { 3 } else { 10 }),
        );
        assert_eq!(numbered_unpivots(&t, &[sample]), Vec::<NumberedList>::new());
    }

    #[test]
    fn no_sample_no_list() {
        assert_eq!(
            numbered_unpivots(&meal_table(), &[]),
            Vec::<NumberedList>::new()
        );
    }

    #[test]
    fn families_filled_apart_give_two_lists() {
        let t = meal_table();
        // the measures are filled where the ingredients are not
        let rows: Vec<serde_json::Value> = (0..40)
            .map(|i| {
                let mut row = serde_json::Map::new();
                for rank in 1..=10 {
                    let (a, b) = (rank <= 1 + i % 4, rank <= 1 + (i + 2) % 9);
                    row.insert(
                        format!("strIngredient{rank}"),
                        serde_json::json!(if a { "x" } else { "" }),
                    );
                    row.insert(
                        format!("strMeasure{rank}"),
                        serde_json::json!(if b { "y" } else { "" }),
                    );
                }
                serde_json::Value::Object(row)
            })
            .collect();
        let lists = numbered_unpivots(&t, &[sample_of(&t, &rows)]);
        let shape: Vec<usize> = lists.iter().map(|l| l.columns.len()).collect();
        assert_eq!(shape, [1, 1], "{lists:?}");
    }

    #[test]
    fn a_rank_is_the_one_short_number_of_a_name() {
        assert_eq!(
            split_rank("strIngredient12"),
            Some(("strIngredient".to_string(), 12))
        );
        assert_eq!(
            split_rank("item_3_name"),
            Some(("item_name".to_string(), 3))
        );
        assert_eq!(split_rank("tag_0"), Some(("tag".to_string(), 0)));
        assert_eq!(split_rank("x1y2"), None, "two numbers");
        assert_eq!(split_rank("name"), None);
        assert_eq!(split_rank("id1234567"), None, "too long for a rank");
        assert_eq!(split_rank("42"), None, "nothing left");
    }

    #[test]
    fn a_family_must_start_at_zero_or_one_without_holes_or_repeats() {
        let from_two = table(&names("item", 2..=9));
        assert!(candidate_families(&from_two).is_empty());
        let mut holed = names("item", 1..=9);
        holed.remove(4);
        assert!(candidate_families(&table(&holed)).is_empty());
        let mut repeated = names("item", 1..=8);
        repeated.push("item01".to_string());
        assert!(candidate_families(&table(&repeated)).is_empty());
        assert_eq!(candidate_families(&table(&names("item", 0..=7))).len(), 1);
    }
}
