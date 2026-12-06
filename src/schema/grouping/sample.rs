//! Bounded sample of the rows of the tables of a file (#78, T1c): the Pass 1 keeps one with `observe_row` (#91), which
//! the import and `--suggest` both read (#152). `sample_tables`, which reads the file again, is left to the bench of
//! the data signals (`tests/bench_column_groups.rs`). shortcut: drop it once the bench samples through Pass 1.
//!
//! The presence signal (see [`super::presence`]) needs the values of sampled rows. `sample_tables` reads the input a
//! second time: rows of the root table are taken at a regular stride computed from the root row count, up to a
//! budget, so that the sample spans a sorted file instead of reading its first rows. Same file and same arguments
//! give the same sample. Only the sampled rows are parsed; the others are skipped as raw bytes. A value counts as present unless it is null, `""`, `[]` or `{}` (the rule the spike measured).
//! Every table to analyse is read from the SAME sampled rows in one pass, so the cost of the input does not grow
//! with the number of tables.
//!
//! Limits, on purpose: the path from the root to a table goes through objects only (an array on the way is
//! refused, so no silent mis-sampling of array tables), and a column is one key path inside the table's
//! object, which the caller derives from the schema. The one exception is the sibling objects of a merged table
//! (#238): a [`Step::Siblings`] takes every value of the object, or every object of an array value, each one a row.
//!
//! Fonctions :
//! - struct `SampleSource` — où lire : fichier, table racine, nombre de lignes racine, bornes.
//! - enum `Step` — un pas du chemin d'une ligne racine vers les objets d'une table : une clé, ou tous les objets sœurs d'une table fusionnée (#238).
//! - struct `SampleTarget` — où sont les colonnes d'une table : chemin vers son objet et chemins des colonnes.
//! - struct `TableSample` — présence et valeurs des colonnes d'une table, issues d'un seul passage.
//! - fn `TableSample::select` — l'échantillon de certaines colonnes, dans un ordre donné : le reste d'une table dont une grille a pris des clés (#199).
//! - fn `sample_tables` — présence et valeurs des colonnes de plusieurs tables, en un seul passage sur un échantillon à pas régulier.
//! - struct `StoredSample` — l'échantillon d'une table pris au Pass 1, avec les noms de ses colonnes (#91, phase 2).
//! - fn `observe_row` — ajoute une ligne racine à l'échantillon d'une table (sans l'objet de la table, rien n'est ajouté).
//! - fn `empty_sample` — échantillon vide d'une table, pour un pas de sous-échantillon des rangs.
//! - fn `effective_rows` — lignes racine qui comptent : toutes, ou les `limit` premières.
//! - fn `visit_sampled_rows` — appelle une fonction sur chaque ligne racine échantillonnée.
//! - fn `cells` — valeur de chaque colonne dans l'objet de la table, dans l'ordre des colonnes.
//! - fn `check` — refuse un nombre de lignes racine inconnu ou un budget nul.
//! - fn `check_root` — refuse une table racine qui n'est pas une clé du fichier enveloppe.
//! - fn `stride` — pas d'échantillonnage : une ligne sur `ceil(lignes / budget)`.
//! - fn `objects_at` — objets de la table dans une ligne racine en suivant le chemin (un par objet sœur sous un `Step::Siblings`) ; erreur si un tableau se trouve sous une clé.
//! - fn `sibling_objects` — les objets sœurs sous une valeur : ses valeurs, et les objets de ses valeurs tableau (#238).
//! - fn `array_on_path` — erreur « tableau non pris en charge » sur le chemin d'une table.
//! - fn `value_at` — valeur d'une colonne dans l'objet de la table, en suivant son chemin de clés.
//! - fn `is_present` — vrai sauf pour null, la chaîne vide, le tableau vide et l'objet vide.
//! - fn `has_content` — la présence de l'échantillon : `is_present`, et une chaîne faite d'espaces est absente aussi (#264).

use std::path::Path;

use serde_json::{Map, Value};

use crate::error::{J2sError, Result};
use crate::io::reader::{simd_err, JsonFormat, JsonReader};

use super::presence::Presence;
use super::values::{ValueProfile, RANK_SAMPLE};

/// Most rows sampled by default.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
pub const DEFAULT_BUDGET: usize = 20_000;

/// What to read: the input and which rows of the root table to take. The same rows serve every table.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
pub struct SampleSource<'a> {
    /// Input file, read again from its start.
    pub input: &'a Path,
    /// Name of the root table: the wrapper key for a multi-key wrapper file, whose other keys are ignored.
    pub root: &'a str,
    /// Rows of the ROOT table (Pass 1 `row_count`), even when sampling a child: the stride is computed from it.
    pub root_rows: u64,
    /// `--limit`: only the first rows of the root table take part.
    pub limit: Option<u64>,
    /// Most sampled rows.
    pub budget: usize,
}

/// Where the columns of one table are inside a root row.
pub struct SampleTarget<'a> {
    /// Steps to follow below a root row to reach the table's objects (empty for the root table itself).
    pub path: &'a [Step],
    /// One key path per column, from the table's object (two keys for a column flattened from a child).
    pub columns: &'a [Vec<String>],
}

/// One step from a root row toward the objects of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// The value under this key.
    Key(String),
    /// Every sibling object of a merged table (#238): each value of the object, or each object of an array value
    /// (siblings that are arrays of objects). Each one is a row of the table.
    Siblings,
}

/// What one pass over the sample yields for a table: which columns are present, and what they hold.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TableSample {
    pub presence: Presence,
    pub values: ValueProfile,
}

impl TableSample {
    /// The sample of the columns `keep` (indices into this sample), in that order (#199).
    #[must_use]
    pub fn select(&self, keep: &[usize]) -> Self {
        Self {
            presence: self.presence.select(keep),
            values: self.values.select(keep),
        }
    }
}

/// Presence and values of the columns of every target, from ONE pass over the input: a regular-stride sample of
/// the root rows, each target reading its own object in them (a row without it is skipped for that target). The
/// rank correlation looks at about [`RANK_SAMPLE`] of the sampled rows. The samples come in the order of `targets`.
///
/// # Errors
/// An unknown (zero) root row count, a null budget, an unreadable or malformed input, a root that is not a key
/// of a wrapper file, or an array on the path from the root to one of the tables.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
pub fn sample_tables(
    source: &SampleSource<'_>,
    targets: &[SampleTarget<'_>],
) -> Result<Vec<TableSample>> {
    let rows = effective_rows(source);
    let sampled = rows
        .div_ceil(stride(rows, source.budget))
        .min(u64::try_from(source.budget).unwrap_or(u64::MAX));
    let rank_step = usize::try_from(sampled).unwrap_or(usize::MAX) / RANK_SAMPLE;
    let mut tables: Vec<TableSample> = targets
        .iter()
        .map(|target| empty_sample(target, rank_step))
        .collect();
    visit_sampled_rows(source, |row| {
        for (target, sample) in targets.iter().zip(&mut tables) {
            observe_row(sample, row, target)?;
        }
        Ok(())
    })?;
    Ok(tables)
}

/// The sample of a table taken during Pass 1 (#91, phase 2): its columns by `PostgreSQL` name, in the order of the
/// sample (sorted by name), and their presence and values.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StoredSample {
    pub table: String,
    pub columns: Vec<String>,
    pub sample: TableSample,
}

/// Adds `row`, a root row, to the sample of `target`: one row per object of the table in it (several under a
/// [`Step::Siblings`]); a row without the table's object adds nothing.
///
/// # Errors
/// An array where the path to the table expects an object.
pub fn observe_row(sample: &mut TableSample, row: &Value, target: &SampleTarget<'_>) -> Result<()> {
    let mut objects = Vec::new();
    objects_at(row, target.path, target.path, &mut objects)?;
    for object in objects {
        sample
            .presence
            .push_row(cells(object, target.columns).map(|cell| cell.is_some_and(has_content)));
        sample.values.observe_row(cells(object, target.columns));
    }
    Ok(())
}

/// An empty sample for `target`; the rank correlation looks at one row in `rank_step`.
pub fn empty_sample(target: &SampleTarget<'_>, rank_step: usize) -> TableSample {
    TableSample {
        presence: Presence::new(target.columns.len()),
        values: ValueProfile::new(target.columns.len(), rank_step),
    }
}

/// Rows of the root table that take part: all of them, or the first `limit`.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
fn effective_rows(source: &SampleSource<'_>) -> u64 {
    source
        .limit
        .map_or(source.root_rows, |limit| limit.min(source.root_rows))
}

/// Calls `visit` on every sampled root row, at most `budget` of them (see [`stride`]): rows at a regular stride, only
/// those parsed, the ones of other wrapper keys not counted.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
fn visit_sampled_rows(
    source: &SampleSource<'_>,
    mut visit: impl FnMut(&Value) -> Result<()>,
) -> Result<()> {
    check(source)?;
    let rows = effective_rows(source);
    let step = stride(rows, source.budget);
    let (mut reader, format) = JsonReader::open(source.input)?;
    check_root(&format, source.root)?;
    let mut seen = 0_u64;
    while seen < rows {
        let Some(raw) = reader.next_raw() else { break };
        let mut bytes = raw?;
        if reader.current_key().is_some_and(|key| key != source.root) {
            continue;
        }
        if seen.is_multiple_of(step) {
            let row: Value = simd_json::from_slice(&mut bytes).map_err(simd_err)?;
            visit(&row)?;
        }
        seen += 1;
    }
    Ok(())
}

/// The value of every column in the table's object, in column order.
fn cells<'v>(
    object: &'v Map<String, Value>,
    columns: &'v [Vec<String>],
) -> impl Iterator<Item = Option<&'v Value>> {
    columns.iter().map(move |column| value_at(object, column))
}

/// A stride cannot be computed without the root row count, and a sample needs room for one row.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
fn check(source: &SampleSource<'_>) -> Result<()> {
    if source.root_rows == 0 {
        return Err(J2sError::InvalidInput(
            "the root row count is unknown (0): the sampling stride cannot be computed, count the rows first".into(),
        ));
    }
    if source.budget == 0 {
        return Err(J2sError::InvalidInput(
            "the sample budget must be at least one row".into(),
        ));
    }
    Ok(())
}

/// In a wrapper file the root table is one of its keys; any other name would sample nothing without a word.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
fn check_root(format: &JsonFormat, root: &str) -> Result<()> {
    match format {
        JsonFormat::RootWrapper(keys) if !keys.iter().any(|key| key == root) => {
            Err(J2sError::InvalidInput(format!(
                "root table {root:?} is not a key of the wrapper file (keys: {keys:?})"
            )))
        }
        _ => Ok(()),
    }
}

/// One row out of `ceil(rows / budget)`, so that at most `budget` rows are taken.
#[allow(dead_code)] // only tests/bench_column_groups.rs rereads a file since #152; the binary compiles this module
fn stride(rows: u64, budget: usize) -> u64 {
    rows.div_ceil(u64::try_from(budget.max(1)).unwrap_or(u64::MAX))
        .max(1)
}

/// The table's object inside a root row, following `path` through objects. `None` when the row has no object
/// there (missing key, null, scalar): such a row has nothing to sample.
/// Pushes on `found` the objects at `rest` below `value`, `path` being the whole path (for the error).
fn objects_at<'v>(
    value: &'v Value,
    rest: &[Step],
    path: &[Step],
    found: &mut Vec<&'v Map<String, Value>>,
) -> Result<()> {
    let Some((step, rest)) = rest.split_first() else {
        return match value {
            Value::Object(object) => {
                found.push(object);
                Ok(())
            }
            Value::Array(_) => Err(array_on_path(path)),
            _ => Ok(()),
        };
    };
    match step {
        Step::Key(key) => {
            if value.is_array() {
                return Err(array_on_path(path));
            }
            value
                .get(key.as_str())
                .map_or(Ok(()), |next| objects_at(next, rest, path, found))
        }
        Step::Siblings => sibling_objects(value)
            .into_iter()
            .try_for_each(|item| objects_at(item, rest, path, found)),
    }
}

/// The sibling objects under `value`, each one a row of a merged table: its values, and the objects of its array
/// values (siblings that are arrays of objects). Nothing when `value` is not an object.
fn sibling_objects(value: &Value) -> Vec<&Value> {
    let Value::Object(siblings) = value else {
        return Vec::new();
    };
    siblings
        .values()
        .flat_map(|sibling| match sibling {
            Value::Array(items) => items.iter().filter(|i| i.is_object()).collect(),
            other => vec![other],
        })
        .collect()
}

fn array_on_path(path: &[Step]) -> J2sError {
    J2sError::InvalidInput(format!("unsupported: an array lies on the path to the table ({path:?}), only object paths are sampled"))
}

/// The value of a column inside the table's object, following its key path.
fn value_at<'v>(object: &'v Map<String, Value>, key_path: &[String]) -> Option<&'v Value> {
    let (first, rest) = key_path.split_first()?;
    rest.iter()
        .try_fold(object.get(first)?, |value, key| value.get(key.as_str()))
}

/// The spike's "non-empty value" rule: null, `""`, `[]` and `{}` are absent; `0` and `false` are present.
pub fn is_present(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(fields) => !fields.is_empty(),
        Value::Bool(_) | Value::Number(_) => true,
    }
}

/// The presence rule of the sample: [`is_present`], and a string made only of spaces is absent too (#264): an API
/// that fills its unused fields with `" "` (`TheMealDB`) has nothing in them. Pass 2 keeps such a value as it is.
pub fn has_content(value: &Value) -> bool {
    is_present(value) && value.as_str().is_none_or(|text| !text.trim().is_empty())
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use std::io::Write;

    use serde_json::json;

    use super::*;

    /// A temporary file holding `content`.
    fn file(content: &str) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f
    }

    fn jsonl(rows: &[Value]) -> tempfile::NamedTempFile {
        file(
            &rows
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
    }

    fn keys(names: &[&str]) -> Vec<Vec<String>> {
        names.iter().map(|n| vec![(*n).to_string()]).collect()
    }

    fn strings(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| (*n).to_string()).collect()
    }

    /// Samples `columns` of the root table of `input` (or of the table at `path`), no limit.
    fn sample(
        input: &Path,
        path: &[String],
        columns: &[Vec<String>],
        root_rows: u64,
        budget: usize,
    ) -> Result<Presence> {
        let source = SampleSource {
            input,
            root: "t",
            root_rows,
            limit: None,
            budget,
        };
        let path: Vec<Step> = path.iter().cloned().map(Step::Key).collect();
        sample_tables(
            &source,
            &[SampleTarget {
                path: &path,
                columns,
            }],
        )
        .map(|mut samples| samples.remove(0).presence)
    }

    /// A source over `input` with no limit and room for every row.
    fn source(input: &Path, root_rows: u64) -> SampleSource<'_> {
        SampleSource {
            input,
            root: "t",
            root_rows,
            limit: None,
            budget: 100,
        }
    }

    fn steps(names: &[&str]) -> Vec<Step> {
        names.iter().map(|n| Step::Key((*n).to_string())).collect()
    }

    fn target<'a>(path: &'a [Step], columns: &'a [Vec<String>]) -> SampleTarget<'a> {
        SampleTarget { path, columns }
    }

    fn counts(p: &Presence, columns: usize) -> Vec<usize> {
        (0..columns).map(|c| p.present_count(c)).collect()
    }

    #[test]
    fn a_string_of_spaces_has_no_content_but_stays_present() {
        let blank = serde_json::json!(" \t ");
        assert!(is_present(&blank));
        assert!(!has_content(&blank));
        assert!(has_content(&serde_json::json!(" a ")));
        assert!(has_content(&serde_json::json!(0)));
        assert!(!has_content(&serde_json::Value::Null));
    }

    #[test]
    fn a_value_is_present_unless_null_or_empty() {
        for empty in [json!(null), json!(""), json!([]), json!({})] {
            assert!(!is_present(&empty), "{empty}");
        }
        for filled in [
            json!("x"),
            json!(" "),
            json!(0),
            json!(false),
            json!([1]),
            json!({"a": 1}),
        ] {
            assert!(is_present(&filled), "{filled}");
        }
    }

    #[test]
    fn the_stride_keeps_the_sample_within_the_budget() {
        assert_eq!(stride(1000, 100), 10);
        assert_eq!(stride(1001, 100), 11);
        assert_eq!(stride(50, 100), 1);
        assert_eq!(stride(4_402_679, 20_000), 221);
        for rows in [1_u64, 99, 100, 101, 999, 12_345] {
            assert!(rows.div_ceil(stride(rows, 100)) <= 100, "{rows}");
        }
    }

    #[test]
    fn rows_are_taken_at_a_regular_stride_from_the_first() {
        let rows: Vec<Value> = (0..100)
            .map(|i| json!({"every_tenth": (i % 10 == 0).then_some(1), "fifth_of_ten": (i % 10 == 5).then_some(1), "always": 1}))
            .collect();
        let f = jsonl(&rows);
        let p = sample(
            f.path(),
            &[],
            &keys(&["every_tenth", "fifth_of_ten", "always"]),
            100,
            10,
        )
        .unwrap();
        assert_eq!(p.rows(), 10);
        assert_eq!(
            counts(&p, 3),
            [10, 0, 10],
            "rows 0, 10, 20... are sampled, row 5 never"
        );
    }

    #[test]
    fn the_sample_is_the_same_each_time() {
        let rows: Vec<Value> = (0..300)
            .map(|i| json!({"a": (i % 3 == 0).then_some(1), "b": (i % 7 == 0).then_some(1)}))
            .collect();
        let f = jsonl(&rows);
        let run = || {
            counts(
                &sample(f.path(), &[], &keys(&["a", "b"]), 300, 50).unwrap(),
                2,
            )
        };
        assert_eq!(run(), run());
    }

    #[test]
    fn the_limit_bounds_the_rows_and_the_stride() {
        let rows: Vec<Value> = (0..100)
            .map(|i| json!({"late": (i >= 30).then_some(1), "early": (i < 30).then_some(1)}))
            .collect();
        let f = jsonl(&rows);
        let cols = keys(&["late", "early"]);
        let source = SampleSource {
            input: f.path(),
            root: "t",
            root_rows: 100,
            limit: Some(30),
            budget: 100,
        };
        let target = SampleTarget {
            path: &[],
            columns: &cols,
        };
        let limited = sample_tables(&source, &[target])
            .unwrap()
            .remove(0)
            .presence;
        assert_eq!(
            (limited.rows(), counts(&limited, 2)),
            (30, vec![0, 30]),
            "stride over 30 rows, nothing past them"
        );
    }

    #[test]
    fn a_child_table_follows_the_path_and_skips_rows_without_an_object() {
        let f = jsonl(&[
            json!({"id": 1, "properties": {"a": 1, "b": ""}}),
            json!({"id": 2, "properties": null}),
            json!({"id": 3}),
            json!({"id": 4, "properties": "oops"}),
            json!({"id": 5, "properties": {"a": null, "b": "x"}}),
        ]);
        let p = sample(
            f.path(),
            &strings(&["properties"]),
            &keys(&["a", "b"]),
            5,
            100,
        )
        .unwrap();
        assert_eq!((p.rows(), counts(&p, 2)), (2, vec![1, 1]));
    }

    #[test]
    fn a_flattened_column_is_a_two_key_path() {
        let f = jsonl(&[
            json!({"nutrients": {"fat": 3}}),
            json!({"nutrients": {"fat": ""}}),
            json!({"nutrients": null}),
        ]);
        let cols = vec![strings(&["nutrients", "fat"]), strings(&["missing", "fat"])];
        let p = sample(f.path(), &[], &cols, 3, 100).unwrap();
        assert_eq!((p.rows(), counts(&p, 2)), (3, vec![1, 0]));
    }

    #[test]
    fn an_array_on_the_path_is_refused() {
        let f = jsonl(&[
            json!({"id": 1, "items": [{"a": 1}]}),
            json!({"id": 2, "items": []}),
        ]);
        let err = sample(f.path(), &strings(&["items"]), &keys(&["a"]), 2, 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("array"), "{err}");
    }

    #[test]
    fn an_array_in_the_middle_of_the_path_is_refused_too() {
        let f = jsonl(&[
            json!({"id": 1, "items": [{"sub": {"a": 1}}]}),
            json!({"id": 2, "items": []}),
        ]);
        let err = sample(f.path(), &strings(&["items", "sub"]), &keys(&["a"]), 2, 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("array"), "{err}");
    }

    #[test]
    fn an_array_file_and_a_wrapper_file_give_the_same_sample_as_lines() {
        let rows: Vec<Value> = (0..40)
            .map(|i| json!({"a": (i % 2 == 0).then_some(1), "b": (i % 5 == 0).then_some(1)}))
            .collect();
        let lines = jsonl(&rows);
        let array = file(&Value::Array(rows.clone()).to_string());
        let wrapper = file(&json!({"t": rows}).to_string());
        let want = counts(
            &sample(lines.path(), &[], &keys(&["a", "b"]), 40, 20).unwrap(),
            2,
        );
        for other in [&array, &wrapper] {
            assert_eq!(
                counts(
                    &sample(other.path(), &[], &keys(&["a", "b"]), 40, 20).unwrap(),
                    2
                ),
                want
            );
        }
    }

    #[test]
    fn only_the_rows_of_the_root_key_are_sampled_in_a_multi_key_wrapper() {
        let f = file(
            &json!({"other": [{"z": 1}, {"z": 1}, {"z": 1}], "t": [{"a": 1}, {"a": 1}]})
                .to_string(),
        );
        let p = sample(f.path(), &[], &keys(&["a", "z"]), 2, 100).unwrap();
        assert_eq!(
            (p.rows(), counts(&p, 2)),
            (2, vec![2, 0]),
            "rows of the other key are not the root table's"
        );
    }

    #[test]
    fn a_root_that_is_not_a_wrapper_key_is_refused_instead_of_sampling_nothing() {
        let f = file(&json!({"products": [{"a": 1}], "other": [{"a": 1}]}).to_string());
        let err = sample(f.path(), &[], &keys(&["a"]), 1, 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("products") && err.contains("\"t\""), "{err}");
    }

    #[test]
    fn an_unknown_row_count_or_a_null_budget_are_refused() {
        let f = jsonl(&[json!({"a": 1})]);
        assert!(sample(f.path(), &[], &keys(&["a"]), 0, 100)
            .unwrap_err()
            .to_string()
            .contains("row count"));
        assert!(sample(f.path(), &[], &keys(&["a"]), 1, 0)
            .unwrap_err()
            .to_string()
            .contains("budget"));
    }

    #[test]
    fn one_pass_fills_the_presence_and_the_values() {
        let rows: Vec<Value> = (0..100)
            .map(|i| json!({"city": format!("c{}", i % 7), "pop": i * 10, "gap": (i % 2 == 0).then_some("x")}))
            .collect();
        let f = jsonl(&rows);
        let columns = keys(&["city", "pop", "gap"]);
        let source = SampleSource {
            input: f.path(),
            root: "t",
            root_rows: 100,
            limit: None,
            budget: 100,
        };
        let target = SampleTarget {
            path: &[],
            columns: &columns,
        };
        let sample = sample_tables(&source, &[target]).unwrap().remove(0);
        assert_eq!(counts(&sample.presence, 3), [100, 100, 50]);
        assert_eq!(
            sample
                .values
                .vocabulary(0)
                .map(std::collections::BTreeSet::len),
            Some(7)
        );
        assert_eq!(sample.values.numbers(1).map(|n| n.max), Some(990.0));
        assert_eq!(sample.values.ranked(1).len(), 100);
    }

    #[test]
    fn several_tables_are_sampled_in_one_pass_each_with_its_own_rows() {
        let f = jsonl(&[
            json!({"id": 1, "props": {"a": 1}}),
            json!({"id": 2, "props": null}),
            json!({"id": 3, "props": {"a": ""}}),
            json!({"id": 4, "props": {"a": 4}}),
        ]);
        let (root_columns, child_columns) = (keys(&["id"]), keys(&["a"]));
        let child_path = steps(&["props"]);
        let targets = [
            target(&[], &root_columns),
            target(&child_path, &child_columns),
        ];
        let samples = sample_tables(&source(f.path(), 4), &targets).unwrap();
        let got: Vec<(usize, Vec<usize>)> = samples
            .iter()
            .map(|s| (s.presence.rows(), counts(&s.presence, 1)))
            .collect();
        assert_eq!(
            got,
            [(4, vec![4]), (3, vec![2])],
            "the root sees every sampled row, the child the rows that hold its object"
        );
    }

    #[test]
    fn one_table_that_cannot_be_read_fails_the_pass() {
        let row = json!({"id": 1, "items": [{"a": 1}], "props": {"a": 1}});
        // Two rows: a single one would be read as an envelope around `items` (#83).
        let f = jsonl(&[row.clone(), row]);
        let (columns, items) = (keys(&["a"]), steps(&["items"]));
        let props = steps(&["props"]);
        let targets = [target(&props, &columns), target(&items, &columns)];
        let err = sample_tables(&source(f.path(), 1), &targets)
            .err()
            .map(|e| e.to_string());
        assert!(err.is_some_and(|e| e.contains("array")));
    }

    #[test]
    fn the_rank_sample_stays_near_two_thousand_rows() {
        let rows: Vec<Value> = (0..4400).map(|i| json!({"n": i})).collect();
        let f = jsonl(&rows);
        let columns = keys(&["n"]);
        let source = SampleSource {
            input: f.path(),
            root: "t",
            root_rows: 4400,
            limit: None,
            budget: 20_000,
        };
        let target = SampleTarget {
            path: &[],
            columns: &columns,
        };
        assert_eq!(
            sample_tables(&source, &[target]).unwrap()[0]
                .values
                .ranked(0)
                .len(),
            2200,
            "every 2nd of 4400 rows"
        );
    }

    #[test]
    fn a_missing_file_is_an_error() {
        assert!(sample(
            Path::new("/nonexistent/j2s-sample.jsonl"),
            &[],
            &keys(&["a"]),
            1,
            10
        )
        .is_err());
    }

    /// #238: under a `Siblings` step, each sibling object is a row, and each object of a sibling array too.
    #[test]
    fn every_sibling_object_is_a_row_of_a_merged_table() {
        let row = json!({"n": {"a": {"x": 1}, "b": [{"x": 2}, {"x": null}, 5], "c": 3}});
        let path = [Step::Key("n".to_string()), Step::Siblings];
        let columns = keys(&["x"]);
        let target = target(&path, &columns);
        let mut sample = empty_sample(&target, 1);
        observe_row(&mut sample, &row, &target).unwrap();
        assert_eq!(sample.presence.rows(), 3);
        assert_eq!(sample.presence.present_count(0), 2);
    }
}
