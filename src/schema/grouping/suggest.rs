//! The `--suggest` run on a finalized schema (#78, T1e): propose a split for every table that can take one.
//!
//! A table is eligible when its effective strategy is `Columns` or `AutoSplit` and it has at least
//! [`MIN_TABLE_COLUMNS`] data columns (a number of its own, not the wide-table threshold). All the eligible tables
//! are analysed in one run, from ONE reread of the input: the sampler reads every table from the same sampled
//! rows. The data signals need a table reachable through objects only from its root rows; under an array, or with
//! an unknown root row count, a table is proposed from its names alone and the report says why. Columns are read
//! like Pass 2 does (`push_data_col`): through `flatten_sources` when the column was inlined from a child, else by
//! its original name. Both the sample and the proposal take a table's columns sorted by name, so that the proposal
//! does not depend on the order Pass 1 gave them (it varies with several workers, #90) and the signals of a column
//! stay on that column.
//!
//! A group table that a config already made from a table is not proposed again: its columns are read from the
//! parent's object.
//!
//! Fonctions :
//! - struct `Suggestion` — les tables analysées, le TOML et le rapport.
//! - fn `suggest` — propose un découpage pour chaque table éligible du schéma finalisé : échantillon, propositions, sorties.
//! - fn `proposal_for` — proposition d'une table, à partir de ses colonnes et de ses signaux de données.
//! - fn `suffix_grid` — la grille que forment les clés d'une table, sans ses suffixes alternatifs (#199) : proposée (#200, T8), appliquée seule quand l'échantillon la confirme sur assez de bases (#243).
//! - fn `alternatives_left_out` — la grille sans les suffixes alternatifs que trouve l'échantillon (#199).
//! - fn `most_frequent_columns` — une table réduite à ses `MAX_COLUMNS` clés les plus fréquentes quand elle en a plus (#200).
//! - struct `ReadPlan` — où lire une table : chemin vers son objet, s'il est atteignable, et chemins de ses colonnes.
//! - fn `ReadPlan::target` — la cible de l'échantillonneur pour cette table, si son objet est atteignable.
//! - fn `read_plans` — où lire chacune des tables.
//! - fn `eligible` — vrai pour une table de stratégie `Columns` ou `AutoSplit` avec assez de colonnes de données.
//! - fn `samples_of_rows` — échantillons gardés par le Pass 1 : présence et valeurs de chaque table éligible dans les lignes de sa racine (#91, phase 2).
//! - fn `root_of` — table racine d'une table, en remontant ses parents.
//! - struct `SamplePlan` — où lire une table dans les lignes gardées par le Pass 1, et son échantillon en cours.
//! - fn `data_columns_by_name` — colonnes de données d'une table triées par nom : l'ordre de l'échantillon et de la proposition.
//! - fn `key_path` — chemin de clés d'une colonne dans l'objet de sa table, comme `push_data_col`.
//! - fn `object_path` — pas à suivre depuis une ligne racine jusqu'aux objets de la table, si aucun tableau n'est traversé (tous les objets sœurs d'une table fusionnée, #238).
//! - fn `ancestry` — la table et ses parents, la racine d'abord.
//! - fn `samplable_root` — la table racine, si les signaux de données peuvent être calculés.
//! - fn `data_signals` — signaux de données de chaque table en un seul passage, ou la raison pour laquelle ils sont éteints.
//! - fn `signals_of` — signaux d'un échantillon, éteints s'il est vide.

use std::path::Path;

use super::embedding::StaticEmbedder;
use std::collections::{HashMap, HashSet};

use super::lexical::{LexicalParams, MAX_COLUMNS};
use super::placement::placements;
use super::proposal::TableProposal;
use super::proposal::{avoid_taken_names, propose, ColumnName, DataSignals};
use super::render::{to_markdown, to_toml};
use super::sample::{
    empty_sample, observe_row, sample_tables, SampleSource, SampleTarget, Step, StoredSample,
    TableSample, DEFAULT_BUDGET,
};
use super::suffixes::{split_alternatives, CheckedGrid};
use super::values::RANK_SAMPLE;
use crate::error::{J2sError, Result};
use crate::schema::stats::{observed_keys_by_table, ColumnStats};
use crate::schema::suffix_detector::{
    build_suffix_schema_from_list, detect_suffix_schema, SUFFIX_MIN_COVERAGE,
};
use crate::schema::table_schema::{
    ChildKind, ColumnSchema, GridSide, InferredStrategy, TableSchema,
};

/// A table needs at least this many data columns to be worth a proposal.
pub const MIN_TABLE_COLUMNS: usize = 20;

/// The data signals of a table, or why they are off.
type Signals = std::result::Result<DataSignals, String>;

/// Where to read one table in the input.
struct ReadPlan {
    /// Steps from a root row to the table's objects; `None` when an array lies on the way.
    path: Option<Vec<Step>>,
    /// One key path per data column.
    columns: Vec<Vec<String>>,
}

impl ReadPlan {
    /// What the sampler reads for this table; `None` when an array lies on the way.
    fn target(&self) -> Option<SampleTarget<'_>> {
        Some(SampleTarget {
            path: self.path.as_ref()?,
            columns: &self.columns,
        })
    }
}

/// The files of a suggestion.
#[derive(Debug)]
pub struct Suggestion {
    /// The tables that were analysed, in schema order.
    pub tables: Vec<String>,
    /// The `column_groups` TOML, one section per table that got a group.
    pub toml: String,
    /// The Markdown report.
    pub report: String,
}

/// A proposal for every eligible table of the finalized `schemas`, from the rows of `input`; `limit` is
/// `--limit`: only the first rows of the root table take part in the sample. With an `embedder`, the columns left
/// in a table also get the two groups nearest to their name. The tables are not split yet (#200): a table of more
/// than `MAX_COLUMNS` columns is proposed from its most frequent keys only, counted in the Pass 1 `stats`.
///
/// # Errors
/// No table is eligible. Problems with the data signals are not errors: they turn them off, with a reason.
pub fn suggest(
    schemas: &[TableSchema],
    stats: &[ColumnStats],
    input: &Path,
    limit: Option<u64>,
    embedder: Option<&StaticEmbedder>,
) -> Result<Suggestion> {
    let made: HashSet<&str> = schemas
        .iter()
        .flat_map(|s| s.column_groups.iter().map(String::as_str))
        .collect();
    let trimmed: Vec<TableSchema> = schemas
        .iter()
        .filter(|s| eligible(s) && !made.contains(s.name.as_str()))
        .map(|t| most_frequent_columns(t, stats))
        .collect();
    if trimmed.is_empty() {
        return Err(J2sError::InvalidInput(format!(
            "no table to split: it needs a Columns or AutoSplit strategy and at least {MIN_TABLE_COLUMNS} data columns"
        )));
    }
    let tables: Vec<&TableSchema> = trimmed.iter().collect();
    let signals = data_signals(schemas, &tables, input, limit);
    let mut taken: HashSet<String> = schemas.iter().map(|s| s.name.clone()).collect();
    let observed = observed_keys_by_table(stats);
    let mut proposals = Vec::with_capacity(tables.len());
    for (table, data) in tables.iter().zip(&signals) {
        let mut proposal = proposal_for(table, data, embedder, &mut taken)?;
        proposal.suffixes =
            suffix_grid(table, observed.get(table.name.as_str()), data.as_ref().ok());
        proposals.push(proposal);
    }
    Ok(Suggestion {
        tables: tables.iter().map(|t| t.name.clone()).collect(),
        toml: to_toml(&proposals),
        report: to_markdown(&proposals),
    })
}

/// The proposal for one table: its columns, its data signals or why they are off, groups named so that their tables
/// do not exist yet (`taken` holds the names of the tables and of the groups given so far), and where its other
/// columns might go when there is an `embedder`.
pub(super) fn proposal_for(
    table: &TableSchema,
    data: &Signals,
    embedder: Option<&StaticEmbedder>,
    taken: &mut HashSet<String>,
) -> Result<TableProposal> {
    let columns = data_columns_by_name(table)
        .into_iter()
        .map(|c| ColumnName {
            name: c.name.clone(),
            original: c.original_name.clone(),
        })
        .collect();
    let mut proposal = propose(
        &table.name,
        columns,
        data.as_ref().map_err(String::as_str),
        &LexicalParams::default(),
    )?;
    avoid_taken_names(&mut proposal, taken);
    if let Some(embedder) = embedder {
        proposal.placements = placements(&proposal, embedder);
    }
    Ok(proposal)
}

/// `table` with only its `MAX_COLUMNS` most frequent data columns when it has more: the lexical grouping is cubic in
/// the number of columns. The other keys stay out of the proposal; the split sends them to the key/value table.
fn most_frequent_columns(table: &TableSchema, stats: &[ColumnStats]) -> TableSchema {
    let count = table.data_columns().count();
    if count <= MAX_COLUMNS {
        return table.clone();
    }
    let seen: HashMap<&str, u64> = stats
        .iter()
        .filter(|s| s.table_name == table.name)
        .map(|s| (s.original_name.as_str(), s.total_count))
        .collect();
    let mut ranked: Vec<&ColumnSchema> = table.data_columns().collect();
    // A stable sort: keys seen as often keep the table's order.
    ranked.sort_by_key(|c| {
        std::cmp::Reverse(seen.get(c.original_name.as_str()).copied().unwrap_or(0))
    });
    let kept: HashSet<&str> = ranked[..MAX_COLUMNS]
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    eprintln!(
        "  {}: {count} columns, only its {MAX_COLUMNS} most frequent keys are proposed in groups",
        table.name
    );
    let mut trimmed = table.clone();
    trimmed
        .columns
        .retain(|c| c.is_generated || kept.contains(c.name.as_str()));
    trimmed
}

/// The suffixes of the grid the keys of `table` form, read from its Pass 1 keys; none at the root, where the TOML
/// refuses `suffix_columns` (#172). The names alone only propose a grid: they find one in any domain (#200). With the
/// data signals, the suffixes never filled together with the grid's are alternatives and leave it (#199); what is
/// left must still cover `SUFFIX_MIN_COVERAGE` of the keys, and it applies by itself when its aspects repeat over
/// enough bases (#243). A grid with more suffixes than bases is upside down: its prefixes are reported instead.
pub(super) fn suffix_grid(
    table: &TableSchema,
    observed: Option<&crate::schema::stats::ObservedKeys>,
    data: Option<&DataSignals>,
) -> CheckedGrid {
    let Some(observed) = observed.filter(|_| table.parent_table.is_some()) else {
        return CheckedGrid::default();
    };
    let Some((grid, _)) = detect_suffix_schema(observed, SUFFIX_MIN_COVERAGE) else {
        return CheckedGrid::default();
    };
    let suffixes: Vec<String> = grid.suffix_cols.into_iter().map(|c| c.suffix).collect();
    let keys: Vec<&str> = observed.keys().map(String::as_str).collect();
    let mut checked = match data {
        Some(data) => alternatives_left_out(table, observed, &keys, &suffixes, data),
        None => CheckedGrid {
            aspects: suffixes,
            ..CheckedGrid::default()
        },
    };
    checked.turn_if_upside_down(&keys);
    // Only a grid the sample confirmed is applied by itself (#243): without one, the names alone propose it.
    if data.is_some() {
        checked.confirm_repeated(&keys);
    }
    checked
}

/// The grid `suffixes` without the alternatives the sample of `table` finds (#199); none when what is left no longer
/// covers `SUFFIX_MIN_COVERAGE` of the `keys`.
fn alternatives_left_out(
    table: &TableSchema,
    observed: &crate::schema::stats::ObservedKeys,
    keys: &[&str],
    suffixes: &[String],
    data: &DataSignals,
) -> CheckedGrid {
    let columns = data_columns_by_name(table);
    let column_of = |key: &str| columns.iter().position(|c| c.original_name == key);
    let mut checked = split_alternatives(suffixes, keys, column_of, data.presence());
    let (_, kept) = build_suffix_schema_from_list(&checked.aspects, GridSide::Suffix, observed);
    #[allow(clippy::cast_precision_loss)]
    if (kept.len() as f64) < SUFFIX_MIN_COVERAGE * keys.len() as f64 {
        checked.aspects.clear();
    }
    checked
}

/// A table that can be split (`Columns` or `AutoSplit`) with enough data columns.
pub(super) fn eligible(schema: &TableSchema) -> bool {
    schema.takes_column_groups() && schema.data_columns().count() >= MIN_TABLE_COLUMNS
}

/// Where a table is read in the rows Pass 1 keeps, and its sample so far (`None` once its rows did not fit).
struct SamplePlan<'s> {
    table: &'s TableSchema,
    /// The wrapper key of its root table.
    root: &'s str,
    path: Vec<Step>,
    keys: Vec<Vec<String>>,
    sample: Option<TableSample>,
}

impl<'s> SamplePlan<'s> {
    /// The plans of the eligible tables reached from their root through objects only.
    fn of_eligible(schemas: &'s [TableSchema], row_count: usize) -> Vec<Self> {
        schemas
            .iter()
            .filter(|t| eligible(t))
            .filter_map(|table| {
                let path = object_path(schemas, table)?;
                let root = root_of(schemas, table)?.path[0].as_str();
                let keys: Vec<Vec<String>> = data_columns_by_name(table)
                    .iter()
                    .map(|c| key_path(table, c))
                    .collect();
                let sample = Some(empty_sample(
                    &SampleTarget {
                        path: &path,
                        columns: &keys,
                    },
                    row_count / RANK_SAMPLE,
                ));
                Some(Self {
                    table,
                    root,
                    path,
                    keys,
                    sample,
                })
            })
            .collect()
    }

    /// Adds a row read under `key`; a row that does not fit the path drops the sample.
    fn observe(&mut self, key: Option<&str>, row: &serde_json::Value) {
        let Some(sample) = self.sample.as_mut() else {
            return;
        };
        if key.is_some_and(|key| key != self.root) {
            return;
        }
        if observe_row(
            sample,
            row,
            &SampleTarget {
                path: &self.path,
                columns: &self.keys,
            },
        )
        .is_err()
        {
            self.sample = None;
        }
    }
}

/// The samples Pass 1 keeps (#91, phase 2): for each eligible table reached from its root through objects only, the
/// presence and values of its columns (sorted by name) in the rows read under its root's wrapper key. The rows come
/// one at a time (`row_count` of them), so that only one is parsed at once. A table whose rows do not fit its path
/// (an array where an object is expected) gets no sample: Pass 1 never fails on it.
pub fn samples_of_rows(
    schemas: &[TableSchema],
    rows: impl IntoIterator<Item = (Option<String>, serde_json::Value)>,
    row_count: usize,
) -> Vec<StoredSample> {
    let mut plans = SamplePlan::of_eligible(schemas, row_count);
    for (key, row) in rows {
        for plan in &mut plans {
            plan.observe(key.as_deref(), &row);
        }
    }
    plans
        .into_iter()
        .filter_map(|plan| {
            let mut sample = plan.sample?;
            sample.values.drop_unranked();
            Some(StoredSample {
                table: plan.table.name.clone(),
                columns: data_columns_by_name(plan.table)
                    .iter()
                    .map(|c| c.name.clone())
                    .collect(),
                sample,
            })
        })
        .collect()
}

/// The root table above `table` (itself for a root table).
fn root_of<'s>(schemas: &'s [TableSchema], table: &'s TableSchema) -> Option<&'s TableSchema> {
    let mut current = table;
    for _ in 0..=schemas.len() {
        if current.is_root() {
            return Some(current);
        }
        current = schemas
            .iter()
            .find(|s| Some(&s.name) == current.parent_table.as_ref())?;
    }
    None
}

/// The data columns of a table by original name, then by `PostgreSQL` name: the one order of the columns for the
/// sample and for the proposal.
pub(super) fn data_columns_by_name(table: &TableSchema) -> Vec<&ColumnSchema> {
    // the sibling key of a merged table is not a JSON key of its rows: never grouped, never sampled (#238)
    let key = table.sibling_key_column();
    let mut columns: Vec<&ColumnSchema> = table
        .data_columns()
        .filter(|c| Some(c.original_name.as_str()) != key)
        .collect();
    columns.sort_by(|a, b| {
        a.original_name
            .cmp(&b.original_name)
            .then_with(|| a.name.cmp(&b.name))
    });
    columns
}

/// Keys leading to a column's value inside its table's object, as Pass 2 reads it (`TableSchema::column_keys`, #153).
fn key_path(schema: &TableSchema, column: &ColumnSchema) -> Vec<String> {
    schema.column_keys(column).map(str::to_string).collect()
}

/// Steps from a root row to the table's objects, when every table on the way is an object child: its JSON key, then,
/// for a merged table, every sibling object (#238). `None` for a table reached under another key than its last path
/// segment (a `SiblingCollapseMulti` pivot, a keyed sub-pivot): its rows are under no single key.
fn object_path(schemas: &[TableSchema], table: &TableSchema) -> Option<Vec<Step>> {
    let chain = ancestry(schemas, table)?;
    let mut path = Vec::new();
    for pair in chain.windows(2) {
        let (parent, child) = (pair[0], pair[1]);
        let key = child.path.last()?;
        let rerouted = parent
            .child_routes
            .iter()
            .any(|(k, t)| t == &child.name && k != key);
        if child.child_kind != Some(ChildKind::Object)
            || rerouted
            || matches!(
                parent.inferred_strategy,
                InferredStrategy::SiblingCollapseMulti(_)
            )
        {
            return None;
        }
        path.push(Step::Key(key.clone()));
        if matches!(
            child.inferred_strategy,
            InferredStrategy::SiblingCollapse(_)
        ) {
            path.push(Step::Siblings);
        }
    }
    Some(path)
}

/// `table` and its ancestors, the root first; `None` when a parent is missing (or the chain loops).
fn ancestry<'s>(
    schemas: &'s [TableSchema],
    table: &'s TableSchema,
) -> Option<Vec<&'s TableSchema>> {
    let mut chain = vec![table];
    while let Some(parent_name) = &chain[chain.len() - 1].parent_table {
        if chain.len() > schemas.len() {
            return None;
        }
        chain.push(schemas.iter().find(|s| &s.name == parent_name)?);
    }
    chain.reverse();
    Some(chain)
}

/// The root table, when the data signals can be computed at all: its row count is known and `--limit` is not 0.
fn samplable_root(
    schemas: &[TableSchema],
    limit: Option<u64>,
) -> std::result::Result<&TableSchema, String> {
    let root = schemas
        .iter()
        .find(|s| s.is_root())
        .ok_or("the root table is not in the schema")?;
    if root.row_count == 0 {
        return Err("unknown root row count (schema snapshot without row counts)".to_string());
    }
    if limit == Some(0) {
        return Err("--limit 0 leaves no row to sample".to_string());
    }
    Ok(root)
}

/// The data signals of each table, in the order of `tables`, from ONE sample of `input`; or why they are off.
fn data_signals(
    schemas: &[TableSchema],
    tables: &[&TableSchema],
    input: &Path,
    limit: Option<u64>,
) -> Vec<Signals> {
    let root = match samplable_root(schemas, limit) {
        Ok(root) => root,
        Err(reason) => return tables.iter().map(|_| Err(reason.clone())).collect(),
    };
    let plans = read_plans(schemas, tables);
    let targets: Vec<SampleTarget<'_>> = plans.iter().filter_map(ReadPlan::target).collect();
    let source = SampleSource {
        input,
        root: &root.path[0],
        root_rows: root.row_count,
        limit,
        budget: DEFAULT_BUDGET,
    };
    // The samples come in the order of the targets, which are the readable tables in order.
    let mut samples = sample_tables(&source, &targets)
        .map(Vec::into_iter)
        .map_err(|e| e.to_string());
    plans
        .iter()
        .map(|plan| match (&plan.path, &mut samples) {
            (None, _) => {
                Err("the table lies under an array: its rows cannot be sampled".to_string())
            }
            (Some(_), Err(reason)) => Err(reason.clone()),
            (Some(_), Ok(next)) => signals_of(next.next()),
        })
        .collect()
}

/// Where to read each of `tables`.
fn read_plans(schemas: &[TableSchema], tables: &[&TableSchema]) -> Vec<ReadPlan> {
    tables
        .iter()
        .map(|table| ReadPlan {
            path: object_path(schemas, table),
            columns: data_columns_by_name(table)
                .into_iter()
                .map(|c| key_path(table, c))
                .collect(),
        })
        .collect()
}

/// The signals of a sample, off when no sampled row held the table's object.
fn signals_of(sample: Option<TableSample>) -> Signals {
    match sample {
        Some(sample) if sample.presence.rows() > 0 => Ok(DataSignals::new(&sample)),
        _ => Err("no sampled row holds the table's object".to_string()),
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use std::io::Write;

    use serde_json::{json, Value};

    use super::*;
    use crate::schema::type_tracker::PgType;

    /// Past `MAX_COLUMNS` columns, the proposal keeps the most frequent keys; the rarest stay out (#200).
    #[test]
    fn a_table_past_the_lexical_limit_keeps_its_most_frequent_keys() {
        let mut table = TableSchema::new("t".to_string(), vec!["t".to_string()], 0);
        let mut stats = Vec::new();
        for i in 0..MAX_COLUMNS + 2 {
            let key = format!("k{i}");
            table
                .columns
                .push(ColumnSchema::data(&key, PgType::Text, false));
            stats.push(ColumnStats {
                table_name: "t".to_string(),
                column_name: key.clone(),
                original_name: key,
                pg_type: PgType::Text,
                total_count: if i < 2 { 1 } else { 5 },
                null_count: 0,
                type_histogram: Vec::new(),
            });
        }
        let trimmed = most_frequent_columns(&table, &stats);
        let names: Vec<&str> = trimmed.data_columns().map(|c| c.name.as_str()).collect();
        assert_eq!(names.len(), MAX_COLUMNS);
        assert_eq!(
            names[0], "k2",
            "the two rare keys are left out, the order kept"
        );
    }

    fn run(schemas: &[TableSchema], input: &Path, limit: Option<u64>) -> Result<Suggestion> {
        suggest(schemas, &[], input, limit, None)
    }

    const KIWI: [&str; 6] = ["kiwi_a", "kiwi_b", "kiwi_c", "kiwi_d", "kiwi_e", "kiwi_f"];
    const ZULU: [&str; 6] = ["zulu_a", "zulu_b", "zulu_c", "zulu_d", "zulu_e", "zulu_f"];
    const OTHER: [&str; 12] = [
        "quartz", "bamboo", "violin", "ember", "glacier", "harbor", "lantern", "meadow", "oyster",
        "pebble", "saddle", "thimble",
    ];

    fn wide_names() -> Vec<String> {
        KIWI.iter()
            .chain(&ZULU)
            .chain(&OTHER)
            .map(|n| (*n).to_string())
            .collect()
    }

    fn table(
        name: &str,
        path: &[&str],
        child: Option<ChildKind>,
        columns: &[String],
        rows: u64,
    ) -> TableSchema {
        let mut t = TableSchema::new(
            name.to_string(),
            path.iter().map(|p| (*p).to_string()).collect(),
            path.len() - 1,
        );
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::BigInt));
        t.columns.extend(columns.iter().map(|c| ColumnSchema {
            name: c.to_lowercase(),
            original_name: c.clone(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        }));
        t.child_kind = child;
        t.parent_table = (path.len() > 1).then(|| path[0].to_string());
        t.row_count = rows;
        t
    }

    /// `items` (root, few columns) with an object child `items_props` holding a wide table.
    fn schemas(root_rows: u64, child: ChildKind) -> Vec<TableSchema> {
        vec![
            table("items", &["items"], None, &["id".to_string()], root_rows),
            table(
                "items_props",
                &["items", "props"],
                Some(child),
                &wide_names(),
                root_rows,
            ),
        ]
    }

    /// A second wide table of `items`, `items_<key>`, under the given kind of child.
    fn wide_child(key: &str, kind: ChildKind) -> TableSchema {
        table(
            &format!("items_{key}"),
            &["items", key],
            Some(kind),
            &wide_names(),
            60,
        )
    }

    /// `rows` lines, each with the wide object under `props`; the first `more_rows` also have it under `more`.
    fn jsonl_with(rows: usize, more_rows: usize) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        for i in 0..rows {
            let wide: serde_json::Map<String, Value> = wide_names()
                .into_iter()
                .map(|c| (c, json!(format!("v{}", i % 5))))
                .collect();
            let more = (i < more_rows).then_some(&wide);
            writeln!(f, "{}", json!({"id": i, "props": wide, "more": more})).unwrap();
        }
        f
    }

    /// `rows` lines, each with the wide object under `props` and under `more`.
    fn jsonl(rows: usize) -> tempfile::NamedTempFile {
        jsonl_with(rows, rows)
    }

    fn parsed(toml: &str) -> toml::Table {
        toml::from_str(toml).unwrap_or_else(|e| panic!("{e}\n{toml}"))
    }

    #[test]
    fn every_eligible_table_is_proposed_from_one_read_of_the_file() {
        let mut schemas = schemas(60, ChildKind::Object);
        schemas.push(wide_child("more", ChildKind::Object));
        let f = jsonl(60);
        let s = run(&schemas, f.path(), None).unwrap();
        assert_eq!(s.tables, ["items_props", "items_more"]);
        let toml = parsed(&s.toml);
        for table in &s.tables {
            let groups = toml[table.as_str()]["column_groups"].as_table().unwrap();
            assert!(
                groups.contains_key("kiwi") && groups.contains_key("zulu"),
                "{table}: {:?}",
                groups.keys().collect::<Vec<_>>()
            );
        }
        assert_eq!(
            s.report
                .matches("Data signals: on, 60 rows sampled")
                .count(),
            2,
            "{}",
            s.report
        );
    }

    #[test]
    fn each_table_gets_the_signals_of_its_own_rows() {
        let mut schemas = schemas(60, ChildKind::Object);
        schemas.push(wide_child("more", ChildKind::Object));
        let f = jsonl_with(60, 30);
        let report = run(&schemas, f.path(), None).unwrap().report;
        let (props, more) = (
            report.find("Table `items_props`").unwrap(),
            report.find("Table `items_more`").unwrap(),
        );
        assert!(props < more, "{report}");
        assert!(
            report[props..more].contains("on, 60 rows sampled"),
            "{report}"
        );
        assert!(report[more..].contains("on, 30 rows sampled"), "{report}");
    }

    #[test]
    fn a_table_under_an_array_is_proposed_from_names_while_the_others_keep_their_data_signals() {
        let mut schemas = schemas(60, ChildKind::Object);
        schemas.insert(1, wide_child("more", ChildKind::ObjectArray));
        let f = jsonl(60);
        let s = run(&schemas, f.path(), None).unwrap();
        assert_eq!(s.tables, ["items_more", "items_props"]);
        assert_eq!(
            s.report
                .matches("Data signals: on, 60 rows sampled")
                .count(),
            1,
            "the readable table, though it comes after the array one: {}",
            s.report
        );
        assert_eq!(
            s.report.matches("Data signals: off").count(),
            1,
            "{}",
            s.report
        );
        assert!(s.report.contains("array"), "{}", s.report);
        assert!(
            parsed(&s.toml)["items_more"]["column_groups"]
                .as_table()
                .unwrap()
                .contains_key("kiwi"),
            "names alone still propose"
        );
    }

    #[test]
    fn with_a_model_the_columns_left_in_the_table_get_their_nearest_groups() {
        let embedder = StaticEmbedder::from_rows(&[
            ("kiwi", &[1.0, 0.0]),
            ("zulu", &[0.0, 1.0]),
            ("quartz", &[1.0, 1.0]),
        ]);
        let f = jsonl(60);
        let schemas = schemas(60, ChildKind::Object);
        let plain = suggest(&schemas, &[], f.path(), None, None).unwrap().report;
        assert!(!plain.contains("Where the other columns"), "{plain}");
        let report = suggest(&schemas, &[], f.path(), None, Some(&embedder))
            .unwrap()
            .report;
        assert!(
            report.contains("- `quartz` → `kiwi` (0.71), `zulu` (0.71)"),
            "{report}"
        );
    }

    #[test]
    fn a_group_never_takes_the_name_of_a_table_the_schema_already_has() {
        let mut schemas = schemas(60, ChildKind::Object);
        // a nested `kiwi` object of `props` is already the table `items_props_kiwi`
        let mut nested = table(
            "items_props_kiwi",
            &["items", "props", "kiwi"],
            Some(ChildKind::Object),
            &["v".to_string()],
            60,
        );
        nested.parent_table = Some("items_props".to_string());
        schemas.push(nested);
        let s = run(&schemas, jsonl(60).path(), None).unwrap();
        let toml = parsed(&s.toml);
        let groups = toml["items_props"]["column_groups"].as_table().unwrap();
        assert!(
            !groups.contains_key("kiwi") && groups.contains_key("kiwi_cols"),
            "{:?}",
            groups.keys().collect::<Vec<_>>()
        );
        assert!(groups.contains_key("zulu"), "the others keep their names");
    }

    #[test]
    fn a_group_table_that_a_config_already_made_is_not_proposed_again() {
        let mut schemas = schemas(60, ChildKind::Object);
        let mut group = table(
            "items_props_kiwi",
            &["items_props_kiwi"],
            Some(ChildKind::Object),
            &wide_names(),
            60,
        );
        group.parent_table = Some("items_props".to_string());
        schemas[1]
            .column_groups
            .push("items_props_kiwi".to_string());
        schemas.push(group);
        let s = run(&schemas, jsonl(60).path(), None).unwrap();
        assert_eq!(
            s.tables,
            ["items_props"],
            "its columns are read from the parent's object, not from its own path"
        );
    }

    /// Two prefix families whose columns `i` and `i + 4` hold the same six values, then twelve fillers with values of
    /// their own: the names make one fusion of `nutrition` and `nutriscore`, the shared values confirm it.
    const FUSED: [&str; 8] = [
        "nutrition_fat",
        "nutrition_sugar",
        "nutrition_salt",
        "nutrition_fiber",
        "nutriscore_fat",
        "nutriscore_sugar",
        "nutriscore_salt",
        "nutriscore_fiber",
    ];

    fn fused_names() -> Vec<String> {
        FUSED
            .iter()
            .chain(&OTHER)
            .map(|n| (*n).to_string())
            .collect()
    }

    /// `rows` lines with the fused table under `props`.
    fn fused_jsonl(rows: usize) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        for i in 0..rows {
            let props: serde_json::Map<String, Value> = FUSED
                .iter()
                .enumerate()
                .map(|(c, n)| {
                    (
                        (*n).to_string(),
                        json!(format!(
                            "{}{}",
                            char::from(b'a' + u8::try_from(c % 4).unwrap()),
                            i % 6
                        )),
                    )
                })
                .chain(
                    OTHER
                        .iter()
                        .map(|n| ((*n).to_string(), json!(format!("{n}{}", i % 6)))),
                )
                .collect();
            writeln!(f, "{}", json!({"id": i, "props": props})).unwrap();
        }
        f
    }

    /// The proposal for the fused table with its columns in the given order.
    fn fused_run(columns: &[String], input: &Path) -> Suggestion {
        let schemas = vec![
            table("items", &["items"], None, &["id".to_string()], 60),
            table(
                "items_props",
                &["items", "props"],
                Some(ChildKind::Object),
                columns,
                60,
            ),
        ];
        run(&schemas, input, None).unwrap()
    }

    /// The fused names in an order that interleaves the families and the fillers.
    fn shuffled(names: &[String]) -> Vec<String> {
        let mut out: Vec<String> = names.iter().rev().cloned().collect();
        out.rotate_left(7);
        out
    }

    #[test]
    fn the_names_alone_give_the_same_proposal_whatever_the_order_of_the_columns() {
        // #90: with several Pass 1 workers the columns of a table come in another order at each run
        let missing = Path::new("/nonexistent/dir/input.json");
        let names = fused_names();
        let (a, b) = (
            fused_run(&names, missing),
            fused_run(&shuffled(&names), missing),
        );
        assert_eq!(a.toml, b.toml);
        assert_eq!(a.report, b.report);
        assert!(
            a.toml.contains("nutrition = [") && a.toml.contains("nutriscore = ["),
            "{}",
            a.toml
        );
    }

    #[test]
    fn the_data_signals_stay_on_their_columns_whatever_the_order_of_the_columns() {
        // the sample and the proposal must list the columns in the same order, or the signals land on other columns
        let f = fused_jsonl(60);
        let names = fused_names();
        let (a, b) = (
            fused_run(&names, f.path()),
            fused_run(&shuffled(&names), f.path()),
        );
        assert!(
            a.toml.contains("\nnutriscore_nutrition = ["),
            "the shared values confirm the fusion: {}",
            a.toml
        );
        assert_eq!(a.toml, b.toml);
        assert_eq!(a.report, b.report);
    }

    /// The rows of `f`, as Pass 1 keeps them (no wrapper key).
    fn rows_of(f: &tempfile::NamedTempFile) -> Vec<(Option<String>, Value)> {
        std::fs::read_to_string(f.path())
            .unwrap()
            .lines()
            .map(|l| (None, serde_json::from_str(l).unwrap()))
            .collect()
    }

    #[test]
    fn pass_1_keeps_a_sample_of_each_eligible_table_with_its_columns_sorted_by_name() {
        // #91 phase 2: the data signals without reading the file again
        let mut schemas = schemas(60, ChildKind::Object);
        schemas[1].columns.reverse();
        let samples = samples_of_rows(&schemas, rows_of(&jsonl(60)), 60);
        assert_eq!(samples.len(), 1, "items (one column) is not eligible");
        let s = &samples[0];
        assert_eq!(s.table, "items_props");
        let mut sorted = s.columns.clone();
        sorted.sort();
        assert_eq!(s.columns, sorted);
        assert_eq!((s.columns.len(), s.sample.presence.rows()), (24, 60));
    }

    #[test]
    fn a_table_under_an_array_or_whose_rows_do_not_fit_gets_no_sample_and_nothing_fails() {
        let mut schemas = schemas(60, ChildKind::Object);
        schemas.push(wide_child("more", ChildKind::ObjectArray));
        let mut rows = rows_of(&jsonl(60));
        rows[5].1["props"] = json!([1, 2]);
        let samples = samples_of_rows(&schemas, rows, 60);
        assert_eq!(
            samples.len(),
            0,
            "{:?}",
            samples.iter().map(|s| &s.table).collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_rows_of_another_wrapper_key_are_not_sampled() {
        let schemas = schemas(60, ChildKind::Object);
        let rows: Vec<(Option<String>, Value)> = rows_of(&jsonl(60))
            .into_iter()
            .enumerate()
            .map(|(i, (_, v))| (Some(if i < 20 { "items" } else { "other" }.to_string()), v))
            .collect();
        assert_eq!(
            samples_of_rows(&schemas, rows, 60)[0]
                .sample
                .presence
                .rows(),
            20
        );
    }

    #[test]
    fn a_table_needs_exactly_twenty_data_columns() {
        let names = |n: usize| (0..n).map(|i| format!("c{i}")).collect::<Vec<_>>();
        assert!(eligible(&table("t", &["t"], None, &names(20), 1)));
        assert!(!eligible(&table("t", &["t"], None, &names(19), 1)));
    }

    #[test]
    fn no_eligible_table_is_an_error_that_says_what_is_needed() {
        let f = jsonl(5);
        let only_narrow = vec![table("items", &["items"], None, &["id".to_string()], 5)];
        let err = run(&only_narrow, f.path(), None).unwrap_err().to_string();
        assert!(err.contains("at least 20"), "{err}");
        let mut jsonb = schemas(5, ChildKind::Object);
        jsonb[1].inferred_strategy = InferredStrategy::Jsonb;
        assert!(
            run(&jsonb, f.path(), None).is_err(),
            "a Jsonb table has no columns to split"
        );
    }

    #[test]
    fn an_unknown_root_row_count_turns_every_table_data_signals_off_and_says_why() {
        let mut schemas = schemas(0, ChildKind::Object);
        schemas.push(wide_child("more", ChildKind::Object));
        let f = jsonl(60);
        let s = run(&schemas, f.path(), None).unwrap();
        assert_eq!(
            s.report.matches("snapshot without row counts").count(),
            2,
            "{}",
            s.report
        );
    }

    #[test]
    fn an_unreadable_input_turns_the_data_signals_off_with_the_reason_and_still_proposes() {
        let missing = Path::new("/nonexistent/dir/input.json");
        let s = run(&schemas(60, ChildKind::Object), missing, None).unwrap();
        assert!(s.report.contains("Data signals: off ("), "{}", s.report);
        assert!(
            !s.report.contains("Data signals: off ()"),
            "a reason is given: {}",
            s.report
        );
        assert!(s.toml.contains("kiwi"), "names alone still propose");
    }

    #[test]
    fn a_zero_limit_turns_the_data_signals_off_and_says_so() {
        let f = jsonl(60);
        let s = run(&schemas(60, ChildKind::Object), f.path(), Some(0)).unwrap();
        assert!(
            s.report.contains("Data signals: off") && s.report.contains("--limit 0"),
            "{}",
            s.report
        );
    }

    #[test]
    fn a_limit_bounds_the_rows_of_every_table() {
        let f = jsonl(60);
        let s = run(&schemas(60, ChildKind::Object), f.path(), Some(25)).unwrap();
        assert!(
            s.report.contains("Data signals: on, 25 rows sampled"),
            "{}",
            s.report
        );
    }

    #[test]
    fn a_table_whose_object_no_row_holds_has_its_data_signals_off() {
        let mut schemas = schemas(60, ChildKind::Object);
        schemas[1].path = vec!["items".to_string(), "absent".to_string()];
        let f = jsonl(60);
        let s = run(&schemas, f.path(), None).unwrap();
        assert!(
            s.report.contains("Data signals: off") && s.report.contains("no sampled row"),
            "{}",
            s.report
        );
    }

    #[test]
    fn a_flattened_column_is_read_from_its_source_field_like_pass_2() {
        let mut t = table(
            "items",
            &["items"],
            None,
            &["nutrients_fat".to_string(), "name".to_string()],
            1,
        );
        t.flatten_sources
            .insert("nutrients_fat".to_string(), "nutrients".to_string());
        t.columns[1].original_name = "fat".to_string(); // the child's own key, as apply_flatten keeps it
        assert_eq!(key_path(&t, &t.columns[1]), ["nutrients", "fat"]);
        assert_eq!(key_path(&t, &t.columns[2]), ["name"]);
    }

    /// #238: the objects of a merged table are its sibling objects, and the tables under them are read under every
    /// sibling; a table routed under another key than its path (a keyed sub-pivot) is not sampled. Its sibling key
    /// is not a column of the proposal.
    #[test]
    #[allow(clippy::too_many_lines)] // single test case with verbose setup
    fn a_merged_table_is_read_under_every_sibling() {
        use crate::schema::table_schema::{KeyShape, SiblingSchema};
        let mut merged = table(
            "t_n",
            &["t", "n"],
            Some(ChildKind::Object),
            &["x".to_string()],
            0,
        );
        merged.inferred_strategy = InferredStrategy::SiblingCollapse(SiblingSchema {
            key_col_name: "key".to_string(),
            key_shape: KeyShape::Slug,
            array_children: false,
            wide_table_name: None,
        });
        merged
            .columns
            .push(ColumnSchema::data("key", PgType::Text, true));
        merged
            .child_routes
            .insert("data".to_string(), "t_n_data".to_string());
        let mut data = table(
            "t_n_data",
            &["t", "n", "data"],
            Some(ChildKind::Object),
            &["y".to_string()],
            0,
        );
        data.parent_table = Some("t_n".to_string());
        let schemas = vec![table("t", &["t"], None, &[], 0), merged, data];
        let key = |k: &str| Step::Key(k.to_string());
        assert_eq!(
            object_path(&schemas, &schemas[1]),
            Some(vec![key("n"), Step::Siblings])
        );
        assert_eq!(
            object_path(&schemas, &schemas[2]),
            Some(vec![key("n"), Step::Siblings, key("data")])
        );
        let names: Vec<&str> = data_columns_by_name(&schemas[1])
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["x"], "the sibling key is not grouped");
        let mut rerouted = schemas.clone();
        rerouted[1]
            .child_routes
            .insert("fr".to_string(), "t_n_data".to_string());
        assert_eq!(object_path(&rerouted, &rerouted[2]), None);
    }
}
