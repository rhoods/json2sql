//! The `--suggest` run on a finalized schema (#78, T1e): propose a split for every table that can take one.
//!
//! A table is eligible when its effective strategy is `Columns` or `AutoSplit` and it has at least
//! [`MIN_TABLE_COLUMNS`] data columns (a number of its own, not the wide-table threshold). The proposals follow the
//! rule of the automatic groups (`auto.rs`, #152): the same view (`group_view`), the same Pass 1 sample, the grids
//! the sample confirms first; the input is not read again. A table without a sample (under an array, an older
//! snapshot, `--limit 0`) is proposed from its names alone and the report says why. Pass 1 reads the columns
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
//! - fn `suggest` — propose un découpage pour chaque table éligible, par la règle des groupes automatiques et l'échantillon de la Pass 1 (#152) : grilles, propositions, sorties.
//! - fn `take_out_lists` — copies du schéma et des statistiques où les listes numérotées confirmées sont sorties, comme à l'import (#264).
//! - fn `lists_markdown` — les listes numérotées sorties en tables de lignes, pour le rapport (#264).
//! - fn `proposals_after_grids` — les propositions de groupes sur une copie du schéma où les grilles confirmées sont appliquées d'abord, comme à l'import.
//! - fn `grid_only` — la proposition sans groupe d'une table éligible que les groupes ne prennent pas (pivotée par le split, ou trop étroite après sa grille), pour le rapport.
//! - fn `proposal_for` — proposition d'une table, à partir de ses colonnes et de ses signaux de données.
//! - fn `suffix_grid` — la grille que forment les clés d'une table, sans ses suffixes alternatifs (#199) : proposée (#200, T8), appliquée seule quand l'échantillon la confirme sur assez de bases (#243).
//! - fn `alternatives_left_out` — la grille sans les suffixes alternatifs que trouve l'échantillon (#199).
//! - fn `eligible` — vrai pour une table de stratégie `Columns` ou `AutoSplit` avec assez de colonnes de données, sauf la table d'une liste numérotée (#264).
//! - fn `samples_of_rows` — échantillons gardés par le Pass 1 : présence et valeurs de chaque table éligible dans les lignes de sa racine (#91, phase 2).
//! - fn `root_of` — table racine d'une table, en remontant ses parents.
//! - struct `SamplePlan` — où lire une table dans les lignes gardées par le Pass 1, et son échantillon en cours.
//! - fn `data_columns_by_name` — colonnes de données d'une table triées par nom : l'ordre de l'échantillon et de la proposition.
//! - fn `key_path` — chemin de clés d'une colonne dans l'objet de sa table, comme `push_data_col`.
//! - fn `object_path` — pas à suivre depuis une ligne racine jusqu'aux objets de la table, si aucun tableau n'est traversé (tous les objets sœurs d'une table fusionnée, #238).
//! - fn `ancestry` — la table et ses parents, la racine d'abord.

use super::embedding::StaticEmbedder;
use std::collections::HashSet;

use super::auto::{
    apply_confirmed_grids, apply_confirmed_lists, grid_decisions, group_proposals, AutoSteps,
    GridDecisions,
};
use super::lexical::LexicalParams;
use super::placement::placements;
use super::proposal::TableProposal;
use super::proposal::{avoid_taken_names, propose, ColumnName, DataSignals, DataStatus};
use super::render::{to_markdown, to_toml};
use super::sample::{empty_sample, observe_row, SampleTarget, Step, StoredSample, TableSample};
use super::suffixes::{split_alternatives, CheckedGrid};
use super::values::RANK_SAMPLE;
use crate::error::{J2sError, Result};
use crate::schema::config::SchemaConfig;
use crate::schema::registry::{group_view, RegistryConfig};
use crate::schema::stats::ColumnStats;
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

/// The files of a suggestion.
#[derive(Debug)]
pub struct Suggestion {
    /// The tables that were analysed, by name (#152: the order of the automatic groups).
    pub tables: Vec<String>,
    /// The `column_groups` TOML, one section per table that got a group.
    pub toml: String,
    /// The Markdown report.
    pub report: String,
}

/// A proposal for every eligible table of the finalized `schemas`, by the rule of the automatic groups (#152): the
/// numbered lists the sample confirms taken out first when `steps.numbered_pivots` (#264), then the suffix grids it
/// confirms applied when `steps.suffix_pivots` (as the import does, #243), then the groups of
/// [`group_proposals`] on [`group_view`], with the Pass 1 `samples` (none: the names alone, with the reason). The
/// TOML is not changed: every table is proposed, except those it already split. `config` tells which tables decide
/// their own grid. With an `embedder`, the columns left in a table also get the two groups nearest to their name.
/// The input is not read again.
///
/// # Errors
/// No table is eligible and no numbered list was taken out. Problems with the data signals are not errors: they turn them off, with a reason.
pub fn suggest(
    schemas: &[TableSchema],
    stats: &[ColumnStats],
    samples: &[StoredSample],
    config: Option<&SchemaConfig>,
    registry: &RegistryConfig,
    steps: AutoSteps,
    embedder: Option<&StaticEmbedder>,
) -> Result<Suggestion> {
    let (listed, listed_stats, lists) = take_out_lists(schemas, stats, samples, config, steps);
    let (schemas, stats, grids) = (&listed[..], &listed_stats[..], steps.suffix_pivots);
    let view = group_view(schemas, stats, registry);
    // the numbered lists alone are worth a report: taking them out can leave a table too narrow to split (#264)
    if lists.is_empty() && !schemas.iter().chain(&view).any(eligible) {
        return Err(J2sError::InvalidInput(format!(
            "no table to split: it needs a Columns or AutoSplit strategy and at least {MIN_TABLE_COLUMNS} data columns"
        )));
    }
    let mut found = grid_decisions(schemas, stats, samples, config, registry, (grids, true));
    let mut proposals = proposals_after_grids(schemas, stats, samples, registry, &found)?;
    for proposal in &mut proposals {
        proposal.suffixes = found
            .remove(&proposal.table)
            .map_or_default(|(grid, _)| grid);
        if let Some(embedder) = embedder {
            proposal.placements = placements(proposal, embedder);
        }
    }
    // The other eligible tables (pivoted by the split, or left too narrow by their grid) keep their line and their
    // grid in the report, as before #152.
    proposals.extend(found.into_iter().filter_map(|(table, (grid, data))| {
        let table = schemas.iter().find(|t| t.name == table)?;
        Some(grid_only(table, grid, data))
    }));
    proposals.sort_by(|a, b| a.table.cmp(&b.table));
    Ok(Suggestion {
        tables: proposals.iter().map(|p| p.table.clone()).collect(),
        toml: to_toml(&proposals),
        report: to_markdown(&proposals) + &lists_markdown(schemas, &lists),
    })
}

/// Copies of `schemas` and `stats` where the numbered lists the sample confirms are taken out, as the import does when
/// `steps.numbered_pivots` (#264), with the names of their tables of rows.
fn take_out_lists(
    schemas: &[TableSchema],
    stats: &[ColumnStats],
    samples: &[StoredSample],
    config: Option<&SchemaConfig>,
    steps: AutoSteps,
) -> (Vec<TableSchema>, Vec<ColumnStats>, Vec<String>) {
    let (mut listed, mut listed_stats) = (schemas.to_vec(), stats.to_vec());
    let lists = if steps.numbered_pivots {
        apply_confirmed_lists(&mut listed, &mut listed_stats, samples, config)
    } else {
        Vec::new()
    };
    (listed, listed_stats, lists)
}

/// The numbered lists taken out into tables of rows (#264), for the report: one line per table of rows, with its
/// table, its columns and its ranks; nothing when there are none.
fn lists_markdown(schemas: &[TableSchema], lists: &[String]) -> String {
    let lines: Vec<String> = lists
        .iter()
        .filter_map(|name| schemas.iter().find(|t| t.name == *name))
        .map(|t| {
            let columns: Vec<String> = t
                .data_columns()
                .map(|c| format!("`{}`", c.original_name))
                .collect();
            let (first, last) = (
                t.rank_keys.first().map_or(0, |r| r.rank),
                t.rank_keys.last().map_or(0, |r| r.rank),
            );
            format!(
                "- `{}` from `{}`: {}, ranks {first} to {last}, one row per filled rank",
                t.name,
                t.parent_table.as_deref().unwrap_or_default(),
                columns.join(", "),
            )
        })
        .collect();
    if lines.is_empty() {
        return String::new();
    }
    format!(
        "\n## Numbered pivots\n\nApplied by the import before the groups (`--no-numbered-pivots`, or `numbered_pivot = false` in a \
         table section, keeps the columns):\n\n{}\n",
        lines.join("\n")
    )
}

/// The group proposals of [`group_proposals`] on a copy of `schemas` where the grids the sample confirms are applied
/// first (those of `decisions` that apply), as the import does (#243); their warnings are printed.
fn proposals_after_grids(
    schemas: &[TableSchema],
    stats: &[ColumnStats],
    samples: &[StoredSample],
    registry: &RegistryConfig,
    decisions: &GridDecisions,
) -> Result<Vec<TableProposal>> {
    let (mut after, mut after_stats) = (schemas.to_vec(), stats.to_vec());
    apply_confirmed_grids(&mut after, &mut after_stats, decisions);
    let view = group_view(&after, &after_stats, registry);
    let (proposals, warnings) = group_proposals(&view, &after_stats, samples, registry, |_| true);
    for w in warnings {
        eprintln!("WARNING: {}", w.to_message());
    }
    proposals
}

/// The proposal of a table with its grid and no group, for the report: its columns, and what its data signals saw.
fn grid_only(table: &TableSchema, grid: CheckedGrid, data: DataStatus) -> TableProposal {
    let columns: Vec<ColumnName> = data_columns_by_name(table)
        .into_iter()
        .map(|c| ColumnName {
            name: c.name.clone(),
            original: c.original_name.clone(),
        })
        .collect();
    TableProposal {
        table: table.name.clone(),
        ungrouped: (0..columns.len()).collect(),
        columns,
        stems: Vec::new(),
        groups: Vec::new(),
        families: Vec::new(),
        data,
        placements: Vec::new(),
        attachments: Vec::new(),
        suffixes: grid,
    }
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
    // the table of a numbered list writes only its own columns, row by row (#264): never grouped nor gridded
    schema.takes_column_groups()
        && schema.rank_keys.is_empty()
        && schema.data_columns().count() >= MIN_TABLE_COLUMNS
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

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use std::io::Write;
    use std::path::Path;

    use serde_json::{json, Value};

    use super::*;
    use crate::schema::type_tracker::PgType;

    fn run(schemas: &[TableSchema], input: &Path, limit: Option<u64>) -> Result<Suggestion> {
        run_with(schemas, input, limit, None)
    }

    /// `--suggest` on `schemas` with the sample Pass 1 keeps of the rows of `input` (#152): none for a missing input
    /// or `--limit 0`, as the pipeline passes it.
    fn run_with(
        schemas: &[TableSchema],
        input: &Path,
        limit: Option<u64>,
        embedder: Option<&StaticEmbedder>,
    ) -> Result<Suggestion> {
        let rows: Vec<(Option<String>, Value)> =
            std::fs::read_to_string(input).ok().map_or_default(|text| {
                text.lines()
                    .map(|l| (None, serde_json::from_str(l).unwrap()))
                    .collect()
            });
        let samples = if limit == Some(0) {
            Vec::new()
        } else {
            samples_of_rows(schemas, rows.iter().cloned(), rows.len())
        };
        let registry = RegistryConfig::default();
        suggest(
            schemas,
            &[],
            &samples,
            None,
            &registry,
            AutoSteps::default(),
            embedder,
        )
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
    fn every_eligible_table_is_proposed_from_the_sample_of_pass_1() {
        let mut schemas = schemas(60, ChildKind::Object);
        schemas.push(wide_child("more", ChildKind::Object));
        let f = jsonl(60);
        let s = run(&schemas, f.path(), None).unwrap();
        assert_eq!(s.tables, ["items_more", "items_props"]);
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
        assert!(more < props, "by name, as the import: {report}");
        assert!(
            report[more..props].contains("on, 30 rows sampled"),
            "{report}"
        );
        assert!(report[props..].contains("on, 60 rows sampled"), "{report}");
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
        let plain = run(&schemas, f.path(), None).unwrap().report;
        assert!(!plain.contains("Where the other columns"), "{plain}");
        let report = run_with(&schemas, f.path(), None, Some(&embedder))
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
    fn a_table_a_config_already_split_and_its_group_tables_are_not_proposed_again() {
        // #152: as the automatic groups, which never split a table twice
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
        assert_eq!(s.tables, Vec::<String>::new());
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
    fn without_a_sample_the_data_signals_are_off_with_the_reason_and_the_names_still_propose() {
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
