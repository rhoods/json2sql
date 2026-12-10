//! Column groups found by the names alone, applied as a strategy (#91, phase 1): `--group-columns` and the per-table
//! switch of the UI.
//!
//! The tables are those `--suggest` would analyse (`Columns` or `AutoSplit`, at least
//! [`super::suggest::MIN_TABLE_COLUMNS`] data columns), minus the tables that are already split and the group tables
//! themselves: a table is proposed once, from all its columns, so applying twice changes nothing, and Pass 2 only
//! fills the groups of a table it writes from its own object. Only the groups the names confirm are applied, never a
//! fusion to confirm. They go through [`apply_column_groups`], like a `column_groups` config, so they get the same
//! checks, names and order. The tables are taken by name and their columns sorted by name: the result does not depend
//! on the order of the schema.
//!
//! With the Pass 1 sample of a table (phase 2, kept in the snapshot), its data signals confirm the fusions of
//! families too, as in `--suggest`; a table without a sample, or whose columns changed since Pass 1 (a TOML
//! `flatten`, an older snapshot), is grouped by its names alone; a table whose columns are some of the sampled ones
//! (what a grid leaves, #199) reads their part of the sample.
//!
//! Fonctions :
//! - fn `name_proposals` — propositions par les noms des tables à découper, dans l'ordre de leurs noms.
//! - fn `apply_name_groups` — applique les groupes confirmés par les noms aux tables à découper ; avertissements de l'application.
//! - fn `unconfirmed_fusions` — l'avertissement d'une table dont les fusions restent à confirmer faute de signaux de données, avec la raison (#155).
//! - fn `toml_group_tables` — tables du TOML avec une clé `column_groups` : groupes propres (ou `{}`), puis `"auto"`.
//! - fn `split_with_groups` — groupes automatiques puis split, partagés par la CLI et l'IHM : groupes proposés sur la vue au plancher, appliqués avant le split ; réglage global, tables cochées, `"auto"` du TOML, jamais une table aux groupes propres (#217, #238).
//! - struct `AutoSteps` — les étapes automatiques d'avant le split qu'on peut couper : listes numérotées, grilles de suffixes.
//! - fn `AutoSteps::default` — toutes les étapes actives, comme la CLI sans option.
//! - fn `apply_confirmed_lists` — dépivote, avant les grilles et les groupes, les listes numérotées que confirme l'échantillon (#264).
//! - fn `list_notices` — l'avis de chaque table de lignes créée, pour que l'import dise ce qu'il a dépivoté (#264).
//! - fn `toml_list_tables` — tables dont le TOML écarte les listes numérotées : `numbered_unpivot = false`, ou une forme déjà décidée.
//! - fn `apply_confirmed_grids` — applique, avant les groupes, les grilles décidées qui s'appliquent, comme un `suffix_columns` du TOML (#243).
//! - fn `grid_decisions` — la grille de chaque table éligible et ses signaux : une seule décision pour l'import et `--suggest`, tables dépivotées comprises (#152, #249).
//! - fn `keys_read` — les clés où chercher la grille d'une table : toutes pour une table coupée par fréquence, les siennes pour une table dépivotée réduite au plancher (#249).
//! - fn `grid_candidates` — les tables éligibles dont la grille est décidée, sans celles qu'une config a déjà découpées.
//! - fn `refusal` — pourquoi une grille que l'échantillon confirme ne s'applique pas : option coupée, forme décidée ailleurs, ou table large (#269).
//! - fn `wide_rest` — le refus d'une grille dont les colonnes restantes feraient une table large : l'identité d'une grille n'est plus coupée.
//! - fn `toml_grid_tables` — tables dont le TOML décide déjà la forme : `suffix_columns`, `prefix_columns`, `strategy` ou ses propres `column_groups`.
//! - fn `apply_auto_groups` — groupes automatiques des tables voulues, proposés sur la vue au plancher et appliqués avant le split (#238).
//! - fn `group_proposals` — propositions des groupes automatiques sur la vue au plancher, avec l'échantillon de la Pass 1 : la même règle pour l'import et pour `--suggest` (#152).
//! - fn `drop_column_less_groups` — retire les groupes que le split laisserait sans colonne (larges, aucune clé stable) : leurs clés vont au `_wide` de la table (#238).
//! - fn `confirmed_config` — la config `column_groups` des groupes confirmés d'une liste de propositions.
//! - fn `signals_of` — signaux de données d'une table depuis son échantillon du Pass 1, ou la raison de leur absence.

use std::collections::{HashMap, HashSet};

use super::lexical::MAX_COLUMNS;
use super::numbered::numbered_unpivots;
use super::proposal::data_status;
use super::proposal::{DataSignals, DataStatus, Status, TableProposal};
use super::sample::StoredSample;
use super::suffixes::{CheckedGrid, GridRefusal};
use super::suggest::{data_columns_by_name, eligible, proposal_for, suffix_grid};
use crate::error::Result;
use crate::schema::column_groups::apply_column_groups;
use crate::schema::config::{ConfigWarning, SchemaConfig};
use crate::schema::finalizer::OverflowWarning;
use crate::schema::numbered_unpivots::apply_numbered_unpivots;
use crate::schema::registry::{group_view, sample_view, split_wide_tables, RegistryConfig};
use crate::schema::stats::{observed_keys_by_table, ColumnStats, ObservedKeys};
use crate::schema::suffix_detector::build_suffix_schema_from_list;
use crate::schema::table_schema::{GridSide, InferredStrategy, TableSchema};

/// The proposals of the tables to split that `wanted` keeps, in the order of their names: an eligible table, not
/// split yet, that is not a group table. Each uses the data signals of its Pass 1 sample in `samples` when it has
/// one that fits, its names alone otherwise. The groups are named so that their tables do not exist yet.
///
/// # Errors
/// A table with more columns than the lexical grouping accepts.
pub fn name_proposals(
    schemas: &[TableSchema],
    samples: &[StoredSample],
    wanted: impl Fn(&TableSchema) -> bool,
) -> Result<Vec<TableProposal>> {
    let made: HashSet<&str> = schemas
        .iter()
        .flat_map(|s| s.column_groups.iter().map(String::as_str))
        .collect();
    let mut tables: Vec<&TableSchema> = schemas
        .iter()
        .filter(|s| {
            eligible(s)
                && s.column_groups.is_empty()
                && !made.contains(s.name.as_str())
                && wanted(s)
        })
        .collect();
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    let mut taken: HashSet<String> = schemas.iter().map(|s| s.name.clone()).collect();
    tables
        .into_iter()
        .map(|table| proposal_for(table, &signals_of(table, samples), None, &mut taken))
        .collect()
}

/// The data signals of `table` from its Pass 1 sample, or why there are none: no sample, no sampled row with the
/// table's object, or columns the sample does not hold (they changed since Pass 1). A table whose columns are some of
/// the sampled ones (what a grid leaves, #199) gets their part of the sample.
pub(super) fn signals_of(
    table: &TableSchema,
    samples: &[StoredSample],
) -> std::result::Result<DataSignals, String> {
    let Some(stored) = samples.iter().find(|s| s.table == table.name) else {
        return Err(
            "no Pass 1 sample of this table (under an array of objects, an older snapshot, or --limit 0)"
                .to_string(),
        );
    };
    if stored.sample.presence.rows() == 0 {
        return Err("no sampled row holds the table's object".to_string());
    }
    let columns = data_columns_by_name(table);
    if stored
        .columns
        .iter()
        .map(String::as_str)
        .eq(columns.iter().map(|c| c.name.as_str()))
    {
        return Ok(DataSignals::new(&stored.sample));
    }
    // What a grid or a TOML left of the table is some of the sampled columns: their part of the sample (#199).
    let keep: Option<Vec<usize>> = columns
        .iter()
        .map(|c| stored.columns.iter().position(|s| *s == c.name))
        .collect();
    keep.map(|keep| DataSignals::new(&stored.sample.select(&keep)))
        .ok_or_else(|| "the columns of the table changed since Pass 1".to_string())
}

/// Applies the confirmed groups of the tables of [`name_proposals`]; the warnings are those of
/// [`apply_column_groups`] (a table whose groups would take every data column is not split), after one per table whose
/// fusions the data signals, off, could not confirm (#155).
///
/// # Errors
/// A table with more columns than the lexical grouping accepts.
#[allow(dead_code)] // the json2sql binary compiles this module without the tests (here and in the IHM) that call it
pub fn apply_name_groups(
    schemas: &mut Vec<TableSchema>,
    samples: &[StoredSample],
    wanted: impl Fn(&TableSchema) -> bool,
) -> Result<Vec<ConfigWarning>> {
    let proposals = name_proposals(schemas, samples, wanted)?;
    let mut warnings: Vec<ConfigWarning> =
        proposals.iter().filter_map(unconfirmed_fusions).collect();
    warnings.extend(apply_column_groups(schemas, &confirmed_config(&proposals))?);
    Ok(warnings)
}

/// The warning for a proposal whose fusions of families stay to confirm because its data signals are off (#155): the
/// reason would otherwise be lost. `None` when the signals were on, or when there was no fusion to judge.
fn unconfirmed_fusions(proposal: &TableProposal) -> Option<ConfigWarning> {
    let DataStatus::Off(reason) = &proposal.data else {
        return None;
    };
    let fusions = proposal
        .groups
        .iter()
        .filter(|g| g.status == Status::ToConfirm)
        .count();
    (fusions > 0).then(|| ConfigWarning::ColumnGroupFusionUnconfirmed {
        table: proposal.table.clone(),
        fusions,
        reason: reason.clone(),
    })
}

/// The tables of `config` whose section has a `column_groups` key: those with their own groups (or `{}`, the opt-out),
/// then those with `"auto"` (217b), which get the automatic groups.
#[must_use]
pub fn toml_group_tables(config: &SchemaConfig) -> (HashSet<String>, HashSet<String>) {
    let (auto, own): (Vec<_>, Vec<_>) = config
        .tables
        .iter()
        .filter_map(|(table, keys)| {
            keys.get("column_groups")
                .map(|g| (table.clone(), crate::schema::column_groups::is_auto(g)))
        })
        .partition(|(_, auto)| *auto);
    let names = |v: Vec<(String, bool)>| v.into_iter().map(|(t, _)| t).collect();
    (names(own), names(auto))
}

/// The automatic column groups, then the split of the wide tables, as the CLI and the UI run them (#238): on every
/// table when `all` (the default, the Setup switch), on the tables `ticked` (an older UI snapshot) and on those whose
/// TOML section says `column_groups = "auto"`; never on a table with its own groups in the TOML, or `{}`. The groups
/// are proposed on [`group_view`], where each wide table keeps its keys above `registry.group_floor` (the rows Pass 1
/// sampled), and applied to `schemas` before its split; the statistics of the columns that move go with them. The
/// split then cuts what is left of each table and each group table still wide by frequency, each into its own
/// `_wide`. A table with more keys above the floor than the grouping reads (`MAX_COLUMNS`) is left to the split, with
/// a warning: grouping never fails an import. Before the groups, unless `steps.suffix_unpivots` is off
/// (`--no-suffix-unpivots`), the suffix grids the sample confirms are applied ([`apply_confirmed_grids`], #243): the groups
/// take the keys they leave. Before everything, unless `steps.numbered_unpivots` is off (`--no-numbered-unpivots`), the numbered
/// lists the sample confirms leave their tables for tables of rows ([`apply_confirmed_lists`], #264). Returns the
/// overflow warnings of the split; the notices of the numbered lists and the warnings of the grids and the groups; the
/// grid decided for each table, applied or not.
pub fn split_with_groups(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<ColumnStats>,
    samples: &[StoredSample],
    config: Option<&SchemaConfig>,
    registry: &RegistryConfig,
    asked: (bool, &[String]),
    steps: AutoSteps,
) -> (Vec<OverflowWarning>, Vec<ConfigWarning>, GridDecisions) {
    let (all, ticked) = asked;
    let mut warnings = if steps.numbered_unpivots {
        let lists = apply_confirmed_lists(schemas, stats, samples, config);
        list_notices(schemas, lists)
    } else {
        Vec::new()
    };
    let grids = steps.suffix_unpivots;
    let (own, auto) = config.map_or_default(toml_group_tables);
    let wanted = |t: &TableSchema| {
        (all || ticked.contains(&t.name) || auto.contains(&t.name)) && !own.contains(&t.name)
    };
    // decided even when `grids` is off: the UI shows the grid each table would get (#199)
    let decisions = grid_decisions(schemas, stats, samples, config, registry, (grids, false));
    warnings.extend(apply_confirmed_grids(schemas, stats, &decisions));
    if all || !ticked.is_empty() || !auto.is_empty() {
        warnings.extend(apply_auto_groups(schemas, stats, samples, registry, wanted));
    }
    let overflow = split_wide_tables(schemas, stats, registry);
    (overflow, warnings, decisions)
}

/// The automatic steps before the split that can be turned off, all on by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoSteps {
    /// The suffix grids the sample confirms (#243); off with `--no-suffix-unpivots`.
    pub suffix_unpivots: bool,
    /// The numbered lists the sample confirms (#264); off with `--no-numbered-unpivots`.
    pub numbered_unpivots: bool,
}

impl Default for AutoSteps {
    fn default() -> Self {
        Self {
            suffix_unpivots: true,
            numbered_unpivots: true,
        }
    }
}

/// Takes the numbered lists that the Pass 1 sample confirms ([`numbered_unpivots`]) out of their tables into tables of rows
/// ([`apply_numbered_unpivots`]), before anything reads the members: a table still `Columns`, not merged from siblings, that
/// the TOML does not shape ([`toml_list_tables`]). Returns the names of the tables of rows.
pub fn apply_confirmed_lists(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<ColumnStats>,
    samples: &[StoredSample],
    config: Option<&SchemaConfig>,
) -> Vec<String> {
    let owned = config.map_or_default(toml_list_tables);
    let lists: Vec<_> = schemas
        .iter()
        .filter(|t| matches!(t.inferred_strategy, InferredStrategy::Columns))
        .filter(|t| t.merged_from.is_empty() && !owned.contains(&t.name))
        .flat_map(|t| numbered_unpivots(t, samples))
        .collect();
    apply_numbered_unpivots(schemas, stats, &lists)
}

/// One notice per table of rows in `lists` (#264): an import says which columns it turned into rows.
fn list_notices(schemas: &[TableSchema], lists: Vec<String>) -> Vec<ConfigWarning> {
    lists
        .into_iter()
        .map(|list| ConfigWarning::NumberedList {
            table: schemas
                .iter()
                .find(|t| t.name == list)
                .and_then(|t| t.parent_table.clone())
                .unwrap_or_default(),
            list,
        })
        .collect()
}

/// The tables the TOML keeps from the numbered lists: `numbered_unpivot = false`, or a table whose shape it already decides
/// ([`toml_grid_tables`]), whose columns it names.
fn toml_list_tables(config: &SchemaConfig) -> HashSet<String> {
    let mut owned = toml_grid_tables(config);
    owned.extend(
        config
            .tables
            .iter()
            .filter(|(_, keys)| {
                // `numbered_pivot` before #267, still read
                keys.get("numbered_unpivot")
                    .or_else(|| keys.get("numbered_pivot"))
                    .and_then(toml::Value::as_bool)
                    == Some(false)
            })
            .map(|(table, _)| table.clone()),
    );
    owned
}

/// The automatic groups of the tables `wanted` keeps, proposed on [`group_view`] ([`group_proposals`]) and applied to
/// `schemas` before its split; the statistics of the columns that move go with them.
fn apply_auto_groups(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<ColumnStats>,
    samples: &[StoredSample],
    registry: &RegistryConfig,
    wanted: impl Fn(&TableSchema) -> bool,
) -> Vec<ConfigWarning> {
    let view = group_view(schemas, stats, registry);
    let (proposals, mut warnings) = group_proposals(&view, stats, samples, registry, wanted);
    // Neither fails but on a hand-edited snapshot (a table past MAX_COLUMNS, a group table with other columns):
    // the split alone then, as without groups.
    match proposals.and_then(|p| apply_column_groups(schemas, &confirmed_config(&p))) {
        Ok(applied) => warnings.extend(applied),
        Err(e) => eprintln!("WARNING: column groups not applied: {e}"),
    }
    crate::schema::column_groups::reindex_stats(schemas, stats);
    warnings
}

/// The proposals of the automatic groups on `view` ([`group_view`]) for the tables `wanted` keeps, with the Pass 1
/// `samples`, without the groups the split would leave without a column: what the import applies and what
/// `--suggest` reports (#152), from one rule. A table past `MAX_COLUMNS` keys is left out, with a warning; so are the
/// fusions the data signals, off, could not confirm (#155).
pub(super) fn group_proposals(
    view: &[TableSchema],
    stats: &[ColumnStats],
    samples: &[StoredSample],
    registry: &RegistryConfig,
    wanted: impl Fn(&TableSchema) -> bool,
) -> (Result<Vec<TableProposal>>, Vec<ConfigWarning>) {
    let fits = |t: &TableSchema| t.data_columns().count() <= MAX_COLUMNS;
    let mut warnings: Vec<ConfigWarning> = view
        .iter()
        .filter(|t| eligible(t) && wanted(t) && !fits(t))
        .map(|t| ConfigWarning::ColumnGroupTooManyKeys {
            table: t.name.clone(),
            keys: t.data_columns().count(),
        })
        .collect();
    let proposals = name_proposals(view, samples, |t| wanted(t) && fits(t)).map(|mut proposals| {
        warnings.extend(proposals.iter().filter_map(unconfirmed_fusions));
        drop_column_less_groups(&mut proposals, view, stats, registry);
        proposals
    });
    (proposals, warnings)
}

/// Applies the grids of `decisions` that apply ([`grid_decisions`]), as a `suffix_columns` of the TOML would, through
/// [`apply_config`](crate::schema::config::apply_config): same checks (never at the root, #172), `_unpivot` name and
/// statistics. Fails nothing: an error leaves the tables as they were, with a message.
pub(super) fn apply_confirmed_grids(
    schemas: &mut Vec<TableSchema>,
    stats: &mut Vec<ColumnStats>,
    decisions: &GridDecisions,
) -> Vec<ConfigWarning> {
    let tables: HashMap<String, HashMap<String, toml::Value>> = decisions
        .iter()
        .filter(|(_, (grid, _))| grid.applies)
        .map(|(table, (grid, _))| {
            let list = grid
                .aspects
                .iter()
                .cloned()
                .map(toml::Value::String)
                .collect();
            let section = HashMap::from([("suffix_columns".to_string(), toml::Value::Array(list))]);
            (table.clone(), section)
        })
        .collect();
    if tables.is_empty() {
        return Vec::new();
    }
    let grids = SchemaConfig {
        snapshot: None,
        group: HashMap::new(),
        tables,
    };
    crate::schema::config::apply_config(schemas, stats, &grids).unwrap_or_else(|e| {
        eprintln!("WARNING: suffix grids not applied: {e}");
        Vec::new()
    })
}

/// The grid decided for each table by name, with what its data signals saw ([`grid_decisions`]).
pub type GridDecisions = HashMap<String, (CheckedGrid, DataStatus)>;

/// The suffix grid of each eligible table of the pre-split `schemas` and what its data signals saw: ONE decision for
/// the import and for `--suggest` (#152). The grid is read on the table of [`sample_view`], with its Pass 1 sample:
/// the table of the group view, or the cut of a table the split unpivots (#249); without either (an older snapshot), on
/// the pre-split table from its names alone. `applies` when `grids`, the table is still `Columns`, the TOML does not
/// decide it, the sample confirms the grid ([`CheckedGrid::confirm_repeated`]) and what the grid leaves fits as
/// columns ([`wide_rest`]). A grid the sample confirms but that does not apply carries why (`refused`, #269).
pub fn grid_decisions(
    schemas: &[TableSchema],
    stats: &[ColumnStats],
    samples: &[StoredSample],
    config: Option<&SchemaConfig>,
    registry: &RegistryConfig,
    (grids, report): (bool, bool),
) -> GridDecisions {
    let owned = config.map_or_default(toml_grid_tables);
    let observed = observed_keys_by_table(stats.iter());
    let view = sample_view(schemas, stats, registry);
    grid_candidates(schemas)
        .filter_map(|pre| {
            let table = view
                .iter()
                .find(|t| t.name == pre.name)
                .filter(|t| eligible(t))
                .unwrap_or(pre);
            let data = signals_of(table, samples);
            // without a sample nothing applies: only the report of --suggest reads the names alone
            if !report && data.is_err() {
                return None;
            }
            let seen = data_status(data.as_ref().map_err(String::as_str));
            let keys = observed.get(pre.name.as_str());
            let read = keys.map(|keys| keys_read(table, keys));
            let mut grid = suffix_grid(table, read.as_deref(), data.as_ref().ok());
            // the confirmation of the sample stays apart from the refusal: --suggest and the IHM say which (#269)
            let confirmed = grid.applies && keys.is_some();
            grid.refused = keys.filter(|_| confirmed).and_then(|keys| {
                refusal(pre, &grid, keys, registry, grids, owned.contains(&pre.name))
            });
            grid.applies = confirmed && grid.refused.is_none();
            Some((pre.name.clone(), (grid, seen)))
        })
        .collect()
}

/// The keys the grid of `table` is looked for in: all of `keys` for a table the split cuts by frequency, as in #243;
/// only its own columns for a `Columns` table, which is the cut of a table the split unpivots (#249, `sample_view`): its
/// grid is checked on the keys its sample holds, not on the tens of thousands of rare ones (81 622 on OFF).
fn keys_read<'k>(
    table: &TableSchema,
    keys: &'k ObservedKeys,
) -> std::borrow::Cow<'k, ObservedKeys> {
    if !matches!(table.inferred_strategy, InferredStrategy::Columns) {
        return std::borrow::Cow::Borrowed(keys);
    }
    let columns: HashSet<&str> = table
        .data_columns()
        .map(|c| c.original_name.as_str())
        .collect();
    std::borrow::Cow::Owned(
        keys.iter()
            .filter(|(k, _)| columns.contains(k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    )
}

/// The eligible tables of `schemas` whose grid is decided: as [`name_proposals`], not a table a config already
/// split, nor its group tables.
fn grid_candidates(schemas: &[TableSchema]) -> impl Iterator<Item = &TableSchema> {
    let made: HashSet<&str> = schemas
        .iter()
        .flat_map(|s| s.column_groups.iter().map(String::as_str))
        .collect();
    schemas.iter().filter(move |t| {
        eligible(t) && t.column_groups.is_empty() && !made.contains(t.name.as_str())
    })
}

/// Why the grid of `pre` that the sample confirms does not apply: `--no-suffix-unpivots` (`grids` false), its shape
/// decided elsewhere (`owned` by the TOML, or not `Columns`), or what it leaves makes a wide table. `None`: it applies.
fn refusal(
    pre: &TableSchema,
    grid: &CheckedGrid,
    keys: &ObservedKeys,
    registry: &RegistryConfig,
    grids: bool,
    owned: bool,
) -> Option<GridRefusal> {
    if !grids {
        Some(GridRefusal::Off)
    } else if owned || !matches!(pre.inferred_strategy, InferredStrategy::Columns) {
        Some(GridRefusal::Decided)
    } else {
        wide_rest(pre, grid, keys, registry)
    }
}

/// The refusal of `grid` when the data columns it leaves in `table` make a wide table (more than
/// `registry.wide_column_threshold`, 0: no limit): the identity of a grid is never split again, so they would all stay
/// columns, rare or not. The table then gets its groups and the split, as without the grid. shortcut: a second
/// companion of the identity would let the split cut what is left; add one if large grids beside many rare keys come up.
fn wide_rest(
    table: &TableSchema,
    grid: &CheckedGrid,
    keys: &ObservedKeys,
    registry: &RegistryConfig,
) -> Option<GridRefusal> {
    let (_, grid_keys) = build_suffix_schema_from_list(&grid.aspects, GridSide::Suffix, keys);
    let left = table
        .data_columns()
        .filter(|c| !grid_keys.contains(&c.original_name))
        .count();
    let threshold = registry.wide_column_threshold;
    (threshold != 0 && left > threshold).then_some(GridRefusal::WideRest { left, threshold })
}

/// The tables whose TOML section already decides their shape: a grid of its own (`suffix_columns`, `prefix_columns`),
/// a `strategy` or its own `column_groups` (or `{}`); `"auto"` asks for the automatic shape. The automatic grid leaves
/// them alone (#243).
pub(super) fn toml_grid_tables(config: &SchemaConfig) -> HashSet<String> {
    const KEYS: [&str; 3] = ["suffix_columns", "prefix_columns", "strategy"];
    let (mut owned, _) = toml_group_tables(config);
    owned.extend(
        config
            .tables
            .iter()
            .filter(|(_, keys)| KEYS.iter().any(|k| keys.contains_key(*k)))
            .map(|(table, _)| table.clone()),
    );
    owned
}

/// Drops the groups the split would leave without a column (#238): wide (more columns than
/// `registry.wide_column_threshold`) and none of their keys reaching `registry.stable_threshold` of the rows, they
/// would only be a `_wide` of their own, a family of dynamic keys (`attr_0` … `attr_79`). Their keys go to the
/// `_wide` of the table, as without groups. A group that keeps a column keeps its own `_wide` for the rest.
fn drop_column_less_groups(
    proposals: &mut [TableProposal],
    view: &[TableSchema],
    stats: &[ColumnStats],
    registry: &RegistryConfig,
) {
    let wide = match registry.wide_column_threshold {
        0 => usize::MAX,
        n => n,
    };
    for proposal in proposals.iter_mut() {
        let Some(table) = view.iter().find(|t| t.name == proposal.table) else {
            continue;
        };
        let keys = crate::schema::finalizer::table_keys(table, stats);
        #[allow(clippy::cast_precision_loss)] // row counts are far below 2^52
        let rows = table.row_count.max(1) as f64;
        let columns = &proposal.columns;
        proposal.groups.retain(|group| {
            group.columns.len() <= wide
                || group.columns.iter().any(|&c| {
                    keys.get(&columns[c].original).is_some_and(|k| {
                        #[allow(clippy::cast_precision_loss)]
                        let share = k.total_count as f64 / rows;
                        share >= registry.stable_threshold
                    })
                })
        });
    }
}

/// The `[table.column_groups]` config of the confirmed groups of `proposals`, in `PostgreSQL` column names.
fn confirmed_config(proposals: &[TableProposal]) -> SchemaConfig {
    let tables = proposals
        .iter()
        .map(|p| {
            let groups: toml::Table = p
                .groups
                .iter()
                .filter(|g| g.status == Status::Confirmed)
                .map(|g| {
                    let columns = g
                        .columns
                        .iter()
                        .map(|&c| toml::Value::String(p.columns[c].name.clone()));
                    (g.name.clone(), toml::Value::Array(columns.collect()))
                })
                .collect();
            (
                p.table.clone(),
                HashMap::from([("column_groups".to_string(), toml::Value::Table(groups))]),
            )
        })
        .collect();
    SchemaConfig {
        snapshot: None,
        group: HashMap::new(),
        tables,
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use crate::schema::grouping::sample::StoredSample;
    use crate::schema::table_schema::{ChildKind, ColumnSchema, InferredStrategy};
    use crate::schema::type_tracker::PgType;

    #[test]
    fn a_numbered_list_is_kept_as_columns_by_either_name_of_the_toml_key() {
        // `numbered_pivot` before #267, still read.
        for key in ["numbered_unpivot", "numbered_pivot"] {
            let config: crate::schema::config::SchemaConfig =
                toml::from_str(&format!("[items]\n{key} = false\n")).unwrap();
            assert!(toml_list_tables(&config).contains("items"), "{key}");
        }
    }

    const OTHER: [&str; 12] = [
        "quartz", "bamboo", "violin", "ember", "glacier", "harbor", "lantern", "meadow", "oyster",
        "pebble", "saddle", "thimble",
    ];

    /// Six `kiwi_*` and six `zulu_*` columns, then twelve unrelated ones.
    fn wide_names() -> Vec<String> {
        ('a'..='f')
            .flat_map(|c| [format!("kiwi_{c}"), format!("zulu_{c}")])
            .chain(OTHER.iter().map(|n| (*n).to_string()))
            .collect()
    }

    /// A root table `name` with `j2s_id` and the given data columns.
    fn table(name: &str, columns: &[String]) -> TableSchema {
        let mut t = TableSchema::new(name.to_string(), vec![name.to_string()], 0);
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        t.columns.extend(columns.iter().map(|c| ColumnSchema {
            name: c.clone(),
            original_name: c.clone(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        }));
        t.row_count = 60;
        t
    }

    fn apply(schemas: &mut Vec<TableSchema>) -> Vec<ConfigWarning> {
        apply_name_groups(schemas, &[], |_| true).unwrap()
    }

    fn names(schemas: &[TableSchema]) -> Vec<&str> {
        schemas.iter().map(|s| s.name.as_str()).collect()
    }

    fn data_names(t: &TableSchema) -> Vec<&str> {
        t.data_columns().map(|c| c.name.as_str()).collect()
    }

    /// The tables of three wide ones `a`, `b`, `c` that `split_with_groups` splits.
    fn auto_grouped(all: bool, config: Option<&SchemaConfig>) -> Vec<String> {
        let mut schemas = vec![
            table("a", &wide_names()),
            table("b", &wide_names()),
            table("c", &wide_names()),
        ];
        let mut stats = Vec::new();
        split_with_groups(
            &mut schemas,
            &mut stats,
            &[],
            config,
            &RegistryConfig::default(),
            (all, &[]),
            AutoSteps::default(),
        );
        schemas
            .iter()
            .filter(|t| !t.column_groups.is_empty())
            .map(|t| t.name.clone())
            .collect()
    }

    /// #217 U3: the automatic groups, as the CLI and the UI apply them: every table with `all`
    /// (`--group-columns`, the Setup switch), a table whose TOML says `"auto"`, never a table with its own groups or
    /// `{}` in the TOML.
    #[test]
    fn the_automatic_groups_follow_the_switch_and_the_toml() {
        let config: SchemaConfig = toml::from_str(
            "[a]\ncolumn_groups = \"auto\"\n[b.column_groups]\nmine = [\"quartz\", \"bamboo\"]\n[c]\ncolumn_groups = {}\n",
        )
        .unwrap();
        assert_eq!(auto_grouped(false, Some(&config)), ["a"], "only \"auto\"");
        assert_eq!(
            auto_grouped(true, Some(&config)),
            ["a"],
            "b and c keep their own choice"
        );
        assert_eq!(
            auto_grouped(true, None),
            ["a", "b", "c"],
            "the switch alone: every table"
        );
        assert!(auto_grouped(false, None).is_empty(), "nothing asked");
    }

    #[test]
    fn a_wide_table_gets_the_groups_its_names_confirm() {
        let mut schemas = vec![table("t", &wide_names())];
        assert_eq!(apply(&mut schemas), []);
        assert_eq!(names(&schemas), ["t", "t_kiwi", "t_zulu"]);
        assert_eq!(schemas[0].column_groups, ["t_kiwi", "t_zulu"]);
        assert_eq!(
            data_names(&schemas[1]),
            ["kiwi_a", "kiwi_b", "kiwi_c", "kiwi_d", "kiwi_e", "kiwi_f"]
        );
        assert_eq!(
            data_names(&schemas[0]).len(),
            12,
            "the unrelated columns stay"
        );
    }

    #[test]
    fn a_fusion_to_confirm_is_never_applied() {
        let mut columns: Vec<String> = ["nutrition", "nutriscore"]
            .iter()
            .flat_map(|p| ["fat", "sugar", "salt", "fiber"].map(|s| format!("{p}_{s}")))
            .collect();
        columns.extend(OTHER.iter().map(|n| (*n).to_string()));
        let mut schemas = vec![table("t", &columns)];
        let warnings = apply(&mut schemas);
        // the fusion is not applied, and says why (#155)
        assert!(
            matches!(
                &warnings[..],
                [ConfigWarning::ColumnGroupFusionUnconfirmed { fusions: 1, .. }]
            ),
            "{warnings:?}"
        );
        assert_eq!(
            names(&schemas),
            ["t", "t_nutriscore", "t_nutrition"],
            "the families, not their fusion"
        );
    }

    #[test]
    fn applying_twice_changes_nothing() {
        let mut schemas = vec![table("t", &wide_names())];
        apply(&mut schemas);
        let once = serde_json::to_string(&schemas).unwrap();
        assert_eq!(apply(&mut schemas), []);
        assert_eq!(serde_json::to_string(&schemas).unwrap(), once);
    }

    /// `nutrition_*` and `nutriscore_*` (four each) and the twelve unrelated columns.
    fn fused_columns() -> Vec<String> {
        let mut columns: Vec<String> = ["nutrition", "nutriscore"]
            .iter()
            .flat_map(|p| ["fat", "sugar", "salt", "fiber"].map(|s| format!("{p}_{s}")))
            .collect();
        columns.extend(OTHER.iter().map(|n| (*n).to_string()));
        columns
    }

    /// The Pass 1 sample of `t` with the fused columns: `nutrition_x` and `nutriscore_x` hold the same six values,
    /// the unrelated columns are empty.
    fn fused_sample(columns: &[String]) -> StoredSample {
        use crate::schema::grouping::presence::Presence;
        use crate::schema::grouping::sample::TableSample;
        use crate::schema::grouping::values::ValueProfile;
        let mut sorted = columns.to_vec();
        sorted.sort();
        let mut presence = Presence::new(sorted.len());
        let mut values = ValueProfile::new(sorted.len(), 1);
        for row in 0..6 {
            let cells: Vec<Option<serde_json::Value>> = sorted
                .iter()
                .map(|c| {
                    c.starts_with("nutri").then(|| {
                        serde_json::json!(format!("{}{row}", c.rsplit('_').next().unwrap()))
                    })
                })
                .collect();
            presence.push_row(cells.iter().map(Option::is_some));
            values.observe_row(cells.iter().map(Option::as_ref));
        }
        StoredSample {
            table: "t".to_string(),
            columns: sorted,
            sample: TableSample { presence, values },
        }
    }

    #[test]
    fn the_pass_1_sample_confirms_a_fusion_the_names_alone_leave_to_confirm() {
        // #91 phase 2: the data signals come from the snapshot
        let mut schemas = vec![table("t", &fused_columns())];
        assert_eq!(
            apply_name_groups(&mut schemas, &[fused_sample(&fused_columns())], |_| true).unwrap(),
            []
        );
        assert_eq!(names(&schemas), ["t", "t_nutriscore_nutrition"]);
    }

    #[test]
    fn a_table_left_with_some_of_the_sampled_columns_reads_their_part_of_the_sample() {
        // #199: what a grid leaves of a table; its fusions are still judged on the data, with no warning
        let mut wider = fused_columns();
        wider.extend(["fat_100g", "salt_100g"].map(str::to_string));
        let mut schemas = vec![table("t", &fused_columns())];
        let warnings = apply_name_groups(&mut schemas, &[fused_sample(&wider)], |_| true).unwrap();
        assert_eq!(warnings, []);
        assert_eq!(names(&schemas), ["t", "t_nutriscore_nutrition"]);
    }

    #[test]
    fn a_sample_whose_columns_changed_since_pass_1_is_not_used() {
        // a TOML flatten or a dropped column: the signals would land on other columns
        let mut stale = fused_sample(&fused_columns());
        stale.columns.pop();
        let mut schemas = vec![table("t", &fused_columns())];
        let warnings = apply_name_groups(&mut schemas, &[stale], |_| true).unwrap();
        assert_eq!(
            names(&schemas),
            ["t", "t_nutriscore", "t_nutrition"],
            "the names alone"
        );
        // #155: the fusion left to confirm says why
        assert_eq!(
            warnings,
            [ConfigWarning::ColumnGroupFusionUnconfirmed {
                table: "t".to_string(),
                fusions: 1,
                reason: "the columns of the table changed since Pass 1".to_string(),
            }]
        );
    }

    /// #155: without a Pass 1 sample (an older snapshot), the fusion the names leave to confirm is reported with its
    /// reason; a table with no fusion to judge is not.
    #[test]
    fn a_fusion_left_to_confirm_without_a_sample_is_reported() {
        let mut schemas = vec![table("t", &fused_columns()), table("w", &wide_names())];
        let messages: Vec<String> = apply(&mut schemas)
            .iter()
            .map(ConfigWarning::to_message)
            .collect();
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert!(
            messages[0].contains(
                "'t': 1 column group(s) that would merge several name families were not created"
            ),
            "{}",
            messages[0]
        );
        assert!(messages[0].contains("no Pass 1 sample"), "{}", messages[0]);
    }

    #[test]
    fn a_table_already_split_is_left_as_it_is() {
        let mut schemas = vec![table("t", &wide_names())];
        let config: SchemaConfig =
            toml::from_str("[t.column_groups]\nmine = [\"quartz\", \"bamboo\", \"violin\"]\n")
                .unwrap();
        apply_column_groups(&mut schemas, &config).unwrap();
        apply(&mut schemas);
        assert_eq!(
            names(&schemas),
            ["t", "t_mine"],
            "its other columns are not grouped on top"
        );
    }

    #[test]
    fn a_group_table_is_never_split_again() {
        // Pass 2 fills the groups of a table it writes from its own object only
        let mut parent = table(
            "t",
            &OTHER.iter().map(|n| (*n).to_string()).collect::<Vec<_>>(),
        );
        parent.column_groups.push("t_big".to_string());
        let mut group = table("t_big", &wide_names());
        group.parent_table = Some("t".to_string());
        group.child_kind = Some(ChildKind::Object);
        let schemas = vec![parent, group];
        assert_eq!(name_proposals(&schemas, &[], |_| true).unwrap().len(), 0);
    }

    #[test]
    fn a_pivot_or_jsonb_table_is_not_split() {
        for strategy in [InferredStrategy::Unpivot, InferredStrategy::Jsonb] {
            let mut schemas = vec![table("t", &wide_names())];
            schemas[0].inferred_strategy = strategy;
            apply(&mut schemas);
            assert_eq!(schemas.len(), 1);
        }
    }

    #[test]
    fn only_the_tables_wanted_are_split() {
        let mut schemas = vec![table("a", &wide_names()), table("b", &wide_names())];
        apply_name_groups(&mut schemas, &[], |t| t.name == "b").unwrap();
        assert_eq!(names(&schemas), ["a", "b", "b_kiwi", "b_zulu"]);
    }

    #[test]
    fn a_group_named_like_a_nested_object_gets_the_cols_suffix() {
        let mut nested = table("t_kiwi", &["v".to_string()]);
        nested.parent_table = Some("t".to_string());
        nested.child_kind = Some(ChildKind::Object);
        let mut schemas = vec![table("t", &wide_names()), nested];
        assert_eq!(apply(&mut schemas), []);
        assert_eq!(schemas[0].column_groups, ["t_kiwi_cols", "t_zulu"]);
    }

    #[test]
    fn the_order_of_the_columns_does_not_change_the_groups() {
        let mut reversed = wide_names();
        reversed.reverse();
        let (mut a, mut b) = (vec![table("t", &wide_names())], vec![table("t", &reversed)]);
        apply(&mut a);
        apply(&mut b);
        assert_eq!(names(&a), names(&b));
        for (x, y) in a.iter().zip(&b) {
            let (mut cx, mut cy) = (data_names(x), data_names(y));
            cx.sort_unstable();
            cy.sort_unstable();
            assert_eq!(cx, cy, "{}", x.name);
        }
    }
}
