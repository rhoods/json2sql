//! Application des overrides utilisateur aux schémas inférés.
//!
//! Fonctions :
//! - fn `build_effective_schemas` — le schéma importé : une copie du schéma dérivé (choix du TOML déjà appliqués, #217), dédupliquée défensivement, puis les tables cochées découpées en groupes de colonnes (#91)
//! - fn `display_schemas` — tables de l'écran Strategy : le schéma dérivé, les tables de groupe des tables cochées, puis les tables de la Pass 1 que le TOML retire (Skip, cascade, absorbées), pour pouvoir revenir dessus.
//! - fn `removed_by_choices` — tables de la Pass 1 retirées par un choix du TOML (sur elles ou un parent), pas celles que la fusion absorbe seule.
//! - fn `grouped_tables` — tables découpées en groupes de colonnes dans le schéma dérivé : le badge `groups`.
//! - enum `GroupPreview` — aperçu des groupes de colonnes d'une table : tables de groupe et leurs colonnes, ou raison de leur absence.
//! - struct `PreviewGroup` — une table de groupe d'un aperçu : nom, colonnes et colonnes candidates à confirmer.
//! - fn `preview_of` — l'aperçu d'une proposition : ses groupes confirmés, sauf s'il n'y en a pas ou s'ils videraient la table.
//! - fn `signals_off` — pourquoi les signaux de données d'une proposition sont éteints, s'ils le sont (#155).
//! - fn `group_preview` — aperçu des groupes de colonnes d'une table, sur le schéma effectif, avec les noms qu'aura l'import.
//! - fn `confirmed_groups` — groupes confirmés de la proposition d'une table, avec le nom de leur table.
//! - fn `groups_of` — les tables de groupe d'une table déjà découpée dans le schéma, comme aperçu.
//! - fn `not_splittable` — raison pour laquelle une table du schéma effectif ne peut pas être découpée, s'il y en a une.
//! - fn `skip_cascade_names` — noms des vrais enfants retirés par cascade d'un `Skip` (#47),
//!   pour affichage (badges, récapitulatif) sans muter les schémas.
//! - fn `absorbed_names` — noms des tables de la Pass 1 absorbées par un parent (Unpivot, Jsonb, flatten, #130) :
//!   absentes du schéma dérivé sans être retirées par un `Skip`.
//! - fn `rederive` — recalcule, hors du rendu, le schéma montré à partir de la Pass 1 gardée en mémoire et du TOML du
//!   projet (#217 U2).
use json2sql::schema::grouping::auto::name_proposals;
use json2sql::schema::grouping::proposal::{DataStatus, Status, TableProposal};
use json2sql::schema::grouping::sample::StoredSample;
use json2sql::schema::grouping::suggest::MIN_TABLE_COLUMNS;
use json2sql::schema::naming::group_table_name;
use json2sql::schema::table_schema::{TableSchema, UserOverride};
use std::collections::{BTreeSet, HashMap, HashSet};

use dioxus::prelude::*;

use crate::state::{auto_steps, AppState};

/// Derive the schema shown again from the Pass 1 kept in memory and the TOML of the project, off the render: after a
/// Pass 1, a snapshot load or a change of the TOML (#217 U2). Nothing without a Pass 1. Returns why the TOML did not
/// apply, to show.
#[allow(clippy::future_not_send)] // Dioxus signals are not Send: the handlers run on the local executor
pub async fn rederive(mut state: Signal<AppState>) -> Option<String> {
    let (generation, pass1, pass1_stats, samples, toml, registry, (all_groups, steps)) = {
        let mut s = state.write();
        if s.schema.pass1_schemas.is_empty() {
            return None;
        }
        (
            s.schema.next_generation(),
            s.schema.pass1_schemas.clone(),
            s.schema.pass1_stats.clone(),
            s.schema.pass1_samples.clone(),
            s.project.toml_doc.clone(),
            crate::state::pass1_registry_config(s.project.disabled_strategies.clone()),
            (s.project.group_columns, auto_steps(&s.project)),
        )
    };
    let derived = tokio::task::spawn_blocking(move || {
        let layer = crate::state::Pass1Layer {
            schemas: &pass1,
            stats: &pass1_stats,
            samples: &samples,
        };
        crate::state::derive(&layer, &toml, &registry, all_groups, steps)
    })
    .await;
    match derived {
        Ok(derived) => state.write().schema.set_derived_for(generation, derived),
        Err(_) => Some(state.write().schema.recompute_failed(generation)),
    }
}

/// The schema imported: a copy of the derived schema, where the choices and the column groups of the TOML are already
/// applied (#217 U3), deduplicated defensively. The original slice is never mutated.
pub fn build_effective_schemas(schemas: &[TableSchema]) -> Vec<TableSchema> {
    let mut result = schemas.to_vec();
    // Defensive dedup: stale snapshots saved before the finalizer fix may contain
    // duplicate table names, which would cause add_constraints() to fail with 42P16.
    let mut seen = std::collections::HashSet::new();
    result.retain(|s| seen.insert(s.name.clone()));
    result
}

/// The tables the Strategy screen lists: the derived tables (a split table as the import will have it, without the
/// columns that moved, and its group tables, which the tree shows under it), then the tables of the Pass 1 a choice
/// of the TOML removes (Skip, cascade, absorbed by a Unpivot or Jsonb parent), still listed so that the user can come back
/// on a choice (#217 U3).
pub fn display_schemas(
    schemas: &[TableSchema],
    pass1: &[TableSchema],
    choices: &HashMap<String, UserOverride>,
) -> Vec<TableSchema> {
    let mut shown = build_effective_schemas(schemas);
    let removed: Vec<TableSchema> = removed_by_choices(pass1, &shown, choices)
        .into_iter()
        .cloned()
        .collect();
    shown.extend(removed);
    shown
}

/// The tables of the Pass 1 missing from `derived` because of a choice of the TOML, on themselves or on an ancestor.
/// The sibling fusion absorbs thousands of tables of the Pass 1 on its own (15 800 on OpenFoodFacts): they are left out.
fn removed_by_choices<'a>(
    pass1: &'a [TableSchema],
    derived: &[TableSchema],
    choices: &HashMap<String, UserOverride>,
) -> Vec<&'a TableSchema> {
    let kept: HashSet<&str> = derived.iter().map(|t| t.name.as_str()).collect();
    let parent: HashMap<&str, &str> = pass1
        .iter()
        .filter_map(|t| Some((t.name.as_str(), t.parent_table.as_deref()?)))
        .collect();
    let chosen = |table: &str| {
        let mut at = Some(table);
        // bounded walk up the parents: a name cycle cannot loop
        for _ in 0..=pass1.len() {
            let Some(name) = at else { return false };
            if choices.contains_key(name) {
                return true;
            }
            at = parent.get(name).copied();
        }
        false
    };
    pass1
        .iter()
        .filter(|t| !kept.contains(t.name.as_str()) && chosen(&t.name))
        .collect()
}

/// The tables split into column groups in the derived schema: the `groups` badge of the list.
pub fn grouped_tables(schemas: &[TableSchema]) -> BTreeSet<String> {
    schemas
        .iter()
        .filter(|t| !t.column_groups.is_empty())
        .map(|t| t.name.clone())
        .collect()
}

/// One group table of a preview.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewGroup {
    pub table: String,
    pub columns: Vec<String>,
    /// Columns left in the table that the data tie to this group: candidates to confirm, never moved (#91, T8).
    pub candidates: Vec<String>,
    /// The group fuses several families of names, which the data of Pass 1 confirmed (#91, T8).
    pub fused: bool,
}

/// What splitting a table into column groups would give.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupPreview {
    /// Each group table, with its columns and its candidates; `names_only` says why the data signals are off when they
    /// are (no Pass 1 sample, columns changed since Pass 1…): no fusion of families is then applied (#155).
    Groups {
        groups: Vec<PreviewGroup>,
        names_only: Option<String>,
    },
    /// Why the table gets no group.
    Unavailable(String),
}

/// The confirmed groups of a table's proposal, with the names their tables will have.
fn confirmed_groups(p: &TableProposal, table: &str) -> Vec<PreviewGroup> {
    p.groups
        .iter()
        .enumerate()
        .filter(|(_, g)| g.status == Status::Confirmed)
        .map(|(at, g)| PreviewGroup {
            table: group_table_name(table, &g.name),
            columns: g
                .columns
                .iter()
                .map(|&c| p.columns[c].name.clone())
                .collect(),
            candidates: p
                .attachments
                .iter()
                .filter(|a| a.group == at)
                .map(|a| p.columns[a.column].name.clone())
                .collect(),
            fused: g.families > 1,
        })
        .collect()
}

/// The column groups `table` gets: those of the derived schema when it is already split, else those its names would
/// give, with the names their tables would have.
pub fn group_preview(
    schemas: &[TableSchema],
    samples: &[StoredSample],
    table: &str,
) -> GroupPreview {
    let effective = build_effective_schemas(schemas);
    // a table already split (ticked, or groups of the TOML): its groups as the import will have them
    if let Some(groups) = groups_of(&effective, table) {
        return GroupPreview::Groups {
            groups,
            names_only: None,
        };
    }
    if let Some(why) = not_splittable(&effective, table) {
        return GroupPreview::Unavailable(why);
    }
    let proposals = match name_proposals(&effective, samples, |s| s.name == table) {
        Ok(proposals) => proposals,
        Err(e) => return GroupPreview::Unavailable(e.to_string()),
    };
    let Some(proposal) = proposals.iter().find(|p| p.table == table) else {
        return GroupPreview::Unavailable("the column names give no group".to_string());
    };
    let data_columns = effective
        .iter()
        .find(|s| s.name == table)
        .map_or(0, |t| t.data_columns().count());
    preview_of(proposal, table, data_columns)
}

/// The preview of the proposal of `table`, which has `data_columns` data columns: its confirmed groups, unless they
/// are none or would take every column.
fn preview_of(proposal: &TableProposal, table: &str, data_columns: usize) -> GroupPreview {
    let groups = confirmed_groups(proposal, table);
    let moved: usize = groups.iter().map(|g| g.columns.len()).sum();
    let names_only = signals_off(proposal);
    if groups.is_empty() {
        let why = names_only.map_or_else(String::new, |r| format!(" (no data signals: {r})"));
        GroupPreview::Unavailable(format!("the column names give no group{why}"))
    } else if moved == data_columns {
        GroupPreview::Unavailable(
            "every data column would leave the table: it is not split".to_string(),
        )
    } else {
        GroupPreview::Groups { groups, names_only }
    }
}

/// Why the data signals of a proposal are off, if they are: its groups then come from the names alone (#155).
fn signals_off(proposal: &TableProposal) -> Option<String> {
    match &proposal.data {
        DataStatus::Off(reason) => Some(reason.clone()),
        DataStatus::On { .. } => None,
    }
}

/// The group tables of `table` when the schema already splits it, as a preview.
fn groups_of(effective: &[TableSchema], table: &str) -> Option<Vec<PreviewGroup>> {
    let split = effective
        .iter()
        .find(|s| s.name == table && !s.column_groups.is_empty())?;
    Some(
        split
            .column_groups
            .iter()
            .filter_map(|g| effective.iter().find(|t| &t.name == g))
            .map(|g| PreviewGroup {
                table: g.name.clone(),
                columns: g.data_columns().map(|c| c.name.clone()).collect(),
                candidates: Vec::new(),
                fused: false,
            })
            .collect(),
    )
}

/// Why `table` of the effective schema cannot be split at all, if it cannot: skipped, a strategy other than
/// `Columns` or `AutoSplit`, too few data columns, already split or a group table.
fn not_splittable(effective: &[TableSchema], table: &str) -> Option<String> {
    let Some(target) = effective.iter().find(|s| s.name == table) else {
        return Some("the table is not imported: skipped, or absorbed by its parent".to_string());
    };
    if !target.takes_column_groups() {
        let strategy = format!("{:?}", *target.effective_strategy());
        let short = strategy.split(['(', ' ', '{']).next().unwrap_or_default();
        return Some(format!(
            "{short} strategy: only Columns and AutoSplit tables can be split"
        ));
    }
    let data_columns = target.data_columns().count();
    if data_columns < MIN_TABLE_COLUMNS {
        return Some(format!(
            "{data_columns} data columns: at least {MIN_TABLE_COLUMNS} data columns are needed"
        ));
    }
    let split = !target.column_groups.is_empty()
        || effective
            .iter()
            .any(|s| s.column_groups.iter().any(|g| g == table));
    split.then(|| "a group table: it is not split again".to_string())
}

/// Names of real children that will be removed by cascade from a `Skip` of the TOML on an
/// ancestor (direct root or its `AutoSplit` `_wide` companion) — never set by the user
/// directly. A pure query on the tables of the Pass 1 (`schemas`), which keeps them all.
pub fn skip_cascade_names(
    schemas: &[TableSchema],
    strategy_overrides: &HashMap<String, UserOverride>,
) -> HashSet<String> {
    let (_removed, warnings) =
        json2sql::schema::config::compute_skip_cascade(schemas, strategy_overrides);
    warnings
        .into_iter()
        .flat_map(|w| w.cascaded_children)
        .collect()
}

/// Names of the tables of the Pass 1 (`pass1`) that a parent absorbs (`Unpivot`, `Jsonb`, `flatten`, #130): gone from
/// the derived schema without a `Skip` of the TOML (`choices`) removing them. A pure query, like
/// [`skip_cascade_names`].
pub fn absorbed_names(
    pass1: &[TableSchema],
    derived: &[TableSchema],
    choices: &HashMap<String, UserOverride>,
) -> HashSet<String> {
    let (skipped, _) = json2sql::schema::config::compute_skip_cascade(pass1, choices);
    removed_by_choices(pass1, derived, choices)
        .into_iter()
        .filter(|t| !skipped.contains(&t.name))
        .map(|t| t.name.clone())
        .collect()
}

#[cfg(test)]
#[allow(clippy::too_many_lines)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn make_table(name: &str, parent: Option<&str>) -> TableSchema {
        let mut t = TableSchema::new(name.to_string(), vec![name.to_string()], 0);
        t.parent_table = parent.map(str::to_string);
        t
    }

    /// `schemas` with the TOML choices applied, as `derive` gives them (#217 U3).
    fn with_choices(
        schemas: &[TableSchema],
        choices: &HashMap<String, UserOverride>,
    ) -> Vec<TableSchema> {
        let mut derived = schemas.to_vec();
        json2sql::schema::config::apply_user_overrides(&mut derived, choices);
        derived
    }

    #[test]
    fn the_effective_schema_is_a_copy_of_the_derived_one() {
        let schemas = vec![make_table("x", None), make_table("y", None)];
        let result = build_effective_schemas(&schemas);
        assert_eq!(names(&result), ["x", "y"]);
    }

    #[test]
    fn duplicate_names_in_input_are_deduped() {
        let schemas = vec![
            make_table("a", None),
            make_table("a", None),
            make_table("b", None),
        ];
        let result = build_effective_schemas(&schemas);
        assert_eq!(names(&result), ["a", "b"]);
    }

    /// A root table `name` with six `kiwi_*`, six `zulu_*` and twelve unrelated columns: two groups by the names.
    fn wide_table(name: &str) -> TableSchema {
        use json2sql::schema::table_schema::ColumnSchema;
        use json2sql::schema::type_tracker::PgType;
        let mut t = make_table(name, None);
        t.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        let others = [
            "quartz", "bamboo", "violin", "ember", "glacier", "harbor", "lantern", "meadow",
            "oyster", "pebble", "saddle", "thimble",
        ];
        let names = ('a'..='f')
            .flat_map(|c| [format!("kiwi_{c}"), format!("zulu_{c}")])
            .chain(others.iter().map(|n| (*n).to_string()));
        t.columns.extend(names.map(|n| ColumnSchema {
            name: n.clone(),
            original_name: n,
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        }));
        t.row_count = 10;
        t
    }

    fn ticked(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|n| (*n).to_string()).collect()
    }

    fn names(schemas: &[TableSchema]) -> Vec<&str> {
        schemas.iter().map(|s| s.name.as_str()).collect()
    }

    /// `schemas` once the automatic groups of `ticked` are applied, as `derive` gives them (#217 U3).
    fn with_groups(schemas: &[TableSchema], ticked: &[&str]) -> Vec<TableSchema> {
        let mut derived = schemas.to_vec();
        json2sql::schema::grouping::auto::apply_name_groups(&mut derived, &[], |t| {
            ticked.contains(&t.name.as_str())
        })
        .expect("no table of over 2000 columns");
        derived
    }

    #[test]
    fn the_strategy_screen_lists_the_derived_tables_with_their_groups() {
        let schemas = vec![wide_table("a"), wide_table("b")];
        let derived = with_groups(&schemas, &["a"]);
        let shown = display_schemas(&derived, &schemas, &HashMap::new());
        assert_eq!(names(&shown), ["a", "a_kiwi", "a_zulu", "b"]);
        let kept: Vec<&str> = shown[0].data_columns().map(|c| c.name.as_str()).collect();
        assert!(
            !kept.contains(&"kiwi_a") && kept.contains(&"quartz"),
            "a split table shows the columns it keeps: {kept:?}"
        );
        assert_eq!(grouped_tables(&derived), ticked(&["a"]));
        assert_eq!(
            names(&display_schemas(&schemas, &schemas, &HashMap::new())),
            ["a", "b"]
        );
    }

    /// #217 U3: a table the TOML removes (Skip, or absorbed by its parent) stays listed, after the others, so that the
    /// user can come back on the choice.
    #[test]
    fn the_tables_the_toml_removes_stay_listed_at_the_end() {
        let pass1 = vec![
            make_table("a", None),
            make_table("a_child", Some("a")),
            make_table("b", None),
        ];
        let choices = HashMap::from([("a".to_string(), UserOverride::Skip)]);
        let derived = with_choices(&pass1, &choices);
        assert_eq!(names(&derived), ["b"]);
        let shown = display_schemas(&derived, &pass1, &choices);
        assert_eq!(names(&shown), ["b", "a", "a_child"]);
    }

    #[test]
    fn the_preview_lists_the_group_tables_or_says_why_there_are_none() {
        let schemas = vec![wide_table("a"), make_table("small", None)];
        match group_preview(&schemas, &[], "a") {
            GroupPreview::Groups { groups, names_only } => {
                // #155: without a Pass 1 sample, the preview says the groups come from the names alone
                assert!(
                    names_only
                        .as_deref()
                        .is_some_and(|r| r.contains("no Pass 1 sample")),
                    "{names_only:?}"
                );
                let tables: Vec<&str> = groups.iter().map(|g| g.table.as_str()).collect();
                assert_eq!(tables, ["a_kiwi", "a_zulu"]);
                assert_eq!(groups[0].columns.len(), 6);
                assert_eq!(
                    groups[0].candidates.len(),
                    0,
                    "no data signal, no candidate"
                );
                assert!(!groups[0].fused, "one family of names");
            }
            GroupPreview::Unavailable(why) => panic!("{why}"),
        }
        let why = |table: &str, overrides: &HashMap<String, UserOverride>| match group_preview(
            &with_choices(&schemas, overrides),
            &[],
            table,
        ) {
            GroupPreview::Unavailable(why) => why,
            GroupPreview::Groups { groups, .. } => panic!("{groups:?}"),
        };
        assert!(why("small", &HashMap::new()).contains("20 data columns"));
        assert!(why(
            "a",
            &HashMap::from([("a".to_string(), UserOverride::Jsonb)])
        )
        .contains("Jsonb"));
        assert!(
            why("a", &HashMap::from([("a".to_string(), UserOverride::Skip)])).contains("skipped")
        );
    }

    /// #217 U3: a table already split in the derived schema shows the groups the import will have.
    #[test]
    fn the_preview_of_a_split_table_shows_its_groups() {
        let derived = with_groups(&[wide_table("a")], &["a"]);
        match group_preview(&derived, &[], "a") {
            GroupPreview::Groups { groups, .. } => {
                let tables: Vec<&str> = groups.iter().map(|g| g.table.as_str()).collect();
                assert_eq!(tables, ["a_kiwi", "a_zulu"]);
            }
            GroupPreview::Unavailable(why) => panic!("{why}"),
        }
    }

    /// #217: the sibling fusion absorbs thousands of tables of the Pass 1 on its own (15 800 on OpenFoodFacts): absent
    /// from the derived schema without any choice, they are not listed; only a table a choice of the TOML removes
    /// (itself or an ancestor) is.
    #[test]
    fn a_table_the_fusion_absorbs_is_not_listed() {
        let pass1 = vec![
            make_table("a", None),
            make_table("a_child", Some("a")),
            make_table("b", None),
            make_table("b_42", Some("b")),
        ];
        // the fusion absorbed b_42 (gone from the derived schema), the TOML skips a
        let choices = HashMap::from([("a".to_string(), UserOverride::Skip)]);
        let derived = vec![make_table("b", None)];
        let shown = display_schemas(&derived, &pass1, &choices);
        assert_eq!(names(&shown), ["b", "a", "a_child"]);
        assert!(absorbed_names(&pass1, &derived, &choices).is_empty());
    }

    #[test]
    fn skip_cascade_names_reports_real_child_without_mutating_input() {
        let parent = make_table("parent", None);
        let child = make_table("child", Some("parent"));
        let schemas = vec![parent, child];
        let mut overrides = HashMap::new();
        overrides.insert("parent".to_string(), UserOverride::Skip);

        let names = skip_cascade_names(&schemas, &overrides);

        assert_eq!(
            names,
            std::collections::HashSet::from(["child".to_string()])
        );
        assert_eq!(
            schemas.len(),
            2,
            "schemas must not be mutated by a display-only query"
        );
    }

    #[test]
    fn skip_cascade_names_empty_when_no_real_children() {
        let schemas = vec![make_table("a", None), make_table("b", None)];
        let mut overrides = HashMap::new();
        overrides.insert("a".to_string(), UserOverride::Skip);

        let names = skip_cascade_names(&schemas, &overrides);

        assert!(
            names.is_empty(),
            "a plain Skip with no real children cascades nothing"
        );
    }

    /// #130: the children of a Jsonb parent are absorbed; those of a Skip-ed table are not (they are cascaded).
    #[test]
    fn absorbed_names_lists_children_of_a_jsonb_parent_only() {
        let schemas = vec![
            make_table("a", None),
            make_table("a_child", Some("a")),
            make_table("b", None),
            make_table("b_child", Some("b")),
        ];
        let overrides = HashMap::from([
            ("a".to_string(), UserOverride::Jsonb),
            ("b".to_string(), UserOverride::Skip),
        ]);

        let names = absorbed_names(&schemas, &with_choices(&schemas, &overrides), &overrides);

        assert_eq!(names, HashSet::from(["a_child".to_string()]));
    }
}
