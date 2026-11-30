//! La grille de suffixes d'une table dans l'écran Strategy (#199, point 1) : son état (appliquée seule, fixée dans le
//! TOML, proposée, aucune), les colonnes de sa table `_pivot`, les suffixes écartés, et la saisie des suffixes, écrite
//! dans le TOML du projet (`suffix_columns`).
//!
//! Fonctions :
//! - struct `GridView` — ce que la section montre d'une grille : son état, ses suffixes, les suffixes écartés, les préfixes d'une grille à l'envers.
//! - fn `grid_view` — l'état de la grille d'une table, d'après le TOML, la décision du dernier recalcul et le réglage de Setup.
//! - fn `not_applied` — pourquoi une grille trouvée n'est pas appliquée : réglage de Setup, pas de signaux, règles de la grille automatique.
//! - fn `parse_suffixes` — les suffixes d'une saisie, séparés par des virgules ou des espaces.
//! - fn `SuffixGridSection` — la section du panneau de droite : état, colonnes `_pivot`, saisie et boutons Apply / Keep as columns / Automatic.
#![allow(clippy::disallowed_methods)] // rsx! expands to unwraps, as in the other screens

use dioxus::prelude::*;
use json2sql::schema::grouping::proposal::DataStatus;
use json2sql::schema::grouping::suffixes::CheckedGrid;
use json2sql::schema::table_schema::InferredStrategy;

use crate::state::AppState;

/// What the section shows of the grid of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GridView {
    /// One sentence: where the grid comes from, or why it is not applied.
    pub status: String,
    /// The suffixes of the grid: those of the TOML, else those found.
    pub suffixes: Vec<String>,
    /// Suffixes never filled together with the others: left out of the grid (#199).
    pub alternatives: Vec<String>,
    /// Prefixes of a grid upside down, proposed as `prefix_columns` (written by hand in the TOML).
    pub prefixes: Vec<String>,
}

/// The state of a table whose TOML says `suffix_columns = []`.
const KEPT: &str =
    "Kept in columns: suffix_columns = [] in the TOML, even if the sample confirms a grid.";

/// The state of the grid of a table: `in_toml` is its `suffix_columns` (`[]`: kept in columns), `decided` the decision
/// of the last derive, `grids_on` the Setup switch. `None` when there is nothing to show.
#[must_use]
pub fn grid_view(
    in_toml: Option<&[String]>,
    decided: Option<&(CheckedGrid, DataStatus)>,
    grids_on: bool,
) -> Option<GridView> {
    let found = decided.map(|(grid, _)| grid);
    let status = match (in_toml, decided) {
        (Some([]), _) => KEPT.to_string(),
        (Some(_), _) => "Set in the TOML (suffix_columns): one _pivot row per name.".to_string(),
        (None, Some((grid, _))) if grid.applies => {
            "Applied automatically: the Pass 1 sample confirms it.".to_string()
        }
        (None, Some((grid, data))) if !grid.aspects.is_empty() => {
            format!("Proposed, not applied: {}.", not_applied(data, grids_on))
        }
        (None, Some((grid, _))) if !grid.prefixes.is_empty() || !grid.alternatives.is_empty() => {
            "No grid applied.".to_string()
        }
        _ => return None,
    };
    let suffixes = match in_toml {
        Some(list) if !list.is_empty() => list.to_vec(),
        _ => found.map_or_default(|g| g.aspects.clone()),
    };
    Some(GridView {
        status,
        suffixes,
        alternatives: found.map_or_default(|g| g.alternatives.clone()),
        prefixes: found.map_or_default(|g| g.prefixes.clone()),
    })
}

/// Why a grid found is not applied: the Setup switch, no data signals, or the rules of the automatic grid.
fn not_applied(data: &DataStatus, grids_on: bool) -> String {
    match data {
        _ if !grids_on => "the suffix grids are off in Setup".to_string(),
        DataStatus::Off(reason) => format!("no data signals ({reason})"),
        DataStatus::On { .. } => {
            "not confirmed by the sample, or it would leave a wide table".to_string()
        }
    }
}

/// The suffixes typed in the field, separated by commas or spaces; the TOML adds the `_` they lack.
#[must_use]
pub fn parse_suffixes(text: &str) -> Vec<String> {
    text.split(|c: char| c == ',' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// The suffix grid of `table` in the right panel of the Strategy screen (#199): its state, the columns of its
/// `_pivot`, the suffixes left out, and the suffixes to type, written in the TOML of the project.
#[component]
#[allow(clippy::too_many_lines)] // one rsx! tree: state, columns, field and three buttons
pub fn SuffixGridSection(state: Signal<AppState>, table: String) -> Element {
    let (in_toml, decided, grids_on, pivot) = {
        let s = state.read();
        let pivot: Option<Vec<String>> = s
            .schema
            .schemas
            .iter()
            .find(|t| {
                matches!(t.inferred_strategy, InferredStrategy::StructuredPivot(_))
                    && t.parent_table.as_deref() == Some(table.as_str())
            })
            .map(|t| t.data_columns().map(|c| c.name.clone()).collect());
        (
            crate::state::toml_grid(&s.project.toml_doc, &table),
            s.schema.grids.get(&table).cloned(),
            s.project.suffix_grids,
            pivot,
        )
    };
    let view = grid_view(in_toml.as_deref(), decided.as_ref(), grids_on);
    let mut draft = use_signal(|| view.as_ref().map_or_default(|v| v.suffixes.join(", ")));
    let Some(view) = view else {
        return rsx! {};
    };
    let name = table.clone();
    let set = move |suffixes: Option<Vec<String>>| {
        super::strategy::edit_toml(state, std::slice::from_ref(&name), move |doc, t, _| {
            crate::state::set_table_grid(doc, t, suffixes.as_deref());
        });
    };
    let (apply, keep, automatic) = (set.clone(), set.clone(), set);
    let typed = parse_suffixes(&draft.read());
    let can_apply = !typed.is_empty();
    let has_key = in_toml.is_some();
    let (alternatives, prefixes) = (view.alternatives.join(", "), view.prefixes.join(", "));
    rsx! {
        div { style: "margin-top:16px;padding-top:12px;border-top:1px solid var(--bd);",
            div { style: "font-size:var(--fs-sm);margin-bottom:4px;",
                span { "Suffix grid" }
                span { style: "color:var(--fg-3);font-size:var(--fs-xs);margin-left:6px;", "(suffix_columns)" }
            }
            p { style: "font-size:var(--fs-xs);color:var(--fg-3);margin:4px 0 8px;line-height:1.5;", "{view.status}" }
            if let Some(columns) = pivot.as_ref() {
                div { style: "font-size:var(--fs-xs);color:var(--fg-4);line-height:1.4;margin-bottom:6px;",
                    span { style: "font-family:'JetBrains Mono',monospace;color:var(--fg-2);", "{table}_pivot" }
                    " : {columns.join(\", \")}"
                }
            }
            if !alternatives.is_empty() {
                p {
                    style: "font-size:var(--fs-xs);color:var(--fg-4);font-style:italic;line-height:1.4;",
                    title: "never filled together with the others: they stay in the key/value table",
                    "Left out, never filled together: {alternatives}"
                }
            }
            if !prefixes.is_empty() {
                p { style: "font-size:var(--fs-xs);color:var(--fg-4);font-style:italic;line-height:1.4;",
                    "Grid upside down, to set by hand in the TOML: prefix_columns = {prefixes}"
                }
            }
            input {
                r#type: "text",
                value: "{draft}",
                placeholder: "_100g, _unit, _serving",
                style: "width:100%;font-family:'JetBrains Mono',monospace;font-size:var(--fs-xs);margin:6px 0;",
                oninput: move |e: Event<FormData>| draft.set(e.value()),
            }
            div { style: "display:flex;gap:6px;flex-wrap:wrap;",
                button {
                    class: "btn",
                    disabled: !can_apply,
                    title: "write these suffixes in the TOML (suffix_columns)",
                    onclick: move |_| apply(Some(parse_suffixes(&draft.read()))),
                    "Apply"
                }
                button {
                    class: "btn",
                    title: "suffix_columns = []: no grid for this table, even a confirmed one",
                    onclick: move |_| keep(Some(Vec::new())),
                    "Keep as columns"
                }
                button {
                    class: "btn",
                    disabled: !has_key,
                    title: "remove suffix_columns from the TOML: the grid is decided automatically",
                    onclick: move |_| automatic(None),
                    "Automatic"
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;

    fn decided(aspects: &[&str], applies: bool, data: DataStatus) -> (CheckedGrid, DataStatus) {
        let grid = CheckedGrid {
            aspects: aspects.iter().map(|s| (*s).to_string()).collect(),
            applies,
            ..CheckedGrid::default()
        };
        (grid, data)
    }

    fn on() -> DataStatus {
        DataStatus::On {
            rows: 10,
            informative: 3,
        }
    }

    #[test]
    fn the_toml_wins_and_an_empty_list_keeps_the_columns() {
        let found = decided(&["_100g", "_unit"], true, on());
        let kept = grid_view(Some(&[]), Some(&found), true).unwrap();
        assert!(
            kept.status.starts_with("Kept in columns"),
            "{}",
            kept.status
        );
        let set = grid_view(Some(&["_x".to_string()]), Some(&found), true).unwrap();
        assert!(set.status.starts_with("Set in the TOML"));
        assert_eq!(set.suffixes, ["_x"]);
    }

    #[test]
    fn a_confirmed_grid_is_applied_and_an_unconfirmed_one_says_why() {
        let applied = grid_view(None, Some(&decided(&["_a", "_b"], true, on())), true).unwrap();
        assert!(applied.status.starts_with("Applied automatically"));
        let off = grid_view(None, Some(&decided(&["_a", "_b"], false, on())), false).unwrap();
        assert!(off.status.contains("off in Setup"), "{}", off.status);
        let names = DataStatus::Off("an older snapshot".to_string());
        let names_only =
            grid_view(None, Some(&decided(&["_a", "_b"], false, names)), true).unwrap();
        assert!(
            names_only.status.contains("an older snapshot"),
            "{}",
            names_only.status
        );
    }

    #[test]
    fn no_grid_shows_nothing() {
        assert_eq!(grid_view(None, None, true), None);
        assert_eq!(
            grid_view(None, Some(&decided(&[], false, on())), true),
            None
        );
    }

    #[test]
    fn the_typed_suffixes_split_on_commas_and_spaces() {
        assert_eq!(
            parse_suffixes(" _100g, unit  _serving,,"),
            ["_100g", "unit", "_serving"]
        );
    }
}
