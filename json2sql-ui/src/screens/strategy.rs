//! Screen 3 — Strategy Editor
//!
//! Three-pane split layout (left 320px · center fluid · right 340px):
//!   left   — flat sortable table list with badges + filter
//!   center — column detail (single) or selection summary (multi)
//!   right  — strategy configurator (single) or bulk apply (multi)
//!
//! Fonctions :
//! - struct `JaccardDisplay` — données d'affichage de similarité Jaccard (panneau multi-sélection)
//! - fn `compute_jaccard_display` — calcule les infos d'affichage Jaccard pour une sélection de tables
//! - fn `choose` — écrit le choix de tables dans le TOML du projet (ou le retire), puis relance le recalcul (#217 U3)
//! - fn `choose_groups` — coche ou décoche les groupes de colonnes de tables dans le TOML, puis relance le recalcul
//! - enum `Locked` — table listée que le TOML ne règle pas : table de groupe, table d'une liste numérotée (#264) ou compagnon du découpage
//! - fn `locked` — pourquoi le TOML ne peut pas régler une table listée (table de groupe, table de lignes, compagnon du découpage)
//! - fn `save_project_ui` — boutons Save / Save as… : le TOML ouvert, un nouveau dossier projet, ou une variante
//! - fn `pick_save_target` — le TOML que choisit le dialogue : une variante, ou un nouveau dossier projet
//! - fn `save_dialog` — titre, dossier et nom proposés par le dialogue d'enregistrement
//! - fn `save_to` — enregistre le projet : le TOML, et `pass1.json` seulement s'il ne contient pas déjà cette Pass 1
//! - fn `edit_toml` — applique une modification au TOML pour des tables de la Pass 1, puis relance le recalcul
//! - fn `StrategyScreen` — composant unique : liste triable/filtrable, détail colonnes ou résumé de sélection multiple, configurateur de stratégie (single) ou application en masse (multi), export du schéma via `pick_save_file`
#![allow(clippy::disallowed_methods, clippy::derive_partial_eq_without_eq)]

use dioxus::prelude::*;

use dioxus::prelude::Modifiers;
use json2sql::schema::table_schema::{InferredStrategy, TableSchema, UserOverride};

use crate::screens::table_list::TableListPanel;
use crate::screens::{
    build_table_rows, display_schemas, group_preview, pick_save_file, strategy_badge,
    strategy_label, user_override_badge, GroupPreview, PickResult, PreviewGroup, TableRowsCtx,
};
use crate::state::select_children_visible;
use crate::state::{AppScreen, AppState};

// ---------------------------------------------------------------------------
// Jaccard display info (multi-select panel)
// ---------------------------------------------------------------------------

/// Display data for the Jaccard similarity section in the Strategy right panel.
pub struct JaccardDisplay {
    /// Minimum pairwise Jaccard score across all selected table pairs.
    pub score: f64,
    /// Number of data-column names present in ALL selected tables (intersection).
    pub common: usize,
    /// Total distinct data-column names across all selected tables (union).
    pub union_count: usize,
}

impl JaccardDisplay {
    /// Fewer than 2 tables selected: nothing to compare.
    const NO_PAIR: Self = Self {
        score: 1.0,
        common: 0,
        union_count: 0,
    };
}

/// Compute Jaccard display info for the given selection.
/// Returns defaults (score=1.0, empty counts) when fewer than 2 tables are selected.
pub fn compute_jaccard_display(schemas: &[TableSchema], indices: &[usize]) -> JaccardDisplay {
    use json2sql::schema::cascading::scoring::pairwise_jaccard_min;
    use std::collections::HashSet as HS;

    // a selection can still hold the index of a group table that is no longer listed (#91)
    let indices: Vec<usize> = indices
        .iter()
        .copied()
        .filter(|&i| i < schemas.len())
        .collect();
    if indices.len() < 2 {
        return JaccardDisplay::NO_PAIR;
    }

    // Column name sets (data columns only).
    let col_sets: Vec<HS<&str>> = indices
        .iter()
        .map(|&i| {
            schemas[i]
                .data_columns()
                .map(|c| c.original_name.as_str())
                .collect()
        })
        .collect();
    let union_cols: HS<&str> = col_sets.iter().flatten().copied().collect();
    // at least 2 tables here, so `col_sets` is never empty
    let common = union_cols
        .iter()
        .filter(|&&c| col_sets.iter().all(|s| s.contains(c)))
        .count();
    JaccardDisplay {
        score: pairwise_jaccard_min(schemas, &indices),
        common,
        union_count: union_cols.len(),
    }
}

/// Columns the detail pane shows at most: a table a Skip removes is listed as the Pass 1 has it, before the split,
/// with up to 81 622 columns on `OpenFoodFacts` (#217).
const SHOWN_COLUMNS: usize = 500;

/// A table listed that the TOML cannot set, since the Pass 1 does not have it (#217).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Locked {
    /// A group table, set from its parent (Column groups).
    Group,
    /// A table the split makes from its parent (`_wide` companion).
    Split,
    /// The table of rows of a numbered list (#264), set from Setup (Numbered unpivots) or `numbered_unpivot` in its parent's
    /// section.
    Numbered,
}

/// Why `table` cannot be set: `None` for a table of the Pass 1, removed ones included (to come back on a Skip).
fn locked(table: &str, pass1: &[TableSchema], derived: &[TableSchema]) -> Option<Locked> {
    if pass1.iter().any(|t| t.name == table) {
        return None;
    }
    if derived
        .iter()
        .any(|t| t.column_groups.iter().any(|g| g == table))
    {
        Some(Locked::Group)
    } else if derived
        .iter()
        .any(|t| t.numbered_unpivots.iter().any(|l| l == table))
    {
        Some(Locked::Numbered)
    } else {
        Some(Locked::Split)
    }
}

/// The Save buttons (#217): the TOML open, or a dialog (a new project folder, a variant with `variant`), then the save.
/// `None`: the dialog was cancelled. `Ok`: the name of the file written.
#[allow(clippy::future_not_send)] // Dioxus signals are not Send: the handlers run on the local executor
async fn save_project_ui(state: Signal<AppState>, variant: bool) -> Option<Result<String, String>> {
    let (open, source) = {
        let s = state.read();
        (
            s.project.schema_config.clone(),
            s.project.source_file.clone(),
        )
    };
    let target = match open {
        Some(toml) if !variant => toml,
        _ => match pick_save_target(open.as_deref(), source.as_deref()).await? {
            Ok(toml) => toml,
            Err(e) => return Some(Err(e)),
        },
    };
    Some(save_to(state, target).await)
}

/// The TOML the save dialog picks: a variant next to the TOML `open`, or without one a new project folder, named after
/// the `source` file. `None`: cancelled.
async fn pick_save_target(
    open: Option<&std::path::Path>,
    source: Option<&std::path::Path>,
) -> Option<Result<std::path::PathBuf, String>> {
    let (title, folder, name) = save_dialog(open, source);
    let PickResult::Selected(chosen) = pick_save_file(title, folder, &name).await else {
        return None;
    };
    Some(if open.is_some() {
        Ok(chosen)
    } else {
        crate::state::new_project_toml(&chosen)
    })
}

/// Title, folder and file name of the save dialog: next to the TOML `open` (`off-2.toml`), or a project named after the
/// `source` file (`openfoodfacts-products.toml`, in its folder).
#[allow(clippy::option_if_let_else)] // two cases of a dialog: a match reads better than map_or_else
fn save_dialog<'a>(
    open: Option<&'a std::path::Path>,
    source: Option<&'a std::path::Path>,
) -> (&'static str, Option<&'a std::path::Path>, String) {
    let stem = |p: &std::path::Path| {
        p.file_stem()
            .and_then(|n| n.to_str())
            .unwrap_or("json2sql")
            .to_string()
    };
    match open {
        Some(toml) => (
            "Save the strategies as",
            toml.parent(),
            format!("{}-2.toml", stem(toml)),
        ),
        None => (
            "New project (a folder of this name is created)",
            source.and_then(std::path::Path::parent),
            format!(
                "{}.toml",
                source.map_or_else(|| "json2sql".to_string(), stem)
            ),
        ),
    }
}

/// Save the project at `target`: its TOML, and `pass1.json` only when the file of the project does not hold this Pass 1
/// yet (#217). Returns the name of the TOML written.
#[allow(clippy::future_not_send)] // Dioxus signals are not Send: the handlers run on the local executor
async fn save_to(
    mut state: Signal<AppState>,
    target: std::path::PathBuf,
) -> Result<String, String> {
    let (doc, pass1) = {
        let s = state.read();
        let doc = s.project.toml_doc.clone();
        let file = crate::state::project_pass1_path(&target, &doc)?;
        let held = s.schema.pass1_file.as_deref() == Some(file.as_path()) && file.exists();
        (doc, (!held).then(|| (file, s.pass1_snapshot())))
    };
    let path = target.clone();
    let (doc, pass1) = tokio::task::spawn_blocking(move || {
        crate::state::save_project(&path, &doc, pass1.as_ref().map(|(_, snapshot)| snapshot))
            .map(|doc| (doc, pass1.map(|(file, _)| file)))
    })
    .await
    .map_err(|e| format!("Save failed: {e}"))??;
    let name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    state.write().project_saved(target, doc, pass1);
    crate::config::try_save(&state.read().project);
    Ok(name)
}

// ---------------------------------------------------------------------------
// Component
// ---------------------------------------------------------------------------

#[allow(clippy::derive_partial_eq_without_eq)]
/// Write the choice of `tables` in the TOML of the project (`None`: Reset), then derive the schema again (#217 U3).
fn choose(state: Signal<AppState>, tables: &[String], strategy: Option<&'static str>) {
    edit_toml(state, tables, |doc, table, _| {
        crate::state::set_table_strategy(doc, table, strategy);
    });
}

/// Tick (`on`) or untick the column groups of `tables` in the TOML of the project, then derive the schema again
/// (#217 U3).
fn choose_groups(state: Signal<AppState>, tables: &[String], on: bool) {
    edit_toml(state, tables, |doc, table, all| {
        crate::state::set_table_groups(doc, table, on, all);
    });
}

/// Apply `edit` to the TOML of the project for each of `tables` (with the Setup switch of the column groups), then
/// derive the schema again, off the render. The tables the TOML cannot set (a companion the split makes, a group table)
/// are left out.
pub fn edit_toml(
    mut state: Signal<AppState>,
    tables: &[String],
    edit: impl Fn(&mut toml_edit::Document, &str, bool),
) {
    {
        let mut guard = state.write();
        let s = &mut *guard;
        for table in tables {
            if s.schema.pass1_schemas.iter().any(|t| &t.name == table) {
                edit(&mut s.project.toml_doc, table, s.project.group_columns);
                s.project.toml_dirty = true;
            }
        }
    }
    spawn(async move {
        if let Some(e) = crate::screens::rederive(state).await {
            eprintln!("json2sql-ui: the TOML does not apply: {e}");
        }
    });
}

#[component]
pub fn StrategyScreen(mut state: Signal<AppState>) -> Element {
    let mut left_collapsed: Signal<bool> = use_signal(|| false);
    let mut right_collapsed: Signal<bool> = use_signal(|| false);
    let mut filter_text: Signal<String> = use_signal(String::new);
    let mut warn_only: Signal<bool> = use_signal(|| false);
    let mut modified_only: Signal<bool> = use_signal(|| false);
    let mut save_feedback: Signal<Option<Result<String, String>>> = use_signal(|| None);
    let mut picking_save: Signal<bool> = use_signal(|| false);
    let mut banner_dismissed: Signal<bool> = use_signal(|| false);
    let mut cfg_banner_dismissed: Signal<bool> = use_signal(|| false);
    let mut anchor: Signal<String> = use_signal(String::new);

    // ── Derived snapshot ──────────────────────────────────────────────────
    // The derived tables, their group tables shown read-only under them (#91), then the tables of the Pass 1 the TOML
    // removes. The choices and the groups are keys of the TOML (#217 U3).
    let originals = state.read().schema.schemas.clone();
    let overrides_snap = crate::state::toml_strategies(&state.read().project.toml_doc);
    let grouped = crate::screens::grouped_tables(&originals);
    // The Pass 1 is read in place, never copied: on OpenFoodFacts it holds 15 900 tables (#217).
    let (schemas, absorbed_names, cascaded_names) = {
        let s = state.read();
        let pass1 = &s.schema.pass1_schemas;
        (
            display_schemas(&originals, pass1, &overrides_snap),
            // Children absorbed by a Unpivot/Jsonb parent: not imported, badged "merged" (#130).
            crate::screens::absorbed_names(pass1, &originals, &overrides_snap),
            // Real children that a Skip of the TOML elsewhere removes by cascade (#47), on the Pass 1, which keeps
            // them all.
            crate::screens::skip_cascade_names(pass1, &overrides_snap),
        )
    };
    let overflow_warnings = state.read().schema.overflow_warnings.clone();
    let config_warnings = state.read().schema.config_warnings.clone();
    let source_warning = state.read().schema.source_warning.clone();
    let snapshot_warning = state.read().schema.snapshot_warning.clone();
    // The selection is kept by name (#217 U2): its positions in the list shown; a group table no longer listed (column
    // groups unticked) drops out (#91).
    let selected_indices = state.read().schema.selected_positions(&schemas);
    let shown_names: Vec<String> = schemas.iter().map(|t| t.name.clone()).collect();

    let overflow_names: std::collections::HashSet<String> = overflow_warnings
        .iter()
        .map(|w| w.table_name.clone())
        .collect();

    let tables_count = schemas.len();
    let recomputing = state.read().schema.recomputing();
    let columns_count: usize = schemas.iter().map(|s| s.columns.len()).sum();
    let overflow_count = overflow_warnings.len();

    if schemas.is_empty() {
        return rsx! {
            div { style: "display:flex;align-items:center;justify-content:center;height:100vh;background:var(--bg);",
                p { style: "color:var(--fg-3);", "No schema loaded." }
            }
        };
    }

    let idx = state.read().schema.last_position(&schemas);
    let selected_table = &schemas[idx];
    let eff_strategy = selected_table.effective_strategy();
    let inferred_strategy = &*eff_strategy;
    let current_override: Option<&UserOverride> = overrides_snap.get(&selected_table.name);
    let sel_name = selected_table.name.clone();

    let is_multi = selected_indices.len() > 1;
    let hidden_columns = selected_table.columns.len().saturating_sub(SHOWN_COLUMNS);
    let selection_count = selected_indices.len();

    // Column groups of the selected table (#91): what the switch would split, or why it cannot.
    let groups_on = grouped.contains(&selected_table.name);
    let (preview_groups, preview_note): (Vec<PreviewGroup>, String) = match group_preview(
        &originals,
        &state.read().schema.pass1_samples,
        &selected_table.name,
    ) {
        GroupPreview::Groups { groups, names_only } => (
            groups,
            names_only.map_or_else(String::new, |why| {
                format!("Grouped by the column names only, no fusion of families: no data signals ({why}).")
            }),
        ),
        GroupPreview::Unavailable(why) if groups_on => {
            (Vec::new(), format!("No group will be made: {why}."))
        }
        GroupPreview::Unavailable(why) => (Vec::new(), format!("Not available: {why}.")),
    };
    let groups_available = !preview_groups.is_empty();
    // The tables removed by a choice come after the derived ones: they keep their buttons, to come back (#217).
    let lock = locked(&sel_name, &state.read().schema.pass1_schemas, &originals);
    let is_group_row = lock == Some(Locked::Group);
    let is_split_row = lock == Some(Locked::Split);
    let is_ranked_row = lock == Some(Locked::Numbered);
    let group_parent = selected_table.parent_table.clone().unwrap_or_default();

    // Jaccard info + derived display strings — computed only when multi-select is active.
    let jaccard = if is_multi {
        let idx_vec: Vec<usize> = selected_indices.iter().copied().collect();
        compute_jaccard_display(&schemas, &idx_vec)
    } else {
        JaccardDisplay {
            score: 1.0,
            common: 0,
            union_count: 0,
        }
    };
    let jaccard_score_pct = format!("{:.0}%", jaccard.score * 100.0);
    let jaccard_ratio_txt = if jaccard.union_count == 0 {
        "no data cols".to_string()
    } else {
        format!("{} / {} cols", jaccard.common, jaccard.union_count)
    };
    let (jaccard_color, jaccard_label) = if jaccard.score >= 0.7 {
        ("var(--success)", "High similarity")
    } else if jaccard.score >= 0.5 {
        ("var(--warning)", "Medium similarity")
    } else {
        ("var(--danger)", "Low similarity")
    };

    // Table list — filtered
    let filter = filter_text.read().to_lowercase();
    let show_warn = *warn_only.read();
    let show_modified = *modified_only.read();

    // Pre-compute rows and visible index list so the Shift+click handler can capture it.
    let anomaly_counts = state
        .read()
        .import
        .pass2_progress
        .anomaly_counts_per_table
        .clone();
    let table_rows = build_table_rows(
        &schemas,
        &TableRowsCtx {
            overrides: &overrides_snap,
            overflow_names: &overflow_names,
            selected_indices: &selected_indices,
            absorbed_names: &absorbed_names,
            cascaded_names: &cascaded_names,
            filter: &filter,
            show_warn_only: show_warn,
            anomaly_counts: &anomaly_counts,
            grouped: &grouped,
            show_modified_only: show_modified,
        },
    );
    let visible_indices: Vec<usize> = table_rows
        .iter()
        .filter(|r| r.visible)
        .map(|r| r.index)
        .collect();
    // the visible rows by name, in the order shown: what the selection handlers work on (#217 U2)
    let visible_names: Vec<String> = visible_indices
        .iter()
        .map(|&i| shown_names[i].clone())
        .collect();
    let vi_all = visible_names.clone();
    let vi_children = visible_names.clone();
    let row_names = shown_names.clone();

    // ── Render ────────────────────────────────────────────────────────────
    rsx! {
        div { style: "display:flex;flex-direction:column;height:100vh;background:var(--bg);",

            // ── Subbar ────────────────────────────────────────────────────
            div { class: "subbar",
                div { class: "crumb",
                    button {
                        class: "step",
                        onclick: move |_| { state.write().screen = AppScreen::Setup; },
                        "Setup"
                    }
                    span { class: "sep", "›" }
                    button { class: "step fg-4", "Analysis" }
                    span { class: "sep", "›" }
                    button { class: "step active", "Strategy editor" }
                    span { class: "sep", "›" }
                    button { class: "step fg-4", "SQL Preview" }
                }
                span { class: "grow" }
                div { class: "row gap-md",
                    if recomputing {
                        span { class: "badge warn sq", title: "the schema is derived again from the Pass 1 and the TOML", "⟳ Recomputing…" }
                    }
                    span { class: "badge muted sq", "{tables_count} tables" }
                    span { class: "badge muted sq", "{columns_count} cols" }
                    if overflow_count > 0 {
                        span { class: "badge warn sq", "⚠ {overflow_count} overflow" }
                    }
                    // Save (#217): the TOML of the project in place, a new project folder without one; Save as…: a
                    // variant of the choices, sharing the pass1.json of its folder.
                    for variant in [false, true] {
                        button {
                            key: "{variant}",
                            class: if !variant && state.read().project.toml_dirty { "btn primary sm" } else { "btn ghost sm" },
                            disabled: picking_save(),
                            title: if variant { "Save the choices in another TOML (the same folder shares its pass1.json)" } else { "Save the TOML of the project; a new project gets its own folder" },
                            onclick: move |_| {
                                if picking_save() { return; }
                                spawn(async move {
                                    picking_save.set(true);
                                    save_feedback.set(None);
                                    if let Some(result) = save_project_ui(state, variant).await {
                                        save_feedback.set(Some(result));
                                    }
                                    picking_save.set(false);
                                });
                            },
                            if variant { "Save as…" } else if picking_save() { "Saving…" } else if state.read().project.toml_dirty { "💾 Save (changed)" } else { "💾 Save" }
                        }
                    }
                    if let Some(ref fb) = *save_feedback.read() {
                        match fb {
                            Ok(name) => rsx! { span { style: "color:var(--success);font-size:var(--fs-xs);", "✓ {name}" } },
                            Err(msg) => rsx! { span { style: "color:var(--danger);font-size:var(--fs-xs);", "✗ {msg}" } },
                        }
                    }
                }
            }

            // ── Overflow banner ───────────────────────────────────────────
            if !overflow_warnings.is_empty() && !*banner_dismissed.read() {
                div { style: "padding:6px 16px;background:#3A2500;border-bottom:1px solid rgba(240,176,114,.3);display:flex;align-items:center;gap:8px;flex-wrap:wrap;",
                    span { style: "color:var(--warning);font-size:var(--fs-xs);font-weight:700;flex-shrink:0;",
                        "⚠ {overflow_count} table(s) auto-converted to JSONB (exceeded PostgreSQL 1600-column limit):"
                    }
                    for w in overflow_warnings.iter() {
                        span {
                            key: "{w.table_name}",
                            style: "font-family:'JetBrains Mono',monospace;font-size:var(--fs-xs);color:var(--warning);background:rgba(255,255,255,.1);padding:1px 6px;border-radius:var(--r-sm);",
                            "{w.table_name} ({w.original_column_count} cols)"
                        }
                    }
                    span { class: "grow" }
                    button {
                        style: "background:transparent;border:none;color:var(--warning);cursor:pointer;font-size:1rem;padding:0 4px;",
                        onclick: move |_| { banner_dismissed.set(true); },
                        "×"
                    }
                }
            }

            // ── Config-warnings banner ────────────────────────────────────
            if !config_warnings.is_empty() && !*cfg_banner_dismissed.read() {
                div { style: "padding:6px 16px;background:#2A1A00;border-bottom:1px solid rgba(240,176,114,.2);display:flex;align-items:flex-start;gap:8px;flex-wrap:wrap;",
                    span { style: "color:var(--warning);font-size:var(--fs-xs);font-weight:700;flex-shrink:0;",
                        "⚠ Schema config warnings:"
                    }
                    div { style: "display:flex;flex-direction:column;gap:2px;flex:1;",
                        for w in config_warnings.iter() {
                            span {
                                key: "{w.to_message()}",
                                style: "font-family:'JetBrains Mono',monospace;font-size:var(--fs-xs);color:var(--warning);",
                                "{w.to_message()}"
                            }
                        }
                    }
                    button {
                        style: "background:transparent;border:none;color:var(--warning);cursor:pointer;font-size:1rem;padding:0 4px;flex-shrink:0;",
                        onclick: move |_| { cfg_banner_dismissed.set(true); },
                        "×"
                    }
                }
            }

            // ── Source banner (#217 U4): the schema may not match the source file ─
            if let Some(ref warning) = source_warning {
                div { style: "padding:6px 16px;background:#2A1A00;border-bottom:1px solid rgba(240,176,114,.2);",
                    span { style: "color:var(--warning);font-size:var(--fs-xs);", "⚠ Source file: {warning}" }
                }
            }

            if let Some(ref warning) = snapshot_warning {
                div { style: "padding:6px 16px;background:#2A1A00;border-bottom:1px solid rgba(240,176,114,.2);",
                    span { style: "color:var(--warning);font-size:var(--fs-xs);", "⚠ Snapshot: {warning}" }
                }
            }

            // ── split-3 ───────────────────────────────────────────────────
            div { class: "split-3", style: "flex:1;min-height:0;",

                // ── LEFT — table list ─────────────────────────────────────
                {
                    let lc = *left_collapsed.read();
                    rsx! {
                        div {
                            class: if lc { "pane collapsed" } else { "pane" },
                            style: "flex:0 0 320px;",

                            // collapsed strip (shown when collapsed)
                            div {
                                class: "collapsed-strip",
                                onclick: move |_| { left_collapsed.set(false); },
                                span { class: "lbl", "Tables" }
                                span { style: "font-size:18px;color:var(--fg-3);", "⊞" }
                            }

                            // pane head
                            div { class: "pane-head",
                                span { class: "ttl", "⬡ Tables" }
                                span { class: "count", "{tables_count}" }
                                span { class: "grow" }
                                button {
                                    class: "collapse-btn",
                                    title: "Collapse",
                                    onclick: move |_| { left_collapsed.set(!lc); },
                                    if lc { "▶" } else { "◀" }
                                }
                            }

                            // filter bar
                            div { style: "padding:6px 10px;border-bottom:1px solid var(--bd);display:flex;gap:8px;align-items:center;",
                                input {
                                    class: "input sm grow",
                                    placeholder: "filter…",
                                    value: "{filter_text.read()}",
                                    oninput: move |e| { *filter_text.write() = e.value(); },
                                }
                                span { class: "seg",
                                    button {
                                        class: if !show_warn && !show_modified { "on" } else { "" },
                                        onclick: move |_| { warn_only.set(false); modified_only.set(false); },
                                        "all"
                                    }
                                    button {
                                        class: if show_warn { "on" } else { "" },
                                        onclick: move |_| { warn_only.set(true); modified_only.set(false); },
                                        "⚠"
                                    }
                                    button {
                                        class: if show_modified { "on" } else { "" },
                                        title: "only the tables you changed: strategy override or column groups",
                                        onclick: move |_| { modified_only.set(true); warn_only.set(false); },
                                        "modified"
                                    }
                                }
                                button {
                                    class: "btn ghost sq",
                                    style: "font-size:10px;padding:1px 6px;height:22px;",
                                    title: "Select all visible",
                                    onclick: move |_| {
                                        let mut s = state.write();
                                        s.schema.selected_tables = vi_all.iter().cloned().collect();
                                        if let Some(last) = vi_all.last() {
                                            s.schema.last_selected.clone_from(last);
                                        }
                                    },
                                    "⊕ all"
                                }
                            }

                            // table rows
                            div { class: "pane-body no-pad",
                                TableListPanel {
                                    rows: table_rows,
                                    show_checkboxes: true,
                                    on_select_children: move |i: usize| {
                                        let Some(parent) = row_names.get(i).cloned() else { return };
                                        let s = state.read();
                                        let children = select_children_visible(
                                            &s.schema.schemas, &parent, &vi_children,
                                        );
                                        drop(s);
                                        if !children.is_empty() {
                                            let mut s = state.write();
                                            s.schema.selected_tables = children;
                                            s.schema.last_selected = parent;
                                        }
                                    },
                                    on_select: move |(i, modifiers): (usize, Modifiers)| {
                                        let Some(name) = shown_names.get(i).cloned() else { return };
                                        let shift = modifiers.contains(Modifiers::SHIFT);
                                        let ctrl  = modifiers.contains(Modifiers::CONTROL)
                                            || modifiers.contains(Modifiers::META);
                                        if shift {
                                            let from = anchor.read().clone();
                                            state.write().schema.apply_shift_click(&name, &from, &visible_names);
                                        } else {
                                            state.write().schema.apply_click(&name, ctrl);
                                            anchor.set(name);
                                        }
                                    },
                                }

                                // multi-select sticky footer
                                if is_multi {
                                    div { style: "position:sticky;bottom:0;padding:8px 12px;background:var(--bg-1);border-top:1px solid var(--bd);display:flex;justify-content:space-between;align-items:center;",
                                        span { style: "font-size:var(--fs-sm);",
                                            b { style: "color:var(--acc);", "{selection_count} tables" }
                                            " selected"
                                        }
                                        button {
                                            class: "btn ghost sm",
                                            onclick: move |_| {
                                                let last = state.read().schema.last_selected.clone();
                                                state.write().schema.select_only(&last);
                                            },
                                            "Clear"
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                div { class: "splitter" }

                // ── CENTER — column detail / selection summary ─────────────
                div { class: "pane fluid",

                    if is_multi {
                        // ── Multi-select summary ──────────────────────────
                        {
                            let total_cols: usize = selected_indices.iter()
                                .filter_map(|&i| schemas.get(i))
                                .map(|t| t.columns.len()).sum();
                            rsx! {
                                div { class: "pane-head",
                                    span { class: "ttl", "⚡ Selection summary" }
                                    span { class: "meta", "{selection_count} tables · {total_cols} cols total" }
                                }
                                div { class: "pane-body",
                                    div { class: "alert info compact mb-sm",
                                        span { "⚡" }
                                        div {
                                            "You have "
                                            b { "{selection_count} tables" }
                                            " selected. Choose a bulk strategy in the right panel."
                                        }
                                    }
                                    h4 { style: "margin:14px 0 8px;font-size:var(--fs-md);color:var(--fg);", "Selected tables" }
                                    div { class: "card", style: "overflow:hidden;",
                                        table { class: "t",
                                            thead {
                                                tr {
                                                    th { "name" }
                                                    th { class: "ta-r", "cols" }
                                                    th { "current strategy" }
                                                }
                                            }
                                            tbody {
                                                for &i in selected_indices.iter() {
                                                    if let Some(t) = schemas.get(i) {
                                                        {
                                                            let (bc, bl) = overrides_snap.get(&t.name).map_or_else(
                                                                || strategy_badge(&t.effective_strategy()),
                                                                user_override_badge,
                                                            );
                                                            let is_indented = t.depth > 0;
                                                            rsx! {
                                                                tr { key: "{t.name}",
                                                                    td { class: "mono",
                                                                        if is_indented { span { class: "fg-4", "└ " } }
                                                                        "{t.name}"
                                                                    }
                                                                    td { class: "ta-r mono fg-2", "{t.columns.len()}" }
                                                                    td { span { class: "badge {bc}", "{bl}" } }
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        // ── Single-table column detail ────────────────────
                        {
                            let is_overflow = overflow_names.contains(&selected_table.name)
                                && !overrides_snap.contains_key(&selected_table.name);
                            rsx! {
                                div { class: "pane-head",
                                    span { class: "ttl",
                                        b { style: "font-family:'JetBrains Mono',monospace;color:var(--fg);",
                                            "{selected_table.name}"
                                        }
                                    }
                                    span { class: "meta", "{selected_table.columns.len()} cols" }
                                    span { class: "grow" }
                                }
                                div { class: "pane-body",
                                    if is_overflow {
                                        div { class: "alert warn mb-sm",
                                            span { "⚠" }
                                            div { b { "Wide table" } " — exceeded PostgreSQL 1600-column limit. Auto-converted to JSONB." }
                                        }
                                    }
                                    div { class: "card", style: "overflow:hidden;",
                                        table { class: "t",
                                            thead {
                                                tr {
                                                    th { "Column" }
                                                    th { "Type" }
                                                }
                                            }
                                            tbody {
                                                for col in selected_table.columns.iter().take(SHOWN_COLUMNS) {
                                                    {
                                                        let type_str = col.pg_type.as_sql();
                                                        let name_style = if col.is_generated {
                                                            "color:var(--fg-3);"
                                                        } else {
                                                            ""
                                                        };
                                                        rsx! {
                                                            tr { key: "{col.name}",
                                                                td { class: "mono", style: "{name_style}", "{col.name}" }
                                                                td { class: "mono fg-2", "{type_str}" }
                                                            }
                                                        }
                                                    }
                                                }
                                                if hidden_columns > 0 {
                                                    tr {
                                                        td { class: "fg-3", colspan: "2", "… and {hidden_columns} more columns" }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    // strategy footer
                                    div { class: "row mt-md fs-xs fg-3",
                                        span {
                                            b { class: "fg-2", "Strategy:" }
                                            " {strategy_label(inferred_strategy)}"
                                        }
                                        if let Some(ref parent) = selected_table.parent_table {
                                            span { "·" }
                                            span {
                                                b { class: "fg-2", "Parent:" }
                                                span { class: "mono", " {parent}" }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                div { class: "splitter" }

                // ── RIGHT — strategy configurator ─────────────────────────
                {
                    let rc = *right_collapsed.read();
                    rsx! {
                        div {
                            class: if rc { "pane collapsed" } else { "pane" },
                            style: "flex:0 0 340px;",

                            // collapsed strip
                            div {
                                class: "collapsed-strip",
                                onclick: move |_| { right_collapsed.set(false); },
                                span { class: "lbl", if is_multi { "Bulk Strategy" } else { "Strategy" } }
                                span { style: "font-size:18px;color:var(--fg-3);", "⊞" }
                            }

                            // pane head
                            div { class: "pane-head",
                                span { class: "ttl",
                                    if is_multi {
                                        "⚡ {selection_count} tables selected"
                                    } else {
                                        "Strategy"
                                    }
                                }
                                span { class: "grow" }
                                button {
                                    class: "btn ghost sm",
                                    title: if is_multi { "Reset all selected to auto-detected" } else { "Reset to auto-detected" },
                                    onclick: {
                                        let name = sel_name;
                                        move |_| {
                                            let names = if is_multi {
                                                state.read().schema.selected_originals()
                                            } else {
                                                vec![name.clone()]
                                            };
                                            choose(state, &names, None);
                                        }
                                    },
                                    "↩"
                                }
                                button {
                                    class: "collapse-btn",
                                    title: "Collapse",
                                    onclick: move |_| { right_collapsed.set(!rc); },
                                    if rc { "◀" } else { "▶" }
                                }
                            }

                            // pane body
                            div { class: "pane-body",
                                if is_multi {
                                    // ── Jaccard similarity ────────────────
                                    div { style: "padding:12px 14px;border-bottom:1px solid var(--bd);",
                                        div { style: "display:flex;align-items:center;gap:8px;margin-bottom:6px;",
                                            span { style: "font-size:var(--fs-xs);color:var(--fg-3);font-weight:600;text-transform:uppercase;letter-spacing:.05em;",
                                                "Jaccard similarity"
                                            }
                                            span { style: "font-size:var(--fs-sm);font-weight:700;color:{jaccard_color};margin-left:auto;",
                                                "{jaccard_score_pct}"
                                            }
                                        }
                                        div { style: "height:6px;border-radius:3px;background:var(--bg-2);overflow:hidden;",
                                            div { style: "height:100%;border-radius:3px;background:{jaccard_color};width:{jaccard_score_pct};transition:width .2s;" }
                                        }
                                        div { style: "display:flex;justify-content:space-between;margin-top:5px;",
                                            span { style: "font-size:var(--fs-xs);color:var(--fg-4);", "{jaccard_label}" }
                                            span { style: "font-size:var(--fs-xs);color:var(--fg-3);font-family:'JetBrains Mono',monospace;",
                                                "{jaccard_ratio_txt}"
                                            }
                                        }
                                    }

                                    // ── Bulk strategy ─────────────────────
                                    div { class: "section",
                                        h4 { "Bulk strategy" }
                                        div { class: "sub-h",
                                            "Applied to all {selection_count} tables. A suffix grid is set table by table."
                                        }
                                        div { class: "strat-list",
                                            // Default
                                            button {
                                                class: "strat-btn",
                                                onclick: move |_| {
                                                    let names = state.read().schema.selected_originals();
                                                    choose(state, &names, None);
                                                },
                                                span { class: "radio" }
                                                span { class: "nm",
                                                    "Default"
                                                    span { class: "dsc", "one row per JSON object" }
                                                }
                                                span { class: "badge default", "default" }
                                            }
                                            // JSONB
                                            button {
                                                class: "strat-btn",
                                                onclick: move |_| {
                                                    let names = state.read().schema.selected_originals();
                                                    choose(state, &names, Some("jsonb"));
                                                },
                                                span { class: "radio" }
                                                span { class: "nm",
                                                    "JSONB — separate table"
                                                    span { class: "dsc", "payload in dedicated child table" }
                                                }
                                                span { class: "badge jsonb", "jsonb" }
                                            }
                                            // Unpivot
                                            button {
                                                class: "strat-btn",
                                                onclick: move |_| {
                                                    let names = state.read().schema.selected_originals();
                                                    choose(state, &names, Some("unpivot"));
                                                },
                                                span { class: "radio" }
                                                span { class: "nm",
                                                    "Unpivot — one row per key"
                                                    span { class: "dsc", "key/value rows, as the split makes them; mixed types become TEXT" }
                                                }
                                                span { class: "badge pivot", "unpivot" }
                                            }
                                            // Skip
                                            button {
                                                class: "strat-btn",
                                                onclick: move |_| {
                                                    let names = state.read().schema.selected_originals();
                                                    choose(state, &names, Some("skip"));
                                                },
                                                span { class: "radio" }
                                                span { class: "nm",
                                                    "Skip"
                                                    span { class: "dsc", "exclude from import" }
                                                }
                                                span { class: "badge skip", "skip" }
                                            }
                                        }
                                    }

                                    // ── Bulk column groups (#91) ───────────
                                    div { class: "section",
                                        h4 { "Column groups" }
                                        div { class: "sub-h",
                                            "Split the selected tables into 1:1 tables by their column names. Tables that cannot be split are left as they are."
                                        }
                                        div { class: "strat-list",
                                            button {
                                                class: "strat-btn",
                                                onclick: move |_| {
                                                    let names: Vec<String> = {
                                                        let s = state.read();
                                                        s.schema.selected_originals().into_iter()
                                                            .filter(|n| matches!(
                                                                group_preview(&s.schema.schemas, &s.schema.pass1_samples, n),
                                                                GroupPreview::Groups { .. }
                                                            ))
                                                            .collect()
                                                    };
                                                    choose_groups(state, &names, true);
                                                },
                                                span { class: "radio" }
                                                span { class: "nm",
                                                    "Split by column names"
                                                    span { class: "dsc", "the tables that have groups" }
                                                }
                                                span { class: "badge default", "groups" }
                                            }
                                            button {
                                                class: "strat-btn",
                                                onclick: move |_| {
                                                    let names = state.read().schema.selected_originals();
                                                    choose_groups(state, &names, false);
                                                },
                                                span { class: "radio" }
                                                span { class: "nm",
                                                    "Keep whole"
                                                    span { class: "dsc", "no column group" }
                                                }
                                                span { class: "badge default", "whole" }
                                            }
                                        }
                                    }
                                } else if is_group_row {
                                    // ── Group table (#91): read-only ──────
                                    p { style: "font-size:var(--fs-sm);color:var(--fg-3);line-height:1.6;",
                                        "Column group of "
                                        span { style: "font-family:'JetBrains Mono',monospace;color:var(--fg-2);", "{group_parent}" }
                                        ": a 1:1 table with the same j2s_id. Switch it from that table (Column groups)."
                                    }
                                } else if is_ranked_row {
                                    // ── Table of rows of a numbered list (#264): read-only ──
                                    p { style: "font-size:var(--fs-sm);color:var(--fg-3);line-height:1.6;",
                                        "Numbered list of "
                                        span { style: "font-family:'JetBrains Mono',monospace;color:var(--fg-2);", "{group_parent}" }
                                        ": its numbered columns, one row per filled rank. Turn it off in Setup (Numbered unpivots) or with numbered_unpivot = false in the section of that table."
                                    }
                                } else if is_split_row {
                                    // ── Companion of a split (#217): read-only ──
                                    p { style: "font-size:var(--fs-sm);color:var(--fg-3);line-height:1.6;",
                                        "Made by the split of "
                                        span { style: "font-family:'JetBrains Mono',monospace;color:var(--fg-2);", "{group_parent}" }
                                        ": it holds the columns that moved out of it. Set the strategy on that table."
                                    }
                                } else {
                                    // ── Single-table strategy ─────────────
                                    div { class: "strat-list",
                                        // Default (= no user override — keep auto-detected)
                                        button {
                                            class: if current_override.is_none() { "strat-btn on" } else { "strat-btn" },
                                            onclick: {
                                                let name = sel_name.clone();
                                                move |_| choose(state, std::slice::from_ref(&name), None)
                                            },
                                            span { class: "radio" }
                                            span { class: "nm",
                                                "Default"
                                                span { class: "dsc", "use auto-detected strategy" }
                                            }
                                            span { class: "badge default", "default" }
                                        }
                                        // JSONB separate
                                        button {
                                            class: if matches!(current_override, Some(UserOverride::Jsonb)) { "strat-btn on" } else { "strat-btn" },
                                            onclick: {
                                                let name = sel_name.clone();
                                                move |_| choose(state, std::slice::from_ref(&name), Some("jsonb"))
                                            },
                                            span { class: "radio" }
                                            span { class: "nm",
                                                "JSONB — separate table"
                                                span { class: "dsc", "payload in dedicated child table" }
                                            }
                                            span { class: "badge jsonb", "jsonb" }
                                        }
                                        // Unpivot
                                        button {
                                            class: if matches!(current_override, Some(UserOverride::Unpivot)) { "strat-btn on" } else { "strat-btn" },
                                            onclick: {
                                                let name = sel_name.clone();
                                                move |_| choose(state, std::slice::from_ref(&name), Some("unpivot"))
                                            },
                                            span { class: "radio" }
                                            span { class: "nm",
                                                "Unpivot — one row per key"
                                                span { class: "dsc", "key/value rows, as the split makes them; mixed types become TEXT" }
                                            }
                                            span { class: "badge pivot", "unpivot" }
                                        }
                                        // Skip
                                        button {
                                            class: if matches!(current_override, Some(UserOverride::Skip)) { "strat-btn on" } else { "strat-btn" },
                                            onclick: {
                                                let name = sel_name.clone();
                                                move |_| choose(state, std::slice::from_ref(&name), Some("skip"))
                                            },
                                            span { class: "radio" }
                                            span { class: "nm",
                                                "Skip"
                                                span { class: "dsc", "exclude from import entirely" }
                                            }
                                            span { class: "badge skip", "skip" }
                                        }
                                    }

                                    // Column groups (#91)
                                    div { style: "margin-top:16px;padding-top:12px;border-top:1px solid var(--bd);",
                                        label { style: "display:flex;align-items:center;gap:8px;cursor:pointer;font-size:var(--fs-sm);",
                                            input {
                                                r#type: "checkbox",
                                                checked: groups_on,
                                                disabled: !groups_on && !groups_available,
                                                onchange: {
                                                    let name = sel_name.clone();
                                                    move |e: Event<FormData>| {
                                                        choose_groups(state, std::slice::from_ref(&name), e.value() == "true");
                                                    }
                                                },
                                            }
                                            span { "Column groups" }
                                            span { style: "color:var(--fg-3);font-size:var(--fs-xs);", "(--group-columns)" }
                                        }
                                        p { style: "font-size:var(--fs-xs);color:var(--fg-3);margin:4px 0 8px;line-height:1.5;",
                                            "Moves the column families its names show into 1:1 tables (same j2s_id)."
                                        }
                                        if !preview_note.is_empty() {
                                            p { style: "font-size:var(--fs-xs);color:var(--fg-4);font-style:italic;line-height:1.5;", "{preview_note}" }
                                        }
                                        for group in preview_groups.iter() {
                                            {
                                            let (group_table, count, fused) = (&group.table, group.columns.len(), group.fused);
                                            let (columns, candidates) = (group.columns.join(", "), group.candidates.join(", "));
                                            rsx! {
                                            div { style: "margin-bottom:6px;",
                                                div { style: "display:flex;gap:8px;font-size:var(--fs-xs);",
                                                    span { style: "font-family:'JetBrains Mono',monospace;color:var(--fg-2);", "{group_table}" }
                                                    if fused {
                                                        span {
                                                            class: "badge default",
                                                            title: "several families of names, fused because the data of Pass 1 back it",
                                                            "fusion confirmed by the data"
                                                        }
                                                    }
                                                    span { style: "color:var(--fg-4);margin-left:auto;", "{count} columns" }
                                                }
                                                div { style: "font-size:var(--fs-xs);color:var(--fg-4);line-height:1.4;", "{columns}" }
                                                if !candidates.is_empty() {
                                                    div {
                                                        style: "font-size:var(--fs-xs);color:var(--fg-3);font-style:italic;line-height:1.4;",
                                                        title: "the data tie these columns to the group; they stay in the table",
                                                        "might join, to confirm: {candidates}"
                                                    }
                                                }
                                            }
                                            }
                                            }
                                        }
                                    }

                                    // Suffix grid (#199): its state, its columns, the suffixes to type
                                    if lock.is_none() {
                                        crate::screens::strategy_grid::SuffixGridSection { key: "{sel_name}", state, table: sel_name.clone() }
                                    }

                                    // Auto-detected notice
                                    if current_override.is_none() && matches!(inferred_strategy,
                                        InferredStrategy::SuffixUnpivot(_) | InferredStrategy::SiblingMerge(_) | InferredStrategy::AutoSplit { .. }
                                    ) {
                                        p { style: "font-size:var(--fs-xs);color:var(--fg-4);margin-top:12px;font-style:italic;line-height:1.5;",
                                            "Auto-detected strategy — configurable via CLI only. Override above if needed."
                                        }
                                    }

                                    div { style: "margin-top:auto;padding-top:16px;border-top:1px solid var(--bd);margin-top:20px;",
                                        p { style: "font-size:var(--fs-xs);color:var(--fg-4);line-height:1.6;",
                                            "Hold "
                                            span { class: "kbd", "⇧" }
                                            " to range-select or "
                                            span { class: "kbd", "⌃" }
                                            "+click to add to selection."
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } // split-3

            // ── Bottom action bar ─────────────────────────────────────────
            div { style: "border-top:1px solid var(--bd);padding:10px 16px;background:var(--bg-1);display:flex;justify-content:space-between;align-items:center;flex-shrink:0;",
                div { class: "row gap-md",
                    if overflow_count > 0 {
                        span { class: "badge warn",
                            "⚠ {overflow_count} table(s) auto-converted to JSONB"
                        }
                    }
                    span { class: "fs-xs fg-3",
                        if is_multi {
                            "bulk strategy active — {selection_count} tables"
                        } else {
                            "select 2+ tables to see bulk options"
                        }
                    }
                }
                div { class: "row gap-md",
                    button {
                        class: "btn secondary",
                        onclick: move |_| { state.write().screen = AppScreen::Analysis; },
                        "‹ Analysis"
                    }
                    button {
                        class: "btn primary",
                        onclick: move |_| { state.write().screen = AppScreen::Preview; },
                        "Preview SQL schema ›"
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_schema(name: &str, parent: Option<&str>) -> TableSchema {
        let mut s = TableSchema::new(
            name.to_string(),
            vec![name.to_string()],
            usize::from(parent.is_some()),
        );
        s.parent_table = parent.map(str::to_string);
        s
    }

    fn make_schema_with_cols(name: &str, parent: Option<&str>, data_keys: &[&str]) -> TableSchema {
        use json2sql::schema::table_schema::ColumnSchema;
        use json2sql::schema::type_tracker::PgType;
        let mut s = make_schema(name, parent);
        s.columns.push(ColumnSchema {
            name: "j2s_id".to_string(),
            original_name: "j2s_id".to_string(),
            pg_type: PgType::BigInt,
            not_null: true,
            is_generated: true,
            is_parent_fk: false,
            numeric_scale: None,
        });
        for &k in data_keys {
            s.columns.push(ColumnSchema {
                name: k.to_string(),
                original_name: k.to_string(),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
        }
        s
    }

    /// #217: a new project is named after the source; a variant goes next to the TOML open.
    #[test]
    fn the_save_dialog_names_the_project_after_the_source() {
        use std::path::Path;
        let source = Path::new("/data/openfoodfacts-products.jsonl");
        assert_eq!(
            save_dialog(None, Some(source)),
            (
                "New project (a folder of this name is created)",
                Some(Path::new("/data")),
                "openfoodfacts-products.toml".to_string()
            )
        );
        let open = Path::new("/p/off/off.toml");
        assert_eq!(
            save_dialog(Some(open), Some(source)),
            (
                "Save the strategies as",
                Some(Path::new("/p/off")),
                "off-2.toml".to_string()
            )
        );
        assert_eq!(save_dialog(None, None).2, "json2sql.toml");
    }

    /// #217: a table a Skip removes keeps its buttons; a group table and a companion of the split are read-only.
    #[test]
    fn only_the_tables_of_the_pass1_can_be_set() {
        let pass1 = vec![make_schema("p", None), make_schema("p_tags", Some("p"))];
        let mut p = make_schema("p", None);
        p.column_groups.push("p_kiwi".to_string());
        p.numbered_unpivots.push("p_ing".to_string());
        let derived = vec![
            p,
            make_schema("p_kiwi", Some("p")),
            make_schema("p_ing", Some("p")),
            make_schema("p_wide", Some("p")),
        ];
        assert_eq!(locked("p", &pass1, &derived), None);
        assert_eq!(
            locked("p_tags", &pass1, &derived),
            None,
            "removed by a Skip"
        );
        assert_eq!(locked("p_kiwi", &pass1, &derived), Some(Locked::Group));
        assert_eq!(locked("p_ing", &pass1, &derived), Some(Locked::Numbered));
        assert_eq!(locked("p_wide", &pass1, &derived), Some(Locked::Split));
    }

    #[test]
    fn jaccard_display_ignores_indices_of_tables_no_longer_listed() {
        // #91: unticking column groups removes the group rows a selection may still point to
        let schemas = vec![
            make_schema_with_cols("img_front", Some("img"), &["url", "width"]),
            make_schema_with_cols("img_back", Some("img"), &["url", "width"]),
        ];
        let d = compute_jaccard_display(&schemas, &[0, 1, 141]);
        assert!((d.score - 1.0).abs() < 1e-9);
        assert_eq!(d.union_count, 2);
    }

    #[test]
    fn jaccard_display_identical_siblings_score_one() {
        let schemas = vec![
            make_schema_with_cols("img_front", Some("img"), &["url", "width"]),
            make_schema_with_cols("img_back", Some("img"), &["url", "width"]),
        ];
        let d = compute_jaccard_display(&schemas, &[0, 1]);
        assert!((d.score - 1.0).abs() < 1e-9);
        assert_eq!(d.common, 2);
        assert_eq!(d.union_count, 2);
    }

    #[test]
    fn jaccard_display_partial_overlap() {
        let schemas = vec![
            make_schema_with_cols("p_a", Some("p"), &["x", "y", "z"]),
            make_schema_with_cols("p_b", Some("p"), &["x", "y", "w"]),
        ];
        let d = compute_jaccard_display(&schemas, &[0, 1]);
        // union_count and common are computed before noise-filtering.
        assert_eq!(d.common, 2); // {x,y} present in both
        assert_eq!(d.union_count, 4); // {x,y,z,w}
                                      // pairwise_jaccard_min applies noise-filtering: with n=2 schemas,
                                      // min_presence = max(2, 2/20) = 2, so z and w are filtered out.
                                      // Filtered sets: p_a={x,y}, p_b={x,y} → Jaccard = 1.0.
        assert!((d.score - 1.0).abs() < 1e-9);
    }
}
