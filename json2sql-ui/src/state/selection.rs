//! Table-selection logic for `SchemaState` — click, shift-click, and visible-children lookup.
//!
//! The selection is kept by table name (#217 U2): a schema derived again (TOML changed) can insert or remove tables,
//! which would shift indices. The screens turn names into positions of the list they show at render.
//!
//! Fonctions :
//! - fn `SchemaState::apply_shift_click` — sélection multi-table par Shift+click (plage visible)
//! - fn `SchemaState::apply_click` — sélection multi-table par click / Ctrl+click
//! - fn `SchemaState::select_only` — une seule table sélectionnée (aperçu, « Clear »)
//! - fn `SchemaState::selected_positions` — positions des tables sélectionnées dans une liste affichée
//! - fn `SchemaState::last_position` — position de la dernière table cliquée dans une liste affichée (0 sinon)
//! - fn `SchemaState::selected_originals` — tables sélectionnées de la Pass 1 : celles que le TOML peut régler (#217 U3)
//! - fn `select_children_visible` — noms des enfants directs d'une table visibles dans la liste
use std::collections::HashSet;

use json2sql::schema::table_schema::TableSchema;

use super::SchemaState;

impl SchemaState {
    /// Apply a Shift+click range-select: every table of `visible` (in the order shown) between `anchor` and `name`.
    /// Nothing changes when one of them is not visible.
    pub fn apply_shift_click(&mut self, name: &str, anchor: &str, visible: &[String]) {
        let (Some(at), Some(from)) = (
            visible.iter().position(|v| v == name),
            visible.iter().position(|v| v == anchor),
        ) else {
            return;
        };
        self.selected_tables = visible[at.min(from)..=at.max(from)]
            .iter()
            .cloned()
            .collect();
        self.last_selected = name.to_string();
    }

    /// Apply a table-row click to the selection.
    ///
    /// `ctrl` = Ctrl or Meta modifier held.
    /// Plain click replaces the selection; Ctrl+click toggles the row in/out,
    /// refusing to deselect when it is the last selected item.
    pub fn apply_click(&mut self, name: &str, ctrl: bool) {
        if !ctrl {
            self.select_only(name);
        } else if self.selected_tables.contains(name) {
            if self.selected_tables.len() > 1 {
                self.selected_tables.remove(name);
            }
        } else {
            self.selected_tables.insert(name.to_string());
            self.last_selected = name.to_string();
        }
    }

    /// `name` alone is selected.
    pub fn select_only(&mut self, name: &str) {
        self.selected_tables = HashSet::from([name.to_string()]);
        self.last_selected = name.to_string();
    }

    /// Positions in `list` of the selected tables; the last clicked one when none of them is listed.
    pub fn selected_positions(&self, list: &[TableSchema]) -> HashSet<usize> {
        let positions: HashSet<usize> = list
            .iter()
            .enumerate()
            .filter(|(_, t)| self.selected_tables.contains(&t.name))
            .map(|(i, _)| i)
            .collect();
        if positions.is_empty() && !list.is_empty() {
            return HashSet::from([self.last_position(list)]);
        }
        positions
    }

    /// Position in `list` of the last table clicked; the first table when it is not listed.
    pub fn last_position(&self, list: &[TableSchema]) -> usize {
        list.iter()
            .position(|t| t.name == self.last_selected)
            .unwrap_or(0)
    }

    /// The selected tables of the Pass 1: those the TOML can set, removed ones included (to come back on a Skip), but
    /// not the companions the split makes nor the group tables (#217 U3).
    pub fn selected_originals(&self) -> Vec<String> {
        self.pass1_schemas
            .iter()
            .filter(|t| self.selected_tables.contains(&t.name))
            .map(|t| t.name.clone())
            .collect()
    }
}

/// Names of the direct children of `parent` that are in `visible`.
pub fn select_children_visible(
    schemas: &[TableSchema],
    parent: &str,
    visible: &[String],
) -> HashSet<String> {
    schemas
        .iter()
        .filter(|t| t.parent_table.as_deref() == Some(parent) && visible.contains(&t.name))
        .map(|t| t.name.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(list: &[&str]) -> HashSet<String> {
        list.iter().map(|s| (*s).to_string()).collect()
    }

    fn visible(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_string()).collect()
    }

    // --- apply_click ---

    fn schema_with_selection(selected: &[&str], last: &str) -> SchemaState {
        SchemaState {
            selected_tables: names(selected),
            last_selected: last.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn plain_click_replaces_selection() {
        let mut s = schema_with_selection(&["a", "b", "c"], "c");
        s.apply_click("f", false);
        assert_eq!(s.selected_tables, names(&["f"]));
        assert_eq!(s.last_selected, "f");
    }

    #[test]
    fn ctrl_click_adds_new_item() {
        let mut s = schema_with_selection(&["a"], "a");
        s.apply_click("d", true);
        assert_eq!(s.selected_tables, names(&["a", "d"]));
        assert_eq!(s.last_selected, "d");
    }

    #[test]
    fn ctrl_click_removes_selected_item() {
        let mut s = schema_with_selection(&["a", "d"], "d");
        s.apply_click("d", true);
        assert_eq!(s.selected_tables, names(&["a"]));
    }

    #[test]
    fn ctrl_click_cannot_deselect_last_item() {
        let mut s = schema_with_selection(&["a"], "a");
        s.apply_click("a", true);
        assert_eq!(
            s.selected_tables,
            names(&["a"]),
            "last item must stay selected"
        );
    }

    // --- apply_shift_click ---

    #[test]
    fn shift_click_selects_visible_range_forward() {
        // shown: a, b, d, f (c and e filtered out)
        let shown = visible(&["a", "b", "d", "f"]);
        let mut s = schema_with_selection(&["a"], "a");
        s.apply_shift_click("d", "a", &shown);
        assert_eq!(s.selected_tables, names(&["a", "b", "d"]));
        assert_eq!(s.last_selected, "d");
    }

    #[test]
    fn shift_click_selects_visible_range_backward() {
        let shown = visible(&["a", "b", "d", "f"]);
        let mut s = schema_with_selection(&["f"], "f");
        s.apply_shift_click("b", "f", &shown);
        assert_eq!(s.selected_tables, names(&["b", "d", "f"]));
        assert_eq!(s.last_selected, "b");
    }

    #[test]
    fn shift_click_from_a_hidden_anchor_changes_nothing() {
        let shown = visible(&["a", "b"]);
        let mut s = schema_with_selection(&["c"], "c");
        s.apply_shift_click("b", "c", &shown);
        assert_eq!(s.selected_tables, names(&["c"]));
    }

    #[test]
    fn shift_click_on_same_item_keeps_selection() {
        let shown = visible(&["a", "b", "c"]);
        let mut s = schema_with_selection(&["a"], "a");
        s.apply_shift_click("a", "a", &shown);
        assert_eq!(s.selected_tables, names(&["a"]));
    }

    // --- positions in the list shown ---

    fn make_schema(name: &str, parent: Option<&str>) -> TableSchema {
        let mut s = TableSchema::new(
            name.to_string(),
            vec![name.to_string()],
            usize::from(parent.is_some()),
        );
        s.parent_table = parent.map(str::to_string);
        s
    }

    /// #217 U2: a schema derived again inserts a table before the one selected; the selection follows its name.
    #[test]
    fn the_selection_survives_a_table_inserted_before_it() {
        let mut s = schema_with_selection(&["order"], "order");
        let before = vec![make_schema("product", None), make_schema("order", None)];
        assert_eq!(s.last_position(&before), 1);
        let after = vec![
            make_schema("product", None),
            make_schema("product_wide", Some("product")),
            make_schema("order", None),
        ];
        assert_eq!(s.last_position(&after), 2);
        assert_eq!(s.selected_positions(&after), HashSet::from([2]));
        s.pass1_schemas = vec![make_schema("product", None), make_schema("order", None)].into();
        assert_eq!(s.selected_originals(), ["order"]);
    }

    #[test]
    fn with_nothing_selected_the_first_table_is_shown() {
        let s = SchemaState::default();
        let list = vec![make_schema("product", None), make_schema("order", None)];
        assert_eq!(s.last_position(&list), 0);
        assert_eq!(s.selected_positions(&list), HashSet::from([0]));
    }

    // --- select_children_visible ---

    #[test]
    fn select_children_returns_direct_children() {
        let schemas = vec![
            make_schema("product", None),
            make_schema("product_image", Some("product")),
            make_schema("product_tag", Some("product")),
            make_schema("order", None),
        ];
        let shown = visible(&["product", "product_image", "product_tag", "order"]);
        let result = select_children_visible(&schemas, "product", &shown);
        assert_eq!(result, names(&["product_image", "product_tag"]));
    }

    #[test]
    fn select_children_skips_invisible() {
        let schemas = vec![
            make_schema("product", None),
            make_schema("product_image", Some("product")),
            make_schema("product_tag", Some("product")),
        ];
        let shown = visible(&["product", "product_image"]);
        let result = select_children_visible(&schemas, "product", &shown);
        assert_eq!(result, names(&["product_image"]));
    }

    #[test]
    fn select_children_returns_empty_for_leaf() {
        let schemas = vec![
            make_schema("product", None),
            make_schema("product_image", Some("product")),
        ];
        let shown = visible(&["product", "product_image"]);
        let result = select_children_visible(&schemas, "product_image", &shown);
        assert!(result.is_empty(), "leaf node has no children");
    }
}
