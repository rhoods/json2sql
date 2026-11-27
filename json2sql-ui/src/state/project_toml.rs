//! The TOML of the project in memory: what the Strategy screen writes, and the choices it reads back (#217 U3).
//!
//! The document is edited with `toml_edit`, so that the comments and the order of a TOML written by hand stay. The
//! schema shown is derived from it (`derive`): the screen never keeps its own copy of the choices.
//!
//! Fonctions :
//! - fn `set_table_strategy` — écrit `strategy` dans la section d'une table, ou la retire (Reset) ; une section vidée
//!   disparaît
//! - fn `toml_strategies` — les tables dont la section a une `strategy` que l'écran Strategy sait montrer
//! - fn `set_table_groups` — coche ou décoche les groupes de colonnes d'une table dans le TOML, selon le réglage global
//! - fn `toml_auto_groups` — les tables dont la section dit `column_groups = "auto"`
//! - fn `remove_if_empty` — retire une section vidée
use std::collections::HashMap;

use json2sql::schema::table_schema::UserOverride;

/// Write `strategy` (`pivot`, `jsonb`, `skip`, `columns`) in the section of `table`, or remove it with `None` (Reset). A
/// section left with no key is removed; the other keys of the section and the comments stay.
pub fn set_table_strategy(doc: &mut toml_edit::Document, table: &str, strategy: Option<&str>) {
    if let Some(value) = strategy {
        let section = doc
            .entry(table)
            .or_insert_with(toml_edit::table)
            .as_table_like_mut();
        if let Some(section) = section {
            section.insert("strategy", toml_edit::value(value));
        }
        return;
    }
    if let Some(section) = doc
        .get_mut(table)
        .and_then(toml_edit::Item::as_table_like_mut)
    {
        section.remove("strategy");
    }
    remove_if_empty(doc, table);
}

/// Tick (`on`) or untick the column groups of `table` in the TOML (#217 U3). With the Setup switch (`all`, every
/// table gets the automatic groups), ticking removes the key and unticking writes `column_groups = {}`, the opt-out;
/// without it, ticking writes `column_groups = "auto"` and unticking removes the key. Unticking also removes the groups
/// a TOML written by hand gives the table.
pub fn set_table_groups(doc: &mut toml_edit::Document, table: &str, on: bool, all: bool) {
    let value = match (on, all) {
        (true, true) | (false, false) => None,
        (true, false) => Some(toml_edit::value("auto")),
        (false, true) => Some(toml_edit::value(toml_edit::InlineTable::new())),
    };
    if let Some(value) = value {
        let section = doc
            .entry(table)
            .or_insert_with(toml_edit::table)
            .as_table_like_mut();
        if let Some(section) = section {
            section.insert("column_groups", value);
        }
        return;
    }
    if let Some(section) = doc
        .get_mut(table)
        .and_then(toml_edit::Item::as_table_like_mut)
    {
        section.remove("column_groups");
    }
    remove_if_empty(doc, table);
}

/// The tables whose section says `column_groups = "auto"`.
pub fn toml_auto_groups(doc: &toml_edit::Document) -> Vec<String> {
    doc.iter()
        .filter(|(_, item)| {
            item.as_table_like()
                .and_then(|t| t.get("column_groups"))
                .and_then(toml_edit::Item::as_str)
                == Some("auto")
        })
        .map(|(table, _)| table.to_string())
        .collect()
}

/// Remove the section of `table` when it holds nothing any more.
fn remove_if_empty(doc: &mut toml_edit::Document, table: &str) {
    if doc
        .get(table)
        .and_then(toml_edit::Item::as_table_like)
        .is_some_and(toml_edit::TableLike::is_empty)
    {
        doc.remove(table);
    }
}

/// The tables whose section of the TOML has a `strategy` the Strategy screen shows as a choice (Pivot, Jsonb, Skip,
/// Columns). Other strategies (`flatten`, `structured_pivot`) are rules of the TOML, not buttons of the screen.
pub fn toml_strategies(doc: &toml_edit::Document) -> HashMap<String, UserOverride> {
    doc.iter()
        .filter_map(|(table, item)| {
            let strategy = item.as_table_like()?.get("strategy")?.as_str()?;
            let choice = match strategy {
                "pivot" => UserOverride::Pivot,
                "jsonb" => UserOverride::Jsonb,
                "skip" => UserOverride::Skip,
                "columns" => UserOverride::Columns,
                _ => return None,
            };
            Some((table.to_string(), choice))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(text: &str) -> toml_edit::Document {
        text.parse().expect("valid TOML")
    }

    #[test]
    fn a_choice_is_written_in_the_section_of_its_table() {
        let mut d = doc("");
        set_table_strategy(&mut d, "items", Some("jsonb"));
        assert_eq!(d.to_string(), "[items]\nstrategy = \"jsonb\"\n");
        set_table_strategy(&mut d, "items", Some("pivot"));
        assert_eq!(d.to_string(), "[items]\nstrategy = \"pivot\"\n");
    }

    #[test]
    fn a_choice_keeps_the_other_keys_and_the_comments() {
        let mut d = doc("# my rules\n[items]\n# a type\nage = \"INTEGER\"\n");
        set_table_strategy(&mut d, "items", Some("skip"));
        let text = d.to_string();
        assert!(
            text.contains("# my rules") && text.contains("# a type"),
            "{text}"
        );
        assert!(
            text.contains("age = \"INTEGER\"") && text.contains("strategy = \"skip\""),
            "{text}"
        );
    }

    #[test]
    fn reset_removes_the_key_and_an_emptied_section() {
        let mut d = doc(
            "[items]\nstrategy = \"jsonb\"\n\n[orders]\nstrategy = \"skip\"\nid = \"BIGINT\"\n",
        );
        set_table_strategy(&mut d, "items", None);
        set_table_strategy(&mut d, "orders", None);
        assert_eq!(d.to_string().trim_start(), "[orders]\nid = \"BIGINT\"\n");
        set_table_strategy(&mut d, "ghost", None);
        assert_eq!(
            d.to_string().trim_start(),
            "[orders]\nid = \"BIGINT\"\n",
            "nothing to reset"
        );
    }

    /// #217 U3: the group switch of a table, without the Setup switch: `"auto"`, or nothing.
    #[test]
    fn groups_are_ticked_with_auto_and_unticked_by_removing_the_key() {
        let mut d = doc("");
        set_table_groups(&mut d, "items", true, false);
        assert_eq!(d.to_string(), "[items]\ncolumn_groups = \"auto\"\n");
        assert_eq!(toml_auto_groups(&d), ["items"]);
        set_table_groups(&mut d, "items", false, false);
        assert_eq!(d.to_string().trim(), "");
    }

    /// #217 U3: with the Setup switch, every table gets the groups: unticking writes the opt-out `{}`, ticking removes
    /// it. Unticking also removes groups written by hand.
    #[test]
    fn with_the_setup_switch_untick_writes_the_opt_out() {
        let mut d = doc("[items.column_groups]\nmine = [\"a\", \"b\"]\n");
        set_table_groups(&mut d, "items", false, true);
        assert_eq!(d.to_string().trim(), "[items]\ncolumn_groups = {}");
        set_table_groups(&mut d, "items", true, true);
        assert_eq!(d.to_string().trim(), "");
    }

    #[test]
    fn the_choices_are_read_back_from_the_toml() {
        let d = doc(
            "[a]\nstrategy = \"pivot\"\n[b]\nstrategy = \"skip\"\n[c]\nstrategy = \"flatten\"\n[d]\nage = \"INTEGER\"\n",
        );
        let choices = toml_strategies(&d);
        assert_eq!(choices.len(), 2);
        assert_eq!(choices["a"], UserOverride::Pivot);
        assert_eq!(choices["b"], UserOverride::Skip);
    }
}
