//! The TOML of the project in memory: what the Strategy screen writes, and the choices it reads back (#217 U3).
//!
//! The document is edited with `toml_edit`, so that the comments and the order of a TOML written by hand stay. The
//! schema shown is derived from it (`derive`): the screen never keeps its own copy of the choices.
//!
//! Fonctions :
//! - fn `set_table_strategy` — écrit `strategy` dans la section d'une table, ou la retire (Reset) ; une section vidée
//!   disparaît
//! - fn `toml_strategies` — les tables dont la section a une `strategy` que l'écran Strategy sait montrer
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
    let emptied = doc
        .get_mut(table)
        .and_then(toml_edit::Item::as_table_like_mut)
        .is_some_and(|section| {
            section.remove("strategy");
            section.is_empty()
        });
    if emptied {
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
