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
//! - fn `set_table_grid` — écrit `suffix_columns` dans la section d'une table (`[]` : pas de grille, même confirmée), ou la retire (décision automatique, #199)
//! - fn `toml_grid` — les suffixes que la section d'une table donne dans `suffix_columns`, s'il y en a une (#199)
//! - fn `remove_if_empty` — retire une section vidée
//! - fn `project_snapshot` — le snapshot que nomme la clé `snapshot` d'un TOML, s'il existe : ce qu'ouvrir le projet charge (#217 U4)
//! - fn `new_project_toml` — le TOML d'un nouveau projet : un dossier à son nom, créé, avec le TOML dedans
//! - fn `project_pass1_path` — le fichier de la Pass 1 d'un projet : celui de sa clé `snapshot`, `pass1.json` sans elle
//! - fn `save_project` — enregistre le projet : le TOML avec sa clé `snapshot`, et la Pass 1 quand elle est à écrire (#217 U4)
use std::collections::HashMap;

use json2sql::schema::table_schema::UserOverride;

/// Write `strategy` (`unpivot`, `jsonb`, `skip`, `columns`) in the section of `table`, or remove it with `None` (Reset). A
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

/// Write `suffix_columns = suffixes` in the section of `table` (#199): a grid of the user, or `[]` to keep the table in
/// columns even when the sample confirms its grid (the opt-out, as `column_groups = {}`); `None` removes the key, and
/// the grid is decided automatically again. A section left with no key is removed.
pub fn set_table_grid(doc: &mut toml_edit::Document, table: &str, suffixes: Option<&[String]>) {
    if let Some(suffixes) = suffixes {
        let section = doc
            .entry(table)
            .or_insert_with(toml_edit::table)
            .as_table_like_mut();
        if let Some(section) = section {
            let list: toml_edit::Array = suffixes.iter().map(String::as_str).collect();
            section.insert("suffix_columns", toml_edit::value(list));
        }
        return;
    }
    if let Some(section) = doc
        .get_mut(table)
        .and_then(toml_edit::Item::as_table_like_mut)
    {
        section.remove("suffix_columns");
    }
    remove_if_empty(doc, table);
}

/// The suffixes `suffix_columns` gives `table` in the TOML, `[]` included; `None` without the key (#199).
#[must_use]
pub fn toml_grid(doc: &toml_edit::Document, table: &str) -> Option<Vec<String>> {
    let list = doc.get(table)?.get("suffix_columns")?.as_array()?;
    Some(
        list.iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
    )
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

/// The snapshot the `snapshot` key of the TOML at `toml_path` names, when that file exists: opening the project loads
/// it as its Pass 1; otherwise the Pass 1 runs with « Start Analysis » (#217 U4).
pub fn project_snapshot(
    toml_path: &std::path::Path,
    doc: &toml_edit::Document,
) -> Option<std::path::PathBuf> {
    let config: json2sql::schema::config::SchemaConfig = toml::from_str(&doc.to_string()).ok()?;
    config.snapshot_path(toml_path).filter(|p| p.exists())
}

/// The TOML of a new project named as `chosen` (the path the dialog gave, `…/off.toml`): a folder of that name next to
/// it, created, holding `off.toml` (#217). Refused when that folder already holds the project: it is to open instead.
pub fn new_project_toml(chosen: &std::path::Path) -> Result<std::path::PathBuf, String> {
    let name = chosen
        .file_stem()
        .ok_or_else(|| "the project has no name".to_string())?;
    let dir = chosen
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(name);
    let toml = dir.join(name).with_extension("toml");
    if toml.exists() {
        return Err(format!(
            "{} already exists: open it (Setup › Load .toml)",
            toml.display()
        ));
    }
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    Ok(toml)
}

/// The file of the Pass 1 of the project at `toml_path`: the one its `snapshot` key names, relative to its folder;
/// `pass1.json` there when the key is absent.
pub fn project_pass1_path(
    toml_path: &std::path::Path,
    doc: &toml_edit::Document,
) -> Result<std::path::PathBuf, String> {
    let config: json2sql::schema::config::SchemaConfig =
        toml::from_str(&doc.to_string()).map_err(|e| e.to_string())?;
    Ok(config.snapshot_path(toml_path).unwrap_or_else(|| {
        toml_path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .join("pass1.json")
    }))
}

/// Save the project at `toml_path` (#217 U4): `snapshot` (the Pass 1 alone, no choice), when given, in its file
/// (`project_pass1_path`); then the TOML, its comments kept, with a `snapshot` key (`pass1.json` when absent). The Pass 1
/// never changes once made: it is only given when that file does not hold it yet. Returns the document as written.
pub fn save_project(
    toml_path: &std::path::Path,
    doc: &toml_edit::Document,
    snapshot: Option<&json2sql::schema::persistence::SchemaSnapshot>,
) -> Result<toml_edit::Document, String> {
    let mut doc = doc.clone();
    if doc.get("snapshot").is_none() {
        doc.insert("snapshot", toml_edit::value("pass1.json"));
    }
    if let Some(snapshot) = snapshot {
        let pass1 = project_pass1_path(toml_path, &doc)?;
        json2sql::schema::persistence::write_snapshot(snapshot, &pass1, true)
            .map_err(|e| e.to_string())?;
    }
    std::fs::write(toml_path, doc.to_string()).map_err(|e| e.to_string())?;
    Ok(doc)
}

/// The tables whose section of the TOML has a `strategy` the Strategy screen shows as a choice (Unpivot, Jsonb, Skip,
/// Columns). Another strategy (`flatten`) is a rule of the TOML, not a button of the screen.
pub fn toml_strategies(doc: &toml_edit::Document) -> HashMap<String, UserOverride> {
    doc.iter()
        .filter_map(|(table, item)| {
            let strategy = item.as_table_like()?.get("strategy")?.as_str()?;
            let choice = match strategy {
                // `pivot` before #267, still read
                "unpivot" | "pivot" => UserOverride::Unpivot,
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
    fn a_grid_is_written_kept_in_columns_and_given_back_to_the_automatic_decision() {
        // #199: suffix_columns from the Strategy screen; [] is the opt-out; None removes the key and the section
        let mut d = doc("# hand comment\n[nut]\nfat = \"TEXT\"\n");
        let list = ["_100g".to_string(), "_unit".to_string()];
        set_table_grid(&mut d, "nut", Some(&list));
        assert_eq!(toml_grid(&d, "nut"), Some(list.to_vec()));
        set_table_grid(&mut d, "nut", Some(&[]));
        assert_eq!(toml_grid(&d, "nut"), Some(Vec::new()));
        assert!(d.to_string().contains("suffix_columns = []"), "{d}");
        set_table_grid(&mut d, "nut", None);
        assert_eq!(toml_grid(&d, "nut"), None);
        assert!(
            d.to_string().contains("# hand comment") && d.to_string().contains("fat = \"TEXT\""),
            "{d}"
        );
        set_table_grid(&mut d, "other", Some(&list));
        set_table_grid(&mut d, "other", None);
        assert!(
            !d.to_string().contains("[other]"),
            "an emptied section goes: {d}"
        );
    }

    #[test]
    fn a_choice_is_written_in_the_section_of_its_table() {
        let mut d = doc("");
        set_table_strategy(&mut d, "items", Some("jsonb"));
        assert_eq!(d.to_string(), "[items]\nstrategy = \"jsonb\"\n");
        set_table_strategy(&mut d, "items", Some("unpivot"));
        assert_eq!(d.to_string(), "[items]\nstrategy = \"unpivot\"\n");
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

    /// An empty folder in the temp dir, unique per test, removed on drop.
    struct TempDir(std::path::PathBuf);
    impl TempDir {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("j2s-ui-project-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).expect("create the temp dir");
            Self(path)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn snapshot_of(tables: &[&str]) -> json2sql::schema::persistence::SchemaSnapshot {
        json2sql::schema::persistence::SchemaSnapshot {
            version: 2,
            total_rows: 3,
            schemas: tables
                .iter()
                .map(|t| {
                    json2sql::schema::table_schema::TableSchema::new(
                        (*t).to_string(),
                        vec![(*t).to_string()],
                        0,
                    )
                })
                .collect(),
            truncated_names: vec![],
            column_collisions: vec![],
            stats: vec![],
            strategy_overrides: HashMap::new(),
            overflow_warnings: vec![],
            detected_format: None,
            group_columns: vec![],
            samples: vec![],
            source: None,
        }
    }

    /// #217 U4: the project is the TOML with its choices and a `snapshot` key, next to `pass1.json`, the Pass 1.
    #[test]
    fn a_project_is_saved_as_its_toml_and_its_pass1() {
        let dir = TempDir::new("save");
        let toml = dir.0.join("json2sql.toml");
        let d = doc("# my rules\n[items]\nstrategy = \"jsonb\"\n");
        let saved = save_project(&toml, &d, Some(&snapshot_of(&["items"]))).expect("save");
        let text = std::fs::read_to_string(&toml).expect("the TOML is written");
        assert!(
            text.contains("snapshot = \"pass1.json\"") && text.contains("# my rules"),
            "{text}"
        );
        assert!(
            text.find("snapshot") < text.find("[items]"),
            "a root key, before the tables: {text}"
        );
        assert_eq!(saved.to_string(), text);
        let config: json2sql::schema::config::SchemaConfig =
            toml::from_str(&text).expect("a schema config");
        let pass1 = config.snapshot_path(&toml).expect("the key");
        let back = json2sql::schema::persistence::load(&pass1).expect("pass1.json loads");
        assert_eq!(back.schemas.len(), 1);
    }

    /// #217 U4: opening a saved project finds its Pass 1; a missing file means a Pass 1 to run.
    #[test]
    fn opening_a_project_finds_its_pass1() {
        let dir = TempDir::new("open");
        let toml = dir.0.join("json2sql.toml");
        let saved = save_project(&toml, &doc(""), Some(&snapshot_of(&["items"]))).expect("save");
        assert_eq!(
            project_snapshot(&toml, &saved),
            Some(dir.0.join("pass1.json"))
        );
        std::fs::remove_file(dir.0.join("pass1.json")).expect("remove");
        assert_eq!(project_snapshot(&toml, &saved), None);
        assert_eq!(project_snapshot(&toml, &doc("[items]\n")), None, "no key");
    }

    /// A `snapshot` key already in the TOML is kept, and its file is the one written.
    #[test]
    fn the_snapshot_key_of_the_toml_is_kept() {
        let dir = TempDir::new("keep");
        let toml = dir.0.join("other.toml");
        let d = doc("snapshot = \"off.pass1.json\"\n");
        save_project(&toml, &d, Some(&snapshot_of(&["a"]))).expect("save");
        assert!(dir.0.join("off.pass1.json").exists());
        assert!(!dir.0.join("pass1.json").exists());
    }

    /// #217: a new project is a folder of its name, holding its TOML; a second one of the same name is refused.
    #[test]
    fn a_new_project_gets_its_own_folder() {
        let dir = TempDir::new("new");
        let toml = new_project_toml(&dir.0.join("off.toml")).expect("a new project");
        assert_eq!(toml, dir.0.join("off").join("off.toml"));
        assert!(dir.0.join("off").is_dir());
        save_project(&toml, &doc(""), Some(&snapshot_of(&["a"]))).expect("save");
        assert!(dir.0.join("off").join("pass1.json").exists());
        assert!(
            new_project_toml(&dir.0.join("off.toml")).is_err(),
            "already there"
        );
    }

    /// #217: saving the choices again writes the TOML alone; a variant next to it shares the same Pass 1.
    #[test]
    fn saving_without_the_pass1_writes_the_toml_alone() {
        let dir = TempDir::new("again");
        let toml = dir.0.join("off.toml");
        save_project(&toml, &doc(""), Some(&snapshot_of(&["a"]))).expect("save");
        let pass1 = dir.0.join("pass1.json");
        let written = std::fs::metadata(&pass1)
            .and_then(|m| m.modified())
            .expect("pass1.json");
        let variant = dir.0.join("off-jsonb.toml");
        let d = doc("[a]\nstrategy = \"jsonb\"\n");
        assert_eq!(project_pass1_path(&variant, &d), Ok(pass1.clone()));
        save_project(&variant, &d, None).expect("save the variant");
        assert_eq!(
            std::fs::metadata(&pass1)
                .and_then(|m| m.modified())
                .expect("pass1.json"),
            written,
            "pass1.json untouched"
        );
        let text = std::fs::read_to_string(&variant).expect("the variant");
        assert!(
            text.contains("snapshot = \"pass1.json\"") && text.contains("jsonb"),
            "{text}"
        );
    }

    #[test]
    fn the_choices_are_read_back_from_the_toml() {
        let d = doc(
            "[a]\nstrategy = \"pivot\"\n[b]\nstrategy = \"skip\"\n[c]\nstrategy = \"flatten\"\n[d]\nage = \"INTEGER\"\n[e]\nstrategy = \"unpivot\"\n",
        );
        let choices = toml_strategies(&d);
        assert_eq!(choices.len(), 3);
        // `pivot` before #267, still read.
        assert_eq!(choices["a"], UserOverride::Unpivot);
        assert_eq!(choices["e"], UserOverride::Unpivot);
        assert_eq!(choices["b"], UserOverride::Skip);
    }
}
