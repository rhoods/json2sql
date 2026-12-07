//! `SchemaRegistry` — façade publique du pipeline d'inférence de schéma.
//!
//! **Observer** : accumule les observations JSON ligne par ligne (Pass 1).
//! **Finalizer** : transforme ces observations en `TableSchema` SQL définitifs.
//! **Registry** : façade qui combine les deux et expose l'API publique aux runners.
//!
//! Les callers (pass1/runner.rs, UI) n'interagissent qu'avec `SchemaRegistry` —
//! ils n'ont pas à connaître la séparation observer/finalizer.
//!
//! Fonctions :
//! - struct `RegistryConfig` — configuration pour `SchemaRegistry::new`.
//! - fn `RegistryConfig::standard` — les seuils par défaut de la CLI et de l'IHM, les mêmes (#112).
//! - fn `RegistryConfig::default` — sans split des tables larges : la base des tests, pas le défaut de la CLI.
//! - struct `SchemaRegistry` — façade combinant `SchemaObserver` et `SchemaFinalizer`.
//! - fn `SchemaRegistry::new` — construit observer + naming à partir de `RegistryConfig`.
//! - fn `SchemaRegistry::observe_root` — délègue à `SchemaObserver::observe_root`.
//! - fn `SchemaRegistry::observe_row` — délègue à `SchemaObserver::observe_row` (Pass 1 parallèle, #90).
//! - fn `SchemaRegistry::finalize` — `finalize_before_split`, puis le split d'après les stats, sans le guard 1600-colonnes.
//! - fn `SchemaRegistry::finalize_before_split` — le schéma avant le split des tables larges (#200), sans colonne
//!   fantôme pour un objet `null` par endroits (#83).
//! - fn `SchemaRegistry::split_view` — `sample_view` au seuil du registre, celle qu'échantillonne la Pass 1 (#200, #238, #152).
//! - fn `SchemaRegistry::finalizer` — le `SchemaFinalizer` aux seuils du registre.
//! - fn `group_view` — le schéma coupé comme si les clés stables étaient celles au-dessus du plancher des groupes : ce que voient les groupes automatiques (#238).
//! - fn `sample_view` — les tables qu'échantillonne la Pass 1 : `group_view`, une table dépivotée y étant sa table d'avant le split réduite au plancher (#152).
//! - fn `floor_cut` — une table réduite à ses colonnes présentes dans au moins le plancher de ses lignes.
//! - fn `split_wide_tables` — split des tables larges et guard 1600-colonnes, après les surcharges et les groupes (#200).
//! - fn `SchemaRegistry::collect_stats` — délègue à `inspector::collect_stats`, après `drop_null_shadows` (#83).
//! - fn `SchemaRegistry::truncated_names` — accesseur des noms tronqués.
//! - fn `SchemaRegistry::column_collisions` — accesseur des collisions de colonnes.
//! - fn `SchemaRegistry::merge` — fusionne un autre registre (Pass 1 parallèle) ; le naming n'est
//!   pas fusionné, il est recalculé par `finalize()`.
//! - fn `SchemaRegistry::anomaly_iter` — délègue à `SchemaObserver::anomaly_iter`.

use serde_json::Value;
use std::collections::HashSet;

use super::finalizer::{OverflowWarning, SchemaFinalizer};
use super::inspector;
use super::naming::{ColumnCollision, NamingRegistry, TruncatedName};
use super::observer::SchemaObserver;
use super::stats::ColumnStats;
use super::strategies::StrategyName;
use super::type_tracker::TypeTracker;

/// Configuration for `SchemaRegistry::new()`.
#[derive(Clone, Debug)]
pub struct RegistryConfig {
    pub text_threshold: u32,
    pub wide_column_threshold: usize,
    pub sibling_threshold: usize,
    pub sibling_jaccard: f64,
    pub stable_threshold: f64,
    /// Fraction of rows a key must appear in for the automatic column groups to take it (#238): they see the keys of
    /// a wide table above this floor, before the split sends the rest to its `_wide` companion.
    pub group_floor: f64,
    pub disabled_strategies: HashSet<StrategyName>,
}

impl RegistryConfig {
    /// The defaults of the CLI flags and of the IHM: the same file gives the same schema in both (#112).
    pub const DEFAULT_TEXT_THRESHOLD: u32 = 256;
    pub const DEFAULT_WIDE_COLUMN_THRESHOLD: usize = 15;
    pub const DEFAULT_SIBLING_THRESHOLD: usize = 2;
    pub const DEFAULT_SIBLING_JACCARD: f64 = 0.8;
    pub const DEFAULT_STABLE_THRESHOLD: f64 = 0.10;
    /// 1 %: on the full `OpenFoodFacts`, 268 keys of the root instead of the 188 stable ones, 201 of `nutriments`
    /// instead of 72 (#238).
    pub const DEFAULT_GROUP_FLOOR: f64 = 0.01;

    /// The thresholds of the CLI and the IHM, with the strategies the user disabled (#112).
    #[allow(dead_code)] // the json2sql binary compiles this module without the IHM that calls it
    #[must_use]
    pub const fn standard(disabled_strategies: HashSet<StrategyName>) -> Self {
        Self {
            text_threshold: Self::DEFAULT_TEXT_THRESHOLD,
            wide_column_threshold: Self::DEFAULT_WIDE_COLUMN_THRESHOLD,
            sibling_threshold: Self::DEFAULT_SIBLING_THRESHOLD,
            sibling_jaccard: Self::DEFAULT_SIBLING_JACCARD,
            stable_threshold: Self::DEFAULT_STABLE_THRESHOLD,
            group_floor: Self::DEFAULT_GROUP_FLOOR,
            disabled_strategies,
        }
    }
}

/// Not the defaults of the CLI and the IHM (`RegistryConfig::standard`): no wide-table split, the base the tests
/// start from.
impl Default for RegistryConfig {
    fn default() -> Self {
        Self {
            text_threshold: 256,
            wide_column_threshold: usize::MAX,
            sibling_threshold: 3,
            sibling_jaccard: 0.5,
            stable_threshold: 0.10,
            group_floor: 0.01,
            disabled_strategies: HashSet::new(),
        }
    }
}

/// Façade: ties together `SchemaObserver` (observation) and `SchemaFinalizer` (finalization).
/// Keeps the existing public API intact for callers that use `SchemaRegistry` directly.
pub struct SchemaRegistry {
    observer: SchemaObserver,
    naming: NamingRegistry,
    config: RegistryConfig,
    column_collisions: Vec<ColumnCollision>,
}

/// Split the wide tables of `schemas` and apply the 1600-column guard, at the thresholds of `config` (#200). The
/// keys of each table are read in `stats`, as Pass 1 saw them, so a snapshot is enough. Runs after the TOML and
/// the column groups, which then see every key: a table they already changed (a strategy override, a grid) is not
/// split again, nor is a table already split, so a second call changes nothing. Returns the overflow warnings.
/// `schemas` split at the thresholds of `config`, each table it cuts keeping its keys above `config.group_floor`
/// instead of the stable ones, without the guard (#238): the tables
/// as the automatic column groups see them, each wide table keeping the keys of its groups to be. Pass 1 samples
/// their rows; the groups are proposed on them, then applied to the schema before the split. Quiet: the real split
/// logs its strategies (#208).
#[must_use]
pub fn group_view(
    schemas: &[crate::schema::table_schema::TableSchema],
    stats: &[ColumnStats],
    config: &RegistryConfig,
) -> Vec<crate::schema::table_schema::TableSchema> {
    let mut view = schemas.to_vec();
    let mut finalizer = SchemaFinalizer::new(config, false);
    finalizer.quiet = true;
    // the strategies as the real split decides them (a Unpivot stays a Unpivot), the keys kept down to the floor
    finalizer.keep_threshold = Some(config.group_floor);
    finalizer.split(&mut view, stats);
    view
}

/// The tables the Pass 1 samples (#152): [`group_view`], where a table the split unpivots (no data column left, its
/// values of one type) is its pre-split table cut to its keys above `group_floor`, so that `--suggest` checks its suffix
/// grid on data (#199) without reading the file again. A cut with more keys than the grouping reads stays an unpivot.
#[must_use]
pub fn sample_view(
    schemas: &[crate::schema::table_schema::TableSchema],
    stats: &[ColumnStats],
    config: &RegistryConfig,
) -> Vec<crate::schema::table_schema::TableSchema> {
    let mut view = group_view(schemas, stats, config);
    let by_name: std::collections::HashMap<&str, &crate::schema::table_schema::TableSchema> =
        schemas.iter().map(|s| (s.name.as_str(), s)).collect();
    for table in &mut view {
        let Some(&pre) = by_name.get(table.name.as_str()) else {
            continue;
        };
        let pivoted = table.data_columns().next().is_none()
            && matches!(
                pre.inferred_strategy,
                crate::schema::table_schema::InferredStrategy::Columns
            );
        if let Some(cut) = pivoted
            .then(|| floor_cut(pre, stats, config.group_floor))
            .flatten()
        {
            *table = cut;
        }
    }
    view
}

/// `table` with only its data columns present in at least `floor` of its rows; `None` past the columns the grouping
/// reads (`MAX_COLUMNS`).
fn floor_cut(
    table: &crate::schema::table_schema::TableSchema,
    stats: &[ColumnStats],
    floor: f64,
) -> Option<crate::schema::table_schema::TableSchema> {
    let keys = crate::schema::finalizer::table_keys(table, stats);
    #[allow(clippy::cast_precision_loss)] // row counts are far below 2^52
    let rows = table.row_count.max(1) as f64;
    let mut cut = table.clone();
    cut.columns.retain(|c| {
        #[allow(clippy::cast_precision_loss)]
        let above = |k: &ColumnStats| k.total_count as f64 / rows >= floor;
        c.is_generated || c.is_parent_fk || keys.get(&c.original_name).is_some_and(above)
    });
    (cut.data_columns().count() <= crate::schema::grouping::lexical::MAX_COLUMNS).then_some(cut)
}

pub fn split_wide_tables(
    schemas: &mut Vec<crate::schema::table_schema::TableSchema>,
    stats: &[ColumnStats],
    config: &RegistryConfig,
) -> Vec<OverflowWarning> {
    SchemaFinalizer::new(config, true).split(schemas, stats)
}

impl SchemaRegistry {
    #[must_use]
    pub fn new(config: RegistryConfig) -> Self {
        Self {
            observer: SchemaObserver::new(config.text_threshold),
            naming: NamingRegistry::new(),
            config,
            column_collisions: Vec::new(),
        }
    }

    pub fn observe_root(&mut self, root_name: &str, obj: &serde_json::Map<String, Value>) {
        self.observer.observe_root(root_name, obj);
    }

    /// `observe_root` for the row `row` of the file, from a Pass 1 worker (#90).
    pub fn observe_row(&mut self, row: u64, root_name: &str, obj: &serde_json::Map<String, Value>) {
        self.observer.observe_row(row, root_name, obj);
    }

    /// Convert all accumulated observations into finalized `TableSchema` objects,
    /// sorted topologically (parents before children).
    /// The PG column-limit guard is NOT applied — Pass 1 runs use `split_wide_tables`, which applies it.
    pub fn finalize(&mut self) -> Vec<crate::schema::table_schema::TableSchema> {
        let mut schemas = self.finalize_before_split();
        let stats = self.collect_stats();
        self.finalizer(false).split(&mut schemas, &stats);
        schemas
    }

    /// The schema before the split of the wide tables (#200): `split_wide_tables` does it later, once the
    /// overrides and the column groups have seen every key.
    pub fn finalize_before_split(&mut self) -> Vec<crate::schema::table_schema::TableSchema> {
        self.observer.drop_null_shadows();
        let (schemas, collisions) = self
            .finalizer(false)
            .run(&self.observer.tables, &mut self.naming);
        self.column_collisions = collisions;
        schemas
    }

    /// The tables whose rows Pass 1 samples for the automatic column groups: [`group_view`] at the registry's
    /// thresholds (#238).
    pub fn split_view(
        &self,
        schemas: &[crate::schema::table_schema::TableSchema],
        stats: &[ColumnStats],
    ) -> Vec<crate::schema::table_schema::TableSchema> {
        sample_view(schemas, stats, &self.config)
    }

    fn finalizer(&self, apply_pg_guard: bool) -> SchemaFinalizer {
        SchemaFinalizer::new(&self.config, apply_pg_guard)
    }

    /// Collect type distribution statistics for every data column (excluding j2s_ generated columns).
    /// Call after `finalize()` — uses the same naming registry for consistent table/column names.
    pub fn collect_stats(&mut self) -> Vec<ColumnStats> {
        self.observer.drop_null_shadows();
        inspector::collect_stats(&self.observer, &mut self.naming)
    }

    #[must_use]
    pub fn truncated_names(&self) -> &[TruncatedName] {
        self.naming.truncated_names()
    }

    #[must_use]
    pub fn column_collisions(&self) -> &[ColumnCollision] {
        &self.column_collisions
    }

    /// Merge all observations from `other` into `self`.
    /// Used after parallel Pass 1: each worker builds its own registry, then
    /// they are all merged into one before calling `finalize()`.
    /// The `NamingRegistry` is NOT merged — it is recomputed by `finalize()`.
    pub fn merge(&mut self, other: Self) {
        // No `..` (#111): settings are the same in every worker, naming and collisions come from `finalize()`.
        let Self {
            observer,
            naming: _,
            config: _,
            column_collisions: _,
        } = other;
        self.observer.merge(observer);
    }

    pub fn anomaly_iter(&self) -> impl Iterator<Item = (&str, &str, &TypeTracker)> {
        self.observer.anomaly_iter()
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods, clippy::too_many_lines))]
mod tests {
    use super::*;

    use crate::schema::table_schema::ChildKind;
    use crate::schema::type_tracker::PgType;

    use crate::schema::test_support::*;
    use serde_json::json;

    /// A field that is an object (or an array of objects) in some rows and `null` in the others is only its child
    /// table, in either order and in the statistics too; one that also holds a scalar keeps its column (#83).
    #[test]
    fn an_object_null_in_some_rows_gets_no_column() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        for obj in [
            json!({"geo": null, "parts": null, "tag": {"a": 1}}),
            json!({"geo": {"x": 1}, "parts": [{"y": 2}], "tag": "free text"}),
            json!({"geo": null, "parts": null, "tag": null}),
        ] {
            reg.observe_root("t", make_root(&obj));
        }
        let schemas = reg.finalize();
        let root = schemas.iter().find(|s| s.name == "t").unwrap();
        let data: Vec<&str> = root
            .columns
            .iter()
            .filter(|c| !c.is_generated)
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(data, ["tag"], "geo and parts are child tables only");
        assert!(schemas.iter().any(|s| s.name == "t_geo"));
        assert!(schemas.iter().any(|s| s.name == "t_parts"));
        let stats = reg.collect_stats();
        assert!(!stats
            .iter()
            .any(|c| c.column_name == "geo" || c.column_name == "parts"));
    }

    /// After a parallel Pass 1, a worker that saw only the `null`s and one that saw the objects merge into the child
    /// table alone (#83).
    #[test]
    fn an_object_null_in_one_worker_gets_no_column_after_the_merge() {
        let worker = |obj: serde_json::Value| {
            let mut reg = SchemaRegistry::new(RegistryConfig::default());
            reg.observe_root("t", make_root(&obj));
            reg
        };
        let mut reg = worker(json!({"id": 1, "geo": null}));
        reg.merge(worker(json!({"id": 2, "geo": {"x": 1}})));
        let schemas = reg.finalize();
        let root = schemas.iter().find(|s| s.name == "t").unwrap();
        assert!(root.find_by_original("geo").is_none());
        assert!(schemas.iter().any(|s| s.name == "t_geo"));
    }

    #[test]
    fn test_flat_object() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({"name": "Alice", "age": 30});
        reg.observe_root("users", make_root(&obj));
        let schemas = reg.finalize();
        assert_eq!(schemas.len(), 1);
        let s = &schemas[0];
        assert_eq!(s.name, "users");
        assert!(s.find_by_original("name").is_some());
        assert!(s.find_by_original("age").is_some());
    }

    #[test]
    fn test_nested_object_creates_child_table() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({"name": "Alice", "address": {"city": "Paris"}});
        reg.observe_root("users", make_root(&obj));
        let schemas = reg.finalize();
        assert_eq!(schemas.len(), 2);
        let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(names.contains(&"users"));
        assert!(names.contains(&"users_address"));
    }

    #[test]
    fn test_scalar_array_becomes_array_column() {
        // #84: no junction table, the array is a column of its parent
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({"id": 1, "tags": ["rust", "sql"]});
        reg.observe_root("users", make_root(&obj));
        let schemas = reg.finalize();
        assert_eq!(
            schemas.len(),
            1,
            "got {:?}",
            schemas.iter().map(|s| &s.name).collect::<Vec<_>>()
        );
        let tags = schemas[0]
            .find_by_original("tags")
            .expect("`tags` must be a column of `users`");
        assert!(
            matches!(tags.pg_type, PgType::Array(_)),
            "got {:?}",
            tags.pg_type
        );
    }

    #[test]
    fn test_array_of_objects() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({"id": 1, "orders": [{"amount": 100}, {"amount": 200}]});
        reg.observe_root("users", make_root(&obj));
        let schemas = reg.finalize();
        assert_eq!(schemas.len(), 2);
        let orders = schemas.iter().find(|s| s.name == "users_orders").unwrap();
        assert_eq!(orders.parent_table, Some("users".to_string()));
        assert!(orders.has_order_column());
    }

    #[test]
    fn test_topological_order() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({"a": {"b": {"c": 1}}});
        reg.observe_root("root", make_root(&obj));
        let schemas = reg.finalize();
        // root must come before root_a, root_a before root_a_b
        let pos = |name: &str| schemas.iter().position(|s| s.name == name).unwrap();
        assert!(pos("root") < pos("root_a"));
        assert!(pos("root_a") < pos("root_a_b"));
    }

    /// A JSON field name containing '.' must produce a child table at depth 1, not depth 2.
    /// Without normalization, "root.v1.0" splits into path `["root","v1","0"]` → depth 2,
    /// breaking topological sort and Pass 2 flush order.
    #[test]
    fn test_dotted_field_name_correct_depth() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        // "v1.0" is a direct child of root — should produce depth 1
        let obj = json!({ "v1.0": { "count": 42 } });
        reg.observe_root("root", make_root(&obj));
        let schemas = reg.finalize();

        let child = schemas
            .iter()
            .find(|s| s.name.contains("v1_0"))
            .unwrap_or_else(|| {
                panic!(
                    "table with v1_0 not found — got: {:?}",
                    schemas.iter().map(|s| &s.name).collect::<Vec<_>>()
                )
            });
        assert_eq!(
            child.depth, 1,
            "direct child with dotted name must be at depth 1, got depth {}",
            child.depth
        );
        assert_eq!(
            child.parent_table.as_deref(),
            Some("root"),
            "parent must be root, got {:?}",
            child.parent_table
        );
    }

    /// `ObjectArray` field with '.' in name must also produce correct depth.
    #[test]
    fn test_dotted_field_name_array_correct_depth() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({ "v1.0": [{"x": 1}, {"x": 2}] });
        reg.observe_root("root", make_root(&obj));
        let schemas = reg.finalize();

        let child = schemas
            .iter()
            .find(|s| s.name.contains("v1_0"))
            .unwrap_or_else(|| {
                panic!(
                    "table with v1_0 not found — got: {:?}",
                    schemas.iter().map(|s| &s.name).collect::<Vec<_>>()
                )
            });
        assert_eq!(
            child.depth, 1,
            "direct array child with dotted name must be at depth 1, got depth {}",
            child.depth
        );
    }

    /// Parity: observing rows split across two registries then merging must equal
    /// observing all rows on a single registry — for a flat table.
    #[test]
    fn test_registry_merge_parity_flat() {
        let rows = vec![
            json!({"name": "Alice", "age": 30}),
            json!({"name": "Bob",   "age": 25}),
            json!({"name": "Carol", "age": 40, "email": "carol@example.com"}),
            json!({"name": "Dave",  "age": null}),
        ];

        // Single registry
        let mut single = SchemaRegistry::new(RegistryConfig::default());
        for row in &rows {
            single.observe_root("users", make_root(row));
        }
        let schemas_single = single.finalize();

        // Split across two registries, then merge
        let mut reg_a = SchemaRegistry::new(RegistryConfig::default());
        let mut reg_b = SchemaRegistry::new(RegistryConfig::default());
        for row in &rows[..2] {
            reg_a.observe_root("users", make_root(row));
        }
        for row in &rows[2..] {
            reg_b.observe_root("users", make_root(row));
        }
        reg_a.merge(reg_b);
        let schemas_merged = reg_a.finalize();

        assert_eq!(
            schemas_single.len(),
            schemas_merged.len(),
            "table count must match"
        );
        let s = schemas_single.iter().find(|s| s.name == "users").unwrap();
        let m = schemas_merged.iter().find(|s| s.name == "users").unwrap();
        assert_eq!(s.columns.len(), m.columns.len(), "column count must match");
        for col in &s.columns {
            let mc = m
                .columns
                .iter()
                .find(|c| c.name == col.name)
                .unwrap_or_else(|| panic!("column {} missing from merged schema", col.name));
            assert_eq!(col.pg_type, mc.pg_type, "pg_type mismatch for {}", col.name);
            assert_eq!(
                col.not_null, mc.not_null,
                "not_null mismatch for {}",
                col.name
            );
        }
    }

    /// Parity: multi-table schema (nested object) split across two registries.
    #[test]
    fn test_registry_merge_parity_nested() {
        let rows = vec![
            json!({"id": 1, "address": {"city": "Paris", "zip": "75001"}}),
            json!({"id": 2, "address": {"city": "Lyon"}}),
            json!({"id": 3, "address": {"city": "Nice", "zip": "06000", "country": "FR"}}),
        ];

        let mut single = SchemaRegistry::new(RegistryConfig::default());
        for row in &rows {
            single.observe_root("users", make_root(row));
        }
        let schemas_single = single.finalize();

        let mut reg_a = SchemaRegistry::new(RegistryConfig::default());
        let mut reg_b = SchemaRegistry::new(RegistryConfig::default());
        for row in &rows[..2] {
            reg_a.observe_root("users", make_root(row));
        }
        for row in &rows[2..] {
            reg_b.observe_root("users", make_root(row));
        }
        reg_a.merge(reg_b);
        let schemas_merged = reg_a.finalize();

        assert_eq!(
            schemas_single.len(),
            schemas_merged.len(),
            "table count: single={}, merged={}",
            schemas_single.len(),
            schemas_merged.len()
        );
        for s in &schemas_single {
            let m = schemas_merged
                .iter()
                .find(|ms| ms.name == s.name)
                .unwrap_or_else(|| panic!("table {} missing from merged schema", s.name));
            assert_eq!(
                s.columns.len(),
                m.columns.len(),
                "column count mismatch for table {}",
                s.name
            );
        }
    }

    // ── Dot-in-key regression tests ──────────────────────────────────────────

    /// A JSON object field named "foo.bar" must NOT be merged with "`foo_bar`".
    /// Both are scalar columns → they should be two distinct columns in root.
    #[test]
    fn dot_in_scalar_field_distinct_from_underscore() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        reg.observe_root("root", make_root(&json!({"foo.bar": 1, "foo_bar": 2})));
        let schemas = reg.finalize();
        let root = schemas.iter().find(|s| s.name == "root").unwrap();
        assert!(
            root.find_by_original("foo.bar").is_some(),
            "column 'foo.bar' must be present in root"
        );
        assert!(
            root.find_by_original("foo_bar").is_some(),
            "column 'foo_bar' must be present in root"
        );
    }

    /// A field "foo.bar" that is an object must NOT be merged with a field
    /// "`foo_bar`" that is also an object. They must produce two distinct child
    /// tables, not one merged table.
    #[test]
    fn dot_in_object_field_creates_distinct_child_table() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        reg.observe_root("root", make_root(&json!({"foo.bar": {"baz": 1}})));
        reg.observe_root("root", make_root(&json!({"foo_bar": {"baz": 2}})));
        let schemas = reg.finalize();
        // root + two distinct children = 3 schemas total
        assert_eq!(
            schemas.len(),
            3,
            "expected root + 2 distinct child tables, got: {:?}",
            schemas.iter().map(|s| &s.name).collect::<Vec<_>>()
        );
    }

    #[test]
    fn pg_array_mixed_field_flat_table_single_array_column() {
        let mut reg = pg_array_reg(usize::MAX);
        for v in [
            json!({"id": 1, "tags": "bio"}),
            json!({"id": 2, "tags": ["bio", "vegan"]}),
            json!({"id": 3, "tags": "local"}),
        ] {
            reg.observe_root("products", make_root(&v));
        }
        let schemas = reg.finalize();
        let products = schemas.iter().find(|s| s.name == "products").unwrap();
        assert_single_array_col(products, "tags");
        assert!(
            reg.column_collisions().is_empty(),
            "no spurious collision: {:?}",
            reg.column_collisions()
        );
    }

    #[test]
    fn pg_array_mixed_field_widens_element_type() {
        // scalar integer + text elements → TEXT[] (otherwise text elements would be NULLed)
        let mut reg = pg_array_reg(usize::MAX);
        for v in [json!({"codes": 5}), json!({"codes": ["a", "b"]})] {
            reg.observe_root("products", make_root(&v));
        }
        let schemas = reg.finalize();
        let col = schemas[0].find_by_original("codes").unwrap();
        assert_eq!(col.pg_type, PgType::Array(Box::new(PgType::Text)));
    }

    /// Strings make a `TEXT[]`, never a `VARCHAR(n)[]` (#87); numbers keep their own type.
    #[test]
    fn pg_array_of_strings_is_text_whatever_their_length() {
        let mut reg = pg_array_reg(usize::MAX);
        let row = json!({"tags": ["a", "bc"], "mixed": [1, "a"], "ints": [1, 2], "half": "bio"});
        reg.observe_root("products", make_root(&row));
        reg.observe_root("products", make_root(&json!({"half": ["bio", "vegan"]})));
        let schemas = reg.finalize();
        let type_of = |name: &str| schemas[0].find_by_original(name).unwrap().pg_type.clone();
        let text = PgType::Array(Box::new(PgType::Text));
        assert_eq!(
            [
                type_of("tags"),
                type_of("mixed"),
                type_of("ints"),
                type_of("half")
            ],
            [
                text.clone(),
                text.clone(),
                PgType::Array(Box::new(PgType::Integer)),
                text
            ]
        );
    }

    #[test]
    fn pg_array_mixed_field_schema_report_single_widened_entry() {
        let mut reg = pg_array_reg(usize::MAX);
        for v in [json!({"codes": 5}), json!({"codes": ["a", "b"]})] {
            reg.observe_root("products", make_root(&v));
        }
        reg.finalize();
        let stats = reg.collect_stats();
        let codes: Vec<_> = stats.iter().filter(|s| s.column_name == "codes").collect();
        assert_eq!(
            codes.len(),
            1,
            "mixed field must appear once in the schema report: {codes:?}"
        );
        assert_eq!(
            codes[0].pg_type,
            PgType::Array(Box::new(PgType::Text)),
            "report type must match the DDL"
        );
    }

    #[test]
    fn pg_array_mixed_field_across_parallel_workers() {
        // worker A sees only scalars, worker B only arrays: the decision is taken after merge.
        let mut reg_a = pg_array_reg(usize::MAX);
        let mut reg_b = pg_array_reg(usize::MAX);
        reg_a.observe_root("products", make_root(&json!({"tags": "bio"})));
        reg_b.observe_root("products", make_root(&json!({"tags": ["bio", "vegan"]})));
        reg_a.merge(reg_b);
        let schemas = reg_a.finalize();
        assert_single_array_col(&schemas[0], "tags");
    }

    #[test]
    fn pg_array_scalar_and_empty_array_stays_scalar() {
        // `[]` is never observed: a field with only scalars and empty arrays stays a scalar column
        // (Pass 2 writes NULL for `[]`) — no array column, no duplicate.
        let mut reg = pg_array_reg(usize::MAX);
        for v in [json!({"tags": "bio"}), json!({"tags": []})] {
            reg.observe_root("products", make_root(&v));
        }
        let schemas = reg.finalize();
        let cols: Vec<_> = schemas[0]
            .columns
            .iter()
            .filter(|c| c.original_name == "tags")
            .collect();
        assert_eq!(cols.len(), 1);
        assert!(
            !matches!(cols[0].pg_type, PgType::Array(_)),
            "got {:?}",
            cols[0].pg_type
        );
    }

    #[test]
    fn pg_array_scalar_and_object_array_unchanged() {
        // array of objects keeps the ObjectArray child-table route, even with the flag on.
        let mut reg = pg_array_reg(usize::MAX);
        for v in [
            json!({"items": "none"}),
            json!({"items": [{"a": 1}, {"a": 2}]}),
        ] {
            reg.observe_root("products", make_root(&v));
        }
        let schemas = reg.finalize();
        let products = schemas.iter().find(|s| s.name == "products").unwrap();
        let items = products
            .find_by_original("items")
            .expect("scalar column kept");
        assert!(!matches!(items.pg_type, PgType::Array(_)));
        let child = schemas
            .iter()
            .find(|s| s.name == "products_items")
            .expect("ObjectArray child table");
        assert_eq!(child.child_kind, Some(ChildKind::ObjectArray));
    }

    /// A key seen both as an object and as an array of objects is an array of objects, whatever the order (#169): the
    /// first form seen used to win, and an `Object` table has no room for the elements of an array.
    #[test]
    fn a_key_seen_as_object_and_as_array_of_objects_is_an_object_array() {
        let object = json!({"id": 1, "x": {"a": 1}});
        let array = json!({"id": 2, "x": [{"a": 2}, {"a": 3}]});
        for rows in [[&object, &array], [&array, &object]] {
            let mut reg = SchemaRegistry::new(RegistryConfig::default());
            for row in rows {
                reg.observe_root("p", make_root(row));
            }
            let schemas = reg.finalize();
            let x = schemas.iter().find(|s| s.name == "p_x").unwrap();
            assert_eq!(x.child_kind, Some(ChildKind::ObjectArray), "{rows:?}");
            assert!(x.has_order_column(), "{rows:?}");
        }
    }

    /// Parallel Pass 1 (#169): a worker that saw only the object and one that saw only the array give the array form,
    /// whichever is merged into the other.
    #[test]
    fn merging_workers_keeps_the_array_form_of_a_key_in_both_directions() {
        let observe = |row: &Value| {
            let mut reg = SchemaRegistry::new(RegistryConfig::default());
            reg.observe_root("p", make_root(row));
            reg
        };
        let (object, array) = (json!({"x": {"a": 1}}), json!({"x": [{"a": 2}]}));
        for (first, second) in [(&object, &array), (&array, &object)] {
            let mut merged = observe(first);
            merged.merge(observe(second));
            let schemas = merged.finalize();
            let x = schemas.iter().find(|s| s.name == "p_x").unwrap();
            assert_eq!(
                x.child_kind,
                Some(ChildKind::ObjectArray),
                "{first} merged with {second}"
            );
        }
    }
}
