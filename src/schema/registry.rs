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
//! - fn `SchemaRegistry::finalize_before_split` — le schéma avant le split des tables larges (#200).
//! - fn `SchemaRegistry::split_view` — `sample_view` au seuil du registre, celle qu'échantillonne la Pass 1 (#200, #238, #152).
//! - fn `SchemaRegistry::finalizer` — le `SchemaFinalizer` aux seuils du registre.
//! - fn `group_view` — le schéma coupé comme si les clés stables étaient celles au-dessus du plancher des groupes : ce que voient les groupes automatiques (#238).
//! - fn `sample_view` — les tables qu'échantillonne la Pass 1 : `group_view`, une table pivotée y étant sa table d'avant le split réduite au plancher (#152).
//! - fn `floor_cut` — une table réduite à ses colonnes présentes dans au moins le plancher de ses lignes.
//! - fn `split_wide_tables` — split des tables larges et guard 1600-colonnes, après les surcharges et les groupes (#200).
//! - fn `SchemaRegistry::collect_stats` — délègue à `inspector::collect_stats`.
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
    // the strategies as the real split decides them (a Pivot stays a Pivot), the keys kept down to the floor
    finalizer.keep_threshold = Some(config.group_floor);
    finalizer.split(&mut view, stats);
    view
}

/// The tables the Pass 1 samples (#152): [`group_view`], where a table the split pivots (no data column left, its
/// values of one type) is its pre-split table cut to its keys above `group_floor`, so that `--suggest` checks its suffix
/// grid on data (#199) without reading the file again. A cut with more keys than the grouping reads stays a pivot.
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
    use crate::schema::cascading::scoring::{child_compatibility_score, pairwise_jaccard_min};
    use crate::schema::finalizer::*;
    use crate::schema::table_schema::{ChildKind, ColumnSchema, InferredStrategy, TableSchema};
    use crate::schema::type_tracker::PgType;
    use crate::schema::wide_strategies::apply_flatten;
    use serde_json::json;

    fn make_root(value: &Value) -> &serde_json::Map<String, Value> {
        value.as_object().unwrap()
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

    /// A schema already split (a snapshot the UI saved) is split again unchanged (#200).
    #[test]
    fn splitting_an_already_split_schema_changes_nothing() {
        let config = RegistryConfig {
            wide_column_threshold: 5,
            ..RegistryConfig::default()
        };
        let mut reg = SchemaRegistry::new(config.clone());
        for i in 0..40 {
            let obj =
                json!({"id": i, "attrs": {format!("a{}", i % 20): i, format!("b{}", i % 20): "x"}});
            reg.observe_root("items", make_root(&obj));
        }
        let mut schemas = reg.finalize_before_split();
        let stats = reg.collect_stats();
        split_wide_tables(&mut schemas, &stats, &config);
        assert!(
            schemas.iter().any(|s| s.name == "items_attrs_wide"),
            "the table is split"
        );
        let once = serde_json::to_string(&schemas).unwrap();
        split_wide_tables(&mut schemas, &stats, &config);
        assert_eq!(serde_json::to_string(&schemas).unwrap(), once);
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

    #[test]
    fn test_wide_object_pivot_homogeneous() {
        // 3 numeric keys → threshold=2 → Pivot suggéré → split identité/compagnon (issue #45).
        let mut reg = SchemaRegistry::new(RegistryConfig {
            wide_column_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "id": 1,
            "nutrients": {
                "vitamin_c": 10.5,
                "iron": 2.3,
                "calcium": 50.0
            }
        });
        reg.observe_root("ingredient", make_root(&obj));
        let schemas = reg.finalize();

        // Identité : garde le nom, colonnes générées seulement (rétention inconditionnelle à zéro).
        let identity = schemas
            .iter()
            .find(|s| s.name == "ingredient_nutrients")
            .expect("identity table should exist");
        assert!(matches!(
            &identity.inferred_strategy,
            InferredStrategy::AutoSplit { .. }
        ));
        assert_eq!(
            identity.data_columns().count(),
            0,
            "identity retains no data column"
        );

        // Compagnon : (key, value) EAV, toutes les clés.
        let companion = schemas
            .iter()
            .find(|s| s.name == "ingredient_nutrients_pivot")
            .expect("companion table should exist");
        assert_eq!(companion.inferred_strategy, InferredStrategy::Pivot);
        assert!(companion.find_by_original("key").is_some());
        assert!(companion.find_by_original("value").is_some());
        assert_eq!(companion.data_columns().count(), 2);
    }

    #[test]
    fn test_wide_object_heterogeneous_without_rare_key_stays_columns() {
        // Mixed types (string + numeric) → split by frequency (#200); on one row every key is frequent:
        // nothing would go to the companion, so the table stays Columns, with no empty `_wide`.
        let mut reg = SchemaRegistry::new(RegistryConfig {
            wide_column_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "id": 1,
            "meta": {
                "color": "red",
                "weight": 1.5,
                "active": true
            }
        });
        reg.observe_root("item", make_root(&obj));
        let schemas = reg.finalize();

        let meta = schemas.iter().find(|s| s.name == "item_meta");
        assert!(meta.is_some(), "meta table should exist");
        let m = meta.unwrap();
        assert_eq!(m.inferred_strategy, InferredStrategy::Columns);
        assert_eq!(m.data_columns().count(), 3);
        assert!(!schemas.iter().any(|s| s.name == "item_meta_wide"));
    }

    #[test]
    fn test_wide_children_excluded() {
        // This fixture has no real nested child under "nutrients" (all 3 keys are scalar) — it
        // exercises the identity/companion split (issue #45) with zero real children, not
        // "children silently absorbed". The only table parented to the identity must be its own
        // `_pivot` companion — a real orphaned child (if the split ever mis-parents one) would
        // show up here as an extra, unexpected entry.
        let mut reg = SchemaRegistry::new(RegistryConfig {
            wide_column_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "id": 1,
            "nutrients": {
                "vitamin_c": 10.5,
                "iron": 2.3,
                "calcium": 50.0
            }
        });
        reg.observe_root("ingredient", make_root(&obj));
        let schemas = reg.finalize();

        let children_of_identity: Vec<&str> = schemas
            .iter()
            .filter(|s| s.parent_table.as_deref() == Some("ingredient_nutrients"))
            .map(|s| s.name.as_str())
            .collect();
        assert_eq!(
            children_of_identity,
            vec!["ingredient_nutrients_pivot"],
            "only the companion should be parented to the identity — no orphan real child"
        );
    }

    // -----------------------------------------------------------------------
    // pairwise_jaccard_min performance + correctness
    // -----------------------------------------------------------------------

    /// 10 000 pure-container siblings (no data columns) must short-circuit, not go pairwise.
    /// Checked by scaling ratio (2.5k → 10k), not wall-clock, so slow CI runners don't flake:
    /// O(N log N) grows ≈ ×4.7, O(N²) ≈ ×16.
    #[test]
    fn test_jaccard_large_pure_containers_fast() {
        // Each genome child has one contig sub-object (making the genome a pure container).
        let run = |n: usize| {
            let mut reg = SchemaRegistry::new(RegistryConfig {
                sibling_jaccard: 0.0,
                ..Default::default()
            });
            let mut genomes = serde_json::Map::new();
            for i in 0..n {
                genomes.insert(
                    format!("gcf_{i:05}"),
                    json!({ format!("nc_{i:05}"): { "is_circular": false } }),
                );
            }
            let root = json!({ "id": 1, "genomes": Value::Object(genomes) });
            reg.observe_root("root", make_root(&root));
            let start = std::time::Instant::now();
            let schemas = reg.finalize();
            (start.elapsed(), schemas)
        };

        let (small, _) = run(2_500);
        let (large, schemas) = run(10_000);
        let ratio = large.as_secs_f64() / small.as_secs_f64().max(1e-6);
        assert!(
            ratio < 9.0,
            "finalize() grew ×{ratio:.1} from 2.5k to 10k pure-container siblings ({small:?} → {large:?}) — likely O(N²)"
        );

        // The genomes table must have become a SiblingCollapse
        let genomes_schema = schemas.iter().find(|s| s.name == "root_genomes");
        assert!(genomes_schema.is_some(), "root_genomes table must exist");
        assert!(
            matches!(
                genomes_schema.unwrap().inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "root_genomes must be SiblingCollapse"
        );
    }

    /// 500 homogeneous siblings (identical schemas) → all similar → collapsed into `SiblingCollapse`.
    #[test]
    fn test_jaccard_large_homogeneous_collapses() {
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_jaccard: 0.0,
            ..Default::default()
        });

        let mut langs = serde_json::Map::new();
        for i in 0..500usize {
            langs.insert(
                format!("lang_{i:03}"),
                json!({ "name": "foo", "value": 42 }),
            );
        }
        let root = json!({ "id": 1, "translations": Value::Object(langs) });
        reg.observe_root("root", make_root(&root));

        let schemas = reg.finalize();
        let translations = schemas.iter().find(|s| s.name == "root_translations");
        assert!(
            matches!(
                translations.unwrap().inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "500 identical siblings must collapse into SiblingCollapse"
        );
    }

    /// Large group where one sibling has a completely different schema → must NOT collapse.
    #[test]
    fn test_jaccard_outlier_in_large_group_rejected() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());

        let mut items = serde_json::Map::new();
        // 299 siblings with {a, b, c}
        for i in 0..299usize {
            items.insert(format!("item_{i:03}"), json!({ "a": 1, "b": 2, "c": 3 }));
        }
        // 1 outlier with completely different columns {x, y, z}
        items.insert(
            "item_outlier".to_string(),
            json!({ "x": 10, "y": 20, "z": 30 }),
        );

        let root = json!({ "id": 1, "items": Value::Object(items) });
        reg.observe_root("root", make_root(&root));

        let schemas = reg.finalize();
        let items_schema = schemas.iter().find(|s| s.name == "root_items");
        assert!(items_schema.is_some(), "root_items table must exist");
        assert!(
            !matches!(
                items_schema.unwrap().inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "group with outlier (0 column overlap) must not collapse into SiblingCollapse"
        );
    }

    /// Pure-container check must short-circuit BEFORE `HashSet` construction.
    /// Verified via direct call to `pairwise_jaccard_min` with schemas that have
    /// only generated columns (`data_columns()` yields nothing).
    #[test]
    #[allow(clippy::too_many_lines)] // single test case with verbose setup
    #[allow(clippy::float_cmp)] // exact boundary values (0.0/1.0) from explicit early-return branches
    fn test_jaccard_pure_containers_early_exit() {
        use crate::schema::table_schema::ColumnSchema;

        // All siblings are pure containers → must return 1.0.
        let schemas: Vec<TableSchema> = (0..5)
            .map(|i| {
                let mut s = TableSchema::new(format!("s{i}"), vec![format!("s{}", i)], 1);
                s.columns
                    .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
                s
            })
            .collect();
        let indices: Vec<usize> = (0..5).collect();
        assert_eq!(
            pairwise_jaccard_min(&schemas, &indices),
            1.0,
            "all pure-container siblings must return 1.0"
        );

        // Mixed: 4 pure containers + 1 with a real data column → must NOT return 1.0
        // (Jaccard between the data sibling and each pure container = 0).
        let mut schemas_mixed = schemas;
        schemas_mixed[2].columns.push(ColumnSchema {
            name: "val".to_string(),
            original_name: "val".to_string(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });
        assert_eq!(
            pairwise_jaccard_min(&schemas_mixed, &indices),
            0.0,
            "one data sibling among pure containers must give Jaccard 0.0"
        );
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

    // -------------------------------------------------------------------------
    // apply_flatten
    // -------------------------------------------------------------------------

    fn make_parent_child(parent_name: &str, child_name: &str) -> Vec<TableSchema> {
        let mut parent =
            TableSchema::new(parent_name.to_string(), vec![parent_name.to_string()], 0);
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        parent.columns.push(ColumnSchema {
            name: "name".to_string(),
            original_name: "name".to_string(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });

        let mut child = TableSchema::new(
            child_name.to_string(),
            vec![parent_name.to_string(), child_name.to_string()],
            1,
        );
        child.parent_table = Some(parent_name.to_string());
        child.child_kind = Some(ChildKind::Object);
        child
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        child.columns.push(ColumnSchema::parent_fk(parent_name));
        child.columns.push(ColumnSchema {
            name: "val".to_string(),
            original_name: "val".to_string(),
            pg_type: PgType::Text,
            not_null: false,
            is_generated: false,
            is_parent_fk: false,
            numeric_scale: None,
        });

        vec![parent, child]
    }

    #[test]
    fn test_apply_flatten_table_not_found_returns_err() {
        let mut schemas = make_parent_child("users", "addr");
        let result = apply_flatten(&mut schemas, "nonexistent", "", 1);
        assert!(
            result.is_err(),
            "should return Err when child table not found"
        );
    }

    #[test]
    fn test_apply_flatten_root_table_returns_err() {
        let mut schemas = make_parent_child("users", "addr");
        // Try to flatten a root table (no parent)
        let result = apply_flatten(&mut schemas, "users", "", 1);
        assert!(
            result.is_err(),
            "should return Err when flattening a root table"
        );
    }

    #[test]
    fn test_apply_flatten_success() {
        let mut schemas = make_parent_child("users", "addr");
        let result = apply_flatten(&mut schemas, "addr", "", 1);
        assert!(result.is_ok());
        assert!(
            !schemas.iter().any(|s| s.name == "addr"),
            "child should be removed after flatten"
        );
    }

    // -------------------------------------------------------------------------
    // apply_column_limit_guard
    // -------------------------------------------------------------------------

    fn make_wide_schema(name: &str, parent: Option<&str>, data_col_count: usize) -> TableSchema {
        let mut s = TableSchema::new(name.to_string(), vec![name.to_string()], 0);
        s.columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        if let Some(p) = parent {
            s.columns.push(ColumnSchema::parent_fk(p));
            s.parent_table = Some(p.to_string());
        }
        for i in 0..data_col_count {
            s.columns.push(ColumnSchema {
                name: format!("col_{i}"),
                original_name: format!("col_{i}"),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
        }
        s
    }

    #[test]
    fn test_column_limit_guard_converts_overflow() {
        let mut schemas = vec![make_wide_schema("t", None, 1601)];
        let warnings = apply_column_limit_guard(&mut schemas);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].table_name, "t");
        assert_eq!(warnings[0].original_column_count, 1601);

        // Only generated columns + one JSONB data column remain
        let data: Vec<_> = schemas[0].data_columns().collect();
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].name, "data");
        assert!(matches!(data[0].pg_type, PgType::Jsonb));
        assert!(matches!(
            schemas[0].inferred_strategy,
            InferredStrategy::Jsonb
        ));
    }

    #[test]
    fn test_column_limit_guard_boundary() {
        // Root table has 1 generated col (j2s_id).
        // Max safe data cols = PG_MAX_COLUMNS - 1 = 1599.
        // 1599 data + 1 generated = 1600 total → must NOT be converted.
        let mut schemas = vec![make_wide_schema("t", None, PG_MAX_COLUMNS - 1)];
        let warnings = apply_column_limit_guard(&mut schemas);
        assert!(
            warnings.is_empty(),
            "{} data cols (root) must not trigger the guard",
            PG_MAX_COLUMNS - 1
        );
        assert_eq!(schemas[0].data_columns().count(), PG_MAX_COLUMNS - 1);

        // 1600 data + 1 generated = 1601 total → must be converted.
        let mut schemas2 = vec![make_wide_schema("t", None, PG_MAX_COLUMNS)];
        let warnings2 = apply_column_limit_guard(&mut schemas2);
        assert_eq!(
            warnings2.len(),
            1,
            "{PG_MAX_COLUMNS} data cols (root) must trigger the guard"
        );

        // Child table has 2 generated cols (j2s_id + j2s_parent_id).
        // Max safe data cols = PG_MAX_COLUMNS - 2 = 1598.
        let mut schemas3 = vec![
            make_wide_schema("parent", None, 5),
            make_wide_schema("child", Some("parent"), PG_MAX_COLUMNS - 2),
        ];
        let warnings3 = apply_column_limit_guard(&mut schemas3);
        assert!(
            warnings3.is_empty(),
            "{} data cols (child) must not trigger the guard",
            PG_MAX_COLUMNS - 2
        );

        let mut schemas4 = vec![
            make_wide_schema("parent", None, 5),
            make_wide_schema("child", Some("parent"), PG_MAX_COLUMNS - 1),
        ];
        let warnings4 = apply_column_limit_guard(&mut schemas4);
        assert_eq!(
            warnings4.len(),
            1,
            "{} data cols (child) must trigger the guard",
            PG_MAX_COLUMNS - 1
        );
    }

    #[test]
    fn test_column_limit_guard_preserves_children() {
        let parent = make_wide_schema("parent", None, 1601);
        let child = make_wide_schema("child", Some("parent"), 10);
        let mut schemas = vec![parent, child];

        let warnings = apply_column_limit_guard(&mut schemas);

        assert_eq!(warnings.len(), 1);
        assert_eq!(schemas.len(), 2, "child table must not be removed");
        assert_eq!(schemas[1].name, "child");
        assert_eq!(
            schemas[1].data_columns().count(),
            10,
            "child columns must be untouched"
        );
    }

    #[test]
    fn test_column_limit_guard_converts_child_independently() {
        let parent = make_wide_schema("parent", None, 10);
        let child = make_wide_schema("child", Some("parent"), 1601);
        let mut schemas = vec![parent, child];

        let warnings = apply_column_limit_guard(&mut schemas);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].table_name, "child");
        // Parent unchanged
        assert_eq!(schemas[0].data_columns().count(), 10);
        // Child converted
        assert_eq!(schemas[1].data_columns().count(), 1);
        assert!(matches!(
            schemas[1].inferred_strategy,
            InferredStrategy::Jsonb
        ));
    }

    // -----------------------------------------------------------------------
    // SchemaFinalizer::run — apply_pg_guard flag
    // -----------------------------------------------------------------------

    #[test]
    fn test_run_with_guard_enabled_returns_overflow_warnings() {
        use crate::schema::naming::NamingRegistry;
        use indexmap::IndexMap;

        let finalizer = SchemaFinalizer::new(&RegistryConfig::default(), true);
        let mut naming = NamingRegistry::default();
        let (mut schemas, _collisions) = finalizer.run(&IndexMap::new(), &mut naming);
        let warnings = finalizer.split(&mut schemas, &[]);
        // Empty input: no schemas, no warnings.
        assert!(schemas.is_empty());
        assert!(warnings.is_empty());
    }

    #[test]
    fn test_run_with_guard_disabled_returns_no_warnings_for_wide_table() {
        use crate::schema::naming::NamingRegistry;
        use indexmap::IndexMap;

        // Guard disabled: run() must not produce OverflowWarnings even for wide tables.
        // (The actual wide-table conversion is tested via apply_column_limit_guard directly.)
        let finalizer = SchemaFinalizer::new(&RegistryConfig::default(), false);
        let mut naming = NamingRegistry::default();
        let (mut schemas, _collisions) = finalizer.run(&IndexMap::new(), &mut naming);
        let warnings = finalizer.split(&mut schemas, &[]);
        assert!(warnings.is_empty());
    }

    // -----------------------------------------------------------------------
    // T4 — exclude_absorbed_children must run AFTER apply_column_limit_guard
    // -----------------------------------------------------------------------

    #[test]
    fn test_guard_before_exclude_autosplit_overflow_removes_child() {
        // AutoSplit does not absorb children (they are separate companion tables).
        // But if the guard converts AutoSplit → Jsonb (column overflow), Jsonb DOES absorb
        // children. exclude_absorbed_children must run after the guard to see this.
        let mut parent = make_wide_schema("products", None, 1601);
        parent.inferred_strategy = InferredStrategy::AutoSplit {
            stable_threshold: 0.5,
            medium_keys: std::sync::Arc::default(),
            wide_table_name: "products_wide".to_string(),
        };
        parent.parent_table = None;

        let mut child = make_wide_schema("products_items", Some("products"), 5);
        child.parent_table = Some("products".to_string());

        let mut schemas = vec![parent, child];

        // Correct order: guard first, then exclude.
        apply_column_limit_guard(&mut schemas);
        assert!(
            matches!(schemas[0].inferred_strategy, InferredStrategy::Jsonb),
            "parent must be converted to Jsonb by the guard"
        );
        exclude_absorbed_children(&mut schemas);
        assert_eq!(
            schemas.len(),
            1,
            "child must be removed after parent becomes Jsonb"
        );
    }

    // -----------------------------------------------------------------------
    // child_compatibility_score
    // -----------------------------------------------------------------------

    fn make_schema_with_cols(
        name: &str,
        parent: Option<&str>,
        cols: &[&str],
        depth: usize,
    ) -> TableSchema {
        let mut s = TableSchema::new(
            name.to_string(),
            name.split('_')
                .map(std::string::ToString::to_string)
                .collect(),
            depth,
        );
        s.parent_table = parent.map(std::string::ToString::to_string);
        for col in cols {
            s.columns.push(ColumnSchema {
                name: col.to_string(),
                original_name: col.to_string(),
                pg_type: crate::schema::type_tracker::PgType::Integer,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
        }
        // Set path.last() to the last segment for key lookups
        s.path = name
            .split('_')
            .map(std::string::ToString::to_string)
            .collect();
        s
    }

    #[test]
    #[allow(clippy::float_cmp)] // exact boundary value (1.0) from an explicit early-return branch
    fn child_compat_no_children_is_one() {
        // Siblings A, B have no children → vacuously compatible
        let a = make_schema_with_cols("p_a", Some("p"), &["col1", "col2"], 1);
        let b = make_schema_with_cols("p_b", Some("p"), &["col1", "col2"], 1);
        let schemas = vec![make_schema_with_cols("p", None, &[], 0), a, b];
        let obj_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();
        let arr_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();
        let score = child_compatibility_score(&schemas, &[1, 2], &obj_map, &arr_map);
        assert_eq!(score, 1.0);
    }

    #[test]
    #[allow(clippy::float_cmp)] // exact boundary value (1.0) from an explicit early-return branch
    fn child_compat_shared_compatible_children_is_high() {
        // A has child A_k (col1, col2), B has child B_k (col1, col2) → same schema, compat ≈ 1.0
        let mut schemas = vec![
            make_schema_with_cols("p", None, &[], 0),              // 0
            make_schema_with_cols("p_a", Some("p"), &["col1"], 1), // 1
            make_schema_with_cols("p_b", Some("p"), &["col1"], 1), // 2
            make_schema_with_cols("p_a_k", Some("p_a"), &["col1", "col2"], 2), // 3
            make_schema_with_cols("p_b_k", Some("p_b"), &["col1", "col2"], 2), // 4
        ];
        // Force last path segment to "k" for both children
        schemas[3].path = vec!["p".to_string(), "a".to_string(), "k".to_string()];
        schemas[4].path = vec!["p".to_string(), "b".to_string(), "k".to_string()];

        let mut obj_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();
        obj_map.insert("p_a".to_string(), vec![3]);
        obj_map.insert("p_b".to_string(), vec![4]);
        let arr_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();

        let score = child_compatibility_score(&schemas, &[1, 2], &obj_map, &arr_map);
        assert_eq!(score, 1.0, "identical child schemas → compat = 1.0");
    }

    #[test]
    #[allow(clippy::float_cmp)] // exact boundary value (0.0) from an explicit early-return branch
    fn child_compat_shared_incompatible_children_is_zero() {
        // A has child A_k (col1, col2), B has child B_k (col3, col4) → disjoint schemas → Jaccard = 0
        let mut schemas = vec![
            make_schema_with_cols("p", None, &[], 0),
            make_schema_with_cols("p_a", Some("p"), &["col1"], 1),
            make_schema_with_cols("p_b", Some("p"), &["col1"], 1),
            make_schema_with_cols("p_a_k", Some("p_a"), &["col1", "col2"], 2),
            make_schema_with_cols("p_b_k", Some("p_b"), &["col3", "col4"], 2),
        ];
        schemas[3].path = vec!["p".to_string(), "a".to_string(), "k".to_string()];
        schemas[4].path = vec!["p".to_string(), "b".to_string(), "k".to_string()];

        let mut obj_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();
        obj_map.insert("p_a".to_string(), vec![3]);
        obj_map.insert("p_b".to_string(), vec![4]);
        let arr_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();

        let score = child_compatibility_score(&schemas, &[1, 2], &obj_map, &arr_map);
        assert_eq!(score, 0.0, "disjoint child schemas → compat = 0.0");
    }

    #[test]
    #[allow(clippy::float_cmp)] // exact boundary value (1.0) from an explicit early-return branch
    fn child_compat_unshared_keys_ignored() {
        // A has child A_k1, B has child B_k2 (different keys) → no shared keys → compat = 1.0
        let mut schemas = vec![
            make_schema_with_cols("p", None, &[], 0),
            make_schema_with_cols("p_a", Some("p"), &["col1"], 1),
            make_schema_with_cols("p_b", Some("p"), &["col1"], 1),
            make_schema_with_cols("p_a_k1", Some("p_a"), &["col1"], 2),
            make_schema_with_cols("p_b_k2", Some("p_b"), &["col3"], 2),
        ];
        schemas[3].path = vec!["p".to_string(), "a".to_string(), "k1".to_string()];
        schemas[4].path = vec!["p".to_string(), "b".to_string(), "k2".to_string()];

        let mut obj_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();
        obj_map.insert("p_a".to_string(), vec![3]);
        obj_map.insert("p_b".to_string(), vec![4]);
        let arr_map: std::collections::HashMap<String, Vec<usize>> =
            std::collections::HashMap::new();

        let score = child_compatibility_score(&schemas, &[1, 2], &obj_map, &arr_map);
        assert_eq!(
            score, 1.0,
            "no shared child keys → compat = 1.0 (unshared keys do not penalise)"
        );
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

    // ── Sibling determinism ───────────────────────────────────────────────────

    /// Observing siblings in different order must produce the same schema names.
    /// Catches non-determinism from `par_iter()` or `HashMap` iteration in the
    /// sibling detection pipeline.
    #[test]
    fn sibling_detection_schema_names_are_deterministic() {
        let fields_fwd = ["alpha", "beta", "gamma", "delta", "epsilon"];
        let fields_rev = ["epsilon", "delta", "gamma", "beta", "alpha"];

        let run = |order: &[&str]| -> Vec<String> {
            // threshold=3 so 5 siblings triggers detection (≥ 3)
            let mut reg = SchemaRegistry::new(RegistryConfig::default());
            for field in order {
                reg.observe_root(
                    "root",
                    make_root(&json!({ *field: { "value": 1, "name": "x" } })),
                );
            }
            let mut names: Vec<String> = reg.finalize().into_iter().map(|s| s.name).collect();
            names.sort(); // sort for comparison (depth order may differ by run)
            names
        };

        let fwd = run(&fields_fwd);
        let rev = run(&fields_rev);
        assert_eq!(
            fwd, rev,
            "schema names must be identical regardless of observation order"
        );
    }

    /// With threshold=2, a pair of 2 identical siblings must be auto-merged into a `SiblingCollapse`.
    #[test]
    fn test_sibling_threshold_two_detects_pair() {
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        let obj = json!({ "nutriscore": {
            "2021": { "grade": "b", "score": 45 },
            "2023": { "grade": "b", "score": 45 }
        }});
        reg.observe_root("products", make_root(&obj));
        let schemas = reg.finalize();
        let nutriscore = schemas
            .iter()
            .find(|s| s.name == "products_nutriscore")
            .unwrap();
        assert!(
            matches!(
                nutriscore.inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "2 identical siblings with threshold=2 must become SiblingCollapse, got: {:?}",
            nutriscore.inferred_strategy
        );
    }

    /// With threshold=3, a pair of only 2 siblings must NOT be auto-merged.
    #[test]
    fn test_sibling_threshold_three_does_not_detect_pair() {
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({ "nutriscore": {
            "2021": { "grade": "b", "score": 45 },
            "2023": { "grade": "b", "score": 45 }
        }});
        reg.observe_root("products", make_root(&obj));
        let schemas = reg.finalize();
        let nutriscore = schemas
            .iter()
            .find(|s| s.name == "products_nutriscore")
            .unwrap();
        assert!(
            !matches!(
                nutriscore.inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "2 siblings with threshold=3 must NOT become SiblingCollapse"
        );
    }

    /// Non-mixed group with 2 disjoint sub-schemas → greedy clustering produces `SiblingCollapseMulti`.
    /// Without clustering this would fall through (global pairwise Jaccard = 0).
    #[test]
    fn test_schema_clustering_non_mixed_two_groups() {
        // threshold=2, min_jaccard=0.5
        // "front_*" siblings have {imgid, rev}, "ingr_*" have {angle, x} → disjoint
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "dict": {
                "front_fr": { "imgid": "1", "rev": "3" },
                "front_en": { "imgid": "2", "rev": "4" },
                "ingr_fr":  { "angle": 10, "x": 100 },
                "ingr_en":  { "angle": 20, "x": 200 }
            }
        });
        reg.observe_root("root", make_root(&obj));
        let schemas = reg.finalize();
        let dict = schemas.iter().find(|s| s.name == "root_dict").unwrap();
        assert!(
            matches!(dict.inferred_strategy, InferredStrategy::SiblingCollapseMulti(_)),
            "heterogeneous non-numeric group with 2 homogeneous clusters must produce SiblingCollapseMulti, got: {:?}",
            dict.inferred_strategy
        );
        if let InferredStrategy::SiblingCollapseMulti(groups) = &dict.inferred_strategy {
            assert_eq!(
                groups.len(),
                2,
                "must produce exactly 2 pivot groups (front + ingr)"
            );
        }
    }

    /// Mixed group: numeric ok + non-numeric heterogeneous → numeric merged + clusters for non-numeric.
    #[test]
    fn test_schema_clustering_mixed_numeric_plus_clusters() {
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "images": {
                "1": { "uploader": "u1", "uploaded_t": 123 },
                "2": { "uploader": "u2", "uploaded_t": 456 },
                "front_fr": { "imgid": "1", "rev": "3" },
                "front_en": { "imgid": "2", "rev": "4" },
                "ingr_fr":  { "angle": 10, "x": 100 },
                "ingr_en":  { "angle": 20, "x": 200 }
            }
        });
        reg.observe_root("root", make_root(&obj));
        let schemas = reg.finalize();
        let images = schemas.iter().find(|s| s.name == "root_images").unwrap();
        assert!(
            matches!(images.inferred_strategy, InferredStrategy::SiblingCollapseMulti(_)),
            "mixed group with clusterable non-numeric siblings must produce SiblingCollapseMulti, got: {:?}",
            images.inferred_strategy
        );
        if let InferredStrategy::SiblingCollapseMulti(groups) = &images.inferred_strategy {
            // numeric group + 2 non-numeric clusters = 3 total
            assert_eq!(
                groups.len(),
                3,
                "must produce 3 groups (num + front + ingr), got {}",
                groups.len()
            );
        }
    }

    /// Post-pass: after the BFS cascade, Columns children of a `SiblingCollapse` parent that
    /// are numerous enough and sufficiently similar must be fused into a sub-pivot.
    ///
    /// Structure: `selected.{type}.{lang} = {imgid, rev}`
    /// Wave 0: selected absorbs {front, nutrition} → `SiblingCollapse` (key = image type).
    /// Cascade wave 1: creates one T table per shared lang code
    ///   (`root_selected_fr`, `root_selected_en`, `root_selected_de`).
    /// Post-pass: those 3 Columns children of the `SiblingCollapse` → merged into `root_selected_key`.
    #[test]
    #[allow(clippy::too_many_lines)] // single test case with verbose setup
    fn test_keyed_pivot_orphan_children_merged_by_post_pass() {
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "selected": {
                "front": {
                    "fr": { "imgid": "1", "rev": "2" },
                    "en": { "imgid": "3", "rev": "4" },
                    "de": { "imgid": "5", "rev": "6" }
                },
                "nutrition": {
                    "fr": { "imgid": "7",  "rev": "8"  },
                    "en": { "imgid": "9",  "rev": "10" },
                    "de": { "imgid": "11", "rev": "12" }
                }
            }
        });
        reg.observe_root("root", make_root(&obj));
        let schemas = reg.finalize();

        let selected = schemas.iter().find(|s| s.name == "root_selected").unwrap();
        assert!(
            matches!(
                selected.inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "root_selected must remain SiblingCollapse (type key), got: {:?}",
            selected.inferred_strategy
        );

        // Post-pass must create a SiblingCollapse sub-table directly under root_selected.
        let sub_pivot = schemas.iter().find(|s| {
            s.parent_table.as_deref() == Some("root_selected")
                && matches!(s.inferred_strategy, InferredStrategy::SiblingCollapse(_))
        });
        assert!(
            sub_pivot.is_some(),
            "post-pass must create a SiblingCollapse child of root_selected for the 3 lang T tables;\n\
             schemas: {:?}",
            schemas.iter().map(|s| (&s.name, &s.parent_table)).collect::<Vec<_>>()
        );

        // The 3 individual T tables must be absorbed — no Columns orphan remains.
        let columns_orphans = schemas
            .iter()
            .filter(|s| {
                s.parent_table.as_deref() == Some("root_selected")
                    && matches!(s.inferred_strategy, InferredStrategy::Columns)
            })
            .count();
        assert_eq!(
            columns_orphans, 0,
            "all Columns children of the SiblingCollapse must be absorbed by the sub-pivot"
        );
    }

    /// Below threshold: if the cascade produces fewer orphan T tables than `threshold`,
    /// the post-pass must NOT fire.
    #[test]
    fn test_keyed_pivot_orphan_children_not_merged_below_threshold() {
        // threshold = 3, but only 2 lang codes → 2 T tables → no sub-pivot
        let mut reg = SchemaRegistry::new(RegistryConfig::default());
        let obj = json!({
            "selected": {
                "front":     { "fr": { "imgid": "1", "rev": "2" }, "en": { "imgid": "3", "rev": "4" } },
                "nutrition": { "fr": { "imgid": "5", "rev": "6" }, "en": { "imgid": "7", "rev": "8" } }
            }
        });
        reg.observe_root("root", make_root(&obj));
        let schemas = reg.finalize();

        let sub_pivot = schemas.iter().find(|s| {
            s.parent_table.as_deref() == Some("root_selected")
                && matches!(s.inferred_strategy, InferredStrategy::SiblingCollapse(_))
        });
        assert!(
            sub_pivot.is_none(),
            "with threshold=3, only 2 orphan T tables must NOT create a sub-pivot"
        );
    }

    /// Arrays under dynamic keys are columns of their parent (#84): `nova_groups_markers`
    /// {"2": [...], "3": [...], "4": [...]} is ONE table with three array columns, no key/value `SiblingCollapse`.
    #[test]
    fn test_scalar_array_siblings_become_columns_of_one_table() {
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "markers": {
                "2": [1, 2],
                "3": [3, 4],
                "4": [5, 6]
            }
        });
        reg.observe_root("product", make_root(&obj));
        let schemas = reg.finalize();
        let markers = schemas
            .iter()
            .find(|s| s.name == "product_markers")
            .unwrap();
        assert!(
            matches!(markers.inferred_strategy, InferredStrategy::Columns),
            "array siblings must stay plain columns, got: {:?}",
            markers.inferred_strategy
        );
        let array_columns = markers
            .data_columns()
            .filter(|c| matches!(c.pg_type, PgType::Array(_)))
            .count();
        assert_eq!(array_columns, 3, "one array column per key");
        assert!(
            !schemas.iter().any(|s| matches!(
                s.name.as_str(),
                "product_markers_2" | "product_markers_3" | "product_markers_4"
            )),
            "no table per key"
        );
    }

    /// A single array key (below threshold=2) is one array column and must NOT trigger a merge.
    #[test]
    fn test_scalar_array_single_child_not_merged() {
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        let obj = json!({
            "markers": {
                "2": [1, 2, 3]
            }
        });
        reg.observe_root("product", make_root(&obj));
        let schemas = reg.finalize();
        let markers = schemas
            .iter()
            .find(|s| s.name == "product_markers")
            .unwrap();
        assert!(
            !matches!(
                markers.inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "a single array key must NOT become SiblingCollapse, got: {:?}",
            markers.inferred_strategy
        );
    }

    // ── disabled_strategies gating ────────────────────────────────────────────

    #[test]
    fn test_disable_sibling_no_keyed_pivot() {
        let obj = json!({ "langs": {
            "fr": { "name": "foo", "val": 1 },
            "en": { "name": "bar", "val": 2 },
            "de": { "name": "baz", "val": 3 }
        }});

        let mut reg_normal = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        reg_normal.observe_root("root", make_root(&obj));
        let schemas_normal = reg_normal.finalize();
        let langs_normal = schemas_normal
            .iter()
            .find(|s| s.name == "root_langs")
            .unwrap();
        assert!(
            matches!(
                langs_normal.inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "sibling enabled → SiblingCollapse expected"
        );

        let mut reg_disabled = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            disabled_strategies: HashSet::from([StrategyName::Sibling]),
            ..Default::default()
        });
        reg_disabled.observe_root("root", make_root(&obj));
        let schemas_disabled = reg_disabled.finalize();
        let langs_disabled = schemas_disabled
            .iter()
            .find(|s| s.name == "root_langs")
            .unwrap();
        assert!(
            !matches!(
                langs_disabled.inferred_strategy,
                InferredStrategy::SiblingCollapse(_)
            ),
            "sibling disabled → no SiblingCollapse"
        );
    }

    #[test]
    fn no_duplicate_table_names_after_cascade() {
        // Regression test for the "multiple primary keys" bug (42P16).
        // Structure mimics OpenFoodFacts images.cluster_X.sizes.{0,1,num}:
        // the cascading pipeline can generate the same name from two code paths:
        // (1) make_subgroup(parent, suffix="num") for numeric children {0,1}
        // (2) co-sibling path creates t_name=parent+"_num" for json_key "num"
        // Both produce `root_images_cluster_0_sizes_num` → duplicate PK without the fix.
        let obj = json!({
            "images": {
                "cluster_0": { "sizes": { "0": {"w":100,"h":200}, "1": {"w":300,"h":400}, "num": {"w":500,"h":600} } },
                "cluster_1": { "sizes": { "0": {"w":700,"h":800}, "1": {"w":900,"h":1000}, "num": {"w":1100,"h":1200} } },
                "cluster_2": { "sizes": { "0": {"w":150,"h":250}, "1": {"w":350,"h":450}, "num": {"w":550,"h":650} } }
            }
        });
        let mut reg = SchemaRegistry::new(RegistryConfig {
            sibling_threshold: 2,
            ..Default::default()
        });
        for _ in 0..4 {
            reg.observe_root("root", make_root(&obj));
        }
        let schemas = reg.finalize();
        let mut seen = std::collections::HashSet::new();
        for s in &schemas {
            assert!(
                seen.insert(s.name.clone()),
                "duplicate table name after finalize(): '{}' — regression for 42P16 bug",
                s.name
            );
        }
    }

    #[test]
    fn test_no_disabled_strategies_no_regression() {
        let obj = json!({ "nutrients": { "vit_c": 10.5, "iron": 2.3, "calcium": 50.0 } });
        let mut reg = SchemaRegistry::new(RegistryConfig {
            wide_column_threshold: 2,
            ..Default::default()
        });
        reg.observe_root("item", make_root(&obj));
        let schemas = reg.finalize();
        // empty disabled set → default Pivot behavior unchanged, i.e. still the identity/companion
        // split introduced by issue #45 (not the pre-#45 flat Pivot layout).
        let nutrients = schemas.iter().find(|s| s.name == "item_nutrients").unwrap();
        assert!(
            matches!(
                &nutrients.inferred_strategy,
                InferredStrategy::AutoSplit { .. }
            ),
            "empty disabled set → default Pivot behavior (split) unchanged"
        );
        assert!(schemas
            .iter()
            .any(|s| s.name == "item_nutrients_pivot"
                && s.inferred_strategy == InferredStrategy::Pivot));
    }

    #[test]
    fn a_suffix_grid_is_never_applied_automatically() {
        // #200, T8: nutrients has 9 cols with suffix patterns _100g / _serving over 3 bases. The grid is only
        // proposed (`--suggest`); the split decides alone: one type of value → key/value companion.
        let obj = json!({
            "nutrients": {
                "calories": 100, "calories_100g": 200, "calories_serving": 150,
                "fat": 5, "fat_100g": 10, "fat_serving": 8,
                "salt": 1, "salt_100g": 2, "salt_serving": 3
            }
        });
        let mut reg = SchemaRegistry::new(RegistryConfig {
            wide_column_threshold: 3,
            sibling_threshold: usize::MAX,
            ..Default::default()
        });
        reg.observe_root("products", make_root(&obj));
        let schemas = reg.finalize();
        assert!(
            !schemas
                .iter()
                .any(|s| matches!(s.inferred_strategy, InferredStrategy::StructuredPivot(_))),
            "no StructuredPivot table without the TOML"
        );
        assert!(schemas.iter().any(|s| s.name == "products_nutrients_pivot"
            && s.inferred_strategy == InferredStrategy::Pivot));
    }

    /// `--wide-column-threshold 0` turns the detection off, like `--sibling-threshold 0` (#207).
    #[test]
    fn wide_column_threshold_zero_splits_nothing() {
        let obj =
            json!({"brand": {"name": "a", "country": "fr"}, "nutrients": {"fat": 5, "salt": 1}});
        let mut reg = SchemaRegistry::new(RegistryConfig {
            wide_column_threshold: 0,
            sibling_threshold: usize::MAX,
            ..Default::default()
        });
        reg.observe_root("products", make_root(&obj));
        let schemas = reg.finalize();
        assert!(
            schemas
                .iter()
                .all(|s| s.inferred_strategy == InferredStrategy::Columns),
            "{:?}",
            schemas
                .iter()
                .map(|s| (&s.name, &s.inferred_strategy))
                .collect::<Vec<_>>()
        );
    }

    // ── issue #48 : tableaux de scalaires + occurrences mixtes scalaire/array ──

    fn pg_array_reg(wide_column_threshold: usize) -> SchemaRegistry {
        SchemaRegistry::new(RegistryConfig {
            wide_column_threshold,
            ..Default::default()
        })
    }

    fn assert_single_array_col(schema: &crate::schema::table_schema::TableSchema, field: &str) {
        let cols: Vec<_> = schema
            .columns
            .iter()
            .filter(|c| c.original_name == field)
            .collect();
        assert_eq!(
            cols.len(),
            1,
            "'{field}' must yield exactly one column in '{}', got {cols:?}",
            schema.name
        );
        assert!(
            matches!(cols[0].pg_type, PgType::Array(_)),
            "'{field}' must be a PG array, got {:?}",
            cols[0].pg_type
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

    #[test]
    fn pg_array_autosplit_root_keeps_array_columns() {
        // root wide (threshold 2) + object child → AutoSplit. Pure and mixed pg-array fields
        // must stay as columns on the main table and never become medium (EAV) keys.
        let mut reg = pg_array_reg(2);
        // `n1`/`n2` give the root three scalar columns: the wide decision (#84) ignores array columns.
        for v in [
            json!({"id": 1, "n1": 1, "n2": 1, "child": {"x": 1}, "pure": ["a"], "mixed": "s"}),
            json!({"id": 2, "n1": 2, "n2": 2, "child": {"x": 2}, "pure": ["b", "c"], "mixed": ["t", "u"]}),
            json!({"id": 3, "n1": 3, "n2": 3, "child": {"x": 3}, "pure": ["d"], "mixed": "v"}),
        ] {
            reg.observe_root("root", make_root(&v));
        }
        // 9 more rows, 4 of them with a rare key (1 row out of 12): the root has keys for its `_wide` companion.
        for i in 4..13 {
            let mut v = json!({"id": i, "n1": i, "n2": i, "child": {"x": i}, "pure": ["e"]});
            if i < 8 {
                v[format!("r{i}")] = json!(i);
            }
            reg.observe_root("root", make_root(&v));
        }
        let schemas = reg.finalize();
        let root = schemas.iter().find(|s| s.name == "root").unwrap();
        let InferredStrategy::AutoSplit { medium_keys, .. } = &root.inferred_strategy else {
            panic!("root must be AutoSplit, got {:?}", root.inferred_strategy);
        };
        assert!(medium_keys.contains("r4"), "{medium_keys:?}");
        assert_single_array_col(root, "pure");
        assert_single_array_col(root, "mixed");
        assert!(
            !medium_keys.contains("pure") && !medium_keys.contains("mixed"),
            "array fields leaked into medium_keys: {medium_keys:?}"
        );
    }

    #[test]
    fn autosplit_keeps_a_key_seen_in_one_row_out_of_two_thousand() {
        // #200 T2: no key is dropped any more, however rare: it goes to the companion with the medium ones.
        // 20 medium keys at 5 % each keep the root unstable, so that it is split (AutoSplit).
        let mut reg = pg_array_reg(2);
        for i in 0..2000 {
            let mut v = json!({"id": i, "child": {"x": i}});
            v[format!("m{}", i % 20)] = json!(i);
            if i == 0 {
                v["rare"] = json!("x");
            }
            reg.observe_root("root", make_root(&v));
        }
        let schemas = reg.finalize();
        let root = schemas.iter().find(|s| s.name == "root").unwrap();
        let InferredStrategy::AutoSplit { medium_keys, .. } = &root.inferred_strategy else {
            panic!("root must be AutoSplit, got {:?}", root.inferred_strategy);
        };
        assert!(
            medium_keys.contains("rare"),
            "rare key dropped: {medium_keys:?}"
        );
    }

    #[test]
    fn pg_array_pivot_split_identity_keeps_array_columns() {
        // non-root wide object → identity/companion split (retention zero): the pg-array field
        // cannot live in the scalar EAV companion, it must stay on the identity table.
        let mut reg = pg_array_reg(2);
        let v =
            json!({"nutrients": {"vit_c": 10.5, "iron": 2.3, "calcium": 50.0, "tags": ["x", "y"]}});
        reg.observe_root("item", make_root(&v));
        let schemas = reg.finalize();
        let identity = schemas.iter().find(|s| s.name == "item_nutrients").unwrap();
        let InferredStrategy::AutoSplit { medium_keys, .. } = &identity.inferred_strategy else {
            panic!(
                "identity must be AutoSplit, got {:?}",
                identity.inferred_strategy
            );
        };
        assert_single_array_col(identity, "tags");
        assert!(
            !medium_keys.contains("tags"),
            "array field leaked into companion keys: {medium_keys:?}"
        );
    }

    /// `reg` finalized as the CLI does with `[table] suffix_columns = suffixes` in its TOML: the TOML before the split
    /// (#200, T8: the grid is never applied automatically). The wide-table threshold is 3, as `pg_array_reg(3)`.
    fn finalize_with_grid(
        reg: &mut SchemaRegistry,
        table: &str,
        suffixes: &[&str],
    ) -> Vec<crate::schema::table_schema::TableSchema> {
        let mut schemas = reg.finalize_before_split();
        let stats = reg.collect_stats();
        let list: Vec<String> = suffixes.iter().map(|s| format!("\"{s}\"")).collect();
        let toml = format!("[{table}]\nsuffix_columns = [{}]\n", list.join(", "));
        let config: crate::schema::config::SchemaConfig = toml::from_str(&toml).unwrap();
        crate::schema::config::apply_overrides_complete(&mut schemas, &config).unwrap();
        let config = RegistryConfig {
            wide_column_threshold: 3,
            ..Default::default()
        };
        split_wide_tables(&mut schemas, &stats, &config);
        schemas
    }

    /// Data column names of `schema`, in order.
    fn data_col_names(schema: &crate::schema::table_schema::TableSchema) -> Vec<&str> {
        schema.data_columns().map(|c| c.name.as_str()).collect()
    }

    #[test]
    fn structured_pivot_moves_only_the_grid_to_a_companion() {
        // issue #163 — the grid goes to `root_nut_pivot`; the object child `comp`, the array
        // `tags` and the scalar `brand` stay with `root_nut`, which keeps its name.
        let mut reg = pg_array_reg(3);
        for v in [
            json!({"nut": {"a": 1, "a_100g": 1, "a_serving": 2, "b": 2, "b_100g": 3, "b_serving": 4,
                           "c": 3, "c_100g": 5, "c_serving": 6, "comp": {"k": 1, "l": 2},
                           "tags": ["x", "y"], "brand": "acme"}}),
            json!({"nut": {"a": 4, "a_100g": 7, "a_serving": 8, "b": 5, "b_100g": 9, "b_serving": 1,
                           "c": 6, "c_100g": 2, "c_serving": 3, "comp": {"k": 3, "l": 4},
                           "tags": ["z"], "brand": "zeta"}}),
        ] {
            reg.observe_root("root", make_root(&v));
        }
        let schemas = finalize_with_grid(&mut reg, "root_nut", &["_100g", "_serving"]);
        let find = |name: &str| schemas.iter().find(|s| s.name == name);

        let nut = find("root_nut").expect("identity table keeps the original name");
        let InferredStrategy::AutoSplit {
            medium_keys,
            wide_table_name,
            ..
        } = &nut.inferred_strategy
        else {
            panic!(
                "identity must be AutoSplit, got {:?}",
                nut.inferred_strategy
            );
        };
        assert_eq!(wide_table_name, "root_nut_pivot");
        let mut grid: Vec<&str> = medium_keys.iter().map(String::as_str).collect();
        grid.sort_unstable();
        assert_eq!(
            grid,
            [
                "a",
                "a_100g",
                "a_serving",
                "b",
                "b_100g",
                "b_serving",
                "c",
                "c_100g",
                "c_serving"
            ]
        );
        assert_eq!(data_col_names(nut), ["brand", "tags"]);
        assert_single_array_col(nut, "tags");

        let comp = find("root_nut_comp").expect("object child must survive (#163)");
        assert_eq!(comp.parent_table.as_deref(), Some("root_nut"));

        let pivot = find("root_nut_pivot").expect("companion");
        assert!(matches!(
            pivot.inferred_strategy,
            InferredStrategy::StructuredPivot(_)
        ));
        assert_eq!(pivot.parent_table.as_deref(), Some("root_nut"));
        assert_eq!(data_col_names(pivot), ["name", "value", "_100g", "serving"]);
    }

    #[test]
    fn structured_pivot_companion_has_no_value_column_without_bare_keys() {
        // issue #85 — the array stays on the identity table; no bare `a`/`b`/`c` key → no `value`.
        let mut reg = pg_array_reg(3);
        for v in [
            json!({"nutrients": {"a_100g": 1, "a_serving": 2, "b_100g": 3, "b_serving": 4, "c_100g": 5, "c_serving": 6, "tags": ["x", "y"]}}),
            json!({"nutrients": {"a_100g": 7, "a_serving": 8, "b_100g": 9, "b_serving": 1, "c_100g": 2, "c_serving": 3, "tags": ["z"]}}),
        ] {
            reg.observe_root("item", make_root(&v));
        }
        let schemas = finalize_with_grid(&mut reg, "item_nutrients", &["_100g", "_serving"]);
        let nutrients = schemas.iter().find(|s| s.name == "item_nutrients").unwrap();
        assert_single_array_col(nutrients, "tags");
        let pivot = schemas
            .iter()
            .find(|s| s.name == "item_nutrients_pivot")
            .expect("companion");
        assert_eq!(data_col_names(pivot), ["name", "_100g", "serving"]);
    }

    #[test]
    fn skipping_a_structured_pivot_identity_removes_its_companion_and_children() {
        let mut reg = pg_array_reg(3);
        let v = json!({"nut": {"a_100g": 1, "a_unit": "g", "b_100g": 2, "b_unit": "g",
                               "c_100g": 3, "c_unit": "g", "comp": {"k": 1}}});
        reg.observe_root("root", make_root(&v));
        let mut schemas = finalize_with_grid(&mut reg, "root_nut", &["_100g", "_unit"]);
        assert!(
            schemas.iter().any(|s| s.name == "root_nut_pivot"),
            "companion"
        );
        let overrides = std::collections::HashMap::from([(
            "root_nut".to_string(),
            crate::schema::table_schema::UserOverride::Skip,
        )]);
        crate::schema::config::apply_user_overrides(&mut schemas, &overrides);
        let names: Vec<&str> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["root"]);
    }

    // ── issue #84 : la décision « table large » ne juge que les colonnes scalaires ──
    // Thresholds 10 (IHM) and 15 (CLI), 40 rows (below 10 rows the "high stable ratio → Columns"
    // branch is skipped). No suffix grid is ever applied without the TOML (#200).

    fn observe_rows(
        reg: &mut SchemaRegistry,
        root: &str,
        rows: usize,
        build: impl Fn(usize) -> Value,
    ) {
        for i in 0..rows {
            reg.observe_root(root, make_root(&build(i)));
        }
    }

    /// `scalars` integer fields `s0..` and `arrays` array fields `a0..`, all present on every row.
    fn dense_row(i: usize, scalars: usize, arrays: usize) -> Value {
        let mut obj = serde_json::Map::new();
        for s in 0..scalars {
            obj.insert(format!("s{s}"), json!(i));
        }
        for a in 0..arrays {
            obj.insert(format!("a{a}"), json!(["x", "y"]));
        }
        Value::Object(obj)
    }

    /// The root stays one plain `Columns` table with all its columns: nothing split off to a companion.
    fn assert_kept_as_columns(schemas: &[TableSchema], data_columns: usize, threshold: usize) {
        let names: Vec<_> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(
            schemas.len(),
            1,
            "threshold {threshold}: no companion table expected, got {names:?}"
        );
        assert!(
            matches!(schemas[0].inferred_strategy, InferredStrategy::Columns),
            "threshold {threshold}: must stay Columns, got {:?}",
            schemas[0].inferred_strategy
        );
        assert_eq!(
            schemas[0].data_columns().count(),
            data_columns,
            "threshold {threshold}"
        );
    }

    #[test]
    fn pg_array_dense_ten_scalars_ten_arrays_is_not_wide() {
        // used to read "50 % stable" (10 stable / 20 columns) and send the scalars to a `_pivot` companion
        for threshold in [10, 15] {
            let mut reg = pg_array_reg(threshold);
            observe_rows(&mut reg, "root", 40, |i| dense_row(i, 10, 10));
            assert_kept_as_columns(&reg.finalize(), 20, threshold);
        }
    }

    #[test]
    fn pg_array_three_scalars_twenty_arrays_is_not_wide() {
        // used to read "13 % stable" (3 / 23) and pivot the 3 scalars away
        for threshold in [10, 15] {
            let mut reg = pg_array_reg(threshold);
            observe_rows(&mut reg, "root", 40, |i| dense_row(i, 3, 20));
            assert_kept_as_columns(&reg.finalize(), 23, threshold);
        }
    }

    #[test]
    fn pg_array_fourteen_scalars_five_arrays_stays_one_table() {
        // pinning test: green before and after #84 (stable ratio 74 % then 100 %, kept as Columns)
        for threshold in [10, 15] {
            let mut reg = pg_array_reg(threshold);
            observe_rows(&mut reg, "root", 40, |i| dense_row(i, 14, 5));
            assert_kept_as_columns(&reg.finalize(), 19, threshold);
        }
    }

    #[test]
    fn pg_array_dynamic_keys_valued_by_arrays_create_no_pivot_companion() {
        // 30 dynamic keys whose values are arrays: no scalar to pivot, so no (empty) `_pivot` companion
        for threshold in [10, 15] {
            let mut reg = pg_array_reg(threshold);
            observe_rows(&mut reg, "root", 40, |i| {
                let keys: serde_json::Map<String, Value> =
                    (0..30).map(|k| (format!("k{k}"), json!(["x"]))).collect();
                json!({"id": i, "d": keys})
            });
            let schemas = reg.finalize();
            let names: Vec<_> = schemas.iter().map(|s| s.name.as_str()).collect();
            assert!(
                !names.iter().any(|n| n.ends_with("_pivot")),
                "threshold {threshold}: empty companion in {names:?}"
            );
            let d = schemas.iter().find(|s| s.name == "root_d").unwrap();
            assert!(
                matches!(d.inferred_strategy, InferredStrategy::Columns),
                "threshold {threshold}: {:?}",
                d.inferred_strategy
            );
            assert_eq!(d.data_columns().count(), 30, "threshold {threshold}");
        }
    }

    #[test]
    fn pg_array_mixed_field_scalar_side_does_not_count_as_stable() {
        // 11 scalars (5 stable, 6 rare) + 2 mixed fields that are scalar on 38 rows out of 40.
        // Counting the mixed fields' scalar side gave 7/13 = 54 % stable → kept as Columns;
        // judged on the 11 scalars alone it is 5/11 = 45 % → split by frequency (the root, #200): the 6 rare
        // scalars go to the companion, the 5 stable ones and the arrays stay.
        let mut reg = pg_array_reg(10);
        observe_rows(&mut reg, "root", 40, |i| {
            let mut obj = serde_json::Map::new();
            for s in 0..5 {
                obj.insert(format!("s{s}"), json!(i));
            }
            if i < 2 {
                for r in 0..6 {
                    obj.insert(format!("r{r}"), json!(i));
                }
            }
            for m in 0..2 {
                obj.insert(
                    format!("m{m}"),
                    if i < 2 { json!([i, i + 1]) } else { json!(i) },
                );
            }
            Value::Object(obj)
        });
        let schemas = reg.finalize();
        let names: Vec<_> = schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(
            names.contains(&"root_wide"),
            "the 6 rare scalars must go to a companion, got {names:?}"
        );
        let root = schemas.iter().find(|s| s.name == "root").unwrap();
        let arrays = root
            .data_columns()
            .filter(|c| matches!(c.pg_type, PgType::Array(_)))
            .count();
        assert_eq!(
            (root.data_columns().count(), arrays),
            (7, 2),
            "5 stable scalars + the 2 arrays"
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
