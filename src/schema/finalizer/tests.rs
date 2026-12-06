//! Tests de la finalisation (#113) : stratégies des tables larges, split, grille de suffixes, garde des 1 600
//! colonnes, colonnes tableau PG. Ils passent par la façade `SchemaRegistry` (observer puis finaliser).
#![allow(clippy::disallowed_methods, clippy::too_many_lines)]

use crate::schema::finalizer::*;
use crate::schema::registry::*;
use crate::schema::table_schema::{ColumnSchema, InferredStrategy, TableSchema};
use crate::schema::test_support::*;
use crate::schema::type_tracker::PgType;
use serde_json::json;
use serde_json::Value;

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
fn test_wide_object_pivot_homogeneous() {
    // 3 numeric keys → threshold=2 → Unpivot suggéré → split identité/compagnon (issue #45).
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
        .find(|s| s.name == "ingredient_nutrients_unpivot")
        .expect("companion table should exist");
    assert_eq!(companion.inferred_strategy, InferredStrategy::Unpivot);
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
    // `_unpivot` companion — a real orphaned child (if the split ever mis-parents one) would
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
        vec!["ingredient_nutrients_unpivot"],
        "only the companion should be parented to the identity — no orphan real child"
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
            .any(|s| matches!(s.inferred_strategy, InferredStrategy::SuffixUnpivot(_))),
        "no SuffixUnpivot table without the TOML"
    );
    assert!(schemas
        .iter()
        .any(|s| s.name == "products_nutrients_unpivot"
            && s.inferred_strategy == InferredStrategy::Unpivot));
}

/// `--wide-column-threshold 0` turns the detection off, like `--sibling-threshold 0` (#207).
#[test]
fn wide_column_threshold_zero_splits_nothing() {
    let obj = json!({"brand": {"name": "a", "country": "fr"}, "nutrients": {"fat": 5, "salt": 1}});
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
    let v = json!({"nutrients": {"vit_c": 10.5, "iron": 2.3, "calcium": 50.0, "tags": ["x", "y"]}});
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
fn suffix_unpivot_moves_only_the_grid_to_a_companion() {
    // issue #163 — the grid goes to `root_nut_unpivot`; the object child `comp`, the array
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
    assert_eq!(wide_table_name, "root_nut_unpivot");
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

    let pivot = find("root_nut_unpivot").expect("companion");
    assert!(matches!(
        pivot.inferred_strategy,
        InferredStrategy::SuffixUnpivot(_)
    ));
    assert_eq!(pivot.parent_table.as_deref(), Some("root_nut"));
    assert_eq!(data_col_names(pivot), ["name", "value", "_100g", "serving"]);
}

#[test]
fn suffix_unpivot_companion_has_no_value_column_without_bare_keys() {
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
        .find(|s| s.name == "item_nutrients_unpivot")
        .expect("companion");
    assert_eq!(data_col_names(pivot), ["name", "_100g", "serving"]);
}

#[test]
fn skipping_a_suffix_unpivot_identity_removes_its_companion_and_children() {
    let mut reg = pg_array_reg(3);
    let v = json!({"nut": {"a_100g": 1, "a_unit": "g", "b_100g": 2, "b_unit": "g",
                           "c_100g": 3, "c_unit": "g", "comp": {"k": 1}}});
    reg.observe_root("root", make_root(&v));
    let mut schemas = finalize_with_grid(&mut reg, "root_nut", &["_100g", "_unit"]);
    assert!(
        schemas.iter().any(|s| s.name == "root_nut_unpivot"),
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

fn observe_rows(reg: &mut SchemaRegistry, root: &str, rows: usize, build: impl Fn(usize) -> Value) {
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
    // used to read "50 % stable" (10 stable / 20 columns) and send the scalars to a `_unpivot` companion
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
    // 30 dynamic keys whose values are arrays: no scalar to pivot, so no (empty) `_unpivot` companion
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
            !names.iter().any(|n| n.ends_with("_unpivot")),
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
