//! Tests des tables sœurs (#113) : Jaccard, compatibilité des enfants, seuils, clustering, pivots à clés, cascade.
//! Ils passent par la façade `SchemaRegistry` (observer puis finaliser).
#![allow(clippy::disallowed_methods, clippy::too_many_lines)]

use crate::schema::cascading::scoring::{child_compatibility_score, pairwise_jaccard_min};
use crate::schema::registry::*;
use crate::schema::strategies::StrategyName;
use crate::schema::table_schema::{ColumnSchema, InferredStrategy, TableSchema};
use crate::schema::test_support::*;
use crate::schema::type_tracker::PgType;
use serde_json::json;
use serde_json::Value;
use std::collections::HashSet;

// -----------------------------------------------------------------------
// pairwise_jaccard_min performance + correctness
// -----------------------------------------------------------------------

/// 10 000 pure-container siblings (no data columns) must short-circuit, not go pairwise.
/// Checked by scaling ratio (2.5k → 10k, best of 3 runs each), not wall-clock, so slow CI runners don't flake:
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

    // Best of 3: tests running in parallel slow down one run, never all three (macOS CI, #87).
    let best = |n| (0..3).map(|_| run(n)).min_by_key(|(t, _)| *t).unwrap();
    let (small, _) = best(2_500);
    let (large, schemas) = best(10_000);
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
    let obj_map: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();
    let arr_map: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();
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
    let arr_map: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();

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
    let arr_map: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();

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
    let arr_map: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();

    let score = child_compatibility_score(&schemas, &[1, 2], &obj_map, &arr_map);
    assert_eq!(
        score, 1.0,
        "no shared child keys → compat = 1.0 (unshared keys do not penalise)"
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
        schemas
            .iter()
            .map(|s| (&s.name, &s.parent_table))
            .collect::<Vec<_>>()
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
    assert!(schemas.iter().any(
        |s| s.name == "item_nutrients_pivot" && s.inferred_strategy == InferredStrategy::Pivot
    ));
}
