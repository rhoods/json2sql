#![allow(clippy::disallowed_methods)]
mod common;

// pass2 is used by all async tests in this file; pass1-only test_schema_inference_no_db
// does not use it but sharing the import avoids per-test redundancy.
use json2sql::schema::table_schema::InferredStrategy;
use json2sql::{db, pass1, pass2};
use std::io::Write;

#[tokio::test]
async fn test_nested_row_counts_json_array() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.json");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();

        assert_eq!(*p2.rows_per_table.get("users").unwrap(), 3);
        assert_eq!(*p2.rows_per_table.get("users_address").unwrap(), 3);
        assert_eq!(*p2.rows_per_table.get("users_orders").unwrap(), 3);
        assert_eq!(*p2.rows_per_table.get("users_orders_items").unwrap(), 3);

        assert_eq!(common::row_count(&client, &schema, "users").await, 3);
        assert_eq!(
            common::row_count(&client, &schema, "users_address").await,
            3
        );
        assert_eq!(
            common::array_elements(&client, &schema, "users", "tags").await,
            6
        );
        assert_eq!(common::row_count(&client, &schema, "users_orders").await, 3);
        assert_eq!(
            common::row_count(&client, &schema, "users_orders_items").await,
            3
        );

        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);
    })
    .await;
}

#[tokio::test]
async fn test_nested_row_counts_ndjson() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.jsonl");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();

        assert_eq!(*p2.rows_per_table.get("users").unwrap(), 3);
        assert_eq!(common::row_count(&client, &schema, "users").await, 3);
        assert_eq!(
            common::array_elements(&client, &schema, "users", "tags").await,
            6
        );
        assert_eq!(common::row_count(&client, &schema, "users_orders").await, 3);
        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Deux imports successifs avec drop_existing=true sur le second :
// le résultat final doit contenir exactement 3 lignes (pas 6).
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_drop_existing() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.json");

        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();
        assert_eq!(common::row_count(&client, &schema, "users").await, 3);

        let p1b = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();
        db::ddl::create_tables_no_constraints(&client, &p1b.schemas, &schema, true, None)
            .await
            .unwrap();
        pass2::runner::run(
            &path,
            &p1b.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();

        assert_eq!(common::row_count(&client, &schema, "users").await, 3);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Vérifie qu'un import réussi avec use_transaction=true committe bien les données.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_transaction_commit() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.json");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();

        assert_eq!(*p2.rows_per_table.get("users").unwrap(), 3);
        assert_eq!(common::row_count(&client, &schema, "users").await, 3);
        assert_eq!(
            common::array_elements(&client, &schema, "users", "tags").await,
            6
        );
        assert_eq!(common::row_count(&client, &schema, "users_orders").await, 3);
        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Vérifie que Pass 1 produit bien 4 tables dans le bon ordre topologique (les tableaux de
// scalaires sont des colonnes de leur parent, pas des tables : #84).
// Test sans base de données — pas besoin de with_schema.
// ---------------------------------------------------------------------------
#[test]
fn test_schema_inference_no_db() {
    let path = common::fixture("users.json");
    let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();

    assert_eq!(p1.schemas.len(), 4);

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();
    assert!(names.contains(&"users"));
    assert!(names.contains(&"users_address"));
    assert!(
        !names.contains(&"users_tags"),
        "scalar arrays are columns, not junction tables"
    );
    assert!(names.contains(&"users_orders"));
    assert!(names.contains(&"users_orders_items"));

    let pos = |n: &str| names.iter().position(|&x| x == n).unwrap();
    assert!(pos("users") < pos("users_address"));
    assert!(pos("users") < pos("users_orders"));
    assert!(pos("users_orders") < pos("users_orders_items"));

    assert_eq!(p1.total_rows, 3);
}

// ---------------------------------------------------------------------------
// Keyed_pivot avec clés de formes mixtes (numériques + textuelles).
// Fixture : 2 produits avec un objet `images` qui a 3 clés numériques (schema
// {imgid, uploader}) et 3 clés textuelles (schema {imgid, rev}).
//
// Sans le fix : Jaccard global = 1/3 ≈ 0.33 < 0.5 → pas de pivot → 12 tables.
// Avec le fix  : meilleur Jaccard sous-groupe = 1.0 ≥ 0.5 → pivot → 2 tables.
// ---------------------------------------------------------------------------
// Keyed_pivot avec clés de formes mixtes (numériques + textuelles).
// Fixture : 2 produits avec un objet `images` qui a 3 clés numériques (schema
// {imgid, uploader}) et 3 clés textuelles (schema {imgid, rev}).
//
// Résultat attendu : SiblingMergeByShape — deux tables pivots distinctes.
//   products_images_num  ← absorbe les clés numériques (imgid, uploader)
//   products_images_key  ← absorbe les clés textuelles (imgid, rev)
// Les 12 enfants originaux sont exclus du schéma.
#[test]
fn test_keyed_pivot_mixed_key_shapes() {
    use json2sql::schema::table_schema::InferredStrategy;

    let path = common::fixture("keyed_pivot_mixed_shape.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("products"), None).unwrap();

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    // products + products_images (parent SiblingMergeByShape) + 2 tables pivots synthétiques.
    assert_eq!(p1.schemas.len(), 4, "attendu 4 schemas, obtenu: {names:?}");
    assert!(names.contains(&"products"), "products manquant");
    assert!(
        names.contains(&"products_images"),
        "products_images (parent) manquant"
    );
    assert!(
        names.contains(&"products_images_num"),
        "products_images_num (pivot numérique) manquant"
    );
    assert!(
        names.contains(&"products_images_key"),
        "products_images_key (pivot textuel) manquant"
    );

    let images = p1
        .schemas
        .iter()
        .find(|s| s.name == "products_images")
        .unwrap();
    assert!(
        matches!(
            images.inferred_strategy,
            InferredStrategy::SiblingMergeByShape(_)
        ),
        "products_images doit avoir SiblingMergeByShape"
    );

    // Table pivot numérique : key + imgid + uploader
    let num_pivot = p1
        .schemas
        .iter()
        .find(|s| s.name == "products_images_num")
        .unwrap();
    assert!(matches!(
        num_pivot.inferred_strategy,
        InferredStrategy::SiblingMerge(_)
    ));
    let num_cols: Vec<&str> = num_pivot.data_columns().map(|c| c.name.as_str()).collect();
    assert!(
        num_cols.contains(&"imgid"),
        "pivot numérique : imgid manquant"
    );
    assert!(
        num_cols.contains(&"uploader"),
        "pivot numérique : uploader manquant"
    );
    assert!(
        !num_cols.contains(&"rev"),
        "pivot numérique ne doit pas avoir rev"
    );

    // Table pivot textuelle : key + imgid + rev
    let key_pivot = p1
        .schemas
        .iter()
        .find(|s| s.name == "products_images_key")
        .unwrap();
    assert!(matches!(
        key_pivot.inferred_strategy,
        InferredStrategy::SiblingMerge(_)
    ));
    let key_cols: Vec<&str> = key_pivot.data_columns().map(|c| c.name.as_str()).collect();
    assert!(
        key_cols.contains(&"imgid"),
        "pivot textuel : imgid manquant"
    );
    assert!(key_cols.contains(&"rev"), "pivot textuel : rev manquant");
    assert!(
        !key_cols.contains(&"uploader"),
        "pivot textuel ne doit pas avoir uploader"
    );
}

// ---------------------------------------------------------------------------
// T1: significant container in non-numeric group must not dilute Jaccard.
// T2: parent with data columns gets a synthetic pivot child.
//
// Fixture: images has 3 numeric-keyed tables (front_*, ingredients_*, nutrition_*)
// AND an "uploaded" sub-object that is itself a pure container with 3 numeric children.
// Expected:
//   - images → SiblingMergeByShape (text group = front/ingredients/nutrition, NOT uploaded)
//   - images_key → SiblingMerge for text children
//   - images_uploaded → remains as independent table (significant container)
//   - images_uploaded_num → SiblingMerge for the numeric uploaded children
// ---------------------------------------------------------------------------
#[test]
fn test_sibling_significant_container_not_diluting_jaccard() {
    use json2sql::schema::table_schema::InferredStrategy;

    let path = common::fixture("sibling_significant_container.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    // T1: images_uploaded must NOT have been absorbed into the text pivot.
    // It is a significant container (pure container with many children) — left independent.
    assert!(
        names.contains(&"root_images_uploaded"),
        "images_uploaded doit rester indépendant (significant container); schemas: {names:?}"
    );

    // T1: text pivot must exist (front/ingredients/nutrition collapsed, uploaded excluded).
    assert!(
        names.contains(&"root_images_key"),
        "root_images_key (pivot textuel) doit exister; schemas: {names:?}"
    );

    // T1: images parent — all text children → synthetic pivot → SiblingMergeByShape with one group.
    let images = p1.schemas.iter().find(|s| s.name == "root_images").unwrap();
    assert!(
        matches!(
            images.inferred_strategy,
            InferredStrategy::SiblingMergeByShape(_)
        ),
        "root_images doit avoir SiblingMergeByShape; actual: {:?}",
        images.inferred_strategy
    );

    // Pure container detection: images_uploaded is itself a pure container → classic SiblingMerge.
    // Its numeric children (100..108) are collapsed into it directly.
    let uploaded = p1
        .schemas
        .iter()
        .find(|s| s.name == "root_images_uploaded")
        .unwrap();
    assert!(
        matches!(
            uploaded.inferred_strategy,
            InferredStrategy::SiblingMerge(_)
        ),
        "root_images_uploaded doit avoir SiblingMerge (pure container); actual: {:?}",
        uploaded.inferred_strategy
    );
    let cols: Vec<&str> = uploaded.data_columns().map(|c| c.name.as_str()).collect();
    assert!(
        cols.contains(&"uploaded_t"),
        "SiblingMerge uploaded : uploaded_t manquant; cols: {cols:?}"
    );
    assert!(
        cols.contains(&"uploader"),
        "SiblingMerge uploaded : uploader manquant; cols: {cols:?}"
    );

    // The individual numeric children must have been absorbed (excluded from schema).
    assert!(
        !names
            .iter()
            .any(|n| n.starts_with("root_images_uploaded_1")),
        "root_images_uploaded_1xx doivent être absorbés; schemas: {names:?}"
    );
}

// ---------------------------------------------------------------------------
// Noise-filtered Jaccard : des colonnes rares dans quelques schemas siblings
// ne doivent pas empêcher le collapse du groupe.
//
// Fixture : 5 produits avec images.uploaded.{1,2,3} → {uploaded_t, uploader}
//           + 1 produit où uploaded.4 a en plus 10 colonnes parasites rares
//             (imgid, rev, angle, geometry, x1, x2, y1, y2, white_magic, normalize).
//
// Sans filtre : Jaccard(uploaded.1, uploaded.4) = 2/12 ≈ 0.17 < 0.5 → pas de collapse.
// Avec filtre : colonnes rares exclues → Jaccard = 1.0 → images_uploaded = SiblingMerge.
// ---------------------------------------------------------------------------
#[test]
fn test_sibling_noisy_schema_jaccard_filter() {
    use json2sql::schema::table_schema::InferredStrategy;

    let path = common::fixture("sibling_noisy_schema.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    // Le groupe {uploaded.1, uploaded.2, uploaded.3, uploaded.4} doit avoir collapser
    // malgré les colonnes parasites dans uploaded.4.
    let uploaded = p1.schemas.iter().find(|s| s.name == "root_images_uploaded");
    assert!(
        uploaded.is_some(),
        "root_images_uploaded doit exister; schemas: {names:?}"
    );
    let uploaded = uploaded.unwrap();
    assert!(
        matches!(
            uploaded.inferred_strategy,
            InferredStrategy::SiblingMerge(_)
        ),
        "root_images_uploaded doit avoir SiblingMerge; actual: {:?}",
        uploaded.inferred_strategy
    );

    // Les colonnes stables (uploaded_t, uploader) doivent être présentes.
    let cols: Vec<&str> = uploaded.data_columns().map(|c| c.name.as_str()).collect();
    assert!(
        cols.contains(&"uploaded_t"),
        "uploaded_t manquant; cols: {cols:?}"
    );
    assert!(
        cols.contains(&"uploader"),
        "uploader manquant; cols: {cols:?}"
    );

    // Les tables individuelles uploaded.N doivent être absorbées.
    assert!(
        !names.iter().any(|n| n.starts_with("root_images_uploaded_")),
        "root_images_uploaded_N doivent être absorbés; schemas: {names:?}"
    );
}

// ---------------------------------------------------------------------------
// T2a: Siblings qui sont TOUS des pure containers avec >= threshold enfants
// (significant containers) doivent quand même collapser.
//
// Fixture : uploaded.{1,2,3} sont des pure containers, chacun avec 3 enfants
// (sizes, imgid, selected) → child_count = 3 >= threshold = 3 → sans fix :
// le filtre significant-container les élimine tous → regular vide → pas de collapse.
//
// Avec fix all-pure + fix child_routes : wave 0 fusionne uploaded.{1,2,3} en
// SiblingMerge, waves 1-2 créent les tables fusionnées pour les co-siblings et
// celles-ci survivent à exclude_absorbed_children via child_routes.
// ---------------------------------------------------------------------------
#[test]
fn test_sibling_all_pure_container_collapse() {
    use json2sql::schema::table_schema::InferredStrategy;

    let path = common::fixture("sibling_all_pure_containers.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    // root_uploaded doit exister et avoir SiblingMerge.
    let uploaded = p1.schemas.iter().find(|s| s.name == "root_uploaded");
    assert!(
        uploaded.is_some(),
        "root_uploaded doit exister; schemas: {names:?}"
    );
    assert!(
        matches!(
            uploaded.unwrap().inferred_strategy,
            InferredStrategy::SiblingMerge(_)
        ),
        "root_uploaded doit avoir SiblingMerge; actual: {:?}",
        uploaded.unwrap().inferred_strategy
    );

    // Les tables sibling individuelles (1, 2, 3) doivent être absorbées.
    for n in &["root_uploaded_1", "root_uploaded_2", "root_uploaded_3"] {
        assert!(
            !names.contains(n),
            "{n} doit être absorbé; schemas: {names:?}"
        );
    }

    // Les tables de cascade (co-siblings fusionnés) doivent survivre.
    assert!(
        names.contains(&"root_uploaded_sizes"),
        "root_uploaded_sizes doit survivre (wave-1 merge); schemas: {names:?}"
    );
    assert!(
        names.contains(&"root_uploaded_imgid"),
        "root_uploaded_imgid doit survivre (wave-1 merge); schemas: {names:?}"
    );
    assert!(
        names.contains(&"root_uploaded_selected"),
        "root_uploaded_selected doit survivre (wave-1 merge); schemas: {names:?}"
    );
    assert!(
        names.contains(&"root_uploaded_sizes_100"),
        "root_uploaded_sizes_100 doit survivre (wave-2 merge); schemas: {names:?}"
    );

    // root_uploaded.child_routes doit pointer vers les tables fusionnées.
    let uploaded = uploaded.unwrap();
    assert_eq!(
        uploaded.child_routes.get("sizes").map(|s| s.as_str()),
        Some("root_uploaded_sizes"),
        "root_uploaded.child_routes[\"sizes\"] doit pointer vers root_uploaded_sizes"
    );

    // root + root_uploaded + sizes + imgid + selected + sizes_100 = 6.
    assert_eq!(p1.schemas.len(), 6, "attendu 6 schemas; obtenu: {names:?}");
}

// ---------------------------------------------------------------------------
// Régression : les tables créées par cascade wave 1+ (co-sibling merge) ne
// doivent pas être exclues par exclude_absorbed_children même quand leur
// parent synthétique a SiblingMerge (absorbs_children = true).
// Les tables enregistrées dans child_routes doivent être protégées.
//
// Structure : root.front.{en,fr,de}.sizes = {w, h}
//   Wave 0 : front.{en,fr,de} → root_front (SiblingMerge)
//   Wave 1 : front.*.sizes → root_front_sizes (T, via child_routes)
//   Bug    : T était exclu car root_front.absorbs_children() = true
// ---------------------------------------------------------------------------
#[test]
fn test_cascade_wave1_child_route_target_survives_keyed_pivot_parent() {
    use json2sql::schema::table_schema::InferredStrategy;

    let path = common::fixture("cascade_wave1_child_route_survives.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    // root_front doit avoir SiblingMerge (wave 0 a fusionné en, fr, de).
    let front = p1.schemas.iter().find(|s| s.name == "root_front");
    assert!(
        front.is_some(),
        "root_front doit exister; schemas: {names:?}"
    );
    assert!(
        matches!(
            front.unwrap().inferred_strategy,
            InferredStrategy::SiblingMerge(_)
        ),
        "root_front doit avoir SiblingMerge; actual: {:?}",
        front.unwrap().inferred_strategy
    );

    // root_front_sizes doit survivre (target de child_routes, wave 1).
    let sizes = p1.schemas.iter().find(|s| s.name == "root_front_sizes");
    assert!(
        sizes.is_some(),
        "root_front_sizes doit survivre (child_route cible); schemas: {names:?}"
    );

    // root_front_sizes doit avoir les colonnes w et h (union des co-siblings).
    let sizes = sizes.unwrap();
    let cols: Vec<&str> = sizes.data_columns().map(|c| c.name.as_str()).collect();
    assert!(
        cols.contains(&"w"),
        "w manquant dans root_front_sizes; cols: {cols:?}"
    );
    assert!(
        cols.contains(&"h"),
        "h manquant dans root_front_sizes; cols: {cols:?}"
    );

    // root_front.child_routes["sizes"] doit pointer vers root_front_sizes.
    let front = front.unwrap();
    assert_eq!(
        front.child_routes.get("sizes").map(|s| s.as_str()),
        Some("root_front_sizes"),
        "root_front.child_routes[\"sizes\"] doit pointer vers root_front_sizes"
    );

    // Tables individuelles absorbées.
    for n in &[
        "root_front_en",
        "root_front_fr",
        "root_front_de",
        "root_front_en_sizes",
        "root_front_fr_sizes",
        "root_front_de_sizes",
    ] {
        assert!(
            !names.contains(n),
            "{n} doit être absorbé; schemas: {names:?}"
        );
    }

    // root + root_front + root_front_sizes = 3.
    assert_eq!(p1.schemas.len(), 3, "attendu 3 schemas; obtenu: {names:?}");
}

// ---------------------------------------------------------------------------
// T2a: Un pure container non-significatif dans un groupe data-bearing ne doit
// pas faire tomber le Jaccard à 0 et bloquer le collapse.
//
// Fixture : uploaded.{1,2,3} data-bearing (x, y) + uploaded.4 pure container
// avec 1 seul enfant (inner → non-significant). Sans fix : Jaccard = 0 car 4
// est pur → pas de collapse. Avec fix : Jaccard calculé sur data_bearing
// uniquement → 1.0 → collapse de tous (1, 2, 3, 4). `inner`, présent sous le
// seul sibling 4, garde sa table, routée depuis root_uploaded (#277).
// ---------------------------------------------------------------------------
#[test]
fn test_sibling_pure_diluter_absorbed() {
    use json2sql::schema::table_schema::InferredStrategy;

    let path = common::fixture("sibling_pure_diluter.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    // root_uploaded doit avoir SiblingMerge.
    let uploaded = p1.schemas.iter().find(|s| s.name == "root_uploaded");
    assert!(
        uploaded.is_some(),
        "root_uploaded doit exister; schemas: {names:?}"
    );
    let uploaded = uploaded.unwrap();
    assert!(
        matches!(
            uploaded.inferred_strategy,
            InferredStrategy::SiblingMerge(_)
        ),
        "root_uploaded doit avoir SiblingMerge; actual: {:?}",
        uploaded.inferred_strategy
    );

    // Les colonnes data-bearing (x, y) doivent être présentes.
    let cols: Vec<&str> = uploaded.data_columns().map(|c| c.name.as_str()).collect();
    assert!(
        cols.contains(&"x"),
        "x manquant dans root_uploaded; cols: {cols:?}"
    );
    assert!(
        cols.contains(&"y"),
        "y manquant dans root_uploaded; cols: {cols:?}"
    );

    // Les enfants (1, 2, 3, 4) sont absorbés ; `inner` n'est que sous 4 : sa table reste, routée (#277).
    assert_eq!(names, ["root", "root_uploaded", "root_uploaded_4_inner"]);
    assert_eq!(
        uploaded.child_routes.get("inner").map(String::as_str),
        Some("root_uploaded_4_inner")
    );
}

// ---------------------------------------------------------------------------
// Post-pass keyed-pivot par forme : les langues partagées (fr, en, de) sous
// front/nutri/pack fusionnent dans root_sel_key ; `zz`, présent sous nutri
// seul et d'une autre forme (q, r), garde sa table au lieu d'empêcher la
// fusion des autres.
// ---------------------------------------------------------------------------
#[test]
fn test_keyed_post_pass_leaves_an_odd_key_apart() {
    let path = common::fixture("keyed_pivot_odd_key.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();
    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    let sel = p1.schemas.iter().find(|s| s.name == "root_sel").unwrap();
    let route = |key: &str| sel.child_routes.get(key).map(String::as_str);
    for lang in ["fr", "en", "de"] {
        assert_eq!(
            route(lang),
            Some("root_sel_key"),
            "{lang}; schemas: {names:?}"
        );
    }
    assert_eq!(route("zz"), Some("root_sel_nutri_zz"), "schemas: {names:?}");
    for lang in ["fr", "en", "de"] {
        assert!(
            !names.contains(&format!("root_sel_{lang}").as_str()),
            "{lang} fusionnée; schemas: {names:?}"
        );
    }
}

// Deux formes de langues partagées (fr/en/de : a, b ; it/es/pt : q, r, s) :
// une table par forme, root_sel_key et root_sel_key_2, au lieu de six tables.
#[test]
fn test_keyed_post_pass_merges_each_shape_apart() {
    let path = common::fixture("keyed_pivot_two_shapes.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();
    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();
    let sel = p1.schemas.iter().find(|s| s.name == "root_sel").unwrap();
    let route = |key: &str| sel.child_routes.get(key).map(String::as_str);
    for (langs, table) in [
        (["fr", "en", "de"], "root_sel_key"),
        (["it", "es", "pt"], "root_sel_key_2"),
    ] {
        for lang in langs {
            assert_eq!(route(lang), Some(table), "{lang}; schemas: {names:?}");
        }
    }
    let path_of = |t: &str| {
        p1.schemas
            .iter()
            .find(|s| s.name == t)
            .map(|s| s.path.join("."))
    };
    assert_eq!(
        path_of("root_sel_key_2").as_deref(),
        Some("root.sel.key_2"),
        "two sub-pivots, two paths"
    );
}

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// T3: is_mixed fallback unifié — quand ni le sous-groupe numérique (< threshold)
// ni le sous-groupe texte (< threshold) n'est suffisant, mais que le groupe
// combiné l'est, collapser en un seul SiblingMerge avec key TEXT.
//
// Fixture : sizes.{100, 400} (numériques, 2 < threshold=3) + sizes.{full}
// (texte, 1 < threshold). Séparément : ni num_ok ni non_ok. Combiné : 3
// tables, toutes avec {w, h} → Jaccard = 1.0 → SiblingMerge unifié.
// ---------------------------------------------------------------------------
#[test]
fn test_sibling_mixed_unified_fallback() {
    use json2sql::schema::table_schema::InferredStrategy;

    let path = common::fixture("sibling_mixed_unified_fallback.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();

    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();

    // root_sizes doit exister et avoir SiblingMerge (pas SiblingMergeByShape).
    let sizes = p1.schemas.iter().find(|s| s.name == "root_sizes");
    assert!(
        sizes.is_some(),
        "root_sizes doit exister; schemas: {names:?}"
    );
    let sizes = sizes.unwrap();
    assert!(
        matches!(sizes.inferred_strategy, InferredStrategy::SiblingMerge(_)),
        "root_sizes doit avoir SiblingMerge (fallback unifié); actual: {:?}",
        sizes.inferred_strategy
    );

    // Les colonnes w et h doivent être présentes.
    let cols: Vec<&str> = sizes.data_columns().map(|c| c.name.as_str()).collect();
    assert!(
        cols.contains(&"w"),
        "w manquant dans root_sizes; cols: {cols:?}"
    );
    assert!(
        cols.contains(&"h"),
        "h manquant dans root_sizes; cols: {cols:?}"
    );

    // Toutes les tables enfants (100, 400, full) doivent être absorbées.
    assert!(
        !names.iter().any(|n| n.starts_with("root_sizes_")),
        "root_sizes_N doivent être absorbés; schemas: {names:?}"
    );

    // Seuls root et root_sizes doivent rester.
    assert_eq!(
        p1.schemas.len(),
        2,
        "attendu 2 schemas (root + root_sizes), obtenu: {names:?}"
    );
}

// ---------------------------------------------------------------------------
// Pass 1 parallèle doit produire le même schéma que séquentiel — NDJSON.
// ---------------------------------------------------------------------------
#[test]
fn test_schema_inference_parallel_parity_ndjson() {
    let path = common::fixture("users.jsonl");

    let seq = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();

    let par = pass1::runner::run_parallel(
        &path,
        &pass1::runner::Pass1Config {
            num_workers: Some(2),
            ..common::pass1_config("users")
        },
        None,
    )
    .unwrap();

    assert_eq!(seq.total_rows, par.total_rows, "row count must match");
    assert_eq!(
        seq.schemas.len(),
        par.schemas.len(),
        "table count must match"
    );

    for s in &seq.schemas {
        let p = par
            .schemas
            .iter()
            .find(|ps| ps.name == s.name)
            .unwrap_or_else(|| panic!("table {} missing from parallel result", s.name));
        assert_eq!(
            s.columns.len(),
            p.columns.len(),
            "column count mismatch for table {}",
            s.name
        );
        for col in &s.columns {
            let pc = p
                .columns
                .iter()
                .find(|c| c.name == col.name)
                .unwrap_or_else(|| {
                    panic!(
                        "column {}.{} missing from parallel result",
                        s.name, col.name
                    )
                });
            assert_eq!(
                col.pg_type, pc.pg_type,
                "pg_type mismatch for {}.{}",
                s.name, col.name
            );
        }
    }
}

// ---------------------------------------------------------------------------
// run_parallel doit retourner une erreur si un élément racine n'est pas un objet.
// ---------------------------------------------------------------------------
#[test]
fn test_parallel_non_object_root_returns_error() {
    use std::io::Write;
    let mut f = tempfile::NamedTempFile::new().unwrap();
    // JSON array whose second element is a number, not an object.
    f.write_all(b"[{\"a\": 1}, 42, {\"b\": 2}]").unwrap();
    f.flush().unwrap();

    let result = pass1::runner::run_parallel(
        f.path(),
        &pass1::runner::Pass1Config {
            num_workers: Some(2),
            ..common::pass1_config("root")
        },
        None,
    );
    match result {
        Err(e) => assert!(
            e.to_string().contains("root level"),
            "error message should mention root level: {e}"
        ),
        Ok(_) => panic!("expected Err for non-object root element, got Ok"),
    };
}

// ---------------------------------------------------------------------------
// Pass 1 parallèle doit produire le même schéma que séquentiel.
// ---------------------------------------------------------------------------
#[test]
fn test_schema_inference_parallel_parity() {
    let path = common::fixture("users.json");

    let seq = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();

    let par = pass1::runner::run_parallel(
        &path,
        &pass1::runner::Pass1Config {
            num_workers: Some(2),
            ..common::pass1_config("users")
        },
        None,
    )
    .unwrap();

    assert_eq!(seq.total_rows, par.total_rows, "row count must match");
    assert_eq!(
        seq.schemas.len(),
        par.schemas.len(),
        "table count must match"
    );

    for s in &seq.schemas {
        let p = par
            .schemas
            .iter()
            .find(|ps| ps.name == s.name)
            .unwrap_or_else(|| panic!("table {} missing from parallel result", s.name));
        assert_eq!(
            s.columns.len(),
            p.columns.len(),
            "column count mismatch for table {}",
            s.name
        );
        for col in &s.columns {
            let pc = p
                .columns
                .iter()
                .find(|c| c.name == col.name)
                .unwrap_or_else(|| {
                    panic!(
                        "column {}.{} missing from parallel result",
                        s.name, col.name
                    )
                });
            assert_eq!(
                col.pg_type, pc.pg_type,
                "pg_type mismatch for {}.{}",
                s.name, col.name
            );
            assert_eq!(
                col.not_null, pc.not_null,
                "not_null mismatch for {}.{}",
                s.name, col.name
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Un tableau de scalaires est une colonne tableau de sa table parente : users.tags est un
// tableau, plus une table de jonction users_tags (#84)
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_scalar_arrays_are_array_columns() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.json");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();

        assert_eq!(p1.schemas.len(), 4);
        let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(names.contains(&"users"));
        assert!(
            !names.contains(&"users_tags"),
            "users_tags should not exist: tags is an array column"
        );

        let users_schema = p1.schemas.iter().find(|s| s.name == "users").unwrap();
        let tags_col = users_schema.find_by_original("tags").unwrap();
        assert!(
            matches!(
                &tags_col.pg_type,
                json2sql::schema::type_tracker::PgType::Array(_)
            ),
            "tags column should be PgType::Array"
        );

        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();

        assert_eq!(*p2.rows_per_table.get("users").unwrap(), 3);
        assert_eq!(common::row_count(&client, &schema, "users").await, 3);
        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);

        let sql = format!(
            "SELECT array_length(\"tags\", 1) FROM \"{schema}\".\"users\" WHERE \"name\" = 'Alice'"
        );
        let row = client.query_one(&sql, &[]).await.unwrap();
        let len: i32 = row.get(0);
        assert_eq!(len, 2);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Table NON-RACINE auto-convertie en JSONB par le column limit guard :
// - la colonne data doit contenir l'objet sérialisé (pas NULL)
// - les tables enfants de la table JSONB doivent toujours recevoir leurs lignes
//
// Structure : root → middle (converti JSONB) → leaf
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_column_limit_guard_jsonb_non_root_with_children() {
    common::with_schema_url(|client, schema, url| async move {
        // root → middle (3 champs scalaires + 1 objet enfant leaf)
        // On force Jsonb sur "root_middle" (non-racine, a un parent) pour tester
        // le chemin Pass 2 qui était manquant.
        let json = br#"[
            {"id": 1, "middle": {"d": 4, "e": 5, "f": 6, "leaf": {"g": 7}}},
            {"id": 2, "middle": {"d": 8, "e": 9, "f": 10, "leaf": {"g": 11}}}
        ]"#;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(json).unwrap();
        f.flush().unwrap();

        let mut p1 = pass1::runner::run(f.path(), &common::pass1_config("root"), None).unwrap();

        // Force Jsonb sur "root_middle" (non-racine — a un parent_table = "root").
        {
            use json2sql::schema::table_schema::InferredStrategy;
            use json2sql::schema::wide_strategies::apply_wide_strategy_columns;
            if let Some(mid) = p1.schemas.iter_mut().find(|s| s.name == "root_middle") {
                apply_wide_strategy_columns(mid, InferredStrategy::Jsonb);
            }
        }

        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            f.path(),
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("root", &schema),
            None,
        )
        .await
        .unwrap();

        assert_eq!(common::row_count(&client, &schema, "root").await, 2);
        assert_eq!(
            common::row_count(&client, &schema, "root_middle").await,
            2,
            "JSONB non-root table must have 2 rows"
        );

        // La colonne data ne doit pas être NULL
        let sql =
            format!("SELECT COUNT(*) FROM \"{schema}\".\"root_middle\" WHERE \"data\" IS NOT NULL");
        let row = client.query_one(&sql, &[]).await.unwrap();
        let non_null: i64 = row.get(0);
        assert_eq!(
            non_null, 2,
            "data column must not be NULL for non-root JSONB table"
        );

        // L'enfant de la table JSONB doit toujours recevoir ses lignes
        assert_eq!(
            common::row_count(&client, &schema, "root_middle_leaf").await,
            2,
            "children of JSONB non-root table must still receive their rows"
        );

        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);
        let _ = p2;
    })
    .await;
}

// ---------------------------------------------------------------------------
// parallel=3 : tables au même niveau de profondeur COPYées en concurrence.
// Nécessite l'URL brute pour ouvrir des connexions supplémentaires.
//
// Note CI : ce test ouvre 3 connexions PG simultanées (pool interne pass2).
// Sur une instance avec max_connections <= 5, il peut interférer avec les
// autres crates de test lancées en parallèle par cargo test.
// Exécution isolée si nécessaire :
//   cargo test --test integration_schema test_parallel_copy
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_parallel_copy() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.json");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();

        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &json2sql::pass2::Pass2Config {
                root_table: "users".to_string(),
                pg_schema: schema.clone(),
                parallel: 3,
                anomaly_dir: None,
                limit: None,
                mem_flush_threshold_bytes: None,
                ram_high_watermark: None,
                ram_low_watermark: None,
                verbose: false,
                hint_format: None,
                skip_constraints: false,
                tune_wal: false,
            },
            None,
        )
        .await
        .unwrap();

        assert_eq!(*p2.rows_per_table.get("users").unwrap(), 3);
        assert_eq!(*p2.rows_per_table.get("users_address").unwrap(), 3);
        assert_eq!(*p2.rows_per_table.get("users_orders").unwrap(), 3);
        assert_eq!(*p2.rows_per_table.get("users_orders_items").unwrap(), 3);

        assert_eq!(common::row_count(&client, &schema, "users").await, 3);
        assert_eq!(
            common::array_elements(&client, &schema, "users", "tags").await,
            6
        );
        assert_eq!(
            common::row_count(&client, &schema, "users_orders_items").await,
            3
        );
        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);
    })
    .await;
}

#[tokio::test]
async fn test_pass2_timing_fields_populated() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.json");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();

        // Identity sanity — total_ms() is defined as the sum of both phases.
        assert_eq!(
            p2.timing.total_ms(),
            p2.timing.streaming_ms + p2.timing.copy_ms
        );
        // Fields must be populated: a real COPY to PostgreSQL always takes ≥ 1 ms.
        assert!(
            p2.timing.copy_ms > 0,
            "copy_ms must be > 0 after a real COPY to PostgreSQL"
        );
    })
    .await;
}

// ---------------------------------------------------------------------------
// Parallel streaming produces identical row counts to sequential (parallel=1).
// Runs two imports on separate schemas and compares per-table row totals.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_parallel_streaming_matches_sequential() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.json");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();

        // Sequential run on the schema provided by with_schema_url
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let seq = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();

        // Parallel streaming run on a second schema
        let schema2 = common::unique_schema();
        let client2 = db::connection::connect(&url).await.unwrap();
        client2
            .execute(&format!("CREATE SCHEMA \"{schema2}\""), &[])
            .await
            .unwrap();
        db::ddl::create_tables_no_constraints(&client2, &p1.schemas, &schema2, false, None)
            .await
            .unwrap();
        let par = pass2::runner::run(
            &path,
            &p1.schemas,
            &client2,
            &url,
            &json2sql::pass2::Pass2Config {
                root_table: "users".to_string(),
                pg_schema: schema2.clone(),
                parallel: 2,
                anomaly_dir: None,
                limit: None,
                mem_flush_threshold_bytes: None,
                ram_high_watermark: None,
                ram_low_watermark: None,
                verbose: false,
                hint_format: None,
                skip_constraints: false,
                tune_wal: false,
            },
            None,
        )
        .await
        .unwrap();
        common::drop_schema(&client2, &schema2).await;

        for (table, &seq_count) in &seq.rows_per_table {
            let par_count = par.rows_per_table.get(table).copied().unwrap_or(0);
            assert_eq!(
                seq_count, par_count,
                "table {table}: seq={seq_count} par={par_count}"
            );
        }
        assert_eq!(
            par.timing.total_ms(),
            par.timing.streaming_ms + par.timing.copy_ms
        );
        assert_eq!(par.anomaly_collector.total_anomalies(), 0);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Guard: si des tables racines sont non-vides avant l'import, Pass 2 doit
// émettre un Pass2Log WARNING et continuer normalement (les données sont appendées),
// contraintes comprises : la PK du premier import est gardée (#146).
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_warn_on_nonempty_root_table_before_import() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("users.jsonl");
        let p1 = pass1::runner::run(&path, &common::pass1_config("users"), None).unwrap();

        // Premier import — remplit la table racine "users" avec 3 lignes.
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("users", &schema),
            None,
        )
        .await
        .unwrap();
        assert_eq!(common::row_count(&client, &schema, "users").await, 3);

        // Second import — la table racine est non-vide, un warning doit être émis.
        let (ptx, mut prx) =
            tokio::sync::mpsc::unbounded_channel::<json2sql::io::progress_event::ProgressEvent>();
        let result = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &json2sql::pass2::Pass2Config {
                root_table: "users".to_string(),
                pg_schema: schema.clone(),
                parallel: 1,
                anomaly_dir: None,
                limit: None,
                mem_flush_threshold_bytes: None,
                ram_high_watermark: None,
                ram_low_watermark: None,
                verbose: false,
                hint_format: None,
                skip_constraints: false,
                tune_wal: false,
            },
            Some(ptx),
        )
        .await;

        // Doit toujours réussir (warning, pas erreur).
        assert!(
            result.is_ok(),
            "Pass 2 doit réussir même si la table racine est non-vide"
        );

        // Doit avoir émis un Pass2Log WARNING mentionnant "users".
        let mut had_warning = false;
        while let Ok(event) = prx.try_recv() {
            if let json2sql::io::progress_event::ProgressEvent::Pass2Log(msg) = event {
                if msg.contains("WARNING") && msg.contains("users") {
                    had_warning = true;
                }
            }
        }
        assert!(
            had_warning,
            "expected a Pass2Log WARNING about non-empty root table 'users'"
        );

        // Les données ont été appendées — 6 lignes au total.
        assert_eq!(
            common::row_count(&client, &schema, "users").await,
            6,
            "rows should be doubled after second import (append, not replace)"
        );
    })
    .await;
}

// ---------------------------------------------------------------------------
// Regression: 42P16 "multiple primary keys not allowed" on OFoodFacts-like
// structures where cascading generates duplicate table names.
// Structure: images.cluster_{0,1,2}.sizes.{0,1,num} — the "num" key conflicts
// with the _num suffix used by the numeric sibling split.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_no_duplicate_pk_on_num_key_collision_structure() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("num_key_collision.jsonl");
        let p1 = pass1::runner::run(&path, &common::pass1_config("root"), None).unwrap();

        // Invariant: no duplicate names in finalized schemas.
        let mut seen = std::collections::HashSet::new();
        for s in &p1.schemas {
            assert!(
                seen.insert(s.name.clone()),
                "duplicate table name in pass1 schemas: '{}' — regression for 42P16",
                s.name
            );
        }

        // Full import must succeed without 42P16 error.
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let result = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("root", &schema),
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "pass2 failed (possible duplicate PK): {:?}",
            result.err().map(|e| e.to_string())
        );
        assert!(
            result.unwrap().constraint_warnings.is_empty(),
            "unexpected constraint warnings on num_key_collision fixture"
        );
    })
    .await;
}

/// Regression test for findings 1+2: `SiblingMergeByShape` with two non-numeric clusters must
/// populate BOTH pivot tables, not just the last one (path collision bug).
///
/// The fixture nests them under `attrs`: the root never takes a one-row-per-key strategy (#172).
/// It has 6 child keys split into 2 incompatible clusters (Jaccard=0 between them):
///   cluster A: a1, a2, a3 (column "color")
///   cluster B: b1, b2, b3 (column "size")
/// 3 JSON documents → each cluster should have 9 rows (3 keys × 3 docs).
#[tokio::test]
async fn test_multi_cluster_non_numeric_both_pivots_populated() {
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("multi_cluster_pivot.jsonl");
        let mut cfg = common::pass1_config("root");
        cfg.registry.sibling_threshold = 3;
        cfg.registry.sibling_jaccard = 0.5;
        let p1 = pass1::runner::run(&path, &cfg, None).unwrap();

        // Find the SiblingMergeByShape parent and extract both pivot table names.
        let pivot_tables: Vec<String> = p1
            .schemas
            .iter()
            .filter_map(|s| {
                if let InferredStrategy::SiblingMergeByShape(groups) = &s.inferred_strategy {
                    Some(
                        groups
                            .iter()
                            .map(|g| g.pivot_table.clone())
                            .collect::<Vec<_>>(),
                    )
                } else {
                    None
                }
            })
            .flatten()
            .collect();

        assert_eq!(
            pivot_tables.len(),
            2,
            "expected exactly 2 pivot tables from SiblingMergeByShape; got {pivot_tables:?}"
        );

        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("root", &schema),
            None,
        )
        .await
        .unwrap();

        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);

        for pivot_name in &pivot_tables {
            let count = common::row_count(&client, &schema, pivot_name).await;
            assert_eq!(
                count, 9,
                "pivot table '{pivot_name}' must have 9 rows (3 keys × 3 docs); got {count}"
            );
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// Régression : une table protégée comme cible de route garde ses propres cibles.
//
// Structure : root.images.selected.<type>.<langue> = {imgid, rev, sizes: {...}}
//   Post-passe keyed-pivot : fr/en/de → p_images_selected_key (SiblingMerge)
//   p_images_selected_key.child_routes["sizes"] → p_images_selected_key_sizes
//   Bug : p_images_selected_key est sous une table absorbante, ses routes étaient
//   jugées périmées → p_images_selected_key_sizes exclue, sizes perdus en Pass 2.
// ---------------------------------------------------------------------------
#[test]
fn test_every_child_route_target_is_in_the_schema() {
    let path = common::fixture("keyed_route_selected_images.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("p"), None).unwrap();
    let names: std::collections::HashSet<&str> =
        p1.schemas.iter().map(|s| s.name.as_str()).collect();
    let key = p1
        .schemas
        .iter()
        .find(|s| s.name == "p_images_selected_key")
        .expect("the fixture must reach the keyed post-pass");
    assert!(key.child_routes.contains_key("sizes"));
    for s in &p1.schemas {
        for (k, target) in &s.child_routes {
            assert!(
                names.contains(target.as_str()),
                "{}.child_routes[{k:?}] → {target}, absente du schéma ; schemas: {names:?}",
                s.name
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Invariant : une clé de `child_routes` est une clé du JSON (#182). Les segments
// des pivots `SiblingMergeByShape` (`key`, `num`, `num_2`) n'en sont pas : une
// route sous ce nom mène à une table que la Pass 2 ne remplit jamais.
// ---------------------------------------------------------------------------
#[test]
fn test_every_child_route_key_is_a_json_key() {
    fn collect_keys(v: &serde_json::Value, out: &mut std::collections::HashSet<String>) {
        match v {
            serde_json::Value::Object(m) => {
                for (k, v) in m {
                    out.insert(k.clone());
                    collect_keys(v, out);
                }
            }
            serde_json::Value::Array(a) => a.iter().for_each(|v| collect_keys(v, out)),
            _ => {}
        }
    }
    let path = common::fixture("keyed_route_selected_images.jsonl");
    let mut keys = std::collections::HashSet::new();
    for line in std::fs::read_to_string(&path).unwrap().lines() {
        collect_keys(&serde_json::from_str(line).unwrap(), &mut keys);
    }
    let p1 = pass1::runner::run(&path, &common::pass1_config("p"), None).unwrap();
    let names: Vec<&str> = p1.schemas.iter().map(|s| s.name.as_str()).collect();
    for s in &p1.schemas {
        for (k, target) in &s.child_routes {
            assert!(
                keys.contains(k),
                "{}.child_routes[{k:?}] → {target} : clé absente du JSON ; schemas: {names:?}",
                s.name
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Invariant : un nom de table tient en 53 octets, ne contient que [a-z0-9_] et
// est unique ; une colonne FK tient en 63 (#180). La racine longue d'OFF pousse
// les noms dérivés par la cascade (`_key`, `_num_2`, `_cluster_N`, `_unpivot`…)
// au-delà de la limite si rien ne les coupe.
// ---------------------------------------------------------------------------
#[test]
fn test_every_table_name_fits_postgresql() {
    use json2sql::schema::naming::PG_TABLE_MAX_IDENT;
    let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut checked = 0;
    let mut problems = Vec::new();
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }
        // Some fixtures are meant to fail Pass 1: only the schemas it produces are checked.
        let Ok(p1) =
            pass1::runner::run(&path, &common::pass1_config("openfoodfacts_products"), None)
        else {
            continue;
        };
        checked += 1;
        let file = path.file_name().unwrap().to_string_lossy().to_string();
        let mut seen = std::collections::HashSet::new();
        for s in &p1.schemas {
            let ok_chars = s
                .name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
            if s.name.len() > PG_TABLE_MAX_IDENT || !ok_chars || !seen.insert(s.name.clone()) {
                problems.push(format!(
                    "{file}: table {} ({} octets)",
                    s.name,
                    s.name.len()
                ));
            }
            for c in s.columns.iter().filter(|c| c.is_parent_fk) {
                if c.name.len() > 63 {
                    problems.push(format!("{file}: colonne {}.{}", s.name, c.name));
                }
                // The FK column names the real parent, even after the cascade re-parents it (#183).
                if let Some(parent) = &s.parent_table {
                    if c.name != format!("j2s_{parent}_id") {
                        problems.push(format!("{file}: colonne {}.{} → {parent}", s.name, c.name));
                    }
                }
            }
        }
    }
    assert!(checked > 10, "only {checked} fixtures went through Pass 1");
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

// ---------------------------------------------------------------------------
// Régression : la fusion de `nutriscore.<année>.data` et le champ racine
// `nutriscore_data` se nettoient tous deux en `p_nutriscore_data`. Le retrait
// des doublons gardait le champ racine, et la route `data` de `p_nutriscore`
// y menait : sur OFF, 8,7 M lignes `data` écrites dans la mauvaise table (#180).
// ---------------------------------------------------------------------------
#[test]
fn test_a_merged_table_does_not_take_the_name_of_another_path() {
    let path = common::fixture("derived_names_nutriscore_collision.jsonl");
    let p1 = pass1::runner::run(&path, &common::pass1_config("p"), None).unwrap();
    let by_name = |n: &str| p1.schemas.iter().find(|s| s.name == n);
    let nutriscore = by_name("p_nutriscore").expect("p_nutriscore");
    let target = by_name(&nutriscore.child_routes["data"]).expect("route target exists");
    assert_eq!(
        target.path,
        ["p", "nutriscore", "data"],
        "route data → {}",
        target.name
    );
    let root_field = p1
        .schemas
        .iter()
        .find(|s| s.path == ["p", "nutriscore_data"])
        .expect("the root field keeps its table");
    assert_ne!(root_field.name, target.name);
}

// ---------------------------------------------------------------------------
// Mesure (#136) : des parents de 52 octets passent par la cascade, puis tout est
// importé dans PostgreSQL, qui coupe à 63 octets sans erreur (simple NOTICE).
// `aa`/`bb` et `cc`/`dd` ne diffèrent que par leur premier mot, que
// `derived_table_name` retire pour tenir en 53 : le sous-pivot `…_key` (passe
// keyed-pivot) et le pivot `…_num` (vague 0) de chaque chemin doivent rester
// deux tables, chacune avec ses lignes. Le catalogue doit montrer les noms du
// schéma octet pour octet, et `pk_…` / `fk_…_parent` entiers.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_long_cascade_names_reach_postgresql_whole_and_distinct() {
    const T: &str = "selected_images_for_the_packaging_and_labelling";
    const U: &str = "nutrient_levels_per_portion_for_the_reference_x";
    common::with_schema_url(|client, schema, url| async move {
        let path = common::fixture("cascade_long_names.jsonl");
        let p1 = pass1::runner::run(&path, &common::pass1_config("p"), None).unwrap();
        // The measure, shown with `-- --nocapture`: length, table, path.
        for s in &p1.schemas {
            eprintln!("{:>2} {:<53} {}", s.name.len(), s.name, s.path.join("."));
        }
        db::ddl::create_tables_no_constraints(&client, &p1.schemas, &schema, false, None)
            .await
            .unwrap();
        let p2 = pass2::runner::run(
            &path,
            &p1.schemas,
            &client,
            &url,
            &common::pass2_config("p", &schema),
            None,
        )
        .await
        .unwrap();
        assert!(p2.constraint_warnings.is_empty());
        assert_eq!(p2.anomaly_collector.total_anomalies(), 0);

        let catalog = |sql: &'static str| {
            let (client, schema) = (&client, &schema);
            async move {
                let rows = client.query(sql, &[schema]).await.unwrap();
                let mut names: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
                names.sort();
                names
            }
        };
        let mut planned: Vec<String> = p1.schemas.iter().map(|s| s.name.clone()).collect();
        planned.sort();
        let tables = catalog(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relkind = 'r'",
        )
        .await;
        assert_eq!(tables, planned, "tables in PostgreSQL vs schema");

        let mut expected: Vec<String> = p1
            .schemas
            .iter()
            .flat_map(|s| {
                let fk = s
                    .parent_table
                    .as_ref()
                    .map(|_| format!("fk_{}_parent", s.name));
                std::iter::once(format!("pk_{}", s.name)).chain(fk)
            })
            .collect();
        expected.sort();
        let constraints = catalog(
            "SELECT k.conname FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace \
             WHERE n.nspname = $1",
        )
        .await;
        assert_eq!(
            constraints, expected,
            "constraints: whole pk_/fk_ names, none shared"
        );

        // Each path keeps its own table, with its own rows: 3 docs × 3 types × 3 languages under
        // `key` and its `sizes`, 3 docs × 3 numeric keys under `num`.
        let pairs: [(&str, &str, &[&str], i64); 3] = [
            ("aa", "bb", &[T, "key"], 27),
            ("aa", "bb", &[T, "key", "sizes"], 27),
            ("cc", "dd", &[U, "num"], 9),
        ];
        for (a, b, tail, rows) in pairs {
            let table_of = |top: &str| {
                let path = [&["p", top][..], tail].concat();
                p1.schemas
                    .iter()
                    .find(|s| s.path == path)
                    .unwrap_or_else(|| panic!("no table for {}", path.join(".")))
                    .name
                    .clone()
            };
            let (ta, tb) = (table_of(a), table_of(b));
            assert_ne!(ta, tb, "p.{a}… and p.{b}… share one table");
            let (ra, rb) = (
                common::row_count(&client, &schema, &ta).await,
                common::row_count(&client, &schema, &tb).await,
            );
            eprintln!("{ta}: {ra} rows, {tb}: {rb} rows");
            assert_eq!((ra, rb), (rows, rows), "{ta}: {ra} rows, {tb}: {rb} rows");
        }
    })
    .await;
}
