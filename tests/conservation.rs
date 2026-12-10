#![allow(clippy::disallowed_methods)]
//! Contrôle de conservation sur les fixtures (#270, méthode B) : chaque `tests/fixtures/*.jsonl` importée avec les
//! réglages par défaut de la CLI, puis le bilan de `common::conservation`. Les écarts connus sont listés dans
//! `KNOWN`, chacun avec son issue.

mod common;

use std::path::Path;

use common::conservation::{covered_values, db_bag, input_bag, verdict, Known};
use json2sql::pipeline::{final_schemas, run_pipeline};

const KNOWN: &[Known] = &[
    Known {
        input: "keyed_pivot_pure_container.jsonl",
        lost: 6,
        extra: 0,
        null_keys: 0,
        issue: "#276",
    },
    Known {
        input: "sibling_pure_diluter.jsonl",
        lost: 3,
        extra: 0,
        null_keys: 0,
        issue: "#277",
    },
    Known {
        input: "multi_collapse_object_array.jsonl",
        lost: 0,
        extra: 1,
        null_keys: 0,
        issue: "#279",
    },
    // Une clé JSON à octet nul : PostgreSQL ne peut pas l'écrire, la colonne `key` reçoit NULL, sans anomalie.
    Known {
        input: "sibling_key_null_byte.jsonl",
        lost: 0,
        extra: 0,
        null_keys: 1,
        issue: "#270",
    },
];

#[tokio::test]
// Pure counting logic: the OS-dependent parts (files, PostgreSQL) are already covered on all three by the other
// integration tests; ~2 min saved on the Windows and macOS jobs.
#[cfg_attr(not(target_os = "linux"), ignore = "Linux only: OS-independent logic")]
async fn every_value_of_the_fixtures_lands_or_has_an_anomaly() {
    if common::db_url().is_none() {
        eprintln!("[SKIP] conservation : TEST_DATABASE_URL non posée");
        return;
    }
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "jsonl"))
        .collect();
    files.sort();
    let failures = std::cell::RefCell::new(Vec::new());
    for file in files {
        let failures = &failures;
        common::with_schema_url(|client, schema, url| async move {
            let name = file.file_name().unwrap().to_string_lossy().into_owned();
            let anomalies = tempfile::tempdir().unwrap();
            let args = [
                "--input",
                file.to_str().unwrap(),
                "--table",
                "t",
                "--db-url",
                &url,
                "--schema",
                &schema,
                "--anomaly-dir",
                anomalies.path().to_str().unwrap(),
            ];
            let schemas = final_schemas(common::cli_config(&args)).unwrap();
            run_pipeline(common::cli_config(&args)).await.unwrap();
            let (written, null_keys) = db_bag(&client, &schema, &schemas).await;
            failures.borrow_mut().extend(verdict(
                &name,
                &input_bag(&file),
                &written,
                null_keys,
                covered_values(anomalies.path()),
                KNOWN,
            ));
        })
        .await;
    }
    let failures = failures.into_inner();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
