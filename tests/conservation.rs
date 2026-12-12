#![allow(clippy::disallowed_methods)]
//! Contrôle de conservation sur les fixtures (#270, méthode B) : chaque `tests/fixtures/*.jsonl` importée avec les
//! réglages par défaut de la CLI, puis le bilan de `common::conservation`. Les écarts connus sont listés dans
//! `KNOWN`, chacun avec son issue.

mod common;

use std::path::Path;

use common::conservation::{covered_values, db_bag, input_bag, verdict, Known};
use json2sql::pipeline::{final_schemas, run_pipeline};

const KNOWN: &[Known] = &[];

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
        // Default settings, then 4 Pass 1 workers and 4 Pass 2 connections (merge order, shared writers: #169),
        // then the fixture's own TOML when it has one.
        let toml = file.with_extension("toml");
        // A fixture's TOML names its tables from the root its own test uses (`people_home` → `people`).
        let root = if toml.exists() {
            toml_root(&toml)
        } else {
            "t".to_string()
        };
        let mut variants: Vec<(&str, Vec<String>)> = vec![
            ("", vec![]),
            (
                " (4 workers, 4 connexions)",
                ["--workers", "4", "--parallel", "4"]
                    .map(String::from)
                    .to_vec(),
            ),
        ];
        if toml.exists() {
            variants.push((
                " (avec son .toml)",
                vec![
                    "--schema-config".into(),
                    toml.to_string_lossy().into_owned(),
                ],
            ));
        }
        let default_shape = std::cell::RefCell::new(Vec::new());
        for (label, extra) in variants {
            let failures = &failures;
            let file = &file;
            let root = &root;
            let default_shape = &default_shape;
            common::with_schema_url(|client, schema, url| async move {
                let name = format!("{}{label}", file.file_name().unwrap().to_string_lossy());
                let anomalies = tempfile::tempdir().unwrap();
                let mut args = vec![
                    "--input",
                    file.to_str().unwrap(),
                    "--table",
                    root,
                    "--db-url",
                    &url,
                    "--schema",
                    &schema,
                    "--anomaly-dir",
                    anomalies.path().to_str().unwrap(),
                ];
                args.extend(extra.iter().map(String::as_str));
                let schemas = final_schemas(common::cli_config(&args)).unwrap();
                let shape: Vec<(String, Vec<String>)> = schemas
                    .iter()
                    .map(|t| {
                        (
                            t.name.clone(),
                            t.columns.iter().map(|c| c.name.clone()).collect(),
                        )
                    })
                    .collect();
                if label.is_empty() {
                    *default_shape.borrow_mut() = shape;
                } else if !extra.contains(&"--workers".to_string()) {
                    // Otherwise the TOML variant would silently re-check the default import.
                    assert_ne!(
                        *default_shape.borrow(),
                        shape,
                        "{name} : le .toml ne change pas le schéma"
                    );
                }
                run_pipeline(common::cli_config(&args)).await.unwrap();
                let (written, null_keys) = db_bag(&client, &schema, &schemas).await;
                failures.borrow_mut().extend(verdict(
                    &name,
                    &input_bag(file),
                    &written,
                    null_keys,
                    covered_values(anomalies.path()),
                    KNOWN,
                ));
            })
            .await;
        }
    }
    let failures = failures.into_inner();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Root table of a fixture's TOML: the first section, `group.` removed, cut at its first `_`.
fn toml_root(toml: &Path) -> String {
    let text = std::fs::read_to_string(toml).unwrap();
    let header = text
        .lines()
        .find_map(|l| l.trim().strip_prefix('['))
        .unwrap();
    let name = header.trim_end_matches(']').trim_start_matches("group.");
    name.split('_').next().unwrap().to_string()
}
