//! Contrôle de conservation par valeur (#270, méthode B) : chaque valeur du JSON d'entrée se retrouve en base, ou
//! est couverte par une anomalie.
//!
//! Deux sacs de valeurs (valeur → nombre d'occurrences) : celui du fichier, lu ici avec `serde_json` sans passer par
//! json2sql, et celui de la base, relue avec `to_jsonb` après l'import. Une valeur est une feuille qui a un contenu
//! (`has_content`) ; un tableau compte un par élément, un JSONB se parcourt comme le JSON.
//!
//! Le bilan : rien d'écrit qui ne soit dans le fichier ; autant de valeurs perdues que les anomalies en couvrent
//! (champ `values` du NDJSON) ; aucune colonne de clé à `NULL`. Les colonnes qui reçoivent une clé JSON (`key`, `name`
//! d'une grille) ne comptent pas : ce sont des noms.
//!
//! Angle mort connu : comme on compare des sacs et non des chemins, une valeur perdue à un endroit et écrite deux
//! fois ailleurs (la même valeur) s'annulent. La méthode A de #270 (par chemin) le lèverait.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use json2sql::schema::grouping::sample::has_content;
use json2sql::schema::table_schema::{InferredStrategy, TableSchema};
use serde_json::Value;

/// Valeur sous sa forme commune aux deux côtés → nombre d'occurrences.
pub type Bag = BTreeMap<String, i64>;

/// La forme commune d'une feuille, ou `None` pour une feuille sans contenu. Trois règles de format, vues sur les
/// fixtures et le corpus : un nombre entier écrit `9.0` dans le JSON revient `9` d'une colonne `DOUBLE PRECISION` ;
/// un nombre écrit dans une colonne texte revient en texte (`0.0` → `"0.0"`), donc un texte qui s'écrit comme un
/// nombre se compare comme ce nombre ; une date à décalage revient en UTC d'une colonne `TIMESTAMP`
/// (`10:30:00+02:00` → `08:30:00`, le même instant).
pub fn canon(value: &Value) -> Option<String> {
    if !has_content(value) {
        return None;
    }
    Some(match value {
        Value::Number(n) => number(n),
        Value::String(s) => serde_json::from_str::<serde_json::Number>(s)
            .map(|n| number(&n))
            .ok()
            .or_else(|| instant(s))
            .unwrap_or_else(|| s.clone()),
        other => other.to_string(),
    })
}

/// Un nombre : entier tel quel (exact au-delà de 2^53), sinon son `f64`, sans `.0` quand il est entier.
fn number(n: &serde_json::Number) -> String {
    if n.is_i64() || n.is_u64() {
        return n.to_string();
    }
    let f = n.as_f64().unwrap();
    if f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0 {
        format!("{}", f as i64)
    } else {
        format!("{f}")
    }
}

/// L'instant d'une date-heure RFC 3339 en UTC, sans fuseau (`2024-01-15T08:30:00`), comme PostgreSQL relit une
/// colonne `TIMESTAMP` ; `None` pour toute autre chaîne.
// shortcut: chrono writes `.500` where PostgreSQL writes `.5`, so fractional seconds show as one lost + one extra
// (loud, never hidden); trim trailing zeros when a fixture or the corpus has them.
fn instant(s: &str) -> Option<String> {
    let utc = chrono::DateTime::parse_from_rfc3339(s).ok()?.naive_utc();
    Some(utc.format("%Y-%m-%dT%H:%M:%S%.f").to_string())
}

/// Les colonnes de `table` (noms PostgreSQL) que Pass 2 remplit avec une clé JSON, pas une valeur : `key` d'un unpivot
/// ou d'un compagnon `_wide`, `name` d'une grille de suffixes, la colonne clé d'une fusion sibling (directe, par
/// forme ou par route). Elles sortent du compte : ce sont des noms.
pub fn key_columns(table: &TableSchema, schemas: &[TableSchema]) -> HashSet<String> {
    let mut originals: HashSet<String> = HashSet::new();
    match &*table.effective_strategy() {
        InferredStrategy::Unpivot => {
            originals.insert("key".to_string());
        }
        InferredStrategy::SuffixUnpivot(_) => {
            originals.insert("name".to_string());
        }
        InferredStrategy::SiblingMerge(s) => {
            originals.insert(s.key_col_name.clone());
        }
        _ => {}
    }
    for other in schemas {
        match &*other.effective_strategy() {
            InferredStrategy::AutoSplit {
                wide_table_name, ..
            } if *wide_table_name == table.name => {
                originals.insert("key".to_string());
            }
            InferredStrategy::SiblingMerge(s)
                if s.wide_table_name.as_deref() == Some(&table.name) =>
            {
                originals.insert("key".to_string());
            }
            InferredStrategy::SiblingMergeByShape(groups) => {
                for g in groups.iter().filter(|g| g.pivot_table == table.name) {
                    originals.insert(g.sibling_schema.key_col_name.clone());
                }
            }
            _ => {}
        }
    }
    table
        .columns
        .iter()
        .filter(|c| originals.contains(&c.original_name))
        .map(|c| c.name.clone())
        .collect()
}

/// Ajoute au sac les feuilles de `value`.
pub fn add_leaves(bag: &mut Bag, value: &Value) {
    match value {
        Value::Array(items) => items.iter().for_each(|v| add_leaves(bag, v)),
        Value::Object(map) => map.values().for_each(|v| add_leaves(bag, v)),
        leaf => {
            if let Some(c) = canon(leaf) {
                *bag.entry(c).or_default() += 1;
            }
        }
    }
}

/// Les valeurs d'un fichier JSONL.
pub fn input_bag(path: &Path) -> Bag {
    let mut bag = Bag::new();
    for line in std::fs::read_to_string(path).unwrap().lines() {
        if !line.trim().is_empty() {
            add_leaves(&mut bag, &serde_json::from_str(line).unwrap());
        }
    }
    bag
}

/// Les valeurs écrites dans les tables de `schemas` sous `schema` (colonnes `j2s_*` exclues), et le nombre de
/// colonnes de clé à `NULL` : une clé JSON qui ne s'écrit pas (octet nul) n'est pas une valeur, mais elle se perd.
pub async fn db_bag(
    client: &tokio_postgres::Client,
    schema: &str,
    schemas: &[TableSchema],
) -> (Bag, usize) {
    client.batch_execute("SET TIME ZONE 'UTC'").await.unwrap();
    let (mut bag, mut null_keys) = (Bag::new(), 0);
    for table in schemas {
        let keys = key_columns(table, schemas);
        let sql = format!(
            "SELECT to_jsonb(j2s_row)::text FROM \"{schema}\".\"{}\" j2s_row",
            table.name
        );
        for row in client.query(&sql, &[]).await.unwrap() {
            let Value::Object(cells) = serde_json::from_str(row.get::<_, &str>(0)).unwrap() else {
                unreachable!("to_jsonb of a row is an object")
            };
            for (column, value) in &cells {
                if keys.contains(column) {
                    null_keys += usize::from(value.is_null());
                } else if !column.starts_with("j2s_") {
                    add_leaves(&mut bag, value);
                }
            }
        }
    }
    (bag, null_keys)
}

/// Les valeurs que couvrent les anomalies d'un import : la somme des champs `values` des fichiers NDJSON de
/// `--anomaly-dir` (un sous-dossier par import).
pub fn covered_values(anomaly_dir: &Path) -> i64 {
    let Ok(runs) = std::fs::read_dir(anomaly_dir) else {
        return 0;
    };
    let mut total = 0;
    for run in runs {
        for file in std::fs::read_dir(run.unwrap().path()).unwrap() {
            for line in std::fs::read_to_string(file.unwrap().path())
                .unwrap()
                .lines()
            {
                let v: Value = serde_json::from_str(line).unwrap();
                total += v["values"]
                    .as_i64()
                    .expect("an anomaly line has its `values` count");
            }
        }
    }
    total
}

/// Un écart que le contrôle sait déjà : valeurs perdues sans anomalie, valeurs écrites en trop, et l'issue qui le
/// suit. Exact : l'écart corrigé fait échouer le test, pour retirer la ligne.
pub struct Known {
    pub input: &'static str,
    pub lost: i64,
    pub extra: i64,
    pub null_keys: usize,
    pub issue: &'static str,
}

/// Le bilan d'un import : rien en trop, chaque valeur perdue couverte par une anomalie, aucune clé à `NULL`, sauf
/// l'écart `known` de cette entrée. Rend le message d'échec, avec les premières valeurs en cause.
pub fn verdict(
    name: &str,
    read: &Bag,
    written: &Bag,
    null_keys: usize,
    covered: i64,
    known: &[Known],
) -> Option<String> {
    let lost = minus(read, written);
    let extra = minus(written, read);
    let (n_lost, n_extra) = (lost.values().sum::<i64>(), extra.values().sum::<i64>());
    let (k_lost, k_extra, k_keys) = known
        .iter()
        .find(|k| k.input == name)
        .map_or((0, 0, 0), |k| (k.lost, k.extra, k.null_keys));
    if n_lost - covered == k_lost && n_extra == k_extra && null_keys == k_keys {
        return None;
    }
    let first = |b: &Bag| {
        b.iter()
            .take(8)
            .map(|(v, n)| format!("{v:?}×{n}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    Some(format!(
        "{name} : {n_lost} valeurs perdues pour {covered} couvertes par les anomalies (écart connu {k_lost}), \
         {n_extra} en trop (connu {k_extra}), {null_keys} clés à NULL (connu {k_keys})\n  perdues : {}\n  en trop : {}",
        first(&lost),
        first(&extra)
    ))
}

/// `a − b`, en ne gardant que les valeurs qui manquent à `b`.
pub fn minus(a: &Bag, b: &Bag) -> Bag {
    a.iter()
        .filter_map(|(k, &n)| {
            let left = n - b.get(k).copied().unwrap_or(0);
            (left > 0).then(|| (k.clone(), left))
        })
        .collect()
}
