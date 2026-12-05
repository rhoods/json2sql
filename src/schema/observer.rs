//! Pass 1 observation: accumulates JSON structure into `TableEntry` records as the
//! input is streamed.
//!
//! [`SchemaObserver`] is the per-worker accumulator; each JSON object updates the relevant
//! `TableEntry` via its `observe` method. Multi-worker results are merged via
//! `TableEntry::merge` before finalization.
//!
//! Fonctions :
//! - struct `TableEntry` — une entrée par table découverte pendant l'observation Pass 1.
//! - fn `TableEntry::is_scalar_column` — vrai si un champ donne une colonne scalaire (ni objet, ni tableau, ni champ mixte vu en tableau, #48) : le seul filtre de la finalisation et des statistiques (#113).
//! - fn `TableEntry::new` — crée une entrée de table vide pour un chemin donné.
//! - fn `TableEntry::merge` — fusionne les colonnes/compteurs d'une autre entrée (multi-worker) ; un tableau d'objets
//!   l'emporte sur un objet (#169).
//! - fn `TableEntry::array_column_type` — type PG d'une colonne array, élargi par les occurrences scalaires (#48) ;
//!   `JSONB[]` dès qu'un élément est lui-même un tableau (#83).
//! - fn `TableEntry::observe_field` — met à jour le `TypeTracker` d'un champ scalaire.
//! - fn `TableEntry::sort_columns` — remet les colonnes dans l'ordre du fichier (#90).
//! - struct `SchemaObserver` — accumulateur par worker des observations JSON brutes (Pass 1).
//! - fn `SchemaObserver::new` — crée l'observateur (seuil texte).
//! - fn `SchemaObserver::drop_null_shadows` — retire la colonne d'un champ qui est une table enfant dans certaines
//!   lignes et `null` dans toutes les autres : elle serait toujours `NULL` (#83).
//! - struct `FirstSeen` — horloge `(ligne, rang dans la ligne)` des premières apparitions (#90).
//! - fn `FirstSeen::tick` — la position de la table ou de la colonne qui apparaît maintenant.
//! - fn `SchemaObserver::observe_row` — `observe_root` pour la ligne `row` du fichier (Pass 1 parallèle, #90).
//! - fn `SchemaObserver::observe_scalar` — met à jour la colonne d'un champ scalaire d'une table du parcours.
//! - fn `SchemaObserver::observe_root` — observe un objet racine via une pile explicite (pas de
//!   récursion, évite tout stack overflow sur imbrication profonde).
//! - fn `SchemaObserver::observe_array_field` — route un champ tableau (objets → table enfant,
//!   scalaires → colonne PG array).
//! - fn `SchemaObserver::merge` — fusionne un observateur d'un autre worker (Pass 1 parallèle), puis remet tables et
//!   colonnes dans l'ordre du fichier : le DDL ne dépend pas du nombre de workers (#90).
//! - fn `SchemaObserver::anomaly_iter` — itère les colonnes ayant des anomalies de type.
//! - fn `SchemaObserver::ensure_table_key` — crée l'entrée de table si absente ; une clé vue aussi en tableau
//!   d'objets devient `ObjectArray`, quel que soit l'ordre (#169).

use indexmap::IndexMap;
use serde_json::Value;

use super::table_schema::ChildKind;
use super::type_tracker::{widen_pg_types, InferredType, PgType, TypeTracker};
use super::PATH_SEP;

/// One entry per table discovered during Pass 1 observation, keyed by PATH_SEP-joined path.
#[derive(Debug)]
pub struct TableEntry {
    pub(crate) path_key: String,
    pub(crate) path: Vec<String>,
    pub(crate) parent_key: String,
    pub(crate) columns: IndexMap<String, TypeTracker>,
    pub(crate) child_kind: Option<ChildKind>,
    /// Element type trackers for scalar arrays, stored as PG array columns.
    pub(crate) array_columns: IndexMap<String, TypeTracker>,
    pub(crate) row_count: u64,
    /// Where the table first appeared in the file (#90), like `TypeTracker::first_seen`.
    pub(crate) first_seen: (u64, u32),
}

/// Clock of the first appearances: the row being observed and the rank of the next new table or column in it (#90).
#[derive(Debug, Default)]
struct FirstSeen {
    row: u64,
    rank: u32,
}

impl FirstSeen {
    const fn tick(&mut self) -> (u64, u32) {
        self.rank += 1;
        (self.row, self.rank)
    }
}

impl TableEntry {
    /// True if `field` (its `tracker` in `columns`) gives a scalar column: not an object nor an array, and not a field
    /// also seen as an array (#48: a mixed field is only its array column). The one filter of the finalization and of
    /// the statistics (#113).
    pub(crate) fn is_scalar_column(&self, field: &str, tracker: &TypeTracker) -> bool {
        !tracker.is_object_field()
            && !tracker.is_array_field()
            && !self.array_columns.contains_key(field)
    }

    fn new(
        path: Vec<String>,
        parent_key: String,
        child_kind: Option<ChildKind>,
        first_seen: (u64, u32),
    ) -> Self {
        let path_key = path.join(&PATH_SEP.to_string());
        Self {
            first_seen,
            path_key,
            path,
            parent_key,
            columns: IndexMap::new(),
            child_kind,
            array_columns: IndexMap::new(),
            row_count: 0,
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        // No `..`: a new field does not compile until it is merged here (#111).
        let Self {
            path_key: _, // the key both entries were found under: path and parent follow from it
            path: _,
            parent_key: _,
            columns,
            child_kind,
            array_columns,
            row_count,
            first_seen,
        } = other;
        self.row_count += row_count;
        self.first_seen = self.first_seen.min(first_seen);
        // A key one worker saw as an array of objects is an array of objects, whatever the merge order (#169).
        if child_kind == Some(ChildKind::ObjectArray) {
            self.child_kind = child_kind;
        }
        for (name, tracker) in columns {
            if let Some(existing) = self.columns.get_mut(&name) {
                existing.merge(&tracker);
            } else {
                self.columns.insert(name, tracker);
            }
        }
        for (name, tracker) in array_columns {
            if let Some(existing) = self.array_columns.get_mut(&name) {
                existing.merge(&tracker);
            } else {
                self.array_columns.insert(name, tracker);
            }
        }
    }

    /// PG type of a PG array column: strings make a `TEXT[]` (#87). A field with mixed scalar/array occurrences
    /// widens its element type with its scalar occurrences, which Pass 2 wraps as `{x}` (issue #48).
    /// One element that is itself an array (the `coordinates` of a polygon) makes it `JSONB[]`, whatever the other
    /// elements: each keeps its JSON (#83, point 2). An object element makes the array a child table instead.
    pub(crate) fn array_column_type(&self, field: &str, elem_tracker: &TypeTracker) -> PgType {
        if elem_tracker.type_counts[InferredType::Array as usize] > 0 {
            return PgType::Array(Box::new(PgType::Jsonb));
        }
        let elem_type = self.columns.get(field).map_or_else(
            || elem_tracker.to_pg_type(),
            |scalar_tracker| {
                widen_pg_types(elem_tracker.to_pg_type(), &scalar_tracker.to_pg_type())
            },
        );
        // TEXT[], never VARCHAR(n)[]: `tags @> ARRAY['x']` needs no cast, and no element can overflow (#87).
        let elem_type = if matches!(elem_type, PgType::VarChar(_)) {
            PgType::Text
        } else {
            elem_type
        };
        PgType::Array(Box::new(elem_type))
    }

    fn observe_field(
        &mut self,
        field: &str,
        value: &Value,
        text_threshold: u32,
        clock: &mut FirstSeen,
    ) {
        if let Some(tracker) = self.columns.get_mut(field) {
            tracker.observe(value);
        } else {
            let mut tracker = TypeTracker::new(text_threshold);
            tracker.first_seen = clock.tick();
            tracker.observe(value);
            self.columns.insert(field.to_string(), tracker);
        }
    }

    /// Columns back in the order of the file (#90).
    fn sort_columns(&mut self) {
        self.columns
            .sort_by(|_, a, _, b| a.first_seen.cmp(&b.first_seen));
        self.array_columns
            .sort_by(|_, a, _, b| a.first_seen.cmp(&b.first_seen));
    }
}

/// Accumulates raw JSON observations row-by-row during Pass 1 streaming.
///
/// Responsible for: table discovery, column type tracking, scalar/array routing.
/// Does not finalize, name, or transform schemas — that is `SchemaFinalizer`'s job (T2).
pub struct SchemaObserver {
    pub(crate) tables: IndexMap<String, TableEntry>,
    pub(crate) text_threshold: u32,
    clock: FirstSeen,
    /// Row index given to the next `observe_root`.
    next_row: u64,
}

impl SchemaObserver {
    /// Drops the column of a field that is a child table (an object, or an array of objects) in some rows and `null`
    /// in all the others: a `null` there means "no child", and the column would always be `NULL` (#83). A field with
    /// other values (a string here, an object there) keeps its column, which holds them.
    pub(crate) fn drop_null_shadows(&mut self) {
        let children: std::collections::HashSet<String> = self
            .tables
            .values()
            .filter(|e| !e.parent_key.is_empty())
            .map(|e| e.path_key.clone())
            .collect();
        for entry in self.tables.values_mut() {
            let path_key = entry.path_key.clone();
            entry.columns.retain(|field, t| {
                t.null_count < t.total_count
                    || !children.contains(&format!("{path_key}{PATH_SEP}{field}"))
            });
        }
    }

    #[must_use]
    pub fn new(text_threshold: u32) -> Self {
        Self {
            tables: IndexMap::new(),
            text_threshold,
            clock: FirstSeen::default(),
            next_row: 0,
        }
    }

    /// Observe a single root-level JSON object.
    ///
    /// Uses an explicit heap stack instead of recursion to handle arbitrarily
    /// deep nesting without risk of stack overflow.
    pub fn observe_root(&mut self, root_name: &str, obj: &serde_json::Map<String, Value>) {
        self.observe_row(self.next_row, root_name, obj);
    }

    /// `observe_root` for the row `row` of the file: a Pass 1 worker sees only some of the rows, and gives their
    /// index so that the merge puts the tables and columns back in the order of the file (#90).
    pub fn observe_row(&mut self, row: u64, root_name: &str, obj: &serde_json::Map<String, Value>) {
        self.clock = FirstSeen { row, rank: 0 };
        self.next_row = row + 1;
        self.ensure_table_key(root_name, "", None);

        let mut stack: Vec<(String, &serde_json::Map<String, Value>)> =
            vec![(root_name.to_string(), obj)];

        while let Some((path_key, map)) = stack.pop() {
            if let Some(entry) = self.tables.get_mut(&path_key) {
                entry.row_count += 1;
            }

            for (field, value) in map {
                match value {
                    Value::Object(nested) => {
                        let child_key = format!("{path_key}{PATH_SEP}{field}");
                        self.ensure_table_key(&child_key, &path_key, Some(ChildKind::Object));
                        stack.push((child_key, nested));
                    }
                    Value::Array(arr) => {
                        if !arr.is_empty() {
                            let child_key = format!("{path_key}{PATH_SEP}{field}");
                            self.observe_array_field(&mut stack, &path_key, field, arr, &child_key);
                        }
                    }
                    scalar => self.observe_scalar(&path_key, field, scalar),
                }
            }
        }
    }

    /// A scalar field of a table already on the walk (its key was popped from the stack).
    fn observe_scalar(&mut self, path_key: &str, field: &str, value: &Value) {
        let threshold = self.text_threshold;
        self.tables
            .get_mut(path_key)
            .expect("invariant: path_key was popped from stack, must exist in tables")
            .observe_field(field, value, threshold, &mut self.clock);
    }

    fn observe_array_field<'s>(
        &mut self,
        stack: &mut Vec<(String, &'s serde_json::Map<String, Value>)>,
        path_key: &str,
        field: &str,
        arr: &'s [Value],
        child_key: &str,
    ) {
        let first_is_object = arr.iter().any(|v| matches!(v, Value::Object(_)));
        if first_is_object {
            self.ensure_table_key(child_key, path_key, Some(ChildKind::ObjectArray));
            for obj in arr.iter().filter_map(Value::as_object) {
                stack.push((child_key.to_string(), obj));
            }
        } else {
            let threshold = self.text_threshold;
            let clock = &mut self.clock;
            let tracker = self
                .tables
                .get_mut(path_key)
                .expect("invariant: path_key was popped from stack, must exist in tables")
                .array_columns
                .entry(field.to_string())
                .or_insert_with(|| {
                    let mut t = TypeTracker::new(threshold);
                    t.first_seen = clock.tick();
                    t
                });
            for item in arr {
                tracker.observe(item);
            }
        }
    }

    /// Merge all observations from `other` into `self`.
    /// Used after parallel Pass 1: each worker builds its own observer, then they are merged.
    pub fn merge(&mut self, other: Self) {
        // No `..` (#111). The clock and the row counter only number the rows of each worker.
        let Self {
            tables,
            text_threshold: _,
            clock: _,
            next_row: _,
        } = other;
        for (key, other_entry) in tables {
            if let Some(entry) = self.tables.get_mut(&key) {
                entry.merge(other_entry);
            } else {
                self.tables.insert(key, other_entry);
            }
        }
        // Each worker saw its rows in order, not the rows of the others: back to the order of the file (#90).
        self.tables
            .sort_by(|_, a, _, b| a.first_seen.cmp(&b.first_seen));
        for entry in self.tables.values_mut() {
            entry.sort_columns();
        }
    }

    /// Iterate over columns that have anomalies: (`table_path_key`, `col_original_name`, `TypeTracker`).
    /// Used after Pass 1 to feed the anomaly report.
    pub fn anomaly_iter(&self) -> impl Iterator<Item = (&str, &str, &TypeTracker)> {
        self.tables.values().flat_map(|entry| {
            entry.columns.iter().filter_map(|(field, tracker)| {
                if tracker.has_anomalies() {
                    Some((entry.path_key.as_str(), field.as_str(), tracker))
                } else {
                    None
                }
            })
        })
    }

    fn ensure_table_key(&mut self, key: &str, parent_key: &str, child_kind: Option<ChildKind>) {
        let is_array = child_kind == Some(ChildKind::ObjectArray);
        let clock = &mut self.clock;
        let entry = self.tables.entry(key.to_string()).or_insert_with(|| {
            let path: Vec<String> = key
                .split(PATH_SEP)
                .map(std::string::ToString::to_string)
                .collect();
            TableEntry::new(path, parent_key.to_string(), child_kind, clock.tick())
        });
        // A key seen both as an object and as an array of objects is an array of objects, whatever the order (#169).
        if is_array {
            entry.child_kind = Some(ChildKind::ObjectArray);
        }
    }
}
