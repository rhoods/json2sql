//! JSON file streaming: auto-detects format (array, NDJSON, or root wrapper object),
//! iterates top-level objects, and reports byte-level progress.
//!
//! [`JsonReader`] is the primary iterator; it parses via `simd_json` for performance.
//! [`JsonFormat`] is detected by scanning the first object of the file:
//! - `[` → [`JsonFormat::Array`]
//! - `{` whose root-level values are all arrays of objects, no second root object → [`JsonFormat::RootWrapper`]
//! - `{` with exactly one array of objects beside other values (an envelope: `FeatureCollection`,
//!   `{"count": 2, "results": [...]}`) → [`JsonFormat::Envelope`] on that array, the other keys left out (#83)
//! - `{` with no array of objects, no second root object → [`JsonFormat::SingleObject`] (one record,
//!   may span several lines)
//! - `{` with a second root object following → [`JsonFormat::Lines`] (NDJSON)
//!
//! Fonctions :
//! - fn `simd_err` — convertit une erreur `simd_json` en `J2sError`.
//! - enum `JsonFormat` — format détecté du fichier d'entrée (Array, Lines, `RootWrapper`, `SingleObject`, `Envelope`).
//! - fn `detect_format` — scanne le premier octet significatif pour détecter le format ; avec les clés racine qu'une
//!   enveloppe laisse de côté (#83).
//!
//! Détection de format (tokenizer minimal pour sauter les valeurs sans les parser) :
//! - fn `fmt_read_one` — lit un octet, `None` à l'EOF.
//! - fn `fmt_skip_ws` — saute les espaces, retourne le prochain octet significatif.
//! - fn `fmt_skip_ws_comma` — saute espaces et virgules, retourne le prochain autre octet.
//! - fn `fmt_read_string` — lit une chaîne JSON jusqu'au `"` fermant.
//! - fn `fmt_skip_value` — saute une valeur JSON complète selon son premier octet.
//! - fn `check_closer` — erreur si le crochet fermant trouvé n'est pas celui attendu.
//! - fn `fmt_skip_container` — saute jusqu'au `}`/`]` correspondant, par blocs `fill_buf`/`consume`.
//! - fn `fmt_skip_string_rest` — saute le reste d'une chaîne JSON (`"` ouvrant déjà consommé).
//! - fn `fmt_skip_primitive_rest` — saute un scalaire (nombre/bool/null) jusqu'au délimiteur.
//! - fn `fmt_detect_root_object` — distingue NDJSON / wrapper / enveloppe / objet unique après un `{`.
//! - enum `RootValue` — ce que contient une clé racine : tableau d'objets, tableau vide, autre chose (#83).
//! - fn `fmt_root_value` — lit le `: valeur` d'une clé racine en la sautant ; dit ce qu'elle contient.
//! - fn `fmt_expect_colon` — lit le `:` qui suit une clé racine.
//! - fn `root_object_format` — le format d'un objet racine selon ses clés : wrapper, enveloppe (un seul tableau
//!   d'objets, le reste laissé de côté), objet unique, ou erreur si plusieurs tableaux d'objets côtoient d'autres
//!   valeurs (#83).
//! - fn `file_size` — taille du fichier (barre de progression).
//! - fn `scan_chunk_into` — scanne un chunk de buffer en trackant profondeur/chaîne/échappement,
//!   partagé par les 3 lecteurs ci-dessous pour la lecture par blocs (`fill_buf`/`consume`).
//!
//! `JsonLinesReader` (NDJSON) :
//! - struct `JsonLinesReader` — itérateur streaming sur un fichier NDJSON.
//! - fn `JsonLinesReader::open` — ouvre le fichier.
//! - fn `JsonLinesReader::bytes_read` — octets consommés jusqu'ici.
//! - fn `JsonLinesReader::fill_next_line` — lit la prochaine ligne non vide dans `line_buf`.
//! - fn `JsonLinesReader::next_raw` — retourne les octets bruts du prochain objet JSON, sans parser.
//! - fn `JsonLinesReader::next` — implémente `Iterator` (parse la ligne suivante en `Value`).
//!
//! `ByteScanner` (tokenizer bas niveau partagé par `JsonArrayReader` et `JsonRootWrapperReader`,
//! extrait en issue #37 pour éliminer leur duplication structurelle) :
//! - struct `ByteScanner` — accès fichier bufferisé, lecture octet par octet, collecte de valeurs JSON.
//! - fn `ByteScanner::open` — ouvre le fichier.
//! - fn `ByteScanner::bytes_read` — octets consommés jusqu'ici.
//! - fn `ByteScanner::buf` — accès en lecture au buffer de collecte.
//! - fn `ByteScanner::buf_mut` — accès en écriture au buffer de collecte.
//! - fn `ByteScanner::read_byte` — lit exactement un octet, `None` à l'EOF.
//! - fn `ByteScanner::skip_to_next_value` — saute espaces/virgules ; `Err` sur EOF réel (les deux
//!   readers ci-dessous interprètent différemment cet `Err`, voir issue #37).
//! - fn `ByteScanner::collect_value` — collecte une valeur JSON complète dans `buf`.
//! - fn `ByteScanner::skip_value` — saute une valeur JSON sans la garder en mémoire (clé laissée de côté, #83).
//! - fn `ByteScanner::collect_container` — collecte le reste d'un conteneur `{...}`/`[...]`.
//! - fn `ByteScanner::scan_container` — lit le reste d'un conteneur, en gardant ses octets ou non.
//! - fn `ByteScanner::collect_string` — collecte le reste d'une chaîne `"..."`.
//! - fn `ByteScanner::collect_primitive` — collecte un scalaire jusqu'au délimiteur.
//!
//! `JsonArrayReader` (tableau JSON `[{...}, {...}]`, délègue sa tokenisation à `ByteScanner`) :
//! - struct `JsonArrayReader` — itérateur streaming sur un tableau JSON top-level.
//! - fn `JsonArrayReader::open` — ouvre le fichier via `ByteScanner` (consomme le `[` paresseusement,
//!   au premier `next`/`next_raw`).
//! - fn `JsonArrayReader::bytes_read` — délègue à `ByteScanner`.
//! - fn `JsonArrayReader::skip_to_next_value` — délègue à `ByteScanner`, absorbe l'EOF réel en
//!   `None` (fin de tableau silencieuse, comportement préexistant conservé).
//! - fn `JsonArrayReader::next_raw` — retourne les octets bruts du prochain élément, sans parser.
//! - fn `JsonArrayReader::next` — implémente `Iterator` (parse l'élément suivant en `Value`).
//!
//! `JsonRootWrapperReader` (objet racine `{"K": [...]}`, délègue sa tokenisation à `ByteScanner`) :
//! - struct `JsonRootWrapperReader` — itérateur streaming à travers les N tableaux nommés du wrapper.
//! - fn `JsonRootWrapperReader::open` — ouvre le fichier via `ByteScanner`, consomme le `{`
//!   d'ouverture du wrapper immédiatement (contrairement à `JsonArrayReader`, ce timing n'est pas
//!   unifié — voir issue #37).
//! - fn `JsonRootWrapperReader::current_key` — clé du tableau actuellement streamé, `None` si épuisé.
//! - fn `JsonRootWrapperReader::bytes_read` — délègue à `ByteScanner` (cumulatif entre clés).
//! - fn `JsonRootWrapperReader::next_raw` — retourne les octets bruts du prochain élément, toutes clés confondues.
//! - fn `JsonRootWrapperReader::advance_to_next_array` — avance le lecteur jusqu'au `[` de la clé suivante, en sautant
//!   les clés d'une enveloppe qui ne sont pas lues (#83).
//! - fn `JsonRootWrapperReader::skip_to_next_value` — délègue à `ByteScanner`, propage l'EOF réel en
//!   `Err` (distinct de `JsonArrayReader`, comportement préexistant conservé).
//! - fn `JsonRootWrapperReader::next_root_key` — lit la clé racine suivante et son `:` ; la clé telle qu'écrite.
//! - fn `JsonRootWrapperReader::next_byte` — le prochain octet qui n'est pas un blanc, une erreur à l'EOF.
//! - fn `JsonRootWrapperReader::next` — implémente `Iterator` (parse l'élément suivant en `Value`).
//!
//! `JsonReader` (point d'entrée unifié, dispatch vers l'une des 3 implémentations ci-dessus) :
//! - enum `JsonReader` — enveloppe Lines/Array/RootWrapper/SingleObject selon le format détecté.
//! - fn `JsonReader::next_raw` — délègue au lecteur actif, octets bruts sans parser.
//! - fn `JsonReader::open` — détecte le format puis ouvre le lecteur correspondant.
//! - fn `JsonReader::open_with_format` — ouvre un lecteur pour un format déjà connu (skip la détection).
//! - fn `JsonReader::current_key` — clé wrapper active, `None` pour les formats non-wrapper.
//! - fn `JsonReader::left_out_keys` — les clés racine d'une enveloppe qui ne sont pas importées (#83).
//! - fn `JsonReader::bytes_read` — délègue au lecteur actif.
//! - fn `JsonReader::next` — implémente `Iterator` (délègue au lecteur actif).

use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use serde_json::Value;

use crate::error::{J2sError, Result};

/// Map a simd-json parse error to `J2sError`.
#[allow(clippy::needless_pass_by_value)] // map_err(simd_err) requires fn(Error) -> J2sError signature
pub fn simd_err(e: simd_json::Error) -> J2sError {
    J2sError::InvalidInput(format!("JSON parse error: {e}"))
}

/// Detected format of the input file.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum JsonFormat {
    /// Top-level JSON array: `[{...}, {...}, ...]`
    Array,
    /// One JSON object per line (JSON-Lines / NDJSON)
    Lines,
    /// Single root object whose values are all arrays: `{"K1": [{...}], "K2": [{...}]}`
    /// The `Vec<String>` holds the key names in order of discovery.
    RootWrapper(Vec<String>),
    /// The whole file is one JSON object (one record), possibly pretty-printed over many lines.
    SingleObject,
    /// An envelope: one array of objects (the key held here) beside other values, e.g. a `GeoJSON`
    /// `FeatureCollection` or `{"count": 2, "results": [...]}`. The array is streamed into the root table named by
    /// `--table` or the file, not by the key, so that two `GeoJSON` files never meet in one `features` table; the other
    /// keys are left out (#83).
    Envelope(String),
}

/// Detect the format by scanning the first root-level structure of the file; with the root keys an envelope leaves
/// out (#83).
pub fn detect_format(path: &Path) -> Result<(JsonFormat, Vec<String>)> {
    let file = File::open(path)?;
    let mut reader = BufReader::with_capacity(512 * 1024, file);
    match fmt_skip_ws(&mut reader)? {
        None => Err(J2sError::InvalidInput(
            "File appears to be empty".to_string(),
        )),
        Some(b'[') => Ok((JsonFormat::Array, Vec::new())),
        Some(b'{') => fmt_detect_root_object(&mut reader),
        Some(other) => Err(J2sError::InvalidInput(format!(
            "Expected '[' or '{{' as first character, found '{}'",
            other as char
        ))),
    }
}

// ---------------------------------------------------------------------------
// Format-detection helpers (fmt_ prefix — only used by detect_format)
// ---------------------------------------------------------------------------

fn fmt_read_one(reader: &mut impl BufRead) -> Result<Option<u8>> {
    let mut b = [0u8; 1];
    match reader.read_exact(&mut b) {
        Ok(()) => Ok(Some(b[0])),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
        Err(e) => Err(J2sError::Io(e)),
    }
}

/// Skip whitespace; return next non-whitespace byte, or `None` at EOF.
fn fmt_skip_ws(reader: &mut impl BufRead) -> Result<Option<u8>> {
    loop {
        match fmt_read_one(reader)? {
            None => return Ok(None),
            Some(b) if b.is_ascii_whitespace() => {}
            Some(b) => return Ok(Some(b)),
        }
    }
}

/// Skip whitespace and commas; return next other byte, or `None` at EOF.
fn fmt_skip_ws_comma(reader: &mut impl BufRead) -> Result<Option<u8>> {
    loop {
        match fmt_read_one(reader)? {
            None => return Ok(None),
            Some(b',' | b' ' | b'\t' | b'\n' | b'\r') => {}
            Some(b) => return Ok(Some(b)),
        }
    }
}

/// Read a JSON string until the closing `"` (opening `"` already consumed).
fn fmt_read_string(reader: &mut impl BufRead) -> Result<String> {
    let mut s = Vec::new();
    let mut escape_next = false;
    loop {
        match fmt_read_one(reader)? {
            None => {
                return Err(J2sError::InvalidInput(
                    "Unexpected EOF inside JSON string".into(),
                ))
            }
            Some(b) => {
                if escape_next {
                    s.push(b);
                    escape_next = false;
                } else if b == b'\\' {
                    s.push(b);
                    escape_next = true;
                } else if b == b'"' {
                    break;
                } else {
                    s.push(b);
                }
            }
        }
    }
    String::from_utf8(s).map_err(|e| J2sError::InvalidInput(format!("Non-UTF-8 JSON key: {e}")))
}

/// Skip a complete JSON value whose first byte was `first_byte` (already consumed).
fn fmt_skip_value(reader: &mut impl BufRead, first_byte: u8) -> Result<()> {
    match first_byte {
        b'{' => fmt_skip_container(reader, b'}'),
        b'[' => fmt_skip_container(reader, b']'),
        b'"' => fmt_skip_string_rest(reader),
        _ => fmt_skip_primitive_rest(reader),
    }
}

/// Scan a byte chunk for JSON structure boundaries, accumulating bytes into `buf`.
///
/// Returns `(bytes_consumed, Some(b))` when depth reaches 0 (b is the closing bracket),
/// or `(chunk.len(), None)` if the closer was not found in this chunk.
/// The caller must check `chunk.is_empty()` before calling and handle EOF.
/// The check `b == closer` and the mismatched-bracket error are the caller's responsibility.
fn scan_chunk_into(
    chunk: &[u8],
    buf: &mut Vec<u8>,
    depth: &mut u32,
    in_string: &mut bool,
    escape_next: &mut bool,
) -> (usize, Option<u8>) {
    for (i, &b) in chunk.iter().enumerate() {
        buf.push(b);
        if *escape_next {
            *escape_next = false;
        } else if *in_string {
            match b {
                b'\\' => *escape_next = true,
                b'"' => *in_string = false,
                _ => {}
            }
        } else {
            match b {
                b'"' => *in_string = true,
                b'{' | b'[' => *depth += 1,
                b'}' | b']' => {
                    *depth -= 1;
                    if *depth == 0 {
                        return (i + 1, Some(b));
                    }
                }
                _ => {}
            }
        }
    }
    (chunk.len(), None)
}

/// The bracket `found` that closed a container opened for `closer`: an error if they differ.
fn check_closer(closer: u8, found: u8) -> Result<()> {
    if found == closer {
        Ok(())
    } else {
        Err(J2sError::InvalidInput(format!(
            "Mismatched bracket: expected '{}', got '{}'",
            closer as char, found as char
        )))
    }
}

/// Skip until the matching `closer` (`}` or `]`), opening brace already consumed.
/// Reads in buffer-sized chunks via `fill_buf`/`consume` for large-file performance.
fn fmt_skip_container(reader: &mut impl BufRead, closer: u8) -> Result<()> {
    let mut scratch = Vec::new();
    let mut depth: u32 = 1;
    let mut in_string = false;
    let mut escape_next = false;
    loop {
        let (n, found) = {
            let buf = reader.fill_buf().map_err(J2sError::Io)?;
            if buf.is_empty() {
                return Err(J2sError::InvalidInput(
                    "Unexpected EOF inside JSON container".into(),
                ));
            }
            scratch.clear();
            scan_chunk_into(
                buf,
                &mut scratch,
                &mut depth,
                &mut in_string,
                &mut escape_next,
            )
        }; // buf borrow ends before consume
        reader.consume(n);
        if let Some(b) = found {
            return check_closer(closer, b);
        }
    }
}

/// Skip the rest of a JSON string (opening `"` already consumed).
fn fmt_skip_string_rest(reader: &mut impl BufRead) -> Result<()> {
    let mut escape_next = false;
    loop {
        match fmt_read_one(reader)? {
            None => {
                return Err(J2sError::InvalidInput(
                    "Unexpected EOF inside JSON string".into(),
                ))
            }
            Some(b) => {
                if escape_next {
                    escape_next = false;
                } else {
                    match b {
                        b'\\' => escape_next = true,
                        b'"' => return Ok(()),
                        _ => {}
                    }
                }
            }
        }
    }
}

/// Skip a primitive value (number, bool, null — first byte already consumed).
fn fmt_skip_primitive_rest(reader: &mut impl BufRead) -> Result<()> {
    loop {
        let buf = reader.fill_buf().map_err(J2sError::Io)?;
        if buf.is_empty() {
            break;
        }
        match buf[0] {
            b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r' => break,
            _ => {
                reader.consume(1);
            }
        }
    }
    Ok(())
}

/// What a root key holds, as `fmt_detect_root_object` sorts them (#83).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RootValue {
    /// An array whose first element is an object: rows.
    Objects,
    /// `[]`.
    EmptyArray,
    /// An array of anything else (`bbox`, tags), or a value that is not an array (`type`, `crs`, `count`).
    Other,
}

/// Determine whether a `{`-started file is NDJSON, a root wrapper, an envelope or one record.
///
/// Called after the opening `{` has been consumed. Returns the format and the root keys it leaves out.
///
/// - If another root object follows → [`JsonFormat::Lines`] (NDJSON).
/// - If every value is an array of objects (or empty) → [`JsonFormat::RootWrapper`] on all of them.
/// - Else, exactly one array of objects → an envelope (`FeatureCollection`, `{"count": 2, "results": [...]}`):
///   [`JsonFormat::Envelope`] on that array, the other keys left out (#83).
/// - No array of objects → [`JsonFormat::SingleObject`], one record (`{"id": 1, "tags": ["a"]}` too).
/// - Several arrays of objects beside other values → error: which one holds the rows is ambiguous.
fn fmt_detect_root_object(reader: &mut impl BufRead) -> Result<(JsonFormat, Vec<String>)> {
    let mut keys: Vec<(String, RootValue)> = Vec::new();
    loop {
        match fmt_skip_ws_comma(reader)? {
            None => {
                return Err(J2sError::InvalidInput(
                    "Unexpected EOF inside root JSON object".into(),
                ))
            }
            Some(b'"') => {
                let key = fmt_read_string(reader)?;
                let value = fmt_root_value(reader, &key)?;
                keys.push((key, value));
            }
            Some(b'}') => {
                // Root object closed. Peek for NDJSON marker (any non-whitespace follows).
                return match fmt_skip_ws(reader)? {
                    Some(_) => Ok((JsonFormat::Lines, Vec::new())),
                    None => root_object_format(keys),
                };
            }
            Some(other) => {
                return Err(J2sError::InvalidInput(format!(
                    "Unexpected character '{}' while scanning root JSON object",
                    other as char
                )));
            }
        }
    }
}

/// Reads `: value` after a root key, skipping the value; says what it holds.
fn fmt_root_value(reader: &mut impl BufRead, key: &str) -> Result<RootValue> {
    fmt_expect_colon(reader, key)?;
    let eof = || J2sError::InvalidInput(format!("Unexpected EOF after ':' for key '{key}'"));
    match fmt_skip_ws(reader)?.ok_or_else(eof)? {
        b'[' => match fmt_skip_ws(reader)?.ok_or_else(eof)? {
            b']' => Ok(RootValue::EmptyArray),
            first => {
                fmt_skip_value(reader, first)?;
                fmt_skip_container(reader, b']')?;
                Ok(if first == b'{' {
                    RootValue::Objects
                } else {
                    RootValue::Other
                })
            }
        },
        first => {
            fmt_skip_value(reader, first)?;
            Ok(RootValue::Other)
        }
    }
}

/// Reads the `:` after the root key `key`.
fn fmt_expect_colon(reader: &mut impl BufRead, key: &str) -> Result<()> {
    match fmt_skip_ws(reader)? {
        Some(b':') => {}
        Some(b) => {
            return Err(J2sError::InvalidInput(format!(
                "Expected ':' after key '{key}', found '{}'",
                b as char
            )))
        }
        None => {
            return Err(J2sError::InvalidInput(format!(
                "Unexpected EOF after key '{key}'"
            )))
        }
    }
    Ok(())
}

/// The format of a single root object from what its keys hold, and the keys it leaves out (#83).
fn root_object_format(keys: Vec<(String, RootValue)>) -> Result<(JsonFormat, Vec<String>)> {
    let only_rows = keys.iter().all(|(_, v)| !matches!(v, RootValue::Other));
    if only_rows && !keys.is_empty() {
        return Ok((
            JsonFormat::RootWrapper(keys.into_iter().map(|(k, _)| k).collect()),
            Vec::new(),
        ));
    }
    let (rows, left_out): (Vec<_>, Vec<_>) = keys
        .into_iter()
        .partition(|(_, v)| *v == RootValue::Objects);
    let rows: Vec<String> = rows.into_iter().map(|(k, _)| k).collect();
    match rows.len() {
        0 => Ok((JsonFormat::SingleObject, Vec::new())),
        1 => Ok((
            JsonFormat::Envelope(rows.concat()),
            left_out.into_iter().map(|(k, _)| k).collect(),
        )),
        _ => Err(J2sError::InvalidInput(format!(
            "Ambiguous root object: keys '{}' each hold an array of objects, beside other values. If the file \
             is a single record, wrap it in brackets ([ {{...}} ]); if it is a wrapper {{\"name\": [...]}}, \
             every value must be an array of objects.",
            rows.join("', '")
        ))),
    }
}

/// Returns the file size in bytes (for progress bar).
pub fn file_size(path: &Path) -> Result<u64> {
    Ok(std::fs::metadata(path)?.len())
}

// ---------------------------------------------------------------------------
// JSON-Lines iterator
// ---------------------------------------------------------------------------

/// Streaming iterator over JSON-Lines (NDJSON) files.
pub struct JsonLinesReader {
    reader: BufReader<File>,
    line_buf: Vec<u8>,
    bytes_read: u64,
}

impl JsonLinesReader {
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        Ok(Self {
            reader: BufReader::with_capacity(512 * 1024, file),
            line_buf: Vec::with_capacity(4096),
            bytes_read: 0,
        })
    }

    #[must_use]
    pub const fn bytes_read(&self) -> u64 {
        self.bytes_read
    }
}

impl JsonLinesReader {
    /// Read the next non-blank line into `self.line_buf`, returning `(start, end)` of the
    /// trimmed content. Skips blank lines. Returns `None` on EOF, `Err` on I/O error.
    fn fill_next_line(&mut self) -> Option<Result<(usize, usize)>> {
        loop {
            self.line_buf.clear();
            match self.reader.read_until(b'\n', &mut self.line_buf) {
                Ok(0) => return None,
                Ok(n) => {
                    self.bytes_read += n as u64;
                    let start = self
                        .line_buf
                        .iter()
                        .position(|b| !b.is_ascii_whitespace())
                        .unwrap_or(self.line_buf.len());
                    let end = self
                        .line_buf
                        .iter()
                        .rposition(|b| !b.is_ascii_whitespace())
                        .map_or(0, |i| i + 1);
                    if start >= end {
                        continue;
                    }
                    return Some(Ok((start, end)));
                }
                Err(e) => return Some(Err(J2sError::Io(e))),
            }
        }
    }

    /// Return the raw bytes of the next JSON object without parsing.
    pub fn next_raw(&mut self) -> Option<Result<Vec<u8>>> {
        match self.fill_next_line()? {
            Ok((start, end)) => Some(Ok(self.line_buf[start..end].to_vec())),
            Err(e) => Some(Err(e)),
        }
    }
}

impl Iterator for JsonLinesReader {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.fill_next_line()? {
            Ok((start, end)) => {
                let slice = &mut self.line_buf[start..end];
                Some(simd_json::from_slice(slice).map_err(simd_err))
            }
            Err(e) => Some(Err(e)),
        }
    }
}

// ---------------------------------------------------------------------------
// Shared low-level byte tokenizer (used by JsonArrayReader and JsonRootWrapperReader)
// ---------------------------------------------------------------------------

/// Shared byte-level tokenizer: buffered file access, one-byte reads, and JSON-value
/// collection into a reusable scratch buffer. Not `pub` — internal to `io::reader`.
struct ByteScanner {
    reader: BufReader<File>,
    buf: Vec<u8>,
    bytes_read: u64,
}

impl ByteScanner {
    fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        Ok(Self {
            reader: BufReader::with_capacity(512 * 1024, file),
            buf: Vec::with_capacity(4096),
            bytes_read: 0,
        })
    }

    #[must_use]
    const fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    #[must_use]
    fn buf(&self) -> &[u8] {
        &self.buf
    }

    #[must_use]
    const fn buf_mut(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    /// Read exactly one byte. `Ok(None)` on EOF.
    fn read_byte(&mut self) -> Result<Option<u8>> {
        let mut b = [0u8; 1];
        match self.reader.read_exact(&mut b) {
            Ok(()) => {
                self.bytes_read += 1;
                Ok(Some(b[0]))
            }
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
            Err(e) => Err(J2sError::Io(e)),
        }
    }

    /// Skip whitespace and commas; return the next value's first byte, `Ok(None)` on `closer`,
    /// or `Err` on real EOF encountered before `closer` was seen. Callers decide how to
    /// interpret that `Err` (see issue #37 — `JsonArrayReader` and `JsonRootWrapperReader`
    /// diverge on this point and must keep doing so).
    fn skip_to_next_value(&mut self, closer: u8) -> Result<Option<u8>> {
        loop {
            match self.read_byte()? {
                None => {
                    return Err(J2sError::InvalidInput(
                        "Unexpected EOF while scanning for next value".into(),
                    ))
                }
                Some(b) => {
                    if b == closer {
                        return Ok(None);
                    }
                    match b {
                        b' ' | b'\t' | b'\n' | b'\r' | b',' => {}
                        other => return Ok(Some(other)),
                    }
                }
            }
        }
    }

    /// Collect a complete JSON value starting with `first_byte` into `self.buf` (cleared first).
    fn collect_value(&mut self, first_byte: u8) -> Result<()> {
        self.buf.clear();
        self.buf.push(first_byte);
        match first_byte {
            b'{' => self.collect_container(b'}'),
            b'[' => self.collect_container(b']'),
            b'"' => self.collect_string(),
            _ => self.collect_primitive(),
        }
    }

    /// Skip a complete JSON value starting with `first_byte`, keeping at most one chunk of it in `buf`: a left-out
    /// envelope key can hold a large array (#83).
    fn skip_value(&mut self, first_byte: u8) -> Result<()> {
        self.buf.clear();
        match first_byte {
            b'{' => self.scan_container(b'}', false),
            b'[' => self.scan_container(b']', false),
            other => self.collect_value(other),
        }
    }

    /// Collect the rest of a `{...}` or `[...]` container (opener already in buf).
    fn collect_container(&mut self, closer: u8) -> Result<()> {
        self.scan_container(closer, true)
    }

    /// Read the rest of a container up to `closer`; its bytes stay in `buf` when `keep`, else each chunk is dropped.
    fn scan_container(&mut self, closer: u8, keep: bool) -> Result<()> {
        let mut depth: u32 = 1;
        let mut in_string = false;
        let mut escape_next = false;
        loop {
            let (n, found) = {
                let chunk = self.reader.fill_buf().map_err(J2sError::Io)?;
                if chunk.is_empty() {
                    return Err(J2sError::InvalidInput(
                        "Unexpected EOF inside JSON value".into(),
                    ));
                }
                scan_chunk_into(
                    chunk,
                    &mut self.buf,
                    &mut depth,
                    &mut in_string,
                    &mut escape_next,
                )
            }; // chunk borrow ends before consume
            self.reader.consume(n);
            self.bytes_read += n as u64;
            if !keep {
                self.buf.clear();
            }
            if let Some(b) = found {
                return check_closer(closer, b);
            }
        }
    }

    /// Collect the rest of a `"..."` string (opening `"` already in buf).
    fn collect_string(&mut self) -> Result<()> {
        let mut escape_next = false;
        loop {
            let Some(b) = self.read_byte()? else {
                return Err(J2sError::InvalidInput(
                    "Unexpected EOF inside JSON string".to_string(),
                ));
            };
            self.buf.push(b);
            if escape_next {
                escape_next = false;
            } else {
                match b {
                    b'\\' => escape_next = true,
                    b'"' => return Ok(()),
                    _ => {}
                }
            }
        }
    }

    /// Collect a primitive (number, bool, null) — read until a delimiter.
    fn collect_primitive(&mut self) -> Result<()> {
        loop {
            let next = {
                let buf = self.reader.fill_buf().map_err(J2sError::Io)?;
                if buf.is_empty() {
                    break; // EOF — value is complete
                }
                buf[0]
            };
            match next {
                b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r' => break,
                b => {
                    self.buf.push(b);
                    self.reader.consume(1);
                    self.bytes_read += 1;
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// JSON Array iterator — streaming, no full load
// ---------------------------------------------------------------------------

/// Streaming iterator over a top-level JSON array `[{...}, {...}]`.
/// Reads one element at a time using a mini depth-tracking tokenizer.
pub struct JsonArrayReader {
    scanner: ByteScanner,
    opened: bool, // have we consumed the opening `[`?
    done: bool,
}

impl JsonArrayReader {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self {
            scanner: ByteScanner::open(path)?,
            opened: false,
            done: false,
        })
    }

    #[must_use]
    pub const fn bytes_read(&self) -> u64 {
        self.scanner.bytes_read()
    }

    /// Skip whitespace and commas at the top level until we find the
    /// first byte of the next value (or `]` for end-of-array).
    /// Returns the first significant byte, or None on EOF.
    #[allow(clippy::match_same_arms)] // Ok(None) and the InvalidInput case are kept separate deliberately, see comment below
    fn skip_to_next_value(&mut self) -> Option<Result<u8>> {
        match self.scanner.skip_to_next_value(b']') {
            Ok(None) => None,
            Ok(Some(b)) => Some(Ok(b)),
            // Preserves pre-existing behavior: a truncated file is silently treated the
            // same as a normal end-of-array, same as before this struct delegated to
            // ByteScanner. See issue #37 edge-case analysis (finding #2).
            Err(J2sError::InvalidInput(_)) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

impl JsonArrayReader {
    /// Return the raw bytes of the next JSON object without parsing.
    pub fn next_raw(&mut self) -> Option<Result<Vec<u8>>> {
        if self.done {
            return None;
        }

        if !self.opened {
            loop {
                match self.scanner.read_byte() {
                    Ok(None) => return None,
                    Err(e) => return Some(Err(e)),
                    Ok(Some(b'[')) => {
                        self.opened = true;
                        break;
                    }
                    Ok(Some(b)) if b.is_ascii_whitespace() => {}
                    Ok(Some(b)) => {
                        return Some(Err(J2sError::InvalidInput(format!(
                            "Expected '[', found '{}'",
                            b as char
                        ))))
                    }
                }
            }
        }

        let first_byte = match self.skip_to_next_value()? {
            Err(e) => return Some(Err(e)),
            Ok(b) => b,
        };

        if let Err(e) = self.scanner.collect_value(first_byte) {
            return Some(Err(e));
        }

        Some(Ok(self.scanner.buf().to_vec()))
    }
}

impl Iterator for JsonArrayReader {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }

        // On first call: skip to the opening `[`
        if !self.opened {
            loop {
                match self.scanner.read_byte() {
                    Ok(None) => return None,
                    Err(e) => return Some(Err(e)),
                    Ok(Some(b'[')) => {
                        self.opened = true;
                        break;
                    }
                    Ok(Some(b)) if b.is_ascii_whitespace() => {}
                    Ok(Some(b)) => {
                        return Some(Err(J2sError::InvalidInput(format!(
                            "Expected '[', found '{}'",
                            b as char
                        ))))
                    }
                }
            }
        }

        // Find the first byte of the next element
        let first_byte = match self.skip_to_next_value()? {
            Err(e) => return Some(Err(e)),
            Ok(b) => b,
        };

        // Collect the complete JSON value
        if let Err(e) = self.scanner.collect_value(first_byte) {
            return Some(Err(e));
        }

        // Parse
        Some(simd_json::from_slice(self.scanner.buf_mut()).map_err(simd_err))
    }
}

// ---------------------------------------------------------------------------
// Root-wrapper object iterator — streams elements across N named arrays
// ---------------------------------------------------------------------------

/// Streaming iterator over a root wrapper object: `{"K1": [{...}], "K2": [{...}]}`.
///
/// Each named array is streamed in order. `current_key()` identifies which key is active.
/// `bytes_read()` is cumulative across keys (never resets between arrays).
pub struct JsonRootWrapperReader {
    scanner: ByteScanner,
    keys: Vec<String>,
    current_key_idx: usize,
    in_array: bool,
    done: bool,
    /// Root keys of an envelope that are not streamed (`type`, `bbox`, `crs`…), known after detection (#83).
    left_out: Vec<String>,
    /// Opened for [`JsonFormat::Envelope`]: its rows have no key of their own (#83).
    envelope: bool,
}

impl JsonRootWrapperReader {
    /// Open `path`, consuming the opening `{` of the root wrapper object.
    /// `keys` must be the key names in file order (as returned by [`detect_format`]).
    pub fn open(path: &Path, keys: Vec<String>) -> Result<Self> {
        let mut scanner = ByteScanner::open(path)?;
        // Skip to opening '{' — consumed eagerly here, unlike JsonArrayReader's lazy '['
        // (see issue #37 edge-case analysis, finding #3 — this timing is not unified).
        loop {
            match scanner.read_byte()? {
                None => return Err(J2sError::InvalidInput("File appears to be empty".into())),
                Some(b) if b.is_ascii_whitespace() => {}
                Some(b'{') => break,
                Some(b) => {
                    return Err(J2sError::InvalidInput(format!(
                        "Expected '{{' as first character, found '{}'",
                        b as char
                    )))
                }
            }
        }
        Ok(Self {
            scanner,
            keys,
            current_key_idx: 0,
            in_array: false,
            done: false,
            left_out: Vec::new(),
            envelope: false,
        })
    }

    /// The key whose array is currently being streamed, or `None` when exhausted.
    #[must_use]
    pub fn current_key(&self) -> Option<&str> {
        if self.done {
            None
        } else {
            self.keys.get(self.current_key_idx).map(String::as_str)
        }
    }

    /// Total bytes consumed from the file since open (cumulative across keys).
    #[must_use]
    pub const fn bytes_read(&self) -> u64 {
        self.scanner.bytes_read()
    }

    /// Return the raw bytes of the next JSON element across all wrapper arrays.
    pub fn next_raw(&mut self) -> Option<Result<Vec<u8>>> {
        loop {
            if self.done {
                return None;
            }
            if !self.in_array {
                if self.current_key_idx >= self.keys.len() {
                    self.done = true;
                    return None;
                }
                if let Err(e) = self.advance_to_next_array() {
                    return Some(Err(e));
                }
                self.in_array = true;
            }
            let first_byte = match self.skip_to_next_value() {
                None => {
                    // Current array exhausted — advance to next key
                    self.in_array = false;
                    self.current_key_idx += 1;
                    continue;
                }
                Some(Err(e)) => return Some(Err(e)),
                Some(Ok(b)) => b,
            };
            if let Err(e) = self.scanner.collect_value(first_byte) {
                return Some(Err(e));
            }
            return Some(Ok(self.scanner.buf().to_vec()));
        }
    }

    // -- internal helpers --

    /// Advance the reader to the `[` of the next wrapper key's array, skipping the keys of an envelope that are not
    /// streamed (#83).
    fn advance_to_next_array(&mut self) -> Result<()> {
        let expected = self.keys[self.current_key_idx].clone();
        loop {
            let key_matches = self.next_root_key()? == expected.as_bytes();
            match (key_matches, self.next_byte("wrapper key value")?) {
                (true, b'[') => return Ok(()),
                (true, b) => {
                    return Err(J2sError::InvalidInput(format!(
                        "Expected '[' for wrapper key value, found '{}'",
                        b as char
                    )))
                }
                (false, first) => self.scanner.skip_value(first)?,
            }
        }
    }

    /// Reads the next root key and its `:`; returns the key as written, without its quotes.
    fn next_root_key(&mut self) -> Result<Vec<u8>> {
        match self.scanner.skip_to_next_value(b'}') {
            Ok(Some(b'"')) => {}
            Ok(None) => {
                return Err(J2sError::InvalidInput(
                    "Root object closed before all expected keys were found".into(),
                ))
            }
            Ok(Some(b)) => {
                return Err(J2sError::InvalidInput(format!(
                    "Expected key '\"', found '{}' in wrapper object",
                    b as char
                )))
            }
            // `skip_to_next_value` reports EOF as invalid input; an I/O error stays what it is.
            Err(J2sError::InvalidInput(_)) => {
                return Err(J2sError::InvalidInput(
                    "Unexpected EOF seeking next wrapper key".into(),
                ))
            }
            Err(e) => return Err(e),
        }
        self.scanner.collect_value(b'"')?;
        let quoted = self.scanner.buf();
        let key = quoted[1..quoted.len() - 1].to_vec();
        match self.next_byte("wrapper key")? {
            b':' => Ok(key),
            b => Err(J2sError::InvalidInput(format!(
                "Expected ':' after wrapper key, found '{}'",
                b as char
            ))),
        }
    }

    /// The next byte that is not a blank; an error naming `after` at EOF.
    fn next_byte(&mut self, after: &str) -> Result<u8> {
        loop {
            match self.scanner.read_byte()? {
                None => {
                    return Err(J2sError::InvalidInput(format!(
                        "Unexpected EOF after {after}"
                    )))
                }
                Some(b) if b.is_ascii_whitespace() => {}
                Some(b) => return Ok(b),
            }
        }
    }

    /// Skip whitespace/commas inside an array; return next value byte, or `None` on `]`.
    /// Unlike `JsonArrayReader`, EOF is propagated as `Err` rather than folded into `None`
    /// (see issue #37 edge-case analysis, finding #2 — this divergence is intentional).
    fn skip_to_next_value(&mut self) -> Option<Result<u8>> {
        match self.scanner.skip_to_next_value(b']') {
            Ok(None) => None,
            Ok(Some(b)) => Some(Ok(b)),
            Err(e) => Some(Err(e)),
        }
    }
}

impl Iterator for JsonRootWrapperReader {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_raw()? {
            Err(e) => Some(Err(e)),
            Ok(mut bytes) => Some(simd_json::from_slice(&mut bytes).map_err(simd_err)),
        }
    }
}

// ---------------------------------------------------------------------------
// Unified entry point
// ---------------------------------------------------------------------------

pub enum JsonReader {
    Lines(JsonLinesReader),
    Array(JsonArrayReader),
    RootWrapper(JsonRootWrapperReader),
    /// Whole file read at once: `pending` holds it until consumed, `size` is its length.
    SingleObject {
        pending: Option<Vec<u8>>,
        size: u64,
    },
}

impl JsonReader {
    /// Return the raw bytes of the next JSON object without parsing.
    /// Used by `run_parallel` to distribute parsing work to worker threads.
    pub fn next_raw(&mut self) -> Option<Result<Vec<u8>>> {
        match self {
            Self::Lines(r) => r.next_raw(),
            Self::Array(r) => r.next_raw(),
            Self::RootWrapper(r) => r.next_raw(),
            Self::SingleObject { pending, .. } => pending.take().map(Ok),
        }
    }

    pub fn open(path: &Path) -> Result<(Self, JsonFormat)> {
        let (format, left_out) = detect_format(path)?;
        let mut reader = Self::open_with_format(path, format.clone())?;
        if let Self::RootWrapper(r) = &mut reader {
            r.left_out = left_out;
        }
        Ok((reader, format))
    }

    /// Root keys of an envelope that are not imported (`type`, `bbox`…), empty for other formats or when the format
    /// came from a snapshot (#83).
    #[must_use]
    pub fn left_out_keys(&self) -> &[String] {
        match self {
            Self::RootWrapper(r) => &r.left_out,
            _ => &[],
        }
    }

    /// Open a reader using a format that was already detected (e.g., loaded from a snapshot).
    /// Skips format detection — the caller guarantees `format` matches the file content.
    pub fn open_with_format(path: &Path, format: JsonFormat) -> Result<Self> {
        match format {
            JsonFormat::Lines => Ok(Self::Lines(JsonLinesReader::open(path)?)),
            JsonFormat::Array => Ok(Self::Array(JsonArrayReader::open(path)?)),
            JsonFormat::RootWrapper(keys) => {
                Ok(Self::RootWrapper(JsonRootWrapperReader::open(path, keys)?))
            }
            JsonFormat::Envelope(key) => {
                let mut reader = JsonRootWrapperReader::open(path, vec![key])?;
                reader.envelope = true;
                Ok(Self::RootWrapper(reader))
            }
            // shortcut: loads the file in RAM; fine since one object is one row and must be parsed whole anyway.
            JsonFormat::SingleObject => {
                let bytes = std::fs::read(path)?;
                Ok(Self::SingleObject {
                    size: bytes.len() as u64,
                    pending: Some(bytes),
                })
            }
        }
    }

    /// The wrapper key currently being streamed, or `None` for non-wrapper formats and an envelope, whose rows go to
    /// the root table named by `--table` (#83).
    #[must_use]
    pub fn current_key(&self) -> Option<&str> {
        match self {
            Self::RootWrapper(r) if !r.envelope => r.current_key(),
            _ => None,
        }
    }

    #[must_use]
    pub const fn bytes_read(&self) -> u64 {
        match self {
            Self::Lines(r) => r.bytes_read(),
            Self::Array(r) => r.bytes_read(),
            Self::RootWrapper(r) => r.bytes_read(),
            Self::SingleObject { pending, size } => {
                if pending.is_some() {
                    0
                } else {
                    *size
                }
            }
        }
    }
}

impl Iterator for JsonReader {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Lines(r) => r.next(),
            Self::Array(r) => r.next(),
            Self::RootWrapper(r) => r.next(),
            Self::SingleObject { pending, .. } => pending
                .take()
                .map(|mut bytes| simd_json::from_slice(&mut bytes).map_err(simd_err)),
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods, clippy::too_many_lines))]
mod tests {
    use super::*;
    use std::io::Write;

    fn tmp_file(content: &[u8]) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(content).unwrap();
        f.flush().unwrap();
        f
    }

    // --- ByteScanner tests (T1 — extraction before JsonArrayReader/JsonRootWrapperReader delegate to it) ---

    #[test]
    fn test_byte_scanner_read_byte_reads_sequentially_then_eof() {
        let f = tmp_file(b"ab");
        let mut s = ByteScanner::open(f.path()).unwrap();
        assert_eq!(s.read_byte().unwrap(), Some(b'a'));
        assert_eq!(s.read_byte().unwrap(), Some(b'b'));
        assert_eq!(s.read_byte().unwrap(), None);
        assert_eq!(s.bytes_read(), 2);
    }

    #[test]
    fn test_byte_scanner_collect_value_object_roundtrip() {
        // Content is the tail *after* the opening '{' (already consumed by the caller).
        let f = tmp_file(br#""a":1,"b":{"c":2}}"#);
        let mut s = ByteScanner::open(f.path()).unwrap();
        s.collect_value(b'{').unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(s.buf()).unwrap();
        assert_eq!(parsed["a"], 1);
        assert_eq!(parsed["b"]["c"], 2);
    }

    #[test]
    fn test_byte_scanner_collect_value_string_with_escaped_quote() {
        let f = tmp_file(b"say \\\"hello\\\"\"");
        let mut s = ByteScanner::open(f.path()).unwrap();
        s.collect_value(b'"').unwrap();
        assert_eq!(s.buf(), b"\"say \\\"hello\\\"\"");
    }

    #[test]
    fn test_byte_scanner_collect_value_primitive_stops_at_delimiter() {
        let f = tmp_file(b"2, \"next\"");
        let mut s = ByteScanner::open(f.path()).unwrap();
        s.collect_value(b'4').unwrap();
        assert_eq!(s.buf(), b"42");
    }

    #[test]
    fn test_byte_scanner_collect_value_brackets_inside_string_not_counted() {
        let f = tmp_file(br#""key": "value {nested} here", "n": 42}"#);
        let mut s = ByteScanner::open(f.path()).unwrap();
        s.collect_value(b'{').unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(s.buf()).unwrap();
        assert_eq!(parsed["n"], 42);
        assert!(parsed["key"].as_str().unwrap().contains('}'));
    }

    #[test]
    fn test_byte_scanner_collect_value_mismatched_bracket_errors() {
        let f = tmp_file(br#""a":1]"#);
        let mut s = ByteScanner::open(f.path()).unwrap();
        assert!(s.collect_value(b'{').is_err());
    }

    #[test]
    fn test_byte_scanner_collect_value_unexpected_eof_errors() {
        let f = tmp_file(br#""a":1"#);
        let mut s = ByteScanner::open(f.path()).unwrap();
        assert!(s.collect_value(b'{').is_err());
    }

    // --- ByteScanner::skip_to_next_value tests (T2) ---

    #[test]
    fn test_byte_scanner_skip_to_next_value_returns_closer_as_none() {
        let f = tmp_file(b"  ]");
        let mut s = ByteScanner::open(f.path()).unwrap();
        assert_eq!(s.skip_to_next_value(b']').unwrap(), None);
    }

    #[test]
    fn test_byte_scanner_skip_to_next_value_skips_whitespace_and_commas() {
        let f = tmp_file(b" , , 42]");
        let mut s = ByteScanner::open(f.path()).unwrap();
        assert_eq!(s.skip_to_next_value(b']').unwrap(), Some(b'4'));
    }

    #[test]
    fn test_byte_scanner_skip_to_next_value_returns_value_first_byte() {
        let f = tmp_file(br#"{"a":1}]"#);
        let mut s = ByteScanner::open(f.path()).unwrap();
        assert_eq!(s.skip_to_next_value(b']').unwrap(), Some(b'{'));
    }

    #[test]
    fn test_byte_scanner_skip_to_next_value_eof_before_closer_is_err() {
        let f = tmp_file(b"   ");
        let mut s = ByteScanner::open(f.path()).unwrap();
        assert!(s.skip_to_next_value(b']').is_err());
    }

    /// `next_raw()` on a JSON array must return the same bytes that parse to the same value as `next()`.
    #[test]
    fn test_next_raw_array_parity() {
        let json = br#"[{"a": 1}, {"b": 2}]"#;
        let f = tmp_file(json);

        let mut r1 = JsonArrayReader::open(f.path()).unwrap();
        let parsed: Vec<serde_json::Value> = std::iter::from_fn(|| r1.next())
            .collect::<Result<_>>()
            .unwrap();

        let mut r2 = JsonArrayReader::open(f.path()).unwrap();
        let raw_parsed: Vec<serde_json::Value> = std::iter::from_fn(|| r2.next_raw())
            .collect::<Result<Vec<Vec<u8>>>>()
            .unwrap()
            .into_iter()
            .map(|mut b| simd_json::from_slice(&mut b).unwrap())
            .collect();

        assert_eq!(parsed, raw_parsed);
    }

    /// Strings containing { } must not confuse the boundary detector.
    #[test]
    fn test_next_raw_curly_in_string() {
        let json = br#"[{"key": "value {nested} here", "n": 42}, {"x": "{second}"}]"#;
        let f = tmp_file(json);

        let mut r = JsonArrayReader::open(f.path()).unwrap();
        let raws: Vec<Vec<u8>> = std::iter::from_fn(|| r.next_raw())
            .collect::<Result<_>>()
            .unwrap();

        assert_eq!(raws.len(), 2);
        let v0: serde_json::Value = simd_json::from_slice(&mut raws[0].clone()).unwrap();
        assert_eq!(v0["key"], "value {nested} here");
        assert_eq!(v0["n"], 42);
        let v1: serde_json::Value = simd_json::from_slice(&mut raws[1].clone()).unwrap();
        assert_eq!(v1["x"], "{second}");
    }

    /// Escaped quote inside a string must not end the string prematurely.
    #[test]
    fn test_next_raw_escaped_quote_in_string() {
        let json = br#"[{"q": "say \"hello\""}]"#;
        let f = tmp_file(json);

        let mut r = JsonArrayReader::open(f.path()).unwrap();
        let mut raw = r.next_raw().unwrap().unwrap();
        let v: serde_json::Value = simd_json::from_slice(&mut raw).unwrap();
        assert_eq!(v["q"], r#"say "hello""#);
    }

    /// `next_raw()` on NDJSON returns one raw line per object.
    #[test]
    fn test_next_raw_ndjson_parity() {
        let json = b"{\"a\":1}\n{\"b\":2}\n";
        let f = tmp_file(json);

        let mut r = JsonLinesReader::open(f.path()).unwrap();
        let raws: Vec<Vec<u8>> = std::iter::from_fn(|| r.next_raw())
            .collect::<Result<_>>()
            .unwrap();

        assert_eq!(raws.len(), 2);
        let v0: serde_json::Value = simd_json::from_slice(&mut raws[0].clone()).unwrap();
        assert_eq!(v0["a"], 1);
    }

    // --- detect_format tests ---

    #[test]
    fn test_detect_format_array() {
        let f = tmp_file(b"[{\"a\": 1}]");
        assert_eq!(detect_format(f.path()).unwrap().0, JsonFormat::Array);
    }

    #[test]
    fn test_detect_format_array_with_leading_whitespace() {
        let f = tmp_file(b"  \n  [{\"a\": 1}]");
        assert_eq!(detect_format(f.path()).unwrap().0, JsonFormat::Array);
    }

    #[test]
    fn test_detect_format_ndjson_two_objects() {
        let f = tmp_file(b"{\"a\": 1}\n{\"b\": 2}");
        assert_eq!(detect_format(f.path()).unwrap().0, JsonFormat::Lines);
    }

    #[test]
    fn test_detect_format_wrapper_mono_key() {
        let f = tmp_file(b"{\"FoundationFoods\": [{\"id\": 1}]}");
        assert_eq!(
            detect_format(f.path()).unwrap().0,
            JsonFormat::RootWrapper(vec!["FoundationFoods".to_string()])
        );
    }

    #[test]
    fn test_detect_format_wrapper_multi_key() {
        let f = tmp_file(b"{\"K1\": [{\"a\": 1}], \"K2\": [{\"b\": 2}]}");
        assert_eq!(
            detect_format(f.path()).unwrap().0,
            JsonFormat::RootWrapper(vec!["K1".to_string(), "K2".to_string()])
        );
    }

    #[test]
    fn test_detect_format_ndjson_first_object_has_array_value() {
        // First object has an array value — must NOT be mistaken for a wrapper.
        let f = tmp_file(b"{\"items\": [1, 2]}\n{\"items\": [3]}");
        assert_eq!(detect_format(f.path()).unwrap().0, JsonFormat::Lines);
    }

    #[test]
    fn test_detect_format_single_object_non_array_values_is_single_object() {
        let f = tmp_file(b"{\"a\": 1}");
        assert_eq!(detect_format(f.path()).unwrap().0, JsonFormat::SingleObject);
    }

    #[test]
    fn test_single_pretty_printed_object_yields_one_record() {
        // Regression: a multi-line single object was read line by line and failed on "{".
        let f = tmp_file(b"{\n  \"a\": 1,\n  \"b\": {\"c\": 2}\n}\n");
        let (reader, format) = JsonReader::open(f.path()).unwrap();
        assert_eq!(format, JsonFormat::SingleObject);
        let rows: Vec<Value> = reader.map(Result::unwrap).collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["b"]["c"], 2);
    }

    #[test]
    fn test_single_object_next_raw_then_exhausted() {
        let content = b"{\n  \"a\": 1\n}";
        let f = tmp_file(content);
        let (mut reader, _) = JsonReader::open(f.path()).unwrap();
        assert_eq!(reader.bytes_read(), 0);
        assert_eq!(reader.next_raw().unwrap().unwrap(), content);
        assert_eq!(reader.bytes_read(), content.len() as u64);
        assert!(reader.next_raw().is_none());
    }

    /// An envelope (one array of objects beside other values) streams that array; the other keys, before or after it,
    /// are left out and named (#83).
    #[test]
    fn an_envelope_streams_its_array_of_objects_and_names_the_rest() {
        let f = tmp_file(
            br#"{"type": "FeatureCollection", "crs": {"a": [1]}, "features": [{"id": 1}, {"id": 2}], "bbox": [0, 1]}"#,
        );
        assert_eq!(
            detect_format(f.path()).unwrap().0,
            JsonFormat::Envelope("features".to_string())
        );
        let (reader, _) = JsonReader::open(f.path()).unwrap();
        assert_eq!(reader.left_out_keys(), ["type", "crs", "bbox"]);
        assert_eq!(
            reader.current_key(),
            None,
            "the rows go to the --table root"
        );
        let rows: Vec<Value> = reader.map(Result::unwrap).collect();
        assert_eq!(
            rows,
            [serde_json::json!({"id": 1}), serde_json::json!({"id": 2})]
        );
        // A wrapper of arrays of objects only leaves nothing out; an array of scalars beside makes it an envelope.
        let f = tmp_file(br#"{"a": [{"x": 1}], "b": [{"y": 2}]}"#);
        let (reader, _) = JsonReader::open(f.path()).unwrap();
        assert_eq!(reader.left_out_keys(), Vec::<String>::new());
        let f = tmp_file(br#"{"bbox": [0, 1], "features": [{"x": 1}]}"#);
        let (reader, format) = JsonReader::open(f.path()).unwrap();
        assert_eq!(format, JsonFormat::Envelope("features".to_string()));
        assert_eq!(reader.left_out_keys(), ["bbox"]);
    }

    /// Without an array of objects, a root object is one record, arrays of scalars included (#83).
    #[test]
    fn a_root_object_without_an_array_of_objects_is_one_record() {
        for content in [
            &br#"{"id": 1, "tags": ["a", "b"]}"#[..],
            br#"{"id": 1, "items": []}"#,
        ] {
            let f = tmp_file(content);
            assert_eq!(detect_format(f.path()).unwrap().0, JsonFormat::SingleObject);
        }
    }

    /// Several arrays of objects beside other values: which one holds the rows is ambiguous (#83).
    #[test]
    fn several_arrays_of_objects_beside_other_values_are_refused() {
        let f = tmp_file(br#"{"meta": 1, "foods": [{"id": 1}], "shops": [{"id": 2}]}"#);
        let err = detect_format(f.path()).unwrap_err().to_string();
        assert!(
            err.contains("'foods', 'shops'") && err.contains("wrap it in brackets"),
            "error should name the keys and give the fix, got: {err}"
        );
    }

    #[test]
    fn test_detect_format_empty_file_error() {
        let f = tmp_file(b"");
        assert!(detect_format(f.path()).is_err());
    }

    #[test]
    fn test_detect_format_invalid_first_byte_error() {
        let f = tmp_file(b"xyz");
        assert!(detect_format(f.path()).is_err());
    }

    #[test]
    fn test_detect_format_wrapper_nested_array_in_objects() {
        // Array values containing objects with nested arrays must not confuse the scanner.
        let f = tmp_file(b"{\"Foods\": [{\"tags\": [\"a\", \"b\"]}, {\"n\": 2}]}");
        assert_eq!(
            detect_format(f.path()).unwrap().0,
            JsonFormat::RootWrapper(vec!["Foods".to_string()])
        );
    }

    #[test]
    fn test_detect_format_wrapper_key_with_escaped_quotes() {
        let f = tmp_file(b"{\"key\\\"name\": [{\"x\": 1}]}");
        let fmt = detect_format(f.path()).unwrap().0;
        assert_eq!(
            fmt,
            JsonFormat::RootWrapper(vec!["key\\\"name".to_string()])
        );
    }

    // --- JsonRootWrapperReader tests ---

    #[test]
    fn test_wrapper_reader_mono_key_streams_all_elements() {
        let json = br#"{"Foods": [{"id": 1}, {"id": 2}, {"id": 3}]}"#;
        let f = tmp_file(json);
        let mut r = JsonRootWrapperReader::open(f.path(), vec!["Foods".to_string()]).unwrap();
        let items: Vec<serde_json::Value> = std::iter::from_fn(|| r.next())
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["id"], 1);
        assert_eq!(items[2]["id"], 3);
    }

    #[test]
    fn test_wrapper_reader_multi_key_streams_all_elements() {
        let json = br#"{"K1": [{"a": 1}, {"a": 2}], "K2": [{"b": 10}]}"#;
        let f = tmp_file(json);
        let keys = vec!["K1".to_string(), "K2".to_string()];
        let items: Vec<serde_json::Value> = std::iter::from_fn(|| {
            JsonRootWrapperReader::open(f.path(), keys.clone())
                .unwrap()
                .next()
        })
        .take(0) // just checking open doesn't panic
        .collect::<Result<_>>()
        .unwrap();
        drop(items);

        let mut r = JsonRootWrapperReader::open(f.path(), keys).unwrap();
        let all: Vec<serde_json::Value> = std::iter::from_fn(|| r.next())
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0]["a"], 1);
        assert_eq!(all[1]["a"], 2);
        assert_eq!(all[2]["b"], 10);
    }

    #[test]
    fn test_wrapper_reader_current_key_tracks_active_key() {
        let json = br#"{"K1": [{"a": 1}], "K2": [{"b": 2}]}"#;
        let f = tmp_file(json);
        let mut r = JsonRootWrapperReader::open(f.path(), vec!["K1".to_string(), "K2".to_string()])
            .unwrap();
        // Before first element: current_key is K1 (not yet advanced)
        assert_eq!(r.current_key(), Some("K1"));
        let _first = r.next_raw().unwrap().unwrap();
        assert_eq!(r.current_key(), Some("K1"));
        let _second = r.next_raw().unwrap().unwrap(); // K2's first element
        assert_eq!(r.current_key(), Some("K2"));
        assert!(r.next_raw().is_none());
        assert_eq!(r.current_key(), None);
    }

    #[test]
    fn test_wrapper_reader_bytes_read_cumulative() {
        let json = br#"{"K1": [{"a": 1}], "K2": [{"b": 2}]}"#;
        let f = tmp_file(json);
        let mut r = JsonRootWrapperReader::open(f.path(), vec!["K1".to_string(), "K2".to_string()])
            .unwrap();
        let _ = r.next_raw().unwrap().unwrap(); // consume K1's element
        let bytes_after_k1 = r.bytes_read();
        let _ = r.next_raw().unwrap().unwrap(); // consume K2's element
        let bytes_after_k2 = r.bytes_read();
        assert!(
            bytes_after_k2 > bytes_after_k1,
            "bytes_read must increase: k1={bytes_after_k1} k2={bytes_after_k2}"
        );
    }

    #[test]
    fn test_wrapper_reader_empty_array_is_skipped() {
        let json = br#"{"Empty": [], "Full": [{"x": 42}]}"#;
        let f = tmp_file(json);
        let mut r =
            JsonRootWrapperReader::open(f.path(), vec!["Empty".to_string(), "Full".to_string()])
                .unwrap();
        let all: Vec<serde_json::Value> = std::iter::from_fn(|| r.next())
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0]["x"], 42);
    }

    #[test]
    fn test_wrapper_reader_next_raw_parses_correctly() {
        let json = br#"{"Items": [{"n": 1, "s": "hello"}, {"n": 2, "s": "world"}]}"#;
        let f = tmp_file(json);
        let mut r = JsonRootWrapperReader::open(f.path(), vec!["Items".to_string()]).unwrap();
        let raws: Vec<Vec<u8>> = std::iter::from_fn(|| r.next_raw())
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(raws.len(), 2);
        let v0: serde_json::Value = simd_json::from_slice(&mut raws[0].clone()).unwrap();
        let v1: serde_json::Value = simd_json::from_slice(&mut raws[1].clone()).unwrap();
        assert_eq!(v0["s"], "hello");
        assert_eq!(v1["s"], "world");
    }

    #[test]
    fn test_wrapper_reader_nested_arrays_in_objects() {
        let json = br#"{"Foods": [{"id": 1, "tags": ["a", "b"]}, {"id": 2, "tags": []}]}"#;
        let f = tmp_file(json);
        let mut r = JsonRootWrapperReader::open(f.path(), vec!["Foods".to_string()]).unwrap();
        let all: Vec<serde_json::Value> = std::iter::from_fn(|| r.next())
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0]["tags"], serde_json::json!(["a", "b"]));
    }

    // --- JsonReader unified entry point tests ---

    #[test]
    fn test_json_reader_open_wrapper_returns_root_wrapper_format() {
        let f = tmp_file(br#"{"Foods": [{"id": 1}]}"#);
        let (_reader, fmt) = JsonReader::open(f.path()).unwrap();
        assert_eq!(fmt, JsonFormat::RootWrapper(vec!["Foods".to_string()]));
    }

    #[test]
    fn test_json_reader_wrapper_streams_all_elements() {
        let f = tmp_file(br#"{"K1": [{"a": 1}, {"a": 2}], "K2": [{"b": 10}]}"#);
        let (mut reader, _fmt) = JsonReader::open(f.path()).unwrap();
        let all: Vec<serde_json::Value> = std::iter::from_fn(|| reader.next())
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(all.len(), 3);
    }

    #[test]
    fn test_json_reader_current_key_wrapper() {
        let f = tmp_file(br#"{"Foods": [{"id": 1}]}"#);
        let (mut reader, _fmt) = JsonReader::open(f.path()).unwrap();
        assert_eq!(reader.current_key(), Some("Foods"));
        let _ = reader.next_raw().unwrap().unwrap();
        // Still "Foods" until the next call discovers the array is exhausted
        assert_eq!(reader.current_key(), Some("Foods"));
        assert!(reader.next_raw().is_none());
        assert_eq!(reader.current_key(), None);
    }

    #[test]
    fn test_json_reader_current_key_returns_none_for_ndjson() {
        let f = tmp_file(br#"{"a": 1}"#);
        let (reader, _fmt) = JsonReader::open(f.path()).unwrap();
        assert_eq!(reader.current_key(), None);
    }

    #[test]
    fn test_json_reader_wrapper_bytes_read_increases() {
        let f = tmp_file(br#"{"K1": [{"a": 1}], "K2": [{"b": 2}]}"#);
        let (mut reader, _fmt) = JsonReader::open(f.path()).unwrap();
        let b0 = reader.bytes_read();
        let _ = reader.next_raw().unwrap().unwrap();
        let b1 = reader.bytes_read();
        let _ = reader.next_raw().unwrap().unwrap();
        let b2 = reader.bytes_read();
        assert!(
            b1 > b0 && b2 > b1,
            "bytes_read must monotonically increase: {b0} < {b1} < {b2}"
        );
    }

    #[test]
    fn test_wrapper_reader_bytes_read_tracks_nested_container_content() {
        // bytes_read must account for all bytes of nested containers, not just openers
        let json = br#"{"Items": [{"nested": {"x": 1, "y": 2}}, {"z": 3}]}"#;
        let f = tmp_file(json);
        let mut r = JsonRootWrapperReader::open(f.path(), vec!["Items".to_string()]).unwrap();
        let b0 = r.bytes_read();
        let row1 = r.next_raw().unwrap().unwrap();
        let b1 = r.bytes_read();
        let row2 = r.next_raw().unwrap().unwrap();
        let b2 = r.bytes_read();
        assert!(
            b1 > b0,
            "bytes_read must increase after first nested object"
        );
        assert!(b2 > b1, "bytes_read must increase after second object");
        assert!(
            b2 >= row1.len() as u64 + row2.len() as u64,
            "bytes_read {b2} must be >= sum of row lengths {}",
            row1.len() + row2.len()
        );
    }

    #[test]
    fn test_array_reader_bytes_read_tracks_container_content() {
        // bytes_read must account for all bytes of each scanned object, not just the opener
        let json = b"[{\"key\": \"value\", \"nested\": {\"x\": 123}}, {\"b\": 2}]";
        let f = tmp_file(json);
        let mut r = JsonArrayReader::open(f.path()).unwrap();
        let b0 = r.bytes_read();
        let row1 = r.next_raw().unwrap().unwrap();
        let b1 = r.bytes_read();
        let row2 = r.next_raw().unwrap().unwrap();
        let b2 = r.bytes_read();
        assert!(b1 > b0, "bytes_read must increase after first object");
        assert!(b2 > b1, "bytes_read must increase after second object");
        // bytes_read after all rows must approach total file size
        assert!(
            b2 >= row1.len() as u64 + row2.len() as u64,
            "bytes_read {b2} must be at least sum of row lengths {}",
            row1.len() + row2.len()
        );
    }

    // -------------------------------------------------------------------------
    // collect_container regression tests (via next_raw)
    // -------------------------------------------------------------------------

    #[test]
    fn test_array_reader_collect_container_deeply_nested_roundtrip() {
        // Verifies collect_container correctly handles multi-level depth;
        // any state corruption (e.g. wrong depth count) would truncate or extend the output.
        let obj = r#"{"a":{"b":{"c":{"d":[1,2,3],"e":true},"f":"hello"},"g":null}}"#;
        let json = format!("[{obj}]");
        let f = tmp_file(json.as_bytes());
        let mut r = JsonArrayReader::open(f.path()).unwrap();
        let raw = r.next_raw().unwrap().unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&raw).expect("must parse");
        assert_eq!(parsed["a"]["b"]["c"]["d"][2], 3);
        assert_eq!(parsed["a"]["b"]["f"], "hello");
        assert!(r.next_raw().is_none(), "only one element");
    }

    #[test]
    fn test_array_reader_collect_container_brackets_inside_strings() {
        // Brackets and braces inside string values must not affect depth tracking.
        let obj = r#"{"key":"value with } and ] and { and [ inside","num":42}"#;
        let json = format!("[{obj}]");
        let f = tmp_file(json.as_bytes());
        let mut r = JsonArrayReader::open(f.path()).unwrap();
        let raw = r.next_raw().unwrap().unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&raw).expect("must parse");
        assert_eq!(parsed["num"], 42);
        assert!(parsed["key"].as_str().unwrap().contains('}'));
        assert!(r.next_raw().is_none(), "only one element");
    }

    #[test]
    fn test_wrapper_reader_collect_container_escaped_quote_in_value() {
        // Escaped quote inside a string must not close the string prematurely,
        // ensuring escape_next state is handled correctly.
        let json = br#"{"Items": [{"msg": "say \"hello\" now", "ok": true}]}"#;
        let f = tmp_file(json);
        let mut r = JsonRootWrapperReader::open(f.path(), vec!["Items".to_string()]).unwrap();
        let raw = r.next_raw().unwrap().unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&raw).expect("must parse");
        assert_eq!(parsed["ok"], true);
        assert!(parsed["msg"].as_str().unwrap().contains("hello"));
    }

    // -------------------------------------------------------------------------
    // scan_chunk_into tests
    // -------------------------------------------------------------------------

    #[test]
    fn scan_chunk_into_accumulates_bytes_up_to_closer() {
        let chunk = b"ello}world";
        let mut buf = Vec::new();
        let mut depth = 1u32;
        let mut in_string = false;
        let mut escape_next = false;
        let (n, found) = scan_chunk_into(
            chunk,
            &mut buf,
            &mut depth,
            &mut in_string,
            &mut escape_next,
        );
        assert_eq!(found, Some(b'}'));
        assert_eq!(n, 5); // "ello}" = 5 bytes
        assert_eq!(&buf, b"ello}");
        assert_eq!(depth, 0);
    }

    #[test]
    fn scan_chunk_into_no_closer_accumulates_full_chunk() {
        let chunk = b"hello world";
        let mut buf = Vec::new();
        let mut depth = 1u32;
        let mut in_string = false;
        let mut escape_next = false;
        let (n, found) = scan_chunk_into(
            chunk,
            &mut buf,
            &mut depth,
            &mut in_string,
            &mut escape_next,
        );
        assert_eq!(found, None);
        assert_eq!(n, chunk.len());
        assert_eq!(&buf, b"hello world");
    }

    #[test]
    fn scan_chunk_into_escape_next_carries_across_boundary() {
        // Start already inside a string; chunk ends with '\' → escape_next must carry to next chunk
        let chunk1 = b"ab\\";
        let mut buf = Vec::new();
        let mut depth = 1u32;
        let mut in_string = true;
        let mut escape_next = false;
        let (n1, found1) = scan_chunk_into(
            chunk1,
            &mut buf,
            &mut depth,
            &mut in_string,
            &mut escape_next,
        );
        assert_eq!(found1, None);
        assert_eq!(n1, 3);
        assert!(
            escape_next,
            "escape_next must be set after trailing backslash inside string"
        );
        assert!(in_string, "still inside string");

        // Second chunk: first byte '"' is the escaped char — must NOT close the string
        let chunk2 = b"\"cd\"";
        let (n2, found2) = scan_chunk_into(
            chunk2,
            &mut buf,
            &mut depth,
            &mut in_string,
            &mut escape_next,
        );
        assert_eq!(found2, None);
        assert_eq!(n2, 4);
        assert!(!escape_next, "escape consumed");
        assert!(!in_string, "last unescaped '\"' closes the string");
    }

    #[test]
    fn scan_chunk_into_nested_containers_increment_depth() {
        // Opening '{' already consumed by caller — chunk is the content after it
        let chunk = b"\"k\":[1,2]}";
        let mut buf = Vec::new();
        let mut depth = 1u32;
        let mut in_string = false;
        let mut escape_next = false;
        let (n, found) = scan_chunk_into(
            chunk,
            &mut buf,
            &mut depth,
            &mut in_string,
            &mut escape_next,
        );
        assert_eq!(found, Some(b'}'));
        assert_eq!(n, chunk.len());
        assert_eq!(&buf, chunk);
        assert_eq!(depth, 0);
    }

    #[test]
    fn scan_chunk_into_bracket_inside_string_not_counted() {
        // '}' inside a string must not decrement depth
        let chunk = b"\"}\"}";
        let mut buf = Vec::new();
        let mut depth = 1u32;
        let mut in_string = false;
        let mut escape_next = false;
        let (n, found) = scan_chunk_into(
            chunk,
            &mut buf,
            &mut depth,
            &mut in_string,
            &mut escape_next,
        );
        assert_eq!(found, Some(b'}'));
        assert_eq!(n, 4); // full chunk consumed including real '}'
        assert_eq!(depth, 0);
    }

    // --- JsonReader::open_with_format tests ---

    #[test]
    fn test_open_with_format_lines_reads_objects() {
        let f = tmp_file(b"{\"a\":1}\n{\"b\":2}");
        let mut r = JsonReader::open_with_format(f.path(), JsonFormat::Lines).unwrap();
        let v1: serde_json::Value = r.next().unwrap().unwrap();
        let v2: serde_json::Value = r.next().unwrap().unwrap();
        assert_eq!(v1["a"], 1);
        assert_eq!(v2["b"], 2);
        assert!(r.next().is_none());
    }

    #[test]
    fn test_open_with_format_array_reads_objects() {
        let f = tmp_file(b"[{\"x\":10},{\"x\":20}]");
        let mut r = JsonReader::open_with_format(f.path(), JsonFormat::Array).unwrap();
        let v1: serde_json::Value = r.next().unwrap().unwrap();
        let v2: serde_json::Value = r.next().unwrap().unwrap();
        assert_eq!(v1["x"], 10);
        assert_eq!(v2["x"], 20);
        assert!(r.next().is_none());
    }

    #[test]
    fn test_open_with_format_root_wrapper_reads_objects() {
        let f = tmp_file(b"{\"K\":[{\"id\":1},{\"id\":2}]}");
        let mut r =
            JsonReader::open_with_format(f.path(), JsonFormat::RootWrapper(vec!["K".to_string()]))
                .unwrap();
        let v1: serde_json::Value = r.next().unwrap().unwrap();
        let v2: serde_json::Value = r.next().unwrap().unwrap();
        assert_eq!(v1["id"], 1);
        assert_eq!(v2["id"], 2);
        assert!(r.next().is_none());
    }

    // --- JsonFormat serde round-trip tests ---

    #[test]
    fn test_json_format_serde_lines() {
        let fmt = JsonFormat::Lines;
        let json = serde_json::to_string(&fmt).unwrap();
        let back: JsonFormat = serde_json::from_str(&json).unwrap();
        assert_eq!(fmt, back);
    }

    #[test]
    fn test_json_format_serde_array() {
        let fmt = JsonFormat::Array;
        let json = serde_json::to_string(&fmt).unwrap();
        let back: JsonFormat = serde_json::from_str(&json).unwrap();
        assert_eq!(fmt, back);
    }

    #[test]
    fn test_json_format_serde_root_wrapper() {
        let fmt = JsonFormat::RootWrapper(vec!["K1".to_string(), "K2".to_string()]);
        let json = serde_json::to_string(&fmt).unwrap();
        let back: JsonFormat = serde_json::from_str(&json).unwrap();
        assert_eq!(fmt, back);
    }

    #[test]
    fn test_json_format_serde_root_wrapper_empty_keys() {
        let fmt = JsonFormat::RootWrapper(vec![]);
        let json = serde_json::to_string(&fmt).unwrap();
        let back: JsonFormat = serde_json::from_str(&json).unwrap();
        assert_eq!(fmt, back);
    }
}
