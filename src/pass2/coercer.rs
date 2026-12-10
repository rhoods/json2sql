//! Coercition de types — conversion d'une valeur JSON vers le type `PostgreSQL` attendu.
//!
//! *Coercer* une valeur : tenter de la convertir vers le `PgType` inféré au Pass 1.
//! Ex : la valeur JSON `42.0` est coercée vers `Integer` si le schéma attend un entier. Une chaîne vers un type
//! numérique est une anomalie, sauf avec `coerce_with_scale` quand elle s'écrit comme un nombre dans l'échelle de la
//! colonne (#211, `numeric_string`).
//! En cas d'échec (valeur incompatible), retourne `CoerceResult::Anomaly` — la valeur
//! est alors enregistrée comme anomalie et remplacée par NULL en base.
//!
//! Fonctions :
//! - enum `CoerceResult` — résultat d'une tentative de coercition (Ok/Null/Anomaly/`OkWithAnomaly`).
//! - fn `coerce` — dispatch principal selon le `PgType` cible (NULL court-circuité en amont).
//! - fn `coerce_with_scale` — `coerce`, mais une chaîne qui s'écrit comme un nombre est convertie vers une colonne
//!   numérique dont la Pass 1 connaît l'échelle (#211).
//! - fn `coerce_numeric_string` — conversion d'une telle chaîne : lue, contrôlée contre l'échelle, puis coercée comme
//!   un nombre JSON ; sinon l'anomalie dit pourquoi.
//! - fn `coerce_pg_array` — sérialise un tableau JSON en littéral `PostgreSQL` `{e1,e2,...}` ; un élément
//!   non convertible devient `NULL`, le premier est rapporté (une anomalie par cellule, #84).
//! - fn `coerce_pg_array_element` — représentation d'un élément dans le littéral, ou la raison de son rejet ;
//!   dans un `JSONB[]`, le JSON de l'élément (#83).
//! - fn `contains_null_byte` — vrai si une chaîne ou une clé d'objet de la valeur, à toute profondeur, contient un
//!   octet nul.
//! - fn `quote_array_text` — élément texte entre guillemets ; octet nul ou dépassement de `VARCHAR(n)` = rejet.
//! - fn `coerce_integer` — coercition vers INTEGER, produit `Ok`/`Anomaly`.
//! - fn `coerce_bigint` — coercition vers BIGINT, produit `Ok`/`Anomaly`.
//! - fn `coerce_float` — coercition vers DOUBLE PRECISION, produit `Ok`/`Anomaly`.
//! - fn `coerce_bool` — coercition vers BOOLEAN, produit `Ok`/`Anomaly`.
//! - fn `coerce_formatted` — coercition vers UUID, DATE ou TIMESTAMP : seule une chaîne que la Pass 1
//!   type ainsi passe (#116), produit `Ok`/`Anomaly`.
//! - fn `to_utc` — timestamp avec décalage `±HH`, `±HHMM` ou `±HH:MM` réécrit en heure UTC pour une colonne TIMESTAMP,
//!   où `PostgreSQL` ignorerait le décalage (#194) ; `None` sans décalage.
//! - fn `shift_day` — date décalée d'un jour au plus, en avant ou en arrière (fin de mois, d'année, 29 février).
//! - fn `coerce_text` — coercition vers TEXT/VARCHAR/JSONB, produit `Ok`/`Anomaly`.
//! - fn `format_float` — formate un f64 fini en chaîne, `None` si NaN/infini.
//! - fn `json_type_name` — nom du type JSON pour les messages d'anomalie.

use serde_json::Value;

use crate::db::copy_text::{escape_copy_text, CopyEscaped};
use crate::pass2::numeric_string::{read_numeric_string, NumericString};
use crate::schema::table_schema::NumericScale;
use crate::schema::type_tracker::{days_in_month, infer_string_type, InferredType, PgType};

/// Result of attempting to coerce a JSON value to a `PgType`.
pub enum CoerceResult {
    /// Successfully converted: a COPY-safe string ready to write to the buffer.
    Ok(CopyEscaped),
    /// Value is SQL NULL
    Null,
    /// Value could not be coerced to the target type
    Anomaly {
        actual_value: String,
        actual_type: &'static str,
    },
    /// PG array written with at least one element replaced by `NULL`. Carries the literal and the
    /// first faulty element: the caller records one anomaly for the whole cell (#84), covering `lost` values (#270).
    OkWithAnomaly {
        value: CopyEscaped,
        actual_value: String,
        actual_type: &'static str,
        lost: usize,
    },
}

/// Coerce a JSON value to the COPY text-format representation for the given `PgType`.
/// Returns `None` on anomaly (caller records the anomaly and inserts NULL).
#[must_use]
#[allow(clippy::too_many_lines)] // exhaustive dispatch over all PgType variants
pub fn coerce(value: &Value, pg_type: &PgType) -> CoerceResult {
    if matches!(value, Value::Null) {
        return CoerceResult::Null;
    }

    match pg_type {
        PgType::Integer => coerce_integer(value),
        PgType::BigInt => coerce_bigint(value),
        PgType::DoublePrecision => coerce_float(value),
        PgType::Boolean => coerce_bool(value),
        PgType::Uuid => coerce_formatted(value, &[InferredType::Uuid]),
        // PostgreSQL keeps the day of a timestamp in a DATE, as written
        PgType::Date => coerce_formatted(value, &[InferredType::Date, InferredType::Timestamp]),
        // PostgreSQL reads a date as midnight, and ignores the offset of a timestamp: written in UTC (#194)
        PgType::Timestamp => {
            match coerce_formatted(value, &[InferredType::Date, InferredType::Timestamp]) {
                CoerceResult::Ok(s) => {
                    CoerceResult::Ok(to_utc(s.as_str()).map_or(s, CopyEscaped::from_safe_ascii))
                }
                other => other,
            }
        }
        PgType::VarChar(max_len) => {
            let result = coerce_text(value);
            // Guard against values longer than the inferred VARCHAR width.
            // Pass 1 may not have observed the longest string in the dataset,
            // so we treat oversized values as anomalies (→ NULL) rather than
            // letting PostgreSQL abort the COPY.
            if let CoerceResult::Ok(ref s) = result {
                // s is COPY-escaped; char count of escaped form is always >= raw form,
                // so use the raw string length for the limit check.
                let raw_len = match value {
                    Value::String(sv) => sv.chars().count(),
                    _ => s.as_str().len(),
                };
                if raw_len > *max_len as usize {
                    return CoerceResult::Anomaly {
                        actual_value: value.to_string(),
                        actual_type: "string_too_long",
                    };
                }
            }
            result
        }
        PgType::Text | PgType::Jsonb => coerce_text(value),
        PgType::Array(elem_type) => match value {
            Value::Array(arr) => coerce_pg_array(arr, elem_type),
            // Mixed scalar/array field (issue #48): a scalar occurrence becomes a one-element array.
            Value::Object(_) => CoerceResult::Anomaly {
                actual_value: value.to_string(),
                actual_type: json_type_name(value),
            },
            scalar => coerce_pg_array(std::slice::from_ref(scalar), elem_type),
        },
    }
}

/// `coerce`, except that a string written as a number goes into a numeric column whose scale Pass 1 knows (#211).
/// Without a scale (snapshot saved before #211, column built from statistics), the string stays an anomaly.
#[must_use]
pub fn coerce_with_scale(
    value: &Value,
    pg_type: &PgType,
    scale: Option<&NumericScale>,
) -> CoerceResult {
    match (value, scale, pg_type) {
        (
            Value::String(s),
            Some(scale),
            PgType::Integer | PgType::BigInt | PgType::DoublePrecision,
        ) => coerce_numeric_string(s, pg_type, scale),
        _ => coerce(value, pg_type),
    }
}

/// Larger than this many times the largest number of the column, a string is out of scale (#211).
const SCALE_FACTOR: f64 = 10.0;
/// The largest number of a column counts as at least this: a column of 0s (a 0/1 flag seen as 0 only) takes `"1"`.
const SCALE_FLOOR: f64 = 1.0;

/// A string in a numeric column: read as a number (`numeric_string`), refused beyond `SCALE_FACTOR` times the largest
/// absolute value (at least `SCALE_FLOOR`) or the largest number of decimals Pass 1 saw, then coerced like a JSON number
/// (same range checks).
fn coerce_numeric_string(s: &str, pg_type: &PgType, scale: &NumericScale) -> CoerceResult {
    let refuse = |actual_type| CoerceResult::Anomaly {
        actual_value: s.to_string(),
        actual_type,
    };
    match read_numeric_string(s) {
        NumericString::Number {
            value,
            decimals,
            text,
        } => {
            if value.abs() > SCALE_FACTOR * scale.max_abs.max(SCALE_FLOOR)
                || decimals > scale.max_decimals
            {
                return refuse("string_number_out_of_scale");
            }
            let number = text
                .parse::<i64>()
                .map(serde_json::Number::from)
                .ok()
                .or_else(|| serde_json::Number::from_f64(value));
            number.map_or_else(|| refuse("string"), |n| coerce(&Value::Number(n), pg_type))
        }
        NumericString::Ambiguous => refuse("string_ambiguous_separator"),
        NumericString::LeadingZero => refuse("string_leading_zero"),
        NumericString::NotANumber => refuse("string"),
    }
}

/// Serialize a JSON array as a `PostgreSQL` array literal for COPY text format.
/// Format: `{elem1,elem2,NULL,elem3}` with COPY-level escaping applied to the whole literal.
/// An element that cannot be stored becomes `NULL`; the first one is reported, so the caller records
/// one anomaly for the cell, not one per element (#84).
fn coerce_pg_array(arr: &[Value], elem_type: &PgType) -> CoerceResult {
    let mut parts = Vec::with_capacity(arr.len());
    let mut first_bad: Option<(String, &'static str)> = None;
    let mut lost = 0;
    for item in arr {
        if matches!(item, Value::Null) {
            parts.push("NULL".to_string());
            continue;
        }
        match coerce_pg_array_element(item, elem_type) {
            Ok(elem_str) => parts.push(elem_str),
            Err(bad) => {
                parts.push("NULL".to_string());
                first_bad.get_or_insert(bad);
                lost += crate::anomaly::collector::content_values(item);
            }
        }
    }
    // Build `{e1,e2,...}` and COPY-escape the whole literal.
    // An element with a null byte was replaced by NULL in coerce_pg_array_element,
    // so escape_copy_text will always return Some here.
    let literal = format!("{{{}}}", parts.join(","));
    let escaped =
        escape_copy_text(&literal).expect("array literal is null-byte-free by construction");
    match first_bad {
        None => CoerceResult::Ok(escaped),
        Some((actual_value, actual_type)) => CoerceResult::OkWithAnomaly {
            value: escaped,
            actual_value,
            actual_type,
            lost,
        },
    }
}

/// Produce the array-literal representation of one element (no outer COPY escaping yet), or the
/// reason it cannot be stored: the element as JSON text and the anomaly type.
/// Text-like types are double-quoted; numeric/boolean are bare.
fn coerce_pg_array_element(
    value: &Value,
    pg_type: &PgType,
) -> Result<String, (String, &'static str)> {
    match pg_type {
        // UUIDs, dates and timestamps are checked as a scalar is (#116)
        PgType::Integer
        | PgType::BigInt
        | PgType::DoublePrecision
        | PgType::Boolean
        | PgType::Uuid
        | PgType::Date
        | PgType::Timestamp => {
            match coerce(value, pg_type) {
                CoerceResult::Ok(s) => Ok(s.as_str().to_owned()), // ASCII, no `,{}"\`: bare in array literal
                CoerceResult::Anomaly {
                    actual_value,
                    actual_type,
                } => Err((actual_value, actual_type)),
                // out of reach: nulls are filtered by the caller and a scalar type never yields OkWithAnomaly
                CoerceResult::Null | CoerceResult::OkWithAnomaly { .. } => {
                    Err((value.to_string(), json_type_name(value)))
                }
            }
        }
        PgType::VarChar(max_len) => quote_array_text(value, Some(*max_len as usize)),
        // JSONB[] (#83, point 2): the element is written as its JSON, a string with its quotes. jsonb refuses
        // `\u0000`, the JSON of a null byte.
        PgType::Jsonb if contains_null_byte(value) => {
            Err((value.to_string(), "string_contains_null_byte"))
        }
        PgType::Jsonb => quote_array_text(&Value::String(value.to_string()), None),
        _ => quote_array_text(value, None),
    }
}

/// True if a string or an object key of `value`, at any depth, holds a null byte.
pub(super) fn contains_null_byte(value: &Value) -> bool {
    match value {
        Value::String(s) => s.contains('\0'),
        Value::Array(items) => items.iter().any(contains_null_byte),
        Value::Object(map) => map
            .iter()
            .any(|(k, v)| k.contains('\0') || contains_null_byte(v)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

/// Double-quote an element for array syntax. `\` and `"` are escaped so the array parser reads them
/// back; the outer `escape_copy_text` then COPY-escapes the whole literal. Numbers, booleans and
/// nested arrays/objects keep their JSON text (#83). A null byte or a `VARCHAR(n)` overflow
/// (`max_chars`) is an anomaly, as for a scalar: `PostgreSQL` would reject the element and abort the COPY.
fn quote_array_text(
    value: &Value,
    max_chars: Option<usize>,
) -> Result<String, (String, &'static str)> {
    let raw = match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    let mut chars = 0usize;
    for c in raw.chars() {
        chars += 1;
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\0' => return Err((value.to_string(), "string_contains_null_byte")),
            other => out.push(other),
        }
    }
    if max_chars.is_some_and(|max| chars > max) {
        return Err((value.to_string(), "string_too_long"));
    }
    out.push('"');
    Ok(out)
}

#[allow(clippy::too_many_lines)] // exhaustive type dispatch per JSON variant
fn coerce_integer(value: &Value) -> CoerceResult {
    match value {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if i32::try_from(i).is_ok() {
                    return CoerceResult::Ok(CopyEscaped::from_safe_ascii(i.to_string()));
                }
            }
            if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 && f >= f64::from(i32::MIN) && f <= f64::from(i32::MAX) {
                    #[allow(clippy::cast_possible_truncation)] // bounds-checked above
                    return CoerceResult::Ok(CopyEscaped::from_safe_ascii((f as i64).to_string()));
                }
            }
            CoerceResult::Anomaly {
                actual_value: value.to_string(),
                actual_type: "number_out_of_range",
            }
        }
        // a string as such is an anomaly: `coerce_with_scale` reads it as a number first when it can (#211)
        Value::String(s) => CoerceResult::Anomaly {
            actual_value: s.clone(),
            actual_type: "string",
        },
        _ => CoerceResult::Anomaly {
            actual_value: value.to_string(),
            actual_type: json_type_name(value),
        },
    }
}

#[allow(clippy::too_many_lines)] // exhaustive type dispatch per JSON variant
#[allow(clippy::cast_precision_loss)] // i64::MIN/MAX as f64 bounds check, already reasoned about exact behavior (see comment below)
fn coerce_bigint(value: &Value) -> CoerceResult {
    match value {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                return CoerceResult::Ok(CopyEscaped::from_safe_ascii(i.to_string()));
            }
            if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 {
                    // i64::MIN as f64 = -2^63 (exact). i64::MAX as f64 rounds up to 2^63,
                    // so `f < i64::MAX as f64` correctly excludes 2^63 and above.
                    if f >= (i64::MIN as f64) && f < (i64::MAX as f64) {
                        #[allow(clippy::cast_possible_truncation)]
                        return CoerceResult::Ok(CopyEscaped::from_safe_ascii(
                            (f as i64).to_string(),
                        ));
                    }
                    return CoerceResult::Anomaly {
                        actual_value: value.to_string(),
                        actual_type: "integer_overflow",
                    };
                }
            }
            CoerceResult::Anomaly {
                actual_value: value.to_string(),
                actual_type: "float",
            }
        }
        // a string as such is an anomaly: `coerce_with_scale` reads it as a number first when it can (#211)
        Value::String(s) => CoerceResult::Anomaly {
            actual_value: s.clone(),
            actual_type: "string",
        },
        _ => CoerceResult::Anomaly {
            actual_value: value.to_string(),
            actual_type: json_type_name(value),
        },
    }
}

#[allow(clippy::too_many_lines)] // exhaustive type dispatch per JSON variant
fn coerce_float(value: &Value) -> CoerceResult {
    match value {
        Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                return format_float(f).map_or_else(
                    || CoerceResult::Anomaly {
                        actual_value: value.to_string(),
                        actual_type: "float_not_finite",
                    },
                    |s| CoerceResult::Ok(CopyEscaped::from_safe_ascii(s)),
                );
            }
            CoerceResult::Anomaly {
                actual_value: value.to_string(),
                actual_type: "number",
            }
        }
        // a string as such is an anomaly: `coerce_with_scale` reads it as a number first when it can (#211)
        Value::String(s) => CoerceResult::Anomaly {
            actual_value: s.clone(),
            actual_type: "string",
        },
        _ => CoerceResult::Anomaly {
            actual_value: value.to_string(),
            actual_type: json_type_name(value),
        },
    }
}

fn coerce_bool(value: &Value) -> CoerceResult {
    match value {
        Value::Bool(b) => CoerceResult::Ok(CopyEscaped::from_safe_ascii(if *b {
            "t".to_string()
        } else {
            "f".to_string()
        })),
        Value::String(s) => match s.to_lowercase().as_str() {
            "true" | "yes" | "on" => CoerceResult::Ok(CopyEscaped::from_safe_ascii("t")),
            "false" | "no" | "off" => CoerceResult::Ok(CopyEscaped::from_safe_ascii("f")),
            _ => CoerceResult::Anomaly {
                actual_value: s.clone(),
                actual_type: "string",
            },
        },
        Value::Number(n) => match n.as_i64() {
            Some(1) => CoerceResult::Ok(CopyEscaped::from_safe_ascii("t")),
            Some(0) => CoerceResult::Ok(CopyEscaped::from_safe_ascii("f")),
            _ => CoerceResult::Anomaly {
                actual_value: value.to_string(),
                actual_type: "number",
            },
        },
        _ => CoerceResult::Anomaly {
            actual_value: value.to_string(),
            actual_type: json_type_name(value),
        },
    }
}

/// UUID, DATE, TIMESTAMP: only a string that Pass 1 types as one of `formats` is written, as is (ASCII
/// with nothing to escape). `PostgreSQL` would reject anything else and abort the COPY (#116).
fn coerce_formatted(value: &Value, formats: &[InferredType]) -> CoerceResult {
    match value {
        Value::String(s) if formats.contains(&infer_string_type(s)) => {
            CoerceResult::Ok(CopyEscaped::from_safe_ascii(s.as_str()))
        }
        Value::String(s) => CoerceResult::Anomaly {
            actual_value: s.clone(),
            actual_type: "string_invalid_format",
        },
        _ => CoerceResult::Anomaly {
            actual_value: value.to_string(),
            actual_type: json_type_name(value),
        },
    }
}

/// A timestamp with an offset `±HH`, `±HHMM` or `±HH:MM`, rewritten as its UTC time: `PostgreSQL` drops the offset of
/// a TIMESTAMP value, and 10:30+02:00 would be stored as 10:30 (#194). Seconds and their fraction stay as written.
/// `None` without an offset, `Z` included: the value is written as is. `s` is a date or a timestamp that
/// `infer_string_type` accepted.
fn to_utc(s: &str) -> Option<String> {
    let b = s.as_bytes();
    // past the dashes of the date, the first sign starts the offset
    let zone = 16 + b.get(16..)?.iter().position(|c| matches!(c, b'+' | b'-'))?;
    let num = |i: usize| u16::from(b[i] - b'0') * 10 + u16::from(b[i + 1] - b'0');
    let offset_minutes = if b.len() - zone > 3 {
        num(b.len() - 2)
    } else {
        0
    };
    let offset = i32::from(num(zone + 1) * 60 + offset_minutes);
    let local = i32::from(num(11) * 60 + num(14));
    let utc = if b[zone] == b'+' {
        local - offset
    } else {
        local + offset
    };
    let date = (num(0) * 100 + num(2), num(5), num(8));
    let (year, month, day) = shift_day(date, utc.div_euclid(1440));
    // PostgreSQL has no year 0: the day before 0001-01-01 is 0001-12-31 BC
    let (year, era) = if year == 0 { (1, " BC") } else { (year, "") };
    let minutes = utc.rem_euclid(1440);
    Some(format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}{}{era}",
        minutes / 60,
        minutes % 60,
        &s[16..zone]
    ))
}

/// The `(year, month, day)` date moved by `shift` days: -1, 0 or 1, since an offset is under 16 hours.
const fn shift_day((year, month, day): (u16, u16, u16), shift: i32) -> (u16, u16, u16) {
    match shift {
        1 if day < days_in_month(year, month) => (year, month, day + 1),
        1 if month < 12 => (year, month + 1, 1),
        1 => (year + 1, 1, 1),
        -1 if day > 1 => (year, month, day - 1),
        -1 if month > 1 => (year, month - 1, days_in_month(year, month - 1)),
        -1 => (year - 1, 12, 31),
        _ => (year, month, day),
    }
}

fn coerce_text(value: &Value) -> CoerceResult {
    match value {
        Value::String(s) => escape_copy_text(s).map_or_else(
            || CoerceResult::Anomaly {
                actual_value: value.to_string(),
                actual_type: "string_contains_null_byte",
            },
            CoerceResult::Ok,
        ),
        Value::Number(n) => CoerceResult::Ok(CopyEscaped::from_safe_ascii(n.to_string())),
        Value::Bool(b) => CoerceResult::Ok(CopyEscaped::from_safe_ascii(b.to_string())),
        _ => CoerceResult::Anomaly {
            actual_value: value.to_string(),
            actual_type: json_type_name(value),
        },
    }
}

fn format_float(f: f64) -> Option<String> {
    if f.is_nan() || f.is_infinite() {
        None
    } else {
        Some(format!("{f}"))
    }
}

pub(super) const fn json_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use serde_json::json;

    /// What a string becomes in a numeric column with a scale: the value written, or the anomaly type (#211).
    fn with_scale(
        s: &str,
        pg_type: &PgType,
        max_abs: f64,
        max_decimals: u32,
    ) -> Result<String, &'static str> {
        let scale = NumericScale {
            max_abs,
            max_decimals,
        };
        match coerce_with_scale(&json!(s), pg_type, Some(&scale)) {
            CoerceResult::Ok(v) => Ok(v.as_str().to_string()),
            CoerceResult::Anomaly { actual_type, .. } => Err(actual_type),
            _ => Err("other"),
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)] // one table of cases
    fn a_string_written_as_a_number_is_converted_within_the_scale() {
        let int = PgType::Integer;
        let float = PgType::DoublePrecision;
        assert_eq!(with_scale("30", &int, 100.0, 0), Ok("30".to_string()));
        assert_eq!(with_scale("-0", &int, 100.0, 0), Ok("0".to_string()));
        assert_eq!(with_scale("1.36", &float, 50.0, 2), Ok("1.36".to_string()));
        assert_eq!(with_scale("1,36", &float, 50.0, 2), Ok("1.36".to_string()));
        assert_eq!(
            with_scale("1.234,5", &float, 2000.0, 2),
            Ok("1234.5".to_string())
        );
        // up to 10 times the largest number of the column
        assert_eq!(with_scale("1000", &int, 100.0, 0), Ok("1000".to_string()));
        assert_eq!(
            with_scale("1001", &int, 100.0, 0),
            Err("string_number_out_of_scale")
        );
        assert_eq!(
            with_scale("30000000000", &float, 100.0, 2),
            Err("string_number_out_of_scale")
        );
        assert_eq!(
            with_scale("1.3678", &float, 50.0, 2),
            Err("string_number_out_of_scale")
        );
        assert_eq!(
            with_scale("1.5", &int, 100.0, 0),
            Err("string_number_out_of_scale")
        );
        assert_eq!(
            with_scale("007", &int, 100.0, 0),
            Err("string_leading_zero")
        );
        assert_eq!(
            with_scale("1,000", &float, 5000.0, 3),
            Err("string_ambiguous_separator")
        );
        assert_eq!(with_scale("N/A", &int, 100.0, 0), Err("string"));
        // same range checks as a JSON number
        assert_eq!(
            with_scale("3000000000", &int, 1e9, 0),
            Err("number_out_of_range")
        );
        // a column of 0s counts as a largest number of 1
        assert_eq!(with_scale("1", &int, 0.0, 0), Ok("1".to_string()));
        assert_eq!(with_scale("10", &int, 0.0, 0), Ok("10".to_string()));
        assert_eq!(
            with_scale("11", &int, 0.0, 0),
            Err("string_number_out_of_scale")
        );
    }

    #[test]
    fn a_large_integer_string_keeps_its_digits() {
        assert_eq!(
            with_scale("12345678901234567", &PgType::BigInt, 1e17, 0),
            Ok("12345678901234567".to_string())
        );
    }

    /// Without a scale (snapshot saved before #211) or in a text column, nothing changes.
    #[test]
    fn without_a_scale_a_string_stays_an_anomaly() {
        assert!(matches!(
            coerce_with_scale(&json!("30"), &PgType::Integer, None),
            CoerceResult::Anomaly {
                actual_type: "string",
                ..
            }
        ));
        let scale = NumericScale {
            max_abs: 100.0,
            max_decimals: 0,
        };
        assert!(matches!(
            coerce_with_scale(&json!("007"), &PgType::Text, Some(&scale)),
            CoerceResult::Ok(v) if v.as_str() == "007"
        ));
    }

    #[test]
    fn test_coerce_integer() {
        assert!(matches!(
            coerce(&json!(42), &PgType::Integer),
            CoerceResult::Ok(_)
        ));
        assert!(matches!(
            coerce(&json!("N/A"), &PgType::Integer),
            CoerceResult::Anomaly { .. }
        ));
    }

    /// Une chaîne dans une colonne numérique n'est jamais convertie : NULL + anomalie, même
    /// si elle se lit comme un nombre (valeurs aberrantes OFF, zéros de tête de "007").
    #[test]
    fn test_string_in_numeric_column_is_anomaly() {
        for (value, pg_type) in [
            ("42", PgType::Integer),
            ("007", PgType::BigInt),
            ("10000000000000000000", PgType::DoublePrecision),
        ] {
            assert!(
                matches!(
                    coerce(&json!(value), &pg_type),
                    CoerceResult::Anomaly {
                        actual_type: "string",
                        ..
                    }
                ),
                "{value} → {pg_type:?}"
            );
        }
    }

    #[test]
    fn test_coerce_bool() {
        assert!(matches!(
            coerce(&json!(true), &PgType::Boolean),
            CoerceResult::Ok(_)
        ));
        assert!(matches!(
            coerce(&json!("yes"), &PgType::Boolean),
            CoerceResult::Ok(_)
        ));
        assert!(matches!(
            coerce(&json!("maybe"), &PgType::Boolean),
            CoerceResult::Anomaly { .. }
        ));
    }

    #[test]
    #[allow(clippy::approx_constant)] // 3.14 is an arbitrary test float, not pi
    fn test_coerce_float_nan_infinity() {
        // NaN et Infinity ne sont pas des nombres JSON valides : en chaîne, ce sont des anomalies
        assert!(matches!(
            coerce_float(&serde_json::Value::String("NaN".to_string())),
            CoerceResult::Anomaly {
                actual_type: "string",
                ..
            }
        ));
        assert!(matches!(
            coerce_float(&serde_json::Value::String("Infinity".to_string())),
            CoerceResult::Anomaly {
                actual_type: "string",
                ..
            }
        ));
        assert!(matches!(
            coerce_float(&serde_json::Value::String("-Infinity".to_string())),
            CoerceResult::Anomaly {
                actual_type: "string",
                ..
            }
        ));
        // Les floats normaux passent toujours
        assert!(matches!(
            coerce(&json!(3.14), &PgType::DoublePrecision),
            CoerceResult::Ok(_)
        ));
    }

    #[test]
    fn test_coerce_text_null_byte() {
        assert!(matches!(
            coerce_text(&serde_json::Value::String("hello\x00world".to_string())),
            CoerceResult::Anomaly {
                actual_type: "string_contains_null_byte",
                ..
            }
        ));
    }

    #[test]
    fn test_pg_array_null_byte_element_becomes_null() {
        // PG rejette les null bytes dans les arrays text. Un élément qui en contient devient NULL
        // et laisse une anomalie, comme un scalaire texte (avant #84 : retiré en silence).
        let arr = vec![
            serde_json::Value::String("hello\x00world".to_string()),
            serde_json::Value::String("normal".to_string()),
        ];
        let result = coerce_pg_array(&arr, &PgType::Text);
        let CoerceResult::OkWithAnomaly {
            value,
            actual_value,
            actual_type,
            lost,
        } = result
        else {
            panic!("expected OkWithAnomaly");
        };
        assert_eq!(value.as_str(), r#"{NULL,"normal"}"#);
        assert_eq!(lost, 1, "one value replaced by NULL (#270)");
        assert_eq!(actual_type, "string_contains_null_byte");
        assert!(
            actual_value.contains("hello"),
            "the faulty element is reported, got {actual_value}"
        );
    }

    #[test]
    fn test_null_always_null() {
        assert!(matches!(
            coerce(&Value::Null, &PgType::Integer),
            CoerceResult::Null
        ));
        assert!(matches!(
            coerce(&Value::Null, &PgType::Text),
            CoerceResult::Null
        ));
    }

    #[test]
    fn test_coerce_bigint_overflow_is_anomaly() {
        // 10^20 > i64::MAX — must produce Anomaly, not silent saturating cast to i64::MAX.
        let huge_pos = serde_json::from_str::<Value>("100000000000000000000").unwrap();
        assert!(
            matches!(
                coerce(&huge_pos, &PgType::BigInt),
                CoerceResult::Anomaly { .. }
            ),
            "positive integer overflow must be an anomaly"
        );

        // Negative overflow (< i64::MIN)
        let huge_neg = serde_json::from_str::<Value>("-100000000000000000000").unwrap();
        assert!(
            matches!(
                coerce(&huge_neg, &PgType::BigInt),
                CoerceResult::Anomaly { .. }
            ),
            "negative integer overflow must be an anomaly"
        );

        // i64::MAX must still coerce OK
        assert!(matches!(
            coerce(&json!(i64::MAX), &PgType::BigInt),
            CoerceResult::Ok(_)
        ));

        // 1e18 is a whole-number float within i64 range — must still coerce OK
        let ok_float = serde_json::from_str::<Value>("1e18").unwrap();
        assert!(
            matches!(coerce(&ok_float, &PgType::BigInt), CoerceResult::Ok(_)),
            "whole-number float within i64 range must coerce OK"
        );
    }

    /// #116 : une colonne UUID, DATE ou TIMESTAMP ne reçoit que les formats que la Pass 1 type ainsi
    /// (une date ou un timestamp pour DATE et TIMESTAMP) ; le reste devient NULL + anomalie au lieu
    /// d'arrêter le COPY.
    #[test]
    fn test_uuid_date_timestamp_check_the_format() {
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        for (value, pg_type) in [
            (uuid, PgType::Uuid),
            ("2024-01-15", PgType::Date),
            ("2024-01-15T10:30:00Z", PgType::Date),
            ("2024-01-15T10:30:00Z", PgType::Timestamp),
            ("2024-01-15", PgType::Timestamp),
        ] {
            assert_eq!(coerce_ok(&json!(value), &pg_type), value, "{pg_type:?}");
        }
        for (value, pg_type) in [
            ("2024-01-15", PgType::Uuid),
            ("not-a-uuid", PgType::Uuid),
            (uuid, PgType::Date),
            (uuid, PgType::Timestamp),
            ("2024-13-45", PgType::Date),
            ("2024-01-15T10:30 junk", PgType::Timestamp),
            ("2024\x00-01-15", PgType::Date),
        ] {
            assert!(
                matches!(
                    coerce(&json!(value), &pg_type),
                    CoerceResult::Anomaly {
                        actual_type: "string_invalid_format",
                        ..
                    }
                ),
                "{value:?} → {pg_type:?}"
            );
        }
    }

    /// #194 : `PostgreSQL` ignore le décalage d'une valeur TIMESTAMP ; une valeur qui en a un est écrite en heure UTC,
    /// secondes et fraction comprises. `Z`, une heure sans fuseau et une date sont écrites telles quelles, et une
    /// colonne DATE garde le jour écrit, comme `PostgreSQL`.
    #[test]
    fn test_timestamp_with_an_offset_is_written_in_utc() {
        for (value, written) in [
            ("2024-01-15T10:30:00+02:00", "2024-01-15T08:30:00"),
            ("2024-01-15T10:30:00.5-0530", "2024-01-15T16:00:00.5"),
            ("2024-01-15T23:30-05", "2024-01-16T04:30"),
            ("0001-01-01T00:30:00+01:00", "0001-12-31T23:30:00 BC"),
            ("2024-01-15T10:30:00Z", "2024-01-15T10:30:00Z"),
            ("2024-01-15 10:30", "2024-01-15 10:30"),
            ("2024-01-15", "2024-01-15"),
        ] {
            assert_eq!(coerce_ok(&json!(value), &PgType::Timestamp), written);
        }
        assert_eq!(
            coerce_ok(
                &json!(["2024-01-15T10:30+02", null]),
                &array_of(PgType::Timestamp)
            ),
            "{2024-01-15T08:30,NULL}"
        );
        let late = "2024-01-15T23:30:00-05:00";
        assert_eq!(coerce_ok(&json!(late), &PgType::Date), late);
    }

    // ── issue #48 : occurrence scalaire dans une colonne PG array → tableau à un élément ──

    fn coerce_ok(value: &Value, pg_type: &PgType) -> String {
        match coerce(value, pg_type) {
            CoerceResult::Ok(s) => s.as_str().to_owned(),
            _ => panic!("expected Ok for {value}"),
        }
    }

    #[test]
    fn test_coerce_scalar_into_pg_array_wraps() {
        let text_arr = PgType::Array(Box::new(PgType::Text));
        assert_eq!(coerce_ok(&json!("bio"), &text_arr), r#"{"bio"}"#);
        assert_eq!(
            coerce_ok(&json!(5), &PgType::Array(Box::new(PgType::Integer))),
            "{5}"
        );
        assert_eq!(
            coerce_ok(&json!(true), &PgType::Array(Box::new(PgType::Boolean))),
            "{t}"
        );
        // a number widened to TEXT[] is wrapped as text
        assert_eq!(coerce_ok(&json!(5), &text_arr), r#"{"5"}"#);
        assert_eq!(coerce_ok(&json!([]), &text_arr), "{}");
    }

    #[test]
    fn test_coerce_null_into_pg_array_stays_null() {
        assert!(matches!(
            coerce(&Value::Null, &PgType::Array(Box::new(PgType::Text))),
            CoerceResult::Null
        ));
    }

    // ── issue #84 : un élément non convertible → NULL dans le tableau + UNE anomalie par cellule ──

    /// The single anomaly of a cell stands for every element it replaced by `NULL`, not only the first (#270).
    #[test]
    fn test_pg_array_anomaly_counts_every_lost_element() {
        let arr = serde_json::json!([1, "x", 2, "y", "z"]);
        let CoerceResult::OkWithAnomaly { lost, .. } = coerce(&arr, &array_of(PgType::Integer))
        else {
            panic!("expected OkWithAnomaly");
        };
        assert_eq!(lost, 3);
    }

    fn array_of(elem: PgType) -> PgType {
        PgType::Array(Box::new(elem))
    }

    /// (literal, first faulty element, anomaly type) of a cell written with at least one `NULL` element.
    fn coerce_partial(value: &Value, pg_type: &PgType) -> (String, String, &'static str) {
        match coerce(value, pg_type) {
            CoerceResult::OkWithAnomaly {
                value,
                actual_value,
                actual_type,
                ..
            } => (value.as_str().to_owned(), actual_value, actual_type),
            _ => panic!("expected OkWithAnomaly"),
        }
    }

    #[test]
    fn test_pg_array_element_too_long_for_varchar_becomes_null() {
        // VARCHAR(2)[]: "abc" and "abcd" overflow, only the first one is reported
        let (literal, bad, kind) =
            coerce_partial(&json!(["ab", "abc", "abcd"]), &array_of(PgType::VarChar(2)));
        assert_eq!(literal, r#"{"ab",NULL,NULL}"#);
        assert_eq!((bad.as_str(), kind), (r#""abc""#, "string_too_long"));
    }

    #[test]
    fn test_pg_array_non_string_element_in_date_array_becomes_null() {
        let (literal, bad, kind) =
            coerce_partial(&json!(["2024-01-01", 5]), &array_of(PgType::Date));
        assert_eq!(literal, "{2024-01-01,NULL}");
        assert_eq!((bad.as_str(), kind), ("5", "number"));
    }

    #[test]
    fn test_pg_array_polygon_in_float_array_becomes_null() {
        // GeoJSON polygon: one ring (an array) where a number is expected
        let polygon = json!([[[0, 0], [1, 0], [1, 1], [0, 0]]]);
        let (literal, _, kind) = coerce_partial(&polygon, &array_of(PgType::DoublePrecision));
        assert_eq!((literal.as_str(), kind), ("{NULL}", "array"));
    }

    #[test]
    fn test_pg_array_reports_first_faulty_element_only() {
        let (literal, bad, kind) =
            coerce_partial(&json!(["abc", 7, "xyz"]), &array_of(PgType::Integer));
        assert_eq!(literal, "{NULL,7,NULL}");
        assert_eq!((bad.as_str(), kind), ("abc", "string"));
    }

    #[test]
    fn test_pg_array_null_elements_are_not_anomalies() {
        assert_eq!(
            coerce_ok(&json!([1, null, 3]), &array_of(PgType::Integer)),
            "{1,NULL,3}"
        );
    }

    #[test]
    fn test_scalar_occurrence_too_long_for_varchar_array_becomes_null() {
        // mixed field (#48): the scalar is wrapped as a one-element array and checked like one
        let (literal, _, kind) = coerce_partial(&json!("toolong"), &array_of(PgType::VarChar(2)));
        assert_eq!((literal.as_str(), kind), ("{NULL}", "string_too_long"));
    }

    /// #83, point 2 : dès qu'un élément est un tableau, la colonne est `JSONB[]` et chaque élément y
    /// garde son JSON, chaînes et nombres compris. Avant : `TEXT[]`, `VARCHAR(n)[]` ou `DOUBLE PRECISION[]`
    /// selon les autres éléments, et l'élément imbriqué devenait NULL dans les deux derniers.
    #[test]
    fn test_pg_array_nested_arrays_are_jsonb_with_the_inferred_type() {
        use crate::schema::registry::{RegistryConfig, SchemaRegistry};
        // Written with the type Pass 1 really infers, not a hand-built one.
        let inferred = |row: &Value| {
            let mut reg = SchemaRegistry::new(RegistryConfig::default());
            reg.observe_root("t", row.as_object().unwrap());
            reg.finalize()[0]
                .find_by_original("m")
                .unwrap()
                .pg_type
                .clone()
        };
        // literals are COPY-escaped: `\"` is written `\\"`
        for (row, literal) in [
            (json!({"m": [["a"], ["b"]]}), r#"{"[\\"a\\"]","[\\"b\\"]"}"#),
            (json!({"m": ["a", ["b"]]}), r#"{"\\"a\\"","[\\"b\\"]"}"#),
            (
                json!({"m": [2.35, [[0, 0], [1, 0]]]}),
                r#"{"2.35","[[0,0],[1,0]]"}"#,
            ),
        ] {
            let pg_type = inferred(&row);
            assert_eq!(pg_type, array_of(PgType::Jsonb), "{row}");
            assert_eq!(coerce_ok(&row["m"], &pg_type), literal, "{row}");
        }
        // a scalar occurrence of the field (#48) is a one-element array, its JSON kept as well
        assert_eq!(
            coerce_ok(&json!("bio"), &array_of(PgType::Jsonb)),
            r#"{"\\"bio\\""}"#
        );
    }

    /// jsonb refuse `\u0000`, l'écriture JSON d'un octet nul : l'élément qui en contient un (dans une
    /// chaîne ou une clé d'objet, à n'importe quelle profondeur) devient NULL + anomalie, le COPY continue.
    #[test]
    fn test_pg_array_jsonb_element_with_null_byte_becomes_null() {
        let arr = json!([["ok"], ["a\u{0}b"], [{"k\u{0}": 1}]]);
        let (literal, bad, kind) = coerce_partial(&arr, &array_of(PgType::Jsonb));
        assert_eq!(literal, r#"{"[\\"ok\\"]",NULL,NULL}"#);
        assert_eq!(kind, "string_contains_null_byte");
        assert!(bad.contains("a\\u0000b"), "first faulty element, got {bad}");
    }
}
