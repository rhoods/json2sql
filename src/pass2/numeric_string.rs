//! Lecture d'une chaîne JSON qui s'écrit comme un nombre, pour une colonne numérique (#211).
//!
//! Une chaîne rare dans une colonne numérique (`"30"`, `"1.36"`) est convertie quand elle se lit sans doute
//! possible comme un nombre ; sinon elle reste une anomalie, avec la raison du refus. Règles :
//! - un signe `-` permis devant, pas de `+`, pas d'espace ;
//! - point et virgule ensemble : le dernier est le séparateur décimal, l'autre sépare les milliers par
//!   groupes de 3 (`1.234,56`, `1,234.56`) ;
//! - un seul point : décimal, comme en JSON (`1.234` vaut 1,234) ;
//! - une seule virgule : décimale (`1,36`), sauf suivie d'exactement 3 chiffres après 1 à 3 chiffres qui ne
//!   commencent pas par 0 (`1,000`) : mille ou un, ambigu ;
//! - le même séparateur répété : milliers, par groupes de 3 (`1.234.567`) ;
//! - exposant (`1e3`, `2.5E-4`) seulement sans virgule ni séparateur de milliers ;
//! - partie entière à plusieurs chiffres commençant par 0 (`007`, `00.5`) : un code, pas un nombre.
//!
//! Fonctions :
//! - enum `NumericString` — résultat de la lecture : nombre (valeur, décimales) ou raison du refus.
//! - fn `read_numeric_string` — lit une chaîne selon les règles ci-dessus.
//! - fn `split_exponent` — sépare l'exposant (`e`/`E`) du reste.
//! - fn `to_number` — le nombre écrit par ses parties, refusé s'il n'est pas fini (`1e999`).
//! - fn `integer_and_fraction` — partie entière et décimales d'un corps fait de chiffres, de points et de virgules.
//! - fn `around_decimal` — `integer_and_fraction` une fois le séparateur décimal connu (cas ambigu compris).
//! - fn `thousands` — chiffres d'une partie entière groupée par 3, `None` si les groupes ne vont pas.
//! - fn `is_digits` — vrai pour une suite non vide de chiffres ASCII.

/// What a JSON string written as a number reads as.
#[derive(Debug, Clone, PartialEq)]
pub enum NumericString {
    /// A number: its value, its number of decimals once the exponent is applied (`2.5e-4` has 5), and its text
    /// without thousands separators, decimal point `.` (`1.234,56` → `1234.56`): a large integer keeps its digits.
    Number {
        value: f64,
        decimals: u32,
        text: String,
    },
    /// A single comma followed by exactly 3 digits (`1,000`): a thousands separator or a decimal one.
    Ambiguous,
    /// Several digits before the decimal point, the first one 0 (`007`, `00.5`): a code, not a number.
    LeadingZero,
    /// Not written as a number.
    NotANumber,
}

/// Read `s` as a number by the rules of the module header.
#[must_use]
pub fn read_numeric_string(s: &str) -> NumericString {
    let (negative, unsigned) = s.strip_prefix('-').map_or((false, s), |rest| (true, rest));
    let Some((body, exponent)) = split_exponent(unsigned) else {
        return NumericString::NotANumber;
    };
    let (integer, fraction) = match integer_and_fraction(body) {
        Ok(parts) => parts,
        Err(refusal) => return refusal,
    };
    if exponent.is_some() && (body.contains(',') || body.matches('.').count() > 1) {
        return NumericString::NotANumber;
    }
    if integer.len() > 1 && integer.starts_with('0') {
        return NumericString::LeadingZero;
    }
    to_number(negative, &integer, fraction, exponent)
}

/// `(body, exponent)`, the exponent `None` when there is none; `None` when it is not digits.
fn split_exponent(s: &str) -> Option<(&str, Option<i32>)> {
    let Some(at) = s.find(['e', 'E']) else {
        return Some((s, None));
    };
    let digits = &s[at + 1..];
    let (sign, unsigned) = digits.strip_prefix('-').map_or_else(
        || (1, digits.strip_prefix('+').unwrap_or(digits)),
        |d| (-1, d),
    );
    if !is_digits(unsigned) {
        return None;
    }
    let exponent = unsigned.parse::<i32>().ok()?;
    Some((&s[..at], Some(sign * exponent)))
}

/// The number written `-integer.fraction e exponent`; not a number when it is not finite (`1e999`).
fn to_number(
    negative: bool,
    integer: &str,
    fraction: &str,
    exponent: Option<i32>,
) -> NumericString {
    let mut text = String::with_capacity(integer.len() + fraction.len() + 8);
    if negative {
        text.push('-');
    }
    text.push_str(integer);
    if !fraction.is_empty() {
        text.push('.');
        text.push_str(fraction);
    }
    if let Some(e) = exponent {
        text.push('e');
        text.push_str(&e.to_string());
    }
    match text.parse::<f64>() {
        Ok(value) if value.is_finite() => {
            let decimals = i64::try_from(fraction.len()).unwrap_or(i64::MAX)
                - i64::from(exponent.unwrap_or(0));
            NumericString::Number {
                value,
                decimals: u32::try_from(decimals.max(0)).unwrap_or(u32::MAX),
                text,
            }
        }
        _ => NumericString::NotANumber,
    }
}

/// The digits of the integer part (thousands separators removed) and of the decimals of `body`, or why it is
/// refused.
fn integer_and_fraction(body: &str) -> Result<(String, &str), NumericString> {
    if body.is_empty()
        || !body
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'.' || b == b',')
    {
        return Err(NumericString::NotANumber);
    }
    let dots = body.matches('.').count();
    let commas = body.matches(',').count();
    let decimal = match (dots, commas) {
        (0, 0) => return Ok((body.to_string(), "")),
        // both: the last one is the decimal separator
        (d, c) if d > 0 && c > 0 => body
            .rfind(['.', ','])
            .map(|at| char::from(body.as_bytes()[at])),
        (1, 0) => Some('.'),
        (0, 1) => Some(','),
        // the same one several times: thousands only
        _ => None,
    };
    decimal.map_or_else(
        || {
            thousands(body, if dots > 0 { '.' } else { ',' })
                .map(|digits| (digits, ""))
                .ok_or(NumericString::NotANumber)
        },
        |decimal| around_decimal(body, decimal),
    )
}

/// `integer_and_fraction` once the decimal separator is known: once only, digits after it, the other separator
/// grouping the thousands before it; a lone comma that could group thousands (`1,000`) is ambiguous.
fn around_decimal(body: &str, decimal: char) -> Result<(String, &str), NumericString> {
    if body.matches(decimal).count() != 1 {
        return Err(NumericString::NotANumber);
    }
    let (integer, fraction) = body.split_once(decimal).ok_or(NumericString::NotANumber)?;
    if !is_digits(fraction) {
        return Err(NumericString::NotANumber);
    }
    let group = if decimal == '.' { ',' } else { '.' };
    if integer.contains(group) {
        return thousands(integer, group)
            .map(|digits| (digits, fraction))
            .ok_or(NumericString::NotANumber);
    }
    if !is_digits(integer) {
        return Err(NumericString::NotANumber);
    }
    let could_be_thousands =
        fraction.len() == 3 && (1..=3).contains(&integer.len()) && !integer.starts_with('0');
    if decimal == ',' && could_be_thousands {
        return Err(NumericString::Ambiguous);
    }
    Ok((integer.to_string(), fraction))
}

/// The digits of `integer` grouped by 3 with `group` (`1.234.567`): a first group of 1 to 3 digits that does not
/// start with 0, then groups of exactly 3. `None` otherwise.
fn thousands(integer: &str, group: char) -> Option<String> {
    let mut groups = integer.split(group);
    let first = groups.next()?;
    if !is_digits(first) || first.len() > 3 || first.starts_with('0') {
        return None;
    }
    let mut digits = first.to_string();
    for g in groups {
        if g.len() != 3 || !is_digits(g) {
            return None;
        }
        digits.push_str(g);
    }
    Some(digits)
}

/// True for a non-empty run of ASCII digits.
fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the table compares: the value and the decimals of a number, the refusal otherwise.
    #[derive(Debug, PartialEq)]
    enum Read {
        N(f64, u32),
        Refused(NumericString),
    }

    fn number(value: f64, decimals: u32) -> Read {
        Read::N(value, decimals)
    }

    fn read(s: &str) -> Read {
        match read_numeric_string(s) {
            NumericString::Number {
                value, decimals, ..
            } => Read::N(value, decimals),
            refused => Read::Refused(refused),
        }
    }

    #[test]
    #[allow(clippy::unreadable_literal, clippy::too_many_lines)] // one table of cases
    fn reads_each_way_of_writing_a_number() {
        let cases = [
            ("30", number(30.0, 0)),
            ("0", number(0.0, 0)),
            ("-0", number(-0.0, 0)),
            ("1.36", number(1.36, 2)),
            ("0.5", number(0.5, 1)),
            ("-0.25", number(-0.25, 2)),
            ("1,36", number(1.36, 2)),
            ("0,500", number(0.5, 3)),
            ("1234,567", number(1234.567, 3)),
            ("1.234", number(1.234, 3)),
            ("1.234,56", number(1234.56, 2)),
            ("1,234.56", number(1234.56, 2)),
            ("1.234.567", number(1234567.0, 0)),
            ("1,234,567", number(1234567.0, 0)),
            ("1.234.567,89", number(1234567.89, 2)),
            ("1e3", number(1000.0, 0)),
            ("2.5E-4", number(0.00025, 5)),
            ("1.5e+2", number(150.0, 0)),
            ("1,000", Read::Refused(NumericString::Ambiguous)),
            ("-1,000", Read::Refused(NumericString::Ambiguous)),
            ("007", Read::Refused(NumericString::LeadingZero)),
            ("-007", Read::Refused(NumericString::LeadingZero)),
            ("00.5", Read::Refused(NumericString::LeadingZero)),
            ("01234", Read::Refused(NumericString::LeadingZero)),
            ("12,34,567", Read::Refused(NumericString::NotANumber)),
            ("1,234.567,8", Read::Refused(NumericString::NotANumber)),
            ("1.23,4", Read::Refused(NumericString::NotANumber)),
            (" 30", Read::Refused(NumericString::NotANumber)),
            ("30 ", Read::Refused(NumericString::NotANumber)),
            ("+5", Read::Refused(NumericString::NotANumber)),
            (".5", Read::Refused(NumericString::NotANumber)),
            ("5.", Read::Refused(NumericString::NotANumber)),
            ("NaN", Read::Refused(NumericString::NotANumber)),
            ("inf", Read::Refused(NumericString::NotANumber)),
            ("", Read::Refused(NumericString::NotANumber)),
            ("-", Read::Refused(NumericString::NotANumber)),
            ("1,5e3", Read::Refused(NumericString::NotANumber)),
            ("1.234.567e2", Read::Refused(NumericString::NotANumber)),
            ("1e", Read::Refused(NumericString::NotANumber)),
            ("1e999", Read::Refused(NumericString::NotANumber)),
            ("12a", Read::Refused(NumericString::NotANumber)),
            ("0123.234.567", Read::Refused(NumericString::NotANumber)),
        ];
        for (s, expected) in cases {
            assert_eq!(read(s), expected, "{s:?}");
        }
    }

    /// The text keeps every digit of an integer too large for an exact `f64`.
    #[test]
    fn text_keeps_the_digits_of_a_large_integer() {
        let NumericString::Number { text, .. } = read_numeric_string("12.345.678.901.234.567")
        else {
            panic!("a number")
        };
        assert_eq!(text, "12345678901234567");
    }
}
