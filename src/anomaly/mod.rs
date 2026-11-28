//! Anomaly detection and reporting: type coercion failures and dropped keys from Pass 2.
//!
//! [`collector`] gathers events from workers; [`reporter`] serializes the summary.
//!
//! - fn `run_dir` — le sous-dossier horodaté d'un import dans `anomaly_dir` (#71).
//! - fn `utc_stamp` — `AAAA-MM-JJ_HHMMSS` en UTC, sans dépendance de date.
pub mod collector;
pub mod reporter;

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// The folder of one import inside `base`: `<base>/<AAAA-MM-JJ_HHMMSS>` (UTC), so the files of two runs never mix
/// (#71). A name already taken (two runs in the same second) gets `_2`, `_3`… The folder is not created here.
#[must_use]
pub fn run_dir(base: &Path) -> PathBuf {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let stamp = utc_stamp(secs);
    let mut dir = base.join(&stamp);
    let mut n = 2;
    while dir.exists() {
        dir = base.join(format!("{stamp}_{n}"));
        n += 1;
    }
    dir
}

/// `secs` since the Unix epoch as `AAAA-MM-JJ_HHMMSS` in UTC (civil-from-days, H. Hinnant).
fn utc_stamp(secs: u64) -> String {
    let days = (secs / 86_400).cast_signed();
    let rem = secs % 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}_{:02}{:02}{:02}",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;

    #[test]
    fn utc_stamp_formats_known_instants() {
        assert_eq!(utc_stamp(0), "1970-01-01_000000");
        assert_eq!(utc_stamp(951_782_400), "2000-02-29_000000");
        assert_eq!(utc_stamp(1_795_896_192), "2026-11-28_200312");
    }

    #[test]
    fn run_dir_never_reuses_a_taken_name() {
        let base = tempfile::tempdir().unwrap();
        let first = run_dir(base.path());
        std::fs::create_dir(&first).unwrap();
        let second = run_dir(base.path());
        assert_ne!(first, second);
        assert_eq!(second.parent(), Some(base.path()));
    }
}
