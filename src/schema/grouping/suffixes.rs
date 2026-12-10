//! Suffixes alternatifs d'une grille proposée, repérés par la co-occurrence (#199, point 3).
//!
//! Les noms seuls trouvent une grille dès que des clés partagent un suffixe. Les suffixes d'un même nom remplis
//! ensemble dans un objet sont des aspects (`fat_100g`, `fat_serving`) : des colonnes de la grille. Ceux qui ne le sont
//! jamais sont des alternatives (`air_temp_c` / `air_temp_f`, `title_fr` / `title_en`) : une colonne par suffixe
//! serait presque toujours vide, et la table clé/valeur du split leur donne déjà une ligne par clé.
//!
//! La mesure part du suffixe le plus rempli. Pour chaque autre suffixe, sur les noms qu'ils ont tous les deux : les
//! lignes où les deux clés sont remplies, sur les lignes de la clé la plus rare (un `_label` rare reste un aspect).
//! Les présences brutes de l'échantillon servent, pas le φ : il ignore les colonnes de moins de 2 % des lignes.
//!
//! Fonctions :
//! - const `ASPECT_MIN_OVERLAP` — part des lignes de la clé la plus rare où deux suffixes d'un nom sont remplis ensemble.
//! - struct `CheckedGrid` — les suffixes gardés (aspects), les suffixes alternatifs écartés, les préfixes d'une grille à l'envers.
//! - fn `split_alternatives` — sépare les aspects des alternatives d'une grille, d'après l'échantillon.
//! - fn `CheckedGrid::new` — une grille d'aspects et ses alternatives ; un seul aspect parmi des alternatives en est une.
//! - fn `CheckedGrid::turn_if_upside_down` — une grille qui a plus de suffixes que de bases devient ses préfixes (#199, point 5).
//! - const `MIN_REPEATED_BASES` — bases qui doivent porter au moins deux aspects pour que la grille s'applique seule (#243).
//! - fn `CheckedGrid::confirm_repeated` — marque la grille à appliquer : au moins deux aspects, portés ensemble par assez de bases (#243).
//! - enum `GridRefusal` — pourquoi une grille que l'échantillon confirme ne s'applique pas seule (#269, point 3).
//! - fn `GridRefusal::reason` — ce motif en une phrase, avec les noms des options de la CLI, pour `--suggest` et l'IHM.
//! - fn `sampled_bases` — base → colonne de l'échantillon, par suffixe.
//! - fn `overlap` — part des lignes de la clé la plus rare où deux suffixes sont remplis ensemble, sur leurs noms communs.

use std::collections::{BTreeMap, BTreeSet};

use super::presence::Presence;
use crate::schema::suffix_detector::assign_keys;
use crate::schema::table_schema::GridSide;

/// Two suffixes of a name filled together in at least this share of the rows of the rarer key are aspects. On OFF
/// `nutriments` the aspects reach 0.71 (`_modifier` with `_100g`) to 1.00; alternatives stay near 0.
pub const ASPECT_MIN_OVERLAP: f64 = 0.5;

/// A grid confirmed by the sample is applied by itself (#243) when at least this many bases carry two of its aspects
/// or more. One suffix per base (`forks_url`, `tags_url` on GitHub events) is no grid, two bases (`new_cases`,
/// `new_deaths` on OWID COVID) may be a coincidence of the names.
pub const MIN_REPEATED_BASES: usize = 3;

/// A grid of the names, checked against the sample.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckedGrid {
    /// Suffixes kept in the grid, in the order of the grid.
    pub aspects: Vec<String>,
    /// Suffixes never filled together with the most filled one, in the order of the grid; all of them when no suffix is.
    pub alternatives: Vec<String>,
    /// Prefixes of a grid upside down (#199, point 5), sorted: more suffixes than bases, so the bases (`min_`,
    /// `max_`) are the columns, proposed as `prefix_columns`.
    pub prefixes: Vec<String>,
    /// Applied before the column groups, not only proposed (#243): see [`CheckedGrid::confirm_repeated`].
    pub applies: bool,
    /// Why a grid the sample confirms is not applied (#269, point 3); `None` when it applies or the sample does not
    /// confirm it.
    pub refused: Option<GridRefusal>,
}

/// Why a grid the sample confirms is not applied by itself: kept apart from the confirmation, so that `--suggest` and
/// the IHM do not say « to confirm » of a grid the sample confirms (#269, point 3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GridRefusal {
    /// `--no-suffix-unpivots` (the Setup switch in the IHM).
    Off,
    /// The shape of the table is decided elsewhere: its TOML section, or a strategy other than `Columns`.
    Decided,
    /// The columns the grid leaves (`left`) would make a wide table: more than `threshold`
    /// (`--wide-column-threshold`). The identity of a grid is never split again.
    WideRest { left: usize, threshold: usize },
}

impl GridRefusal {
    /// The reason in one phrase, after « confirmed by the sample, not applied »: the same words in `--suggest` and the
    /// IHM, those of the CLI options.
    #[must_use]
    pub fn reason(self) -> String {
        match self {
            Self::Off => "--no-suffix-unpivots".to_string(),
            Self::Decided => "the TOML or the strategy of the table decides its shape".to_string(),
            Self::WideRest { left, threshold } => format!(
                "it would leave {left} columns, more than --wide-column-threshold ({threshold})"
            ),
        }
    }
}

/// The aspects and the alternatives of the grid `suffixes` of `keys`: a suffix filled together with the most filled
/// one stays, the others are alternatives. A suffix without a name in common with it, or without a filled row, is
/// kept: nothing says it is an alternative. When no suffix stays with the most filled one, it is an alternative too
/// and the grid is gone. `column_of` gives the sample column of a key, if it was sampled.
pub fn split_alternatives(
    suffixes: &[String],
    keys: &[&str],
    column_of: impl Fn(&str) -> Option<usize>,
    presence: &Presence,
) -> CheckedGrid {
    let columns = sampled_bases(suffixes, keys, column_of);
    let filled = |s: &String| -> usize {
        columns[s]
            .values()
            .map(|&c| presence.present_count(c))
            .sum()
    };
    // The first of the most filled in suffix order.
    let main = columns.keys().copied().rev().max_by_key(|s| filled(s));
    let Some(main) = main.filter(|s| filled(s) > 0) else {
        return CheckedGrid::new(suffixes.to_vec(), Vec::new());
    };
    // `main` is filled with itself: it is always an aspect.
    let (aspects, alternatives) = suffixes.iter().cloned().partition(|s| {
        columns
            .get(s)
            .and_then(|other| overlap(&columns[main], other, presence))
            .is_none_or(|o| o >= ASPECT_MIN_OVERLAP)
    });
    CheckedGrid::new(aspects, alternatives)
}

impl CheckedGrid {
    /// The grid of `aspects`, without `alternatives`; a single aspect beside alternatives is one of them, the most
    /// filled: no grid then.
    fn new(aspects: Vec<String>, mut alternatives: Vec<String>) -> Self {
        if aspects.len() == 1 && !alternatives.is_empty() {
            alternatives.extend(aspects);
            alternatives.sort();
            return Self {
                alternatives,
                ..Self::default()
            };
        }
        Self {
            aspects,
            alternatives,
            ..Self::default()
        }
    }

    /// Marks the grid to apply (#243): two aspects or more, at least [`MIN_REPEATED_BASES`] bases among `keys` with
    /// two of them or more. Only a grid of suffixes: a grid upside down stays proposed.
    pub fn confirm_repeated(&mut self, keys: &[&str]) {
        let mut aspects_of: BTreeMap<&str, usize> = BTreeMap::new();
        for (suffix, ks) in assign_keys(keys, &self.aspects, GridSide::Suffix) {
            for k in ks {
                *aspects_of.entry(&k[..k.len() - suffix.len()]).or_default() += 1;
            }
        }
        self.applies = self.aspects.len() >= 2
            && aspects_of.values().filter(|&&n| n >= 2).count() >= MIN_REPEATED_BASES;
    }

    /// Turns the grid into prefixes when it has more suffixes than bases among `keys` (`min_temperature`,
    /// `max_wind`…): the bases are then the columns, one row per suffix. A prefix keeps the separator of the suffixes
    /// (`min_`, `min-`, #213); a camelCase grid upside down (`minTemp`) is no grid: its prefix `min` would read back
    /// from the TOML as `min_`.
    pub fn turn_if_upside_down(&mut self, keys: &[&str]) {
        let bases: BTreeSet<&str> = assign_keys(keys, &self.aspects, GridSide::Suffix)
            .into_iter()
            .flat_map(|(s, ks)| ks.into_iter().map(move |k| &k[..k.len() - s.len()]))
            .collect();
        if self.aspects.len() > bases.len() {
            // shortcut: no camelCase prefix grid; write a separator-free prefix in the TOML first if one is wanted.
            let sep = ['_', '-']
                .into_iter()
                .find(|&sep| self.aspects.iter().all(|a| a.starts_with(sep)));
            self.prefixes =
                sep.map_or_default(|sep| bases.into_iter().map(|b| format!("{b}{sep}")).collect());
            self.aspects.clear();
        }
    }
}

/// Base → sample column of its key, per suffix: each key under its longest suffix, as the grid assigns it.
fn sampled_bases<'s>(
    suffixes: &'s [String],
    keys: &[&'s str],
    column_of: impl Fn(&str) -> Option<usize>,
) -> BTreeMap<&'s String, BTreeMap<&'s str, usize>> {
    assign_keys(keys, suffixes, GridSide::Suffix)
        .into_iter()
        .filter_map(|(suffix, ks)| {
            let suffix = suffixes.iter().find(|s| **s == suffix)?;
            let bases = ks
                .iter()
                .filter_map(|k| Some((&k[..k.len() - suffix.len()], column_of(k)?)))
                .collect();
            Some((suffix, bases))
        })
        .collect()
}

/// Rows where both suffixes are filled over the rows of the rarer key, summed over the bases they share; `None`
/// without a shared base or a filled row.
fn overlap(
    a: &BTreeMap<&str, usize>,
    b: &BTreeMap<&str, usize>,
    presence: &Presence,
) -> Option<f64> {
    let (both, rarer) = a
        .iter()
        .filter_map(|(base, &ca)| Some((ca, *b.get(base)?)))
        .fold((0, 0), |(both, rarer), (ca, cb)| {
            (
                both + presence.together(ca, cb),
                rarer + presence.present_count(ca).min(presence.present_count(cb)),
            )
        });
    #[allow(clippy::cast_precision_loss)]
    (rarer > 0).then(|| both as f64 / rarer as f64)
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;

    /// The presence of `rows`, each the list of its filled keys among `keys` (one column per key, in order).
    fn presence_of(keys: &[&str], rows: &[&[&str]]) -> Presence {
        let mut presence = Presence::new(keys.len());
        for row in rows {
            presence.push_row(keys.iter().map(|k| row.contains(k)));
        }
        presence
    }

    fn check(suffixes: &[&str], keys: &[&str], rows: &[&[&str]]) -> CheckedGrid {
        let suffixes: Vec<String> = suffixes.iter().map(|s| (*s).to_string()).collect();
        let presence = presence_of(keys, rows);
        split_alternatives(
            &suffixes,
            keys,
            |k| keys.iter().position(|x| *x == k),
            &presence,
        )
    }

    fn strings(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn suffixes_filled_together_are_aspects() {
        let keys = ["a_min", "a_max", "b_min", "b_max"];
        let grid = check(
            &["_max", "_min"],
            &keys,
            &[&["a_min", "a_max"], &["b_min", "b_max"]],
        );
        assert_eq!(grid.aspects, strings(&["_max", "_min"]));
        assert_eq!(grid.alternatives, Vec::<String>::new());
    }

    #[test]
    fn a_grid_with_more_suffixes_than_bases_is_upside_down() {
        // `min_temperature`, `max_wind`…: the bases `min` / `max` / `avg` should be the columns.
        let measures = ["_temp", "_wind", "_rain", "_snow"];
        let keys: Vec<String> = ["min", "max", "avg"]
            .iter()
            .flat_map(|p| measures.iter().map(move |m| format!("{p}{m}")))
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let mut grid = CheckedGrid::new(strings(&measures), Vec::new());
        grid.turn_if_upside_down(&keys);
        assert_eq!(grid.aspects, Vec::<String>::new());
        assert_eq!(grid.prefixes, strings(&["avg_", "max_", "min_"]));
    }

    #[test]
    fn a_dashed_grid_upside_down_keeps_its_dash() {
        let keys = [
            "min-temp", "min-wind", "min-rain", "max-temp", "max-wind", "max-rain",
        ];
        let mut grid = CheckedGrid::new(strings(&["-rain", "-temp", "-wind"]), Vec::new());
        grid.turn_if_upside_down(&keys);
        assert_eq!(grid.prefixes, strings(&["max-", "min-"]));
    }

    #[test]
    fn a_camel_case_grid_upside_down_is_no_grid() {
        // #213: the prefix `min` would read back from the TOML as `min_`.
        let keys = [
            "minTemp", "minWind", "minRain", "maxTemp", "maxWind", "maxRain",
        ];
        let mut grid = CheckedGrid::new(strings(&["Rain", "Temp", "Wind"]), Vec::new());
        grid.turn_if_upside_down(&keys);
        assert_eq!(grid.aspects, Vec::<String>::new());
        assert_eq!(grid.prefixes, Vec::<String>::new());
    }

    #[test]
    fn camel_case_dates_are_one_aspect_and_never_apply() {
        // #213: `createdAt`, `updatedAt`, `pushedAt` share `At`, one suffix per base.
        let mut grid = CheckedGrid::new(strings(&["At"]), Vec::new());
        grid.confirm_repeated(&["createdAt", "updatedAt", "pushedAt"]);
        assert!(!grid.applies);
    }

    #[test]
    fn a_grid_with_as_many_bases_as_suffixes_stays() {
        let keys = ["a_x", "a_y", "b_x", "b_y"];
        let mut grid = CheckedGrid::new(strings(&["_x", "_y"]), Vec::new());
        grid.turn_if_upside_down(&keys);
        assert_eq!(grid.aspects, strings(&["_x", "_y"]));
        assert_eq!(grid.prefixes, Vec::<String>::new());
    }

    fn repeated(aspects: &[&str], keys: &[&str]) -> bool {
        let mut grid = CheckedGrid::new(strings(aspects), Vec::new());
        grid.confirm_repeated(keys);
        grid.applies
    }

    #[test]
    fn a_grid_applies_when_its_aspects_repeat_over_three_bases() {
        // #243: `nutriments` on OFF, every nutrient with its `_100g` and `_unit`.
        let keys = [
            "ca", "ca_100g", "ca_unit", "fe", "fe_100g", "fe_unit", "zn", "zn_100g", "zn_unit",
        ];
        assert!(repeated(&["_100g", "_unit"], &keys));
    }

    #[test]
    fn one_suffix_per_base_is_no_grid() {
        // #243: `forks_url`, `tags_url`… of the GitHub events: a single aspect.
        assert!(!repeated(
            &["_url"],
            &["forks_url", "tags_url", "hooks_url", "keys_url"]
        ));
    }

    #[test]
    fn two_bases_with_two_aspects_are_not_enough() {
        // #243: OWID COVID, only `new_cases` and `new_deaths` have both; the others one each.
        let keys = [
            "new_cases_per_million",
            "new_cases_smoothed_per_million",
            "new_deaths_per_million",
            "new_deaths_smoothed_per_million",
            "icu_patients_per_million",
            "hosp_patients_per_million",
        ];
        assert!(!repeated(&["_per_million", "_smoothed_per_million"], &keys));
    }

    #[test]
    fn suffixes_never_filled_together_leave_no_grid() {
        let keys = ["air_c", "air_f", "oil_c", "oil_f"];
        let rows: [&[&str]; 4] = [&["air_c"], &["air_f"], &["oil_c"], &["oil_f"]];
        let grid = check(&["_c", "_f"], &keys, &rows);
        assert_eq!(grid.aspects, Vec::<String>::new());
        assert_eq!(grid.alternatives, strings(&["_c", "_f"]));
    }

    #[test]
    fn a_rare_suffix_filled_with_the_main_one_stays_and_an_alternative_leaves() {
        // `_label` is in 1 row of 4 but always with `_100g`; `_prepared` never is.
        let keys = [
            "fat_100g",
            "fat_label",
            "fat_prepared",
            "salt_100g",
            "salt_prepared",
        ];
        let rows: [&[&str]; 4] = [
            &["fat_100g", "fat_label"],
            &["fat_100g"],
            &["salt_100g"],
            &["salt_prepared", "fat_prepared"],
        ];
        let grid = check(&["_100g", "_label", "_prepared"], &keys, &rows);
        assert_eq!(grid.aspects, strings(&["_100g", "_label"]));
        assert_eq!(grid.alternatives, strings(&["_prepared"]));
    }

    #[test]
    fn without_a_sampled_key_the_names_decide() {
        let keys = ["a_x", "a_y"];
        let suffixes = strings(&["_x", "_y"]);
        let presence = Presence::new(0);
        let grid = split_alternatives(&suffixes, &keys, |_| None, &presence);
        assert_eq!(grid.aspects, suffixes);
    }
}
