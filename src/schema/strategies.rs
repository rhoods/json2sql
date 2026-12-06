//! Strategy name enum used to selectively disable auto-detection heuristics.
//!
//! Pass 1 accepts a `HashSet<StrategyName>` of strategies to skip; the finalizer
//! bypasses the corresponding detection step for each disabled strategy. Useful for
//! debugging an unexpected layout or forcing a specific materialization.
//!
//! Fonctions :
//! - enum `StrategyName` — stratégies optionnelles désactivables : la fusion sibling seulement (#200).
//! - fn `StrategyName::as_str` — nom de la stratégie dans le projet de l'IHM (`disabled_strategies`).
//! - fn `StrategyName::switch` — l'option de la CLI qui la coupe, sans ses `--` (`no-sibling-merge`, #267).
//! - fn `StrategyName::try_from` — implémente `TryFrom<&str>` ; un autre nom, dont ceux qu'une version plus ancienne
//!   enregistrait (`pivot`, `structured_pivot`), est refusé : l'IHM l'ignore.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StrategyName {
    Sibling,
}

impl StrategyName {
    #[allow(dead_code)] // used in tests + available as public API
    pub const OPTIONAL: &'static [Self] = &[Self::Sibling];

    #[allow(dead_code)] // used by json2sql-ui::config for TOML serialization
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sibling => "sibling",
        }
    }

    /// The CLI option that turns the strategy off, without its `--`: `--disable-strategy sibling` before #267.
    #[allow(dead_code)] // read by tests/guides_consistency.rs, against src/cli.rs and the docs
    #[must_use]
    pub const fn switch(self) -> &'static str {
        match self {
            Self::Sibling => "no-sibling-merge",
        }
    }
}

impl TryFrom<&str> for StrategyName {
    /// The name that is not an optional strategy.
    type Error = String;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        match s {
            "sibling" => Ok(Self::Sibling),
            _ => Err(s.to_string()),
        }
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;

    #[test]
    fn test_strategy_name_round_trip() {
        for &s in StrategyName::OPTIONAL {
            assert_eq!(StrategyName::try_from(s.as_str()).unwrap(), s);
        }
    }

    #[test]
    fn other_names_are_refused() {
        // `pivot` and `structured_pivot`: saved by an older version of the IHM project, no longer optional (#200).
        for name in ["split", "pivot", "structured_pivot", "foobar"] {
            assert_eq!(StrategyName::try_from(name), Err(name.to_string()));
        }
    }

    #[test]
    fn each_optional_strategy_has_its_own_switch() {
        assert_eq!(StrategyName::Sibling.switch(), "no-sibling-merge");
    }
}
