use repark_error::Error;

use crate::failure::invalid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Facet {
    Ansi,
    TimeZone,
    TimestampType,
    DecimalPrecisionLoss,
    LegacySizeOfNull,
    LegacyStatisticalAggregate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TimestampKind {
    Ltz,
    Ntz,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Setting {
    Ansi(bool),
    TimeZone(String),
    TimestampType(TimestampKind),
    DecimalPrecisionLoss(bool),
    LegacySizeOfNull(bool),
    LegacyStatisticalAggregate(bool),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Mode {
    settings: Vec<Setting>,
}

impl Facet {
    pub const ALL: [Facet; 6] = [
        Facet::Ansi,
        Facet::TimeZone,
        Facet::TimestampType,
        Facet::DecimalPrecisionLoss,
        Facet::LegacySizeOfNull,
        Facet::LegacyStatisticalAggregate,
    ];

    #[must_use]
    pub fn setting_key(self) -> &'static str {
        match self {
            Facet::Ansi => "spark.sql.ansi.enabled",
            Facet::TimeZone => "spark.sql.session.timeZone",
            Facet::TimestampType => "spark.sql.timestampType",
            Facet::DecimalPrecisionLoss => "spark.sql.decimalOperations.allowPrecisionLoss",
            Facet::LegacySizeOfNull => "spark.sql.legacy.sizeOfNull",
            Facet::LegacyStatisticalAggregate => "spark.sql.legacy.statisticalAggregate",
        }
    }
}

impl Setting {
    #[must_use]
    pub fn facet(&self) -> Facet {
        match self {
            Setting::Ansi(_) => Facet::Ansi,
            Setting::TimeZone(_) => Facet::TimeZone,
            Setting::TimestampType(_) => Facet::TimestampType,
            Setting::DecimalPrecisionLoss(_) => Facet::DecimalPrecisionLoss,
            Setting::LegacySizeOfNull(_) => Facet::LegacySizeOfNull,
            Setting::LegacyStatisticalAggregate(_) => Facet::LegacyStatisticalAggregate,
        }
    }
}

impl Mode {
    pub fn new(settings: Vec<Setting>) -> Result<Self, Error> {
        let mut settings = settings;
        settings.sort();
        for pair in settings.windows(2) {
            if let [left, right] = pair
                && left.facet() == right.facet()
            {
                return Err(invalid("a mode holds each setting once"));
            }
        }
        for setting in &settings {
            if let Setting::TimeZone(zone) = setting
                && (zone.is_empty() || zone.chars().any(char::is_control) || zone.len() > 256)
            {
                return Err(invalid(
                    "a time zone id has 1 to 256 characters, none a control",
                ));
            }
        }
        Ok(Self { settings })
    }

    #[must_use]
    pub fn settings(&self) -> &[Setting] {
        &self.settings
    }

    #[must_use]
    pub fn get(&self, facet: Facet) -> Option<&Setting> {
        self.settings
            .iter()
            .find(|setting| setting.facet() == facet)
    }

    #[must_use]
    pub fn ansi(&self) -> Option<bool> {
        match self.get(Facet::Ansi) {
            Some(Setting::Ansi(on)) => Some(*on),
            Some(
                Setting::TimeZone(_)
                | Setting::TimestampType(_)
                | Setting::DecimalPrecisionLoss(_)
                | Setting::LegacySizeOfNull(_)
                | Setting::LegacyStatisticalAggregate(_),
            )
            | None => None,
        }
    }

    #[must_use]
    pub fn restrict(&self, facets: &[Facet]) -> Mode {
        Mode {
            settings: self
                .settings
                .iter()
                .filter(|setting| facets.contains(&setting.facet()))
                .cloned()
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests;
