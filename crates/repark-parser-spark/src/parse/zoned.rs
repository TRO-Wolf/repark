use repark_error::Error;
use repark_types::{Resolved, Scalar, Zone, ZoneName};

use crate::options::SuppliedRules;
use crate::parse::Parser;
use crate::parse::datetime::{
    SECONDS_PER_DAY, java_trim, parse_date, parse_timestamp, scanned_zone,
};
use crate::parse::refuse;

const MICROS_PER_SECOND: i64 = 1_000_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Special {
    Epoch,
    Now,
    Today,
    Tomorrow,
    Yesterday,
}

pub(crate) struct Typed<'v> {
    pub(crate) start: usize,
    pub(crate) shown: &'v str,
    pub(crate) value: &'v str,
}

fn special_parts(value: &str) -> Option<(Special, &str)> {
    let input = java_trim(value);
    if input.encode_utf16().count() < 3 || !input.starts_with(|c: char| c.is_ascii_alphabetic()) {
        return None;
    }
    let length = input.bytes().take_while(u8::is_ascii_alphabetic).count();
    let word = input.get(..length)?;
    let rest = input.get(length..)?.trim_start_matches([' ', '\t']);
    if rest.contains(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']) {
        return None;
    }
    let special = match word.to_ascii_lowercase().as_str() {
        "epoch" => Special::Epoch,
        "now" => Special::Now,
        "today" => Special::Today,
        "tomorrow" => Special::Tomorrow,
        "yesterday" => Special::Yesterday,
        _ => return None,
    };
    Some((special, rest))
}

fn day_shift(special: Special) -> i64 {
    match special {
        Special::Tomorrow => 1,
        Special::Yesterday => -1,
        Special::Epoch | Special::Now | Special::Today => 0,
    }
}

fn joined(second: i64, micro: u32) -> Option<i64> {
    i64::try_from(i128::from(second) * i128::from(MICROS_PER_SECOND) + i128::from(micro)).ok()
}

impl Parser<'_> {
    fn invalid(&self, literal: &Typed<'_>) -> Error {
        refuse::typed_literal(self, literal.start, literal.shown, literal.value)
    }

    fn missing(&self, literal: &Typed<'_>, input: &str) -> Error {
        refuse::missing_input(self, literal.start, input)
    }

    fn clock(&mut self, literal: &Typed<'_>) -> Result<i64, Error> {
        let Some(start) = self.options().statement_start else {
            return Err(self.missing(literal, "the statement's start instant"));
        };
        let read = start.saturating_add(self.clock_reads);
        self.clock_reads = self.clock_reads.saturating_add(1);
        Ok(read)
    }

    fn known<'r>(
        &self,
        literal: &Typed<'_>,
        supplied: Option<&'r SuppliedRules>,
        name: &ZoneName,
    ) -> Result<Option<Zone<'r>>, Error> {
        if let Some(zone) = name.fixed() {
            return Ok(Some(zone));
        }
        let ZoneName::Region(id) = name else {
            return Ok(None);
        };
        match supplied {
            Some(rules) => Ok(name.zone(rules.rules())),
            None => Err(self.missing(literal, &format!("the zone rules of {id}"))),
        }
    }

    fn session<'r>(
        &self,
        literal: &Typed<'_>,
        supplied: Option<&'r SuppliedRules>,
    ) -> Result<Zone<'r>, Error> {
        let name = &self.options().session_zone;
        match (self.known(literal, supplied, name)?, supplied) {
            (Some(zone), _) => Ok(zone),
            (None, Some(_)) => Err(refuse::unknown_zone(self, literal.start, &zone_text(name))),
            (None, None) => {
                Err(self.missing(literal, &format!("the zone rules of {}", zone_text(name))))
            }
        }
    }

    fn special(
        &self,
        literal: &Typed<'_>,
        supplied: Option<&SuppliedRules>,
    ) -> Result<Option<Special>, Error> {
        let Some((special, zone)) = special_parts(literal.value) else {
            return Ok(None);
        };
        if zone.is_empty() {
            return Ok(Some(special));
        }
        if special == Special::Now {
            return Ok(None);
        }
        let valid = match ZoneName::read(zone) {
            Some(name) => self.known(literal, supplied, &name)?.is_some(),
            None => false,
        };
        Ok(valid.then_some(special))
    }

    pub(crate) fn date_value(&mut self, literal: &Typed<'_>) -> Result<Scalar, Error> {
        let supplied = self.options().zone_rules.clone();
        match self.special(literal, supplied.as_ref())? {
            Some(Special::Epoch) => Ok(Scalar::Date(0)),
            Some(special) => {
                let instant = self.clock(literal)?;
                let zone = self.session(literal, supplied.as_ref())?;
                let today = zone.local(instant).0.div_euclid(SECONDS_PER_DAY);
                i32::try_from(today + day_shift(special))
                    .map(Scalar::Date)
                    .map_err(|_| self.invalid(literal))
            }
            None => parse_date(literal.value)
                .map(Scalar::Date)
                .ok_or_else(|| self.invalid(literal)),
        }
    }

    pub(crate) fn ltz_value(&mut self, literal: &Typed<'_>) -> Result<Scalar, Error> {
        let supplied = self.options().zone_rules.clone();
        if let Some(special) = self.special(literal, supplied.as_ref())? {
            return self.ltz_special(literal, supplied.as_ref(), special);
        }
        let stamp = parse_timestamp(literal.value).ok_or_else(|| self.invalid(literal))?;
        let zone = match &stamp.zone {
            Some(text) => {
                let name = ZoneName::read(text).ok_or_else(|| self.invalid(literal))?;
                self.known(literal, supplied.as_ref(), &name)?
                    .ok_or_else(|| self.invalid(literal))?
            }
            None => self.session(literal, supplied.as_ref())?,
        };
        let day = if stamp.just_time {
            let instant = self.clock(literal)?;
            zone.local(instant).0.div_euclid(SECONDS_PER_DAY)
        } else {
            stamp.day
        };
        zone.instant(stamp.local_second(day), stamp.micro, None)
            .map(Scalar::Timestamp)
            .ok_or_else(|| self.invalid(literal))
    }

    fn ltz_special(
        &mut self,
        literal: &Typed<'_>,
        supplied: Option<&SuppliedRules>,
        special: Special,
    ) -> Result<Scalar, Error> {
        if special == Special::Epoch {
            return Ok(Scalar::Timestamp(0));
        }
        let instant = self.clock(literal)?;
        if special == Special::Now {
            return Ok(Scalar::Timestamp(instant));
        }
        let zone = self.session(literal, supplied)?;
        let second = instant.div_euclid(MICROS_PER_SECOND);
        let now_offset = zone.offset_at(second);
        let midnight = zone.local(instant).0.div_euclid(SECONDS_PER_DAY) * SECONDS_PER_DAY;
        let today = zone.resolve(midnight, Some(now_offset));
        let day = match special {
            Special::Tomorrow | Special::Yesterday => zone.resolve(
                today.local_second + day_shift(special) * SECONDS_PER_DAY,
                Some(today.offset),
            ),
            Special::Epoch | Special::Now | Special::Today => today,
        };
        Resolved::instant(&day, 0)
            .map(Scalar::Timestamp)
            .ok_or_else(|| self.invalid(literal))
    }

    pub(crate) fn ntz_value(&mut self, literal: &Typed<'_>) -> Result<Scalar, Error> {
        let supplied = self.options().zone_rules.clone();
        if let Some(special) = self.special(literal, supplied.as_ref())? {
            return self.ntz_special(literal, supplied.as_ref(), special);
        }
        let stamp = parse_timestamp(literal.value).ok_or_else(|| self.invalid(literal))?;
        if stamp.just_time {
            return Err(self.invalid(literal));
        }
        if let Some(text) = &stamp.zone {
            let name = ZoneName::read(text).ok_or_else(|| self.invalid(literal))?;
            self.known(literal, supplied.as_ref(), &name)?
                .ok_or_else(|| self.invalid(literal))?;
        }
        stamp
            .local_micros()
            .map(Scalar::TimestampNtz)
            .ok_or_else(|| self.invalid(literal))
    }

    fn ntz_special(
        &mut self,
        literal: &Typed<'_>,
        supplied: Option<&SuppliedRules>,
        special: Special,
    ) -> Result<Scalar, Error> {
        if special == Special::Epoch {
            return Ok(Scalar::TimestampNtz(0));
        }
        let instant = self.clock(literal)?;
        let zone = self.session(literal, supplied)?;
        let (local, micro) = zone.local(instant);
        let value = if special == Special::Now {
            joined(local, micro)
        } else {
            let day = local.div_euclid(SECONDS_PER_DAY) + day_shift(special);
            joined(day * SECONDS_PER_DAY, 0)
        };
        value
            .map(Scalar::TimestampNtz)
            .ok_or_else(|| self.invalid(literal))
    }

    pub(crate) fn timestamp_value(&mut self, literal: &Typed<'_>) -> Result<Scalar, Error> {
        if !self.options().timestamp_ntz {
            return self.ltz_value(literal);
        }
        let supplied = self.options().zone_rules.clone();
        if let Some(special) = self.special(literal, supplied.as_ref())? {
            return self.ntz_special(literal, supplied.as_ref(), special);
        }
        let Some(text) = scanned_zone(literal.value) else {
            return self.ntz_value(literal);
        };
        let known = match ZoneName::read(&text) {
            Some(name) => self.known(literal, supplied.as_ref(), &name)?.is_some(),
            None => false,
        };
        if known {
            self.ltz_value(literal)
        } else {
            Err(refuse::invalid_timezone(&text))
        }
    }
}

fn zone_text(name: &ZoneName) -> String {
    match name {
        ZoneName::Offset(seconds) => format!("offset {seconds}"),
        ZoneName::Region(id) => id.clone(),
    }
}
