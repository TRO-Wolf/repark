use repark_analyzer::{Rules, Unsupported};
use repark_conf::keys::{
    ANSI_ENABLED, CASE_SENSITIVE, CHAR_AS_VARCHAR, COLLATION_TRIM_ENABLED, CONCAT_BINARY_AS_STRING,
    DECIMAL_ALLOW_PRECISION_LOSS, DECIMAL_RETAIN_FRACTION_DIGITS_ON_TRUNCATE, ELT_OUTPUT_AS_STRING,
    GEOSPATIAL_ENABLED, LEGACY_CHAR_VARCHAR_AS_STRING, LEGACY_DATETIME_TO_STRING,
    LEGACY_EXPONENT_LITERAL_AS_DECIMAL, LEGACY_INTERVAL_ENABLED, LEGACY_LPAD_RPAD_STRING,
    LEGACY_NEGATIVE_DECIMAL_SCALE, LITERAL_PICK_MINIMUM_PRECISION, PRESERVE_CHAR_VARCHAR_TYPE_INFO,
    READ_SIDE_CHAR_PADDING, STABLE_DERIVED_COLUMN_ALIAS, TIME_TYPE_ENABLED, TIMESTAMP_TYPE,
};
use repark_conf::{Flag, Options, Snapshot, TimestampType};
use repark_function_api::{Mode, Setting};

use crate::coercion::SparkCoercion;
use crate::types::SparkTypes;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Modelled {
    Both,
    DefaultOnly,
}

pub struct SettingRow {
    pub key: &'static str,
    pub changes: &'static str,
    pub modelled: Modelled,
    pub cells: &'static [&'static str],
}

const fn both(
    key: &'static str,
    changes: &'static str,
    cells: &'static [&'static str],
) -> SettingRow {
    SettingRow {
        key,
        changes,
        modelled: Modelled::Both,
        cells,
    }
}

const fn refused(
    key: &'static str,
    changes: &'static str,
    cells: &'static [&'static str],
) -> SettingRow {
    SettingRow {
        key,
        changes,
        modelled: Modelled::DefaultOnly,
        cells,
    }
}

pub static SETTINGS: &[SettingRow] = &[
    both(
        "spark.sql.ansi.enabled",
        "the coercion rule set, casts and their failure, nullability",
        &["op.add:4,15", "cast.int:15"],
    ),
    both(
        "spark.sql.caseSensitive",
        "struct field names in common types (coalesce, CASE, IN, array)",
        &["names.cs.coalesce:0,1", "names.ci.coalesce:0,1"],
    ),
    both(
        "spark.sql.timeType.enabled",
        "TIME is refused wherever it is written or produced",
        &["tdef.0:1", "time.cast_time_0:2"],
    ),
    refused(
        "spark.sql.legacy.literal.pickMinimumPrecision",
        "an integral literal beside a decimal takes its digits, not its type's width",
        &["set.pick.0:12"],
    ),
    refused(
        "spark.sql.decimalOperations.allowPrecisionLoss",
        "decimal result types past 38 digits",
        &["set.loss.mul:6,6"],
    ),
    refused(
        "spark.sql.legacy.decimal.retainFractionDigitsOnTruncate",
        "the wider decimal past 38 digits",
        &["set.retain.coalesce:0,7"],
    ),
    refused(
        "spark.sql.timestampType",
        "the type TIMESTAMP names and the casts to it",
        &["set.ntz.0:6"],
    ),
    refused(
        "spark.sql.preserveCharVarcharTypeInfo",
        "CHAR and VARCHAR kept as types by casts and columns",
        &["set.preserve.0:1"],
    ),
    refused(
        "spark.sql.legacy.typeCoercion.datetimeToString.enabled",
        "legacy comparison of a date or timestamp with a string",
        &["set.dts.eq:5,6"],
    ),
    refused(
        "spark.sql.function.concatBinaryAsString",
        "the type of concat over binary values",
        &["set.cbs.concat:9,9"],
    ),
    refused(
        "spark.sql.function.eltOutputAsString",
        "the type of elt over binary values",
        &["set.elt.elt:9,9"],
    ),
    refused(
        "spark.sql.legacy.interval.enabled",
        "interval literals and date and timestamp subtraction give calendar intervals",
        &["set.interval.sub:6,6"],
    ),
    refused(
        "spark.sql.legacy.allowNegativeScaleOfDecimal",
        "decimal literals and types with a negative scale",
        &["set.negative.add:0"],
    ),
    refused(
        "spark.sql.legacy.charVarcharAsString",
        "CHAR and VARCHAR columns read and compared as STRING, without padding",
        &["char.charVarcharAsString.eqlit:0"],
    ),
    refused(
        "spark.sql.charAsVarchar",
        "CHAR columns read as VARCHAR",
        &["char.charAsVarchar.eqlit:0"],
    ),
    refused(
        "spark.sql.readSideCharPadding",
        "the padding of CHAR columns when read",
        &["char.readSideCharPadding.col:0"],
    ),
    refused(
        "spark.sql.geospatial.enabled",
        "GEOMETRY and GEOGRAPHY are accepted",
        &["set.geo.cast:1"],
    ),
    refused(
        "spark.sql.legacy.exponentLiteralAsDecimal.enabled",
        "a literal with an exponent is a decimal, not a double",
        &["set.exp.add:1"],
    ),
    refused(
        "spark.sql.legacy.lpadRpadAlwaysReturnString",
        "the type of lpad and rpad over binary values",
        &["set.lpad.lpad:9"],
    ),
    refused(
        "spark.sql.collation.trim.enabled",
        "a trim collation is UNSUPPORTED_FEATURE.TRIM_COLLATION when off",
        &["va.set.trimoff2:0"],
    ),
    refused(
        "spark.sql.stableDerivedColumnAlias.enabled",
        "the output name of an unaliased item",
        &["vg.add:0"],
    ),
];

const REFUSED_FLAGS: &[&Flag] = &[
    &LITERAL_PICK_MINIMUM_PRECISION,
    &DECIMAL_ALLOW_PRECISION_LOSS,
    &DECIMAL_RETAIN_FRACTION_DIGITS_ON_TRUNCATE,
    &PRESERVE_CHAR_VARCHAR_TYPE_INFO,
    &LEGACY_DATETIME_TO_STRING,
    &CONCAT_BINARY_AS_STRING,
    &ELT_OUTPUT_AS_STRING,
    &LEGACY_INTERVAL_ENABLED,
    &LEGACY_NEGATIVE_DECIMAL_SCALE,
    &LEGACY_CHAR_VARCHAR_AS_STRING,
    &CHAR_AS_VARCHAR,
    &READ_SIDE_CHAR_PADDING,
    &GEOSPATIAL_ENABLED,
    &LEGACY_LPAD_RPAD_STRING,
    &LEGACY_EXPONENT_LITERAL_AS_DECIMAL,
    &STABLE_DERIVED_COLUMN_ALIAS,
];

fn refusal(settings: &Snapshot) -> Option<Unsupported> {
    for flag in REFUSED_FLAGS {
        let value = settings.get(*flag);
        if value != flag.default {
            return Some(Unsupported::Setting(format!("{}={value}", flag.key)));
        }
    }
    if let Some(trim) = settings.get(&COLLATION_TRIM_ENABLED)
        && !trim.trim().eq_ignore_ascii_case("true")
    {
        return Some(Unsupported::Setting(format!(
            "{}={trim}",
            COLLATION_TRIM_ENABLED.key
        )));
    }
    let timestamp = settings.get(&TIMESTAMP_TYPE);
    if timestamp != TimestampType::TimestampLtz {
        return Some(Unsupported::Setting(format!(
            "{}={}",
            TIMESTAMP_TYPE.key,
            timestamp.name()
        )));
    }
    None
}

pub fn rules(settings: &Snapshot) -> Result<Rules<'static>, Unsupported> {
    if let Some(refused) = refusal(settings) {
        return Err(refused);
    }
    let case_sensitive = settings.get(&CASE_SENSITIVE);
    let mode = Mode::new(vec![Setting::Ansi(settings.get(&ANSI_ENABLED))])
        .map_err(|_| Unsupported::Setting(ANSI_ENABLED.key.to_string()))?;
    Ok(Rules {
        mode,
        coercion: Box::new(SparkCoercion { case_sensitive }),
        types: Box::new(SparkTypes {
            case_sensitive,
            time: settings.get(&TIME_TYPE_ENABLED),
        }),
    })
}

#[cfg(test)]
mod tests;
