use repark_analyzer::{Branches, CastForm, Collating, Operand, Strength, TypeRules};
use repark_error::{Condition, Error};
use repark_function_api::{Expect, FunctionId, Mode, Origin, quoted_type};
use repark_types::DataType;

use crate::casts::{Context, can_cast, force_nullable, nullable};
use crate::coercion::{ansi_of, implicit_type};
use crate::common::{Width, wider_common};

pub struct SparkTypes;

fn error(condition: Condition, parameters: &[(&str, String)]) -> Error {
    Error::new(
        condition,
        parameters
            .iter()
            .map(|(name, value)| (*name, value.clone())),
    )
    .unwrap_or_else(Error::from)
}

fn quoted(sql: &str) -> String {
    format!("\"{sql}\"")
}

fn suggested(from: &DataType, to: &DataType) -> Option<&'static str> {
    let numeric = crate::operators::numeric(from);
    let numeric_target = crate::operators::numeric(to);
    match (from, to) {
        (_, DataType::Timestamp) if numeric => {
            Some("`TIMESTAMP_SECONDS`/`TIMESTAMP_MILLIS`/`TIMESTAMP_MICROS`")
        }
        (DataType::Timestamp, _) if numeric_target => {
            Some("`UNIX_SECONDS`/`UNIX_MILLIS`/`UNIX_MICROS`")
        }
        (_, DataType::Date) if numeric => Some("`DATE_FROM_UNIX_DATE`"),
        (DataType::Date, _) if numeric_target => Some("`UNIX_DATE`"),
        _ => None,
    }
}

fn cast_refusal(input: &Operand<'_>, to: &DataType, context: Context) -> Error {
    let mut parameters = vec![
        ("sqlExpr", quoted(input.sql)),
        ("srcType", quoted_type(&input.data_type.sql())),
        ("targetType", quoted_type(&to.sql())),
    ];
    if context == Context::Legacy {
        return error(
            Condition::DatatypeMismatchCastWithoutSuggestion,
            &parameters,
        );
    }
    if let Some(names) = suggested(input.data_type, to) {
        parameters.push(("functionNames", names.to_string()));
        return error(
            Condition::DatatypeMismatchCastWithFuncSuggestion,
            &parameters,
        );
    }
    if context == Context::Ansi && can_cast(input.data_type, to, Context::Legacy) {
        parameters.push(("config", "\"spark.sql.ansi.enabled\"".to_string()));
        parameters.push(("configVal", "'false'".to_string()));
        return error(
            Condition::DatatypeMismatchCastWithConfSuggestion,
            &parameters,
        );
    }
    error(
        Condition::DatatypeMismatchCastWithoutSuggestion,
        &parameters,
    )
}

fn geospatial(data_type: &DataType) -> bool {
    match data_type {
        DataType::Geometry(_) | DataType::Geography(_) => true,
        DataType::Array { element, .. } => geospatial(element),
        DataType::Map { key, value, .. } => geospatial(key) || geospatial(value),
        DataType::Struct(fields) => fields.iter().any(|field| geospatial(field.data_type())),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant => false,
    }
}

fn type_list(types: &[DataType]) -> String {
    let quoted: Vec<String> = types.iter().map(|t| quoted_type(&t.sql())).collect();
    format!("[{}]", quoted.join(", "))
}

fn written_type(written: &DataType) -> DataType {
    match written {
        DataType::Char(_) | DataType::Varchar(_) => DataType::string(),
        DataType::Array {
            element,
            contains_null,
        } => DataType::array(written_type(element), *contains_null),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => DataType::map(written_type(key), written_type(value), *value_contains_null),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    repark_types::Field::new(
                        field.name(),
                        written_type(field.data_type()),
                        field.nullable(),
                    )
                    .with_metadata(field.metadata().clone())
                })
                .collect(),
        ),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => written.clone(),
    }
}

impl TypeRules for SparkTypes {
    fn written(&self, written: &DataType) -> DataType {
        written_type(written)
    }

    fn cast(
        &self,
        input: &Operand<'_>,
        to: &DataType,
        form: CastForm,
        mode: &Mode,
    ) -> Result<bool, Error> {
        if geospatial(to) {
            return Err(error(Condition::UnsupportedFeatureGeospatialDisabled, &[]));
        }
        let ansi = ansi_of(mode);
        let context = match form {
            CastForm::Try => Context::Try,
            CastForm::Cast => {
                if ansi {
                    Context::Ansi
                } else {
                    Context::Legacy
                }
            }
        };
        if !can_cast(input.data_type, to, context) {
            return Err(cast_refusal(input, to, context));
        }
        Ok(nullable(
            input.nullable,
            input.data_type,
            to,
            form == CastForm::Try,
        ))
    }

    fn case(&self, branches: &Branches<'_>, mode: &Mode) -> Result<DataType, Error> {
        let ansi = ansi_of(mode);
        let first = branches.values.first().cloned().unwrap_or(DataType::Null);
        if branches
            .values
            .iter()
            .all(|t| t.equals_ignore_nullability(&first))
        {
            return wider_common(branches.values, Width::Wider, ansi).ok_or_else(|| {
                error(
                    Condition::DatatypeMismatchDataDiffTypes,
                    &[
                        ("functionName", "`casewhen`".to_string()),
                        ("dataType", type_list(branches.values)),
                        ("sqlExpr", quoted(branches.sql)),
                    ],
                )
            });
        }
        wider_common(branches.values, Width::Wider, ansi).ok_or_else(|| {
            error(
                Condition::DatatypeMismatchDataDiffTypes,
                &[
                    ("functionName", "`casewhen`".to_string()),
                    ("dataType", type_list(branches.values)),
                    ("sqlExpr", quoted(branches.sql)),
                ],
            )
        })
    }

    fn element(
        &self,
        container: &Operand<'_>,
        key: &Operand<'_>,
        mode: &Mode,
    ) -> Result<Option<DataType>, Error> {
        let expect = match container.data_type {
            DataType::Map { key, .. } => Expect::Exact(key.as_ref().clone()),
            DataType::Array { .. } => Expect::Integral,
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::String(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => return Ok(None),
        };
        if expect.accepts(key.data_type) {
            return Ok(None);
        }
        let converted = match expect {
            Expect::Integral if matches!(key.data_type, DataType::Null) => Some(DataType::Integer),
            Expect::Integral => None,
            Expect::Any
            | Expect::Exact(_)
            | Expect::String
            | Expect::Numeric
            | Expect::Fractional
            | Expect::Decimal
            | Expect::Array
            | Expect::Map
            | Expect::Struct
            | Expect::YearMonthInterval
            | Expect::DayTimeInterval
            | Expect::AnyTimestamp
            | Expect::Time
            | Expect::Geometry
            | Expect::Geography
            | Expect::NumericOrAnsiInterval
            | Expect::OneOf(_) => implicit_type(key.data_type, &expect, ansi_of(mode)),
        };
        converted.map(Some).ok_or_else(|| {
            error(
                Condition::DatatypeMismatchUnexpectedInputType,
                &[
                    ("sqlExpr", quoted(container.sql)),
                    ("paramIndex", "second".to_string()),
                    ("inputSql", quoted(key.sql)),
                    ("inputType", quoted_type(&key.data_type.sql())),
                    ("requiredType", expect.required_text()),
                ],
            )
        })
    }

    fn may_be_null(&self, from: &DataType, to: &DataType, _mode: &Mode) -> bool {
        force_nullable(from, to)
    }

    fn chained(
        &self,
        function: &FunctionId,
        types: &[DataType],
        mode: &Mode,
    ) -> Vec<Option<DataType>> {
        if !matches!(function.origin(), Origin::Builtin) {
            return vec![None; types.len()];
        }
        crate::operators::chained(function.name(), types, ansi_of(mode))
    }

    fn fails(&self, function: &FunctionId, types: &[DataType], _mode: &Mode) -> Option<bool> {
        if !matches!(function.origin(), Origin::Builtin) {
            return None;
        }
        crate::operators::fails(function.name(), types)
    }

    fn spelled(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<String> {
        if !matches!(function.origin(), Origin::Builtin) {
            return None;
        }
        if let Some(row) = crate::output::SPELLINGS
            .iter()
            .find(|row| row.function == function.name() && row.arity == types.len())
        {
            return Some(row.template.to_string());
        }
        crate::operators::spelled(function.name(), types, ansi_of(mode))
    }

    fn collate(&self, input: &Operand<'_>, collation: &str) -> Result<DataType, Error> {
        crate::collation::collate(input, collation)
    }

    fn collated(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error> {
        crate::collation::collated(site, strengths, types)
    }
}
