use repark_analyzer::{
    Branches, CastForm, Collating, CollationOrigin, Nanos, Operand, SetOperation, Shape, Strength,
    TypeRules, Unsupported,
};
use repark_error::stack::{Depth, descend};
use repark_error::{Condition, Error};
use repark_function_api::{
    Argument, Bound, Expect, FunctionId, Mode, Origin, Refusal, RuleInput, ordinal, quoted_type,
};
use repark_types::DataType;

use crate::casts::{Context, can_cast, force_nullable, nullable};
use crate::coercion::{SparkCoercion, ansi_of, implicit_type};
use crate::common::{Merge, Width, wider_common};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SparkTypes {
    pub case_sensitive: bool,
    pub time: bool,
}

impl SparkTypes {
    fn merge(self, mode: &Mode) -> Merge {
        Merge::new(ansi_of(mode), self.case_sensitive)
    }

    fn coercion(self) -> SparkCoercion {
        SparkCoercion {
            case_sensitive: self.case_sensitive,
        }
    }
}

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

fn holds(data_type: &DataType, found: fn(&DataType) -> bool) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        if found(current) {
            return true;
        }
        match current {
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(key);
                pending.push(value);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
            }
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
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    false
}

fn geospatial(data_type: &DataType) -> bool {
    holds(data_type, |found| {
        matches!(found, DataType::Geometry(_) | DataType::Geography(_))
    })
}

#[must_use]
pub fn has_time(data_type: &DataType) -> bool {
    holds(data_type, |found| matches!(found, DataType::Time(_)))
}

fn time_refused() -> Error {
    error(Condition::UnsupportedTimeType, &[])
}

fn is_time_extract_field(field: &str) -> bool {
    matches!(
        field.to_uppercase().as_str(),
        "HOUR"
            | "H"
            | "HOURS"
            | "HR"
            | "HRS"
            | "MINUTE"
            | "M"
            | "MIN"
            | "MINS"
            | "MINUTES"
            | "SECOND"
            | "S"
            | "SEC"
            | "SECONDS"
            | "SECS"
    )
}

fn is_disabled_time_call(function: &FunctionId, arguments: &[Argument], mode: &Mode) -> bool {
    if !matches!(function.origin(), Origin::Builtin) {
        return false;
    }
    match function.name() {
        "to_time" | "try_to_time" | "make_time" | "time_diff" | "time_trunc" => true,
        "hour" | "minute" | "second" => arguments
            .first()
            .is_some_and(|arg| matches!(arg.data_type, DataType::Time(_))),
        "extract" | "date_part" | "datepart" => matches!(
            arguments,
            [field, source]
                if matches!(source.data_type, DataType::Time(_))
                    && matches!(
                        field.value.as_ref(),
                        Some(repark_types::Scalar::String(text, _)) if is_time_extract_field(text)
                    )
        ),
        "+" | "-" => {
            crate::operators::is_time_arithmetic(function.name(), arguments, ansi_of(mode))
        }
        "try_add" => crate::operators::is_time_arithmetic("+", arguments, ansi_of(mode)),
        "try_subtract" => crate::operators::is_time_arithmetic("-", arguments, ansi_of(mode)),
        _ => false,
    }
}

fn is_time_null_call(function: &FunctionId, arguments: &[Argument]) -> bool {
    matches!(function.origin(), Origin::Builtin)
        && matches!(
            function.name(),
            "make_timestamp"
                | "try_make_timestamp"
                | "make_timestamp_ltz"
                | "try_make_timestamp_ltz"
                | "make_timestamp_ntz"
                | "try_make_timestamp_ntz"
        )
        && matches!(
            arguments,
            [_, time] | [_, time, _] if matches!(time.data_type, DataType::Null)
        )
}

fn type_list(types: &[DataType]) -> String {
    let quoted: Vec<String> = types.iter().map(|t| quoted_type(&t.sql())).collect();
    format!("[{}]", quoted.join(", "))
}

fn written_type(written: &DataType) -> DataType {
    written_at(written, Depth::START)
}

fn written_at(written: &DataType, depth: Depth) -> DataType {
    let inner = |data_type: &DataType| descend(depth, |next| written_at(data_type, next));
    match written {
        DataType::Char(_) | DataType::Varchar(_) => DataType::string(),
        DataType::Array {
            element,
            contains_null,
        } => DataType::array(inner(element), *contains_null),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => DataType::map(inner(key), inner(value), *value_contains_null),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    repark_types::Field::new(
                        field.name(),
                        inner(field.data_type()),
                        field.nullable(),
                    )
                    .with_metadata_of(field)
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
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => written.clone(),
    }
}

fn condition_refusal(branches: &Branches<'_>) -> Option<Error> {
    let (at, found) = branches
        .conditions
        .iter()
        .enumerate()
        .find(|(_, found)| !matches!(found, DataType::Boolean))?;
    let text = branches.condition_sql.get(at).cloned().unwrap_or_default();
    Some(error(
        Condition::DatatypeMismatchUnexpectedInputType,
        &[
            ("inputSql", quoted(&text)),
            ("inputType", quoted_type(&found.sql())),
            ("paramIndex", ordinal(at)),
            ("requiredType", quoted_type("BOOLEAN")),
            ("sqlExpr", quoted(branches.sql)),
        ],
    ))
}

impl TypeRules for SparkTypes {
    fn written(&self, written: &DataType) -> Result<DataType, Error> {
        if !self.time && has_time(written) {
            return Err(time_refused());
        }
        Ok(written_type(written))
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
        if !self.time && has_time(to) {
            return Err(time_refused());
        }
        if let Some(answer) = crate::nanos::cast(input, to, form) {
            return answer;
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
        match crate::collation::indeterminate(branches.values, self.merge(mode)) {
            Some(true) => {
                if let Some(refused) = condition_refusal(branches) {
                    return Err(refused);
                }
            }
            Some(false) => {
                let printed: Vec<String> = branches
                    .values
                    .iter()
                    .map(|value| quoted_type(&crate::collation::indeterminate_sql(value)))
                    .collect();
                return Err(error(
                    Condition::DatatypeMismatchDataDiffTypes,
                    &[
                        ("functionName", "`casewhen`".to_string()),
                        ("dataType", format!("[{}]", printed.join(", "))),
                        ("sqlExpr", quoted(branches.sql)),
                    ],
                ));
            }
            None => {}
        }
        let common =
            wider_common(branches.values, Width::Wider, self.merge(mode)).ok_or_else(|| {
                error(
                    Condition::DatatypeMismatchDataDiffTypes,
                    &[
                        ("functionName", "`casewhen`".to_string()),
                        ("dataType", type_list(branches.values)),
                        ("sqlExpr", quoted(branches.sql)),
                    ],
                )
            })?;
        match condition_refusal(branches) {
            Some(refused) => Err(refused),
            None => Ok(common),
        }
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
            | DataType::TimestampNs
            | DataType::TimestampTzNs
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
        arguments: &[Argument],
        mode: &Mode,
    ) -> Vec<Option<DataType>> {
        if !matches!(function.origin(), Origin::Builtin) {
            return vec![None; arguments.len()];
        }
        let coercion = self.coercion();
        crate::operators::chained(function.name(), arguments, ansi_of(mode), &coercion, mode)
    }

    fn fails(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<bool> {
        if !matches!(function.origin(), Origin::Builtin) {
            return None;
        }
        crate::operators::fails(function.name(), types, ansi_of(mode))
    }

    fn try_temporal(
        &self,
        function: &FunctionId,
        input: &RuleInput<'_>,
    ) -> Option<Result<Bound, Refusal>> {
        if !matches!(function.origin(), Origin::Builtin) {
            return None;
        }
        crate::operators::try_temporal(function.name(), input)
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

    fn inline_column(
        &self,
        types: &[DataType],
        name: &str,
        _mode: &Mode,
    ) -> Result<DataType, Error> {
        let (width, refusal) = crate::relations::SPARK_RELATIONS.inline_common.rule;
        wider_common(types, width, Merge::new(false, self.case_sensitive)).ok_or_else(|| {
            crate::relations::spark_error(refusal, &[("colName", format!("`{name}`"))])
        })
    }

    fn set_column(
        &self,
        operation: SetOperation,
        position: usize,
        types: &[DataType],
        mode: &Mode,
    ) -> Result<DataType, Error> {
        let (width, refusal) = crate::relations::SPARK_RELATIONS.set_common.rule;
        let common = wider_common(types, width, self.merge(mode)).ok_or_else(|| {
            let hint = if ansi_of(mode)
                && wider_common(types, width, Merge::new(false, self.case_sensitive)).is_some()
            {
                crate::relations::ANSI_OFF_HINT
            } else {
                ""
            };
            let printed = |at: usize| {
                types
                    .get(at)
                    .map_or_else(String::new, |found| quoted_type(&found.sql()))
            };
            crate::relations::spark_error(
                refusal,
                &[
                    (
                        "operator",
                        crate::relations::operator_name(operation).to_string(),
                    ),
                    ("columnOrdinalNumber", ordinal(position)),
                    ("tableOrdinalNumber", "second".to_string()),
                    ("dataType1", printed(1)),
                    ("dataType2", printed(0)),
                    ("hint", hint.to_string()),
                ],
            )
        })?;
        Ok(common)
    }

    fn set_merged(&self, operation: SetOperation, left: &DataType, right: &DataType) -> DataType {
        crate::relations::merged(operation, left, right)
    }

    fn set_resolved(&self, operation: SetOperation, types: &[DataType]) -> bool {
        let Some((first, rest)) = types.split_first() else {
            return true;
        };
        let positional =
            crate::relations::matched(operation) == crate::relations::SetMatch::Position;
        rest.iter().all(|other| {
            if positional {
                first.equals_structurally(other, true)
            } else {
                first.same_type(other, self.case_sensitive)
            }
        })
    }

    fn set_output(
        &self,
        operation: SetOperation,
        names: &[String],
        types: &[DataType],
    ) -> Result<(), Error> {
        if operation.operator == repark_analyzer::SetOperator::Union && !operation.distinct {
            return Ok(());
        }
        for (ban, condition) in crate::relations::SPARK_RELATIONS.set_distinct.rule {
            let banned = names
                .iter()
                .zip(types)
                .find(|(_, found)| crate::relations::holds(found, *ban));
            if let Some((name, data_type)) = banned {
                return Err(crate::relations::spark_error(
                    condition,
                    &[
                        ("colName", format!("`{name}`")),
                        ("dataType", quoted_type(&data_type.sql())),
                    ],
                ));
            }
        }
        Ok(())
    }

    fn collated(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error> {
        crate::collation::collated(site, strengths, types)
    }

    fn implicit_cast(&self, to: &DataType) -> Result<(), Error> {
        if !self.time && has_time(to) {
            return Err(time_refused());
        }
        Ok(())
    }

    fn check_call(
        &self,
        function: &FunctionId,
        arguments: &[Argument],
        mode: &Mode,
    ) -> Result<(), Error> {
        if !self.time && is_disabled_time_call(function, arguments, mode) {
            return Err(time_refused());
        }
        if !self.time && is_time_null_call(function, arguments) {
            return Err(crate::relations::not_yet(
                &Unsupported::TimeExpressionDisabled,
            ));
        }
        Ok(())
    }

    fn allow_cast(&self, to: &DataType) -> bool {
        self.time || !has_time(to)
    }

    fn allow_call(&self, function: &FunctionId, arguments: &[Argument], mode: &Mode) -> bool {
        self.time || !is_disabled_time_call(function, arguments, mode)
    }

    fn nanos(&self, site: &Nanos<'_>) -> Option<&'static str> {
        crate::nanos::refused(site)
    }

    fn nanos_name(&self, shape: &Shape) -> Option<&'static str> {
        crate::nanos::unnamed(shape)
    }

    fn collated_origins(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        origins: &[Option<CollationOrigin>],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error> {
        crate::collation::collated_with_origins(site, strengths, origins, types)
    }
}

#[cfg(test)]
mod tests;
