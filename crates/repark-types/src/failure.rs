use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Condition {
    ParseSyntaxError,
    ParseEmptyStatement,
    UnclosedBracketedComment,
    InvalidIdentifier,
    UnsupportedDatatype,
    DatatypeMissingSize,
    IncompleteArray,
    IncompleteMap,
    IncompleteStruct,
    DecimalPrecisionExceedsMaxPrecision,
    DecimalScaleExceedsPrecision,
    UnsupportedFromToInterval,
    UnsupportedTimePrecision,
    CollationInvalidName,
    InvalidSridValue,
    InvalidSchemaParseError,
    IntegerOutOfRange,
    NumericValueOutOfRange,
    ExceedLimitLength,
    ScalarOutOfRange,
    ScalarTypeMismatch,
}

impl Condition {
    #[must_use]
    pub fn spark_name(self) -> Option<&'static str> {
        match self {
            Self::ParseSyntaxError => Some("PARSE_SYNTAX_ERROR"),
            Self::ParseEmptyStatement => Some("PARSE_EMPTY_STATEMENT"),
            Self::UnclosedBracketedComment => Some("UNCLOSED_BRACKETED_COMMENT"),
            Self::InvalidIdentifier => Some("INVALID_IDENTIFIER"),
            Self::UnsupportedDatatype => Some("UNSUPPORTED_DATATYPE"),
            Self::DatatypeMissingSize => Some("DATATYPE_MISSING_SIZE"),
            Self::IncompleteArray => Some("INCOMPLETE_TYPE_DEFINITION.ARRAY"),
            Self::IncompleteMap => Some("INCOMPLETE_TYPE_DEFINITION.MAP"),
            Self::IncompleteStruct => Some("INCOMPLETE_TYPE_DEFINITION.STRUCT"),
            Self::DecimalPrecisionExceedsMaxPrecision => {
                Some("DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION")
            }
            Self::DecimalScaleExceedsPrecision => Some("_LEGACY_ERROR_TEMP_1228"),
            Self::UnsupportedFromToInterval => {
                Some("INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION")
            }
            Self::UnsupportedTimePrecision => Some("UNSUPPORTED_TIME_PRECISION"),
            Self::CollationInvalidName => Some("COLLATION_INVALID_NAME"),
            Self::InvalidSridValue => Some("ST_INVALID_SRID_VALUE"),
            Self::InvalidSchemaParseError => Some("INVALID_SCHEMA.PARSE_ERROR"),
            Self::NumericValueOutOfRange => Some("NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION"),
            Self::ExceedLimitLength => Some("EXCEED_LIMIT_LENGTH"),
            Self::IntegerOutOfRange | Self::ScalarOutOfRange | Self::ScalarTypeMismatch => None,
        }
    }

    #[must_use]
    pub fn repark_name(self) -> Option<&'static str> {
        match self {
            Self::IntegerOutOfRange => Some("REPARK_TYPE_INTEGER_OUT_OF_RANGE"),
            Self::ScalarOutOfRange => Some("REPARK_SCALAR_OUT_OF_RANGE"),
            Self::ScalarTypeMismatch => Some("REPARK_SCALAR_TYPE_MISMATCH"),
            Self::ParseSyntaxError
            | Self::ParseEmptyStatement
            | Self::UnclosedBracketedComment
            | Self::InvalidIdentifier
            | Self::UnsupportedDatatype
            | Self::DatatypeMissingSize
            | Self::IncompleteArray
            | Self::IncompleteMap
            | Self::IncompleteStruct
            | Self::DecimalPrecisionExceedsMaxPrecision
            | Self::DecimalScaleExceedsPrecision
            | Self::UnsupportedFromToInterval
            | Self::UnsupportedTimePrecision
            | Self::CollationInvalidName
            | Self::InvalidSridValue
            | Self::InvalidSchemaParseError
            | Self::NumericValueOutOfRange
            | Self::ExceedLimitLength => None,
        }
    }

    #[must_use]
    pub fn name(self) -> &'static str {
        self.spark_name()
            .or_else(|| self.repark_name())
            .unwrap_or("REPARK_UNNAMED")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeError {
    condition: Condition,
    parameters: Vec<(&'static str, String)>,
}

impl TypeError {
    #[must_use]
    pub fn new(condition: Condition) -> Self {
        Self {
            condition,
            parameters: Vec::new(),
        }
    }

    #[must_use]
    pub fn with(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.parameters.push((name, value.into()));
        self
    }

    #[must_use]
    pub fn condition(&self) -> Condition {
        self.condition
    }

    #[must_use]
    pub fn parameters(&self) -> &[(&'static str, String)] {
        &self.parameters
    }

    #[must_use]
    pub fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }
}

impl fmt::Display for TypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}]", self.condition.name())?;
        for (name, value) in &self.parameters {
            write!(f, " {name}={value}")?;
        }
        Ok(())
    }
}

impl std::error::Error for TypeError {}
