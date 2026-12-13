use std::fmt;

use crate::condition::{Condition, Family};
use crate::context::QueryContext;
use crate::template;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Error {
    condition: Condition,
    values: Vec<String>,
    context: Option<Box<QueryContext>>,
    cause: Option<Box<Error>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ParameterError {
    Missing { condition: Condition, name: String },
    Unknown { condition: Condition, name: String },
    Duplicate { condition: Condition, name: String },
}

impl Error {
    pub fn new<'a, V: Into<String>>(
        condition: Condition,
        parameters: impl IntoIterator<Item = (&'a str, V)>,
    ) -> Result<Error, ParameterError> {
        let names = condition.parameters();
        let mut values: Vec<Option<String>> = vec![None; names.len()];
        for (name, value) in parameters {
            let slot = names
                .iter()
                .position(|known| *known == name)
                .and_then(|index| values.get_mut(index))
                .ok_or_else(|| ParameterError::Unknown {
                    condition,
                    name: name.to_string(),
                })?;
            if slot.is_some() {
                return Err(ParameterError::Duplicate {
                    condition,
                    name: name.to_string(),
                });
            }
            *slot = Some(value.into());
        }
        let mut complete = Vec::with_capacity(values.len());
        for (name, value) in names.iter().zip(values) {
            let value = value.ok_or_else(|| ParameterError::Missing {
                condition,
                name: name.to_string(),
            })?;
            complete.push(value);
        }
        Ok(Error {
            condition,
            values: complete,
            context: None,
            cause: None,
        })
    }

    #[must_use]
    pub fn internal(message: impl Into<String>) -> Error {
        Error {
            condition: Condition::InternalError,
            values: vec![message.into()],
            context: None,
            cause: None,
        }
    }

    #[must_use]
    pub fn with_context(mut self, context: QueryContext) -> Error {
        self.context = Some(Box::new(context));
        self
    }

    #[must_use]
    pub fn with_cause(mut self, cause: Error) -> Error {
        self.cause = Some(Box::new(cause));
        self
    }

    #[must_use]
    pub fn condition(&self) -> Condition {
        self.condition
    }

    pub fn parameters(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.condition
            .parameters()
            .into_iter()
            .zip(self.values.iter().map(String::as_str))
    }

    #[must_use]
    pub fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters()
            .find(|(known, _)| *known == name)
            .map(|(_, value)| value)
    }

    #[must_use]
    pub fn context(&self) -> Option<&QueryContext> {
        self.context.as_deref()
    }

    #[must_use]
    pub fn cause(&self) -> Option<&Error> {
        self.cause.as_deref()
    }

    #[must_use]
    pub fn message(&self) -> String {
        let text = template::render(&self.condition.template(), |name| {
            self.parameter(name).map(str::to_string)
        });
        let name = self.condition.name();
        let prefix = if name.starts_with("_LEGACY_ERROR_") {
            String::new()
        } else {
            format!("[{name}] ")
        };
        let state = self
            .condition
            .sql_state()
            .map_or_else(String::new, |state| format!(" SQLSTATE: {state}"));
        format!("{prefix}{text}{state}")
    }

    #[must_use]
    pub fn summary(&self) -> Option<String> {
        match self.context() {
            Some(QueryContext::Fragment(fragment)) => Some(fragment.summary()),
            Some(QueryContext::Position(_) | QueryContext::Command(_)) | None => None,
        }
    }

    fn printed(&self) -> String {
        let message = self.message();
        match (self.condition.family(), self.context()) {
            (Family::Parse, Some(QueryContext::Fragment(fragment))) => {
                format!("\n{message}\n{}", fragment.summary())
            }
            (Family::Parse, Some(QueryContext::Position(position))) => {
                format!("\n{message}{}", position.block())
            }
            (Family::Parse, Some(QueryContext::Command(text))) => {
                format!("\n{message}\n== SQL ==\n{text}")
            }
            (Family::Parse, None) => format!("\n{message}"),
            (Family::Analysis, Some(QueryContext::Fragment(fragment))) => {
                format!(
                    "{message}; line {} pos {}",
                    fragment.span.line, fragment.span.column
                )
            }
            (Family::Analysis, Some(QueryContext::Position(position))) => {
                format!("{message}; line {} pos {}", position.line, position.column)
            }
            (
                Family::Arithmetic
                | Family::NumberFormat
                | Family::ArrayIndexOutOfBounds
                | Family::Runtime
                | Family::IllegalArgument
                | Family::NoSuchElement
                | Family::DateTime
                | Family::Spark
                | Family::Internal,
                Some(QueryContext::Fragment(fragment)),
            ) => match fragment.summary() {
                summary if summary.is_empty() => message,
                summary => format!("{message}\n{summary}"),
            },
            (Family::Analysis, Some(QueryContext::Command(_)) | None)
            | (
                Family::Arithmetic
                | Family::NumberFormat
                | Family::ArrayIndexOutOfBounds
                | Family::Runtime
                | Family::IllegalArgument
                | Family::NoSuchElement
                | Family::DateTime
                | Family::Spark
                | Family::Internal,
                Some(QueryContext::Position(_) | QueryContext::Command(_)) | None,
            ) => message,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.printed())
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

impl fmt::Display for ParameterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (problem, condition, name) = match self {
            ParameterError::Missing { condition, name } => ("missing", condition, name),
            ParameterError::Unknown { condition, name } => ("unknown", condition, name),
            ParameterError::Duplicate { condition, name } => ("duplicate", condition, name),
        };
        write!(
            formatter,
            "{problem} message parameter <{name}> for {}",
            condition.name()
        )
    }
}

impl std::error::Error for ParameterError {}

impl From<ParameterError> for Error {
    fn from(problem: ParameterError) -> Error {
        Error::internal(problem.to_string())
    }
}

#[cfg(test)]
mod tests;
