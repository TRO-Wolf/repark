use repark_error::{Condition, Error};

use super::lines::{Cursor, pair};
use crate::failure::KitError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Context {
    Fragment {
        start: i64,
        stop: i64,
        line: usize,
        column: usize,
    },
    Position {
        line: usize,
        column: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SparkError {
    python: String,
    java: Option<String>,
    condition: Option<String>,
    sql_state: Option<String>,
    template: Option<String>,
    parameters: Vec<(String, String)>,
    context: Option<Context>,
    object: Option<(String, String)>,
    fragment: Option<String>,
    summary: Option<String>,
    message: String,
    shown: String,
}

fn number<T: std::str::FromStr>(cursor: &Cursor<'_>, text: &str) -> Result<T, KitError> {
    text.parse::<T>()
        .map_err(|_| cursor.error(format!("expected a number, found {text:?}")))
}

fn parse_context(cursor: &mut Cursor<'_>) -> Result<Option<Context>, KitError> {
    let Some(fields) = cursor.maybe_any("context") else {
        return Ok(None);
    };
    match fields {
        [kind, start, stop, line, column] if kind == "fragment" => Ok(Some(Context::Fragment {
            start: number(cursor, start)?,
            stop: number(cursor, stop)?,
            line: number(cursor, line)?,
            column: number(cursor, column)?,
        })),
        [kind, line, column] if kind == "position" => Ok(Some(Context::Position {
            line: number(cursor, line)?,
            column: number(cursor, column)?,
        })),
        _ => Err(cursor.error(format!("a bad context line {fields:?}"))),
    }
}

impl SparkError {
    pub(super) fn parse(cursor: &mut Cursor<'_>) -> Result<Self, KitError> {
        let python = cursor.text("python")?;
        let java = cursor.maybe_text("java")?;
        let condition = cursor.maybe_text("condition")?;
        let sql_state = cursor.maybe_text("sqlstate")?;
        let template = cursor.maybe_text("template")?;
        let parameters = cursor.many("parameter", 2)?.into_iter().map(pair).collect();
        let context = parse_context(cursor)?;
        let object = cursor.maybe("object", 2)?.map(pair);
        let fragment = cursor.maybe_text("fragment")?;
        let summary = cursor.maybe_text("summary")?;
        let message = cursor.text("message")?;
        let shown = cursor.text("shown")?;
        Ok(Self {
            python,
            java,
            condition,
            sql_state,
            template,
            parameters,
            context,
            object,
            fragment,
            summary,
            message,
            shown,
        })
    }

    #[must_use]
    pub fn condition_name(&self) -> Option<&str> {
        self.condition.as_deref()
    }

    #[must_use]
    pub fn condition(&self) -> Option<Condition> {
        self.condition.as_deref().and_then(Condition::from_name)
    }

    #[must_use]
    pub fn sql_state(&self) -> Option<&str> {
        self.sql_state.as_deref()
    }

    #[must_use]
    pub fn parameters(&self) -> &[(String, String)] {
        &self.parameters
    }

    #[must_use]
    pub fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    #[must_use]
    pub fn context(&self) -> Option<Context> {
        self.context
    }

    #[must_use]
    pub fn object(&self) -> Option<(&str, &str)> {
        self.object
            .as_ref()
            .map(|(kind, name)| (kind.as_str(), name.as_str()))
    }

    #[must_use]
    pub fn fragment(&self) -> Option<&str> {
        self.fragment.as_deref()
    }

    #[must_use]
    pub fn summary(&self) -> Option<&str> {
        self.summary.as_deref()
    }

    #[must_use]
    pub fn template(&self) -> Option<&str> {
        self.template.as_deref()
    }

    #[must_use]
    pub fn python_class(&self) -> &str {
        &self.python
    }

    #[must_use]
    pub fn java_class(&self) -> Option<&str> {
        self.java.as_deref()
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    #[must_use]
    pub fn shown(&self) -> &str {
        &self.shown
    }

    pub fn engine_error(&self) -> Result<Error, KitError> {
        let name = self.condition.as_deref().unwrap_or("none");
        let condition = self.condition().ok_or_else(|| {
            KitError::new(format!(
                "Spark's condition {name} is not in repark-error's table"
            ))
        })?;
        Error::new(
            condition,
            self.parameters
                .iter()
                .map(|(key, value)| (key.as_str(), value.clone())),
        )
        .map_err(|e| KitError::new(format!("Spark's parameters do not fit {name}: {e:?}")))
    }
}
