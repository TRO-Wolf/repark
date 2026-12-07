use std::sync::Arc;

use crate::condition::Condition;
use crate::context::{Fragment, Position, QueryContext, Span, SqlObject};
use crate::error::Error;
use crate::text::{escape, unescape};

pub(crate) const ERROR_TEXT_HEADER: &str = "repark-error 1";
pub(crate) const MAX_CAUSE_DEPTH: usize = 64;

#[derive(Default)]
struct Frame {
    condition: Option<Condition>,
    parameters: Vec<(String, String)>,
    span: Option<Span>,
    position: Option<(usize, usize)>,
    object: Option<SqlObject>,
    text: Option<String>,
}

impl Error {
    #[must_use]
    pub fn to_text(&self) -> String {
        let mut lines = vec![ERROR_TEXT_HEADER.to_string()];
        let mut next = Some(self);
        while let Some(error) = next {
            lines.push(format!("condition\t{}", error.condition().name()));
            for (name, value) in error.parameters() {
                lines.push(format!("parameter\t{}\t{}", escape(name), escape(value)));
            }
            match error.context() {
                Some(QueryContext::Fragment(fragment)) => {
                    let span = fragment.span;
                    lines.push(format!(
                        "fragment\t{}\t{}\t{}\t{}",
                        span.start, span.stop, span.line, span.column
                    ));
                    if let Some(object) = &fragment.object {
                        lines.push(format!(
                            "object\t{}\t{}",
                            escape(&object.kind),
                            escape(&object.name)
                        ));
                    }
                    lines.push(format!("text\t{}", escape(&fragment.text)));
                }
                Some(QueryContext::Position(position)) => {
                    lines.push(format!("position\t{}\t{}", position.line, position.column));
                    lines.push(format!("text\t{}", escape(&position.text)));
                }
                Some(QueryContext::Command(text)) => {
                    lines.push(format!("text\t{}", escape(text)));
                }
                None => {}
            }
            next = error.cause();
        }
        lines.push(String::new());
        lines.join("\n")
    }

    pub fn from_text(text: &str) -> Result<Error, Error> {
        let mut lines = text.lines();
        if lines.next() != Some(ERROR_TEXT_HEADER) {
            return Err(Error::internal("error text does not start with its header"));
        }
        let mut frames: Vec<Frame> = Vec::new();
        for line in lines {
            let fields: Vec<&str> = line.split('\t').collect();
            if let ["condition", name] = fields.as_slice() {
                if frames.len() == MAX_CAUSE_DEPTH {
                    return Err(Error::internal("error text nests causes too deeply"));
                }
                let condition = Condition::from_name(name)
                    .ok_or_else(|| Error::internal(format!("unknown condition {name}")))?;
                frames.push(Frame {
                    condition: Some(condition),
                    ..Frame::default()
                });
                continue;
            }
            let frame = frames
                .last_mut()
                .ok_or_else(|| Error::internal("error text has a field before its condition"))?;
            read_field(frame, &fields)?;
        }
        let mut built: Option<Error> = None;
        while let Some(frame) = frames.pop() {
            let mut error = build(frame)?;
            if let Some(cause) = built.take() {
                error = error.with_cause(cause);
            }
            built = Some(error);
        }
        built.ok_or_else(|| Error::internal("error text holds no condition"))
    }
}

fn read_field(frame: &mut Frame, fields: &[&str]) -> Result<(), Error> {
    match fields {
        ["parameter", name, value] => {
            frame.parameters.push((field(name)?, field(value)?));
        }
        ["fragment", start, stop, line, column] if frame.span.is_none() => {
            frame.span = Some(Span {
                start: number(start)?,
                stop: number(stop)?,
                line: number(line)?,
                column: number(column)?,
            });
        }
        ["object", kind, name] if frame.object.is_none() => {
            frame.object = Some(SqlObject {
                kind: field(kind)?,
                name: field(name)?,
            });
        }
        ["position", line, column] if frame.position.is_none() => {
            frame.position = Some((number(line)?, number(column)?));
        }
        ["text", value] if frame.text.is_none() => {
            frame.text = Some(field(value)?);
        }
        _ => {
            return Err(Error::internal(format!(
                "malformed error text line: {}",
                fields.join("\t")
            )));
        }
    }
    Ok(())
}

fn build(frame: Frame) -> Result<Error, Error> {
    let condition = frame
        .condition
        .ok_or_else(|| Error::internal("error text frame has no condition"))?;
    let parameters = frame
        .parameters
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()));
    let error = Error::new(condition, parameters)?;
    let context = match (frame.span, frame.position, frame.object, frame.text) {
        (Some(span), None, object, Some(text)) => Some(QueryContext::Fragment(Fragment {
            object,
            text: Arc::from(text),
            span,
        })),
        (None, Some((line, column)), None, Some(text)) => Some(QueryContext::Position(Position {
            text: Arc::from(text),
            line,
            column,
        })),
        (None, None, None, Some(text)) => Some(QueryContext::Command(Arc::from(text))),
        (None, None, None, None) => None,
        _ => {
            return Err(Error::internal(
                "error text has an incomplete query context",
            ));
        }
    };
    Ok(match context {
        Some(context) => error.with_context(context),
        None => error,
    })
}

fn field(escaped: &str) -> Result<String, Error> {
    unescape(escaped).ok_or_else(|| Error::internal("error text has a malformed escape"))
}

fn number(digits: &str) -> Result<usize, Error> {
    digits
        .parse()
        .map_err(|_| Error::internal(format!("error text has a bad number {digits}")))
}

#[cfg(test)]
mod tests;
