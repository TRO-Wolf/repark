use std::fmt;

use repark_error::Error;
use repark_error::text::{Reader, Text, Token, Writer, print_value, read_value};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanDifference {
    path: String,
    expected: String,
    found: String,
}

impl PlanDifference {
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    #[must_use]
    pub fn expected(&self) -> &str {
        &self.expected
    }

    #[must_use]
    pub fn found(&self) -> &str {
        &self.found
    }
}

impl fmt::Display for PlanDifference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let path = if self.path.is_empty() {
            "the root"
        } else {
            &self.path
        };
        write!(
            f,
            "the plans first differ at {path}: expected {}, found {}",
            self.expected, self.found
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Positions {
    Compared,
    Ignored,
}

pub(crate) struct Tokens(pub(crate) Vec<Token>);

impl Text for Tokens {
    fn write(&self, w: &mut Writer) {
        let mut items = self.0.iter();
        while let Some(token) = items.next() {
            match token {
                Token::Open => {
                    if let Some(Token::Atom(tag)) = items.next() {
                        w.open(tag);
                    }
                }
                Token::Close | Token::ListClose => w.close(),
                Token::ListOpen => w.open_list(),
                Token::Str(text) => w.string(text),
                Token::Atom(atom) => w.atom(atom.clone()),
            }
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let mut out = Vec::new();
        let mut depth = 0usize;
        while let Some(token) = r.peek().cloned() {
            r.expect(&token)?;
            match token {
                Token::Open | Token::ListOpen => depth += 1,
                Token::Close | Token::ListClose => depth = depth.saturating_sub(1),
                Token::Str(_) | Token::Atom(_) => {}
            }
            out.push(token);
            if depth == 0 {
                break;
            }
        }
        Ok(Self(out))
    }
}

enum Frame {
    Group { tag: String, field: Option<String> },
    List { started: usize },
}

fn is_span(atom: &str) -> bool {
    let Some(rest) = atom.strip_prefix('@') else {
        return false;
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let Some((range, place)) = rest.split_once('/') else {
        return false;
    };
    let (Some((start, stop)), Some((line, column))) =
        (range.split_once('-'), place.split_once(':'))
    else {
        return false;
    };
    [start, stop, line, column].into_iter().all(digits)
}

fn shown(token: Option<&Token>) -> String {
    match token {
        None => "the end of the plan".to_string(),
        Some(Token::Open) => "a node".to_string(),
        Some(Token::Close) => "the end of a node".to_string(),
        Some(Token::ListOpen) => "a list".to_string(),
        Some(Token::ListClose) => "the end of a list".to_string(),
        Some(Token::Str(text)) => format!("{text:?}"),
        Some(Token::Atom(atom)) => atom.clone(),
    }
}

fn path(frames: &[Frame]) -> String {
    let mut out = String::new();
    for frame in frames {
        match frame {
            Frame::Group { tag, field } => {
                if !out.is_empty() {
                    out.push('/');
                }
                out.push_str(tag);
                if let Some(field) = field {
                    out.push('.');
                    out.push_str(field);
                }
            }
            Frame::List { started } => {
                out.push('[');
                out.push_str(&started.saturating_sub(1).to_string());
                out.push(']');
            }
        }
    }
    out
}

fn tag_of(tokens: &[Token], at: usize) -> Option<&str> {
    match tokens.get(at + 1) {
        Some(Token::Atom(tag)) => Some(tag),
        Some(Token::Open | Token::Close | Token::ListOpen | Token::ListClose | Token::Str(_))
        | None => None,
    }
}

fn compare(
    expected: &[Token],
    found: &[Token],
    positions: Positions,
) -> Result<(), PlanDifference> {
    let mut frames: Vec<Frame> = Vec::new();
    let mut at = 0;
    let differ = |frames: &[Frame], left: String, right: String| PlanDifference {
        path: path(frames),
        expected: left,
        found: right,
    };
    while at < expected.len().max(found.len()) {
        let (Some(left), Some(right)) = (expected.get(at), found.get(at)) else {
            return Err(differ(
                &frames,
                shown(expected.get(at)),
                shown(found.get(at)),
            ));
        };
        if let (
            Some(Frame::List { started }),
            Token::Open | Token::ListOpen | Token::Str(_) | Token::Atom(_),
        ) = (frames.last_mut(), left)
        {
            *started += 1;
        }
        if left != right {
            return Err(differ(&frames, shown(Some(left)), shown(Some(right))));
        }
        match left {
            Token::Open => {
                let (Some(left_tag), Some(right_tag)) = (tag_of(expected, at), tag_of(found, at))
                else {
                    return Err(differ(
                        &frames,
                        shown(expected.get(at + 1)),
                        shown(found.get(at + 1)),
                    ));
                };
                if left_tag != right_tag {
                    return Err(differ(
                        &frames,
                        format!("kind {left_tag}"),
                        format!("kind {right_tag}"),
                    ));
                }
                frames.push(Frame::Group {
                    tag: left_tag.to_string(),
                    field: None,
                });
                at += 1;
                if let (Some(Token::Atom(left)), Some(Token::Atom(right))) =
                    (expected.get(at + 1), found.get(at + 1))
                    && positions == Positions::Ignored
                    && is_span(left)
                    && is_span(right)
                {
                    at += 1;
                }
            }
            Token::ListOpen => frames.push(Frame::List { started: 0 }),
            Token::Close | Token::ListClose => {
                frames.pop();
            }
            Token::Atom(atom) => {
                if let (Some(name), Some(Frame::Group { field, .. })) =
                    (atom.strip_prefix(':'), frames.last_mut())
                {
                    *field = Some(name.to_string());
                }
            }
            Token::Str(_) => {}
        }
        at += 1;
    }
    Ok(())
}

fn tokens(text: &str) -> Result<Vec<Token>, PlanDifference> {
    read_value::<Tokens>(text)
        .map(|tokens| tokens.0)
        .map_err(|e| PlanDifference {
            path: String::new(),
            expected: "a printed plan".to_string(),
            found: format!("text it cannot read: {}", e.message()),
        })
}

pub fn same_printed(expected: &str, found: &str) -> Result<(), PlanDifference> {
    compare(&tokens(expected)?, &tokens(found)?, Positions::Compared)
}

pub fn same_printed_ignoring_positions(expected: &str, found: &str) -> Result<(), PlanDifference> {
    compare(&tokens(expected)?, &tokens(found)?, Positions::Ignored)
}

fn printed<T: Text>(value: &T) -> Result<String, PlanDifference> {
    print_value(value).map_err(|e| PlanDifference {
        path: String::new(),
        expected: "a plan that prints".to_string(),
        found: format!("a plan it cannot print: {}", e.message()),
    })
}

pub fn same_plan<T: Text>(expected: &T, found: &T) -> Result<(), PlanDifference> {
    same_printed(&printed(expected)?, &printed(found)?)
}

pub fn same_plan_ignoring_positions<T: Text>(
    expected: &T,
    found: &T,
) -> Result<(), PlanDifference> {
    same_printed_ignoring_positions(&printed(expected)?, &printed(found)?)
}

#[cfg(test)]
mod tests;
