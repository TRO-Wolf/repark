use std::sync::Arc;

const EXTRA_CONTEXT: i64 = 32;
const TRUNCATED: &str = "...";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Span {
    pub start: usize,
    pub stop: usize,
    pub line: usize,
    pub column: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SqlObject {
    pub kind: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Fragment {
    pub object: Option<SqlObject>,
    pub text: Arc<str>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Position {
    pub text: Arc<str>,
    pub line: usize,
    pub column: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum QueryContext {
    Fragment(Fragment),
    Position(Position),
    Command(Arc<str>),
}

impl Fragment {
    #[must_use]
    pub(crate) fn is_valid(&self) -> bool {
        self.span.start <= self.span.stop && self.span.stop < self.text.chars().count()
    }

    #[must_use]
    pub fn fragment(&self) -> String {
        if !self.is_valid() {
            return String::new();
        }
        self.text
            .chars()
            .skip(self.span.start)
            .take(self.span.stop - self.span.start + 1)
            .collect()
    }

    #[must_use]
    pub fn summary(&self) -> String {
        if !self.is_valid() {
            return String::new();
        }
        let chars: Vec<char> = self.text.chars().collect();
        let length = to_i64(chars.len());
        let start = to_i64(self.span.start);
        let stop = to_i64(self.span.stop).min(length - 1);
        let object = self
            .object
            .as_ref()
            .map(|object| format!(" of {} {}", object.kind, object.name))
            .unwrap_or_default();
        let mut summary = format!(
            "== SQL{object} (line {}, position {}) ==\n",
            self.span.line,
            self.span.column.saturating_add(1)
        );
        let mut line_start = start;
        while line_start >= 0
            && start - line_start <= EXTRA_CONTEXT
            && char_at(&chars, line_start) != Some('\n')
        {
            line_start -= 1;
        }
        let start_truncated = start - line_start > EXTRA_CONTEXT;
        let mut index = line_start;
        if start_truncated {
            index -= to_i64(TRUNCATED.len());
        }
        let mut line_stop = stop;
        while line_stop < length
            && line_stop - stop <= EXTRA_CONTEXT
            && char_at(&chars, line_stop) != Some('\n')
        {
            line_stop += 1;
        }
        let stop_truncated = line_stop - stop > EXTRA_CONTEXT;
        let mut shown = String::new();
        if start_truncated {
            shown.push_str(TRUNCATED);
        }
        shown.extend(chars_between(&chars, line_start + 1, line_stop));
        if stop_truncated {
            shown.push_str(TRUNCATED);
        }
        for line in java_split_lines(&shown) {
            summary.push_str(line);
            summary.push('\n');
            index += 1;
            for _ in line.chars() {
                if index < start {
                    summary.push(' ');
                } else if index <= stop {
                    summary.push('^');
                }
                index += 1;
            }
            summary.push('\n');
        }
        summary
    }
}

impl Position {
    #[must_use]
    pub(crate) fn block(&self) -> String {
        let lines = java_split_lines(&self.text);
        let mut block = format!(" (line {}, pos {})\n\n== SQL ==\n", self.line, self.column);
        let above = self.line.min(lines.len());
        for line in lines.iter().take(above) {
            block.push_str(line);
            block.push('\n');
        }
        block.push_str(&"-".repeat(self.column.min(self.text.chars().count())));
        block.push_str("^^^\n");
        for line in lines.iter().skip(above) {
            block.push_str(line);
            block.push('\n');
        }
        block
    }
}

fn to_i64(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn char_at(chars: &[char], index: i64) -> Option<char> {
    usize::try_from(index)
        .ok()
        .and_then(|index| chars.get(index))
        .copied()
}

fn chars_between(chars: &[char], from: i64, to: i64) -> impl Iterator<Item = char> + '_ {
    let from = usize::try_from(from).unwrap_or(0);
    let to = usize::try_from(to).unwrap_or(0);
    chars.iter().take(to).skip(from).copied()
}

pub(crate) fn java_split_lines(text: &str) -> Vec<&str> {
    if !text.contains('\n') {
        return vec![text];
    }
    let mut lines: Vec<&str> = text.split('\n').collect();
    while lines.last().is_some_and(|line| line.is_empty()) {
        lines.pop();
    }
    lines
}

#[cfg(test)]
mod tests;
