use super::read::MAX_TEXT_BYTES;
use crate::error::Error;

const WIDTH: usize = 100;
const MAX_INDENT: usize = 64;
const KIND: u32 = 3 << 30;
const ATOM: u32 = 0;
const GROUP: u32 = 1 << 30;
const LIST: u32 = 2 << 30;
const CLOSE: u32 = 3 << 30;

pub(super) fn radix_16(mut value: u32) -> String {
    let mut digits = Vec::new();
    loop {
        digits.push(char::from_digit(value % 16, 16).unwrap_or('0'));
        value /= 16;
        if value == 0 {
            break;
        }
    }
    digits.iter().rev().collect()
}

fn quote(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for character in value.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            other if other.is_control() => {
                out.push_str("\\u{");
                out.push_str(&radix_16(u32::from(other)));
                out.push('}');
            }
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

pub(super) fn too_long(bytes: usize) -> Error {
    Error::internal(format!(
        "stored text, line 1, column 1: a text of {bytes} bytes is longer than the limit of {MAX_TEXT_BYTES} bytes"
    ))
}

#[derive(Default)]
pub struct Writer {
    tokens: Vec<u32>,
    atoms: String,
    groups: usize,
    open: usize,
    floor: usize,
    limit: Option<usize>,
    cut: bool,
    over: Option<usize>,
}

impl Writer {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) fn bounded(limit: usize) -> Self {
        Self {
            limit: Some(limit),
            ..Self::default()
        }
    }

    #[must_use]
    pub fn is_cut(&self) -> bool {
        self.cut
    }

    #[must_use]
    pub fn is_over(&self) -> bool {
        self.over.is_some()
    }

    pub fn reserve(&mut self, bytes: usize) {
        let floor = self.floor.saturating_add(bytes);
        if floor > MAX_TEXT_BYTES && self.over.is_none() {
            self.over = Some(floor);
            self.tokens = Vec::new();
            self.atoms = String::new();
        }
    }

    fn token(&mut self, token: u32, bytes: usize) {
        self.reserve(bytes);
        if self.over.is_none() {
            self.floor += bytes;
            self.tokens.push(token);
        }
    }

    fn push_atom(&mut self, text: &str) {
        let length = u32::try_from(text.len()).unwrap_or(u32::MAX) & !KIND;
        self.token(ATOM | length, text.len());
        if self.over.is_none() {
            self.atoms.push_str(text);
        }
    }

    pub fn atom(&mut self, atom: impl Into<String>) {
        self.push_atom(&atom.into());
    }

    pub fn string(&mut self, value: &str) {
        self.push_atom(&quote(value));
    }

    fn opened(&mut self, token: u32) {
        self.token(token, 2);
        self.groups += 1;
        self.open += 1;
        if self.limit.is_some_and(|limit| self.open > limit) {
            self.cut = true;
        }
    }

    pub fn open(&mut self, tag: &str) {
        self.opened(GROUP);
        self.push_atom(tag);
    }

    pub fn open_list(&mut self) {
        self.opened(LIST);
    }

    pub fn close(&mut self) {
        if self.open > 0 {
            self.open -= 1;
            if self.over.is_none() {
                self.tokens.push(CLOSE);
            }
        }
    }

    pub fn field(&mut self, name: &str) {
        self.push_atom(&format!(":{name}"));
    }

    pub fn finish(mut self) -> Result<String, Error> {
        while self.open > 0 {
            self.close();
        }
        if let Some(bytes) = self.over {
            return Err(too_long(bytes));
        }
        let widths = self.widths();
        let mut count = 0usize;
        self.lay(&widths, &mut count);
        if count > MAX_TEXT_BYTES {
            return Err(too_long(count));
        }
        let mut out = String::with_capacity(count);
        self.lay(&widths, &mut out);
        Ok(out)
    }

    fn widths(&self) -> Vec<usize> {
        let mut widths = vec![0; self.groups];
        let mut stack: Vec<(usize, usize, usize)> = Vec::new();
        let mut next = 0;
        let mut at = 0;
        for &token in &self.tokens {
            let item = match token & KIND {
                ATOM => {
                    let end = at + (token & !KIND) as usize;
                    let width = self.atoms.get(at..end).map_or(0, |t| t.chars().count());
                    at = end;
                    width
                }
                CLOSE => {
                    let Some((index, items, sum)) = stack.pop() else {
                        continue;
                    };
                    let width = sum.saturating_add(2 + items.saturating_sub(1));
                    if let Some(slot) = widths.get_mut(index) {
                        *slot = width;
                    }
                    width
                }
                _ => {
                    stack.push((next, 0, 0));
                    next += 1;
                    continue;
                }
            };
            if let Some((_, items, sum)) = stack.last_mut() {
                *items += 1;
                *sum = sum.saturating_add(item);
            }
        }
        widths
    }

    fn lay(&self, widths: &[usize], out: &mut impl Sink) {
        let mut frames: Vec<Frame> = Vec::new();
        let mut column = 0usize;
        let mut docs = 0usize;
        let mut next = 0usize;
        let mut at = 0usize;
        for &token in &self.tokens {
            if token & KIND == CLOSE {
                if let Some(frame) = frames.pop() {
                    out.text(frame.close);
                    column += 1;
                }
                continue;
            }
            let atom = (token & KIND == ATOM).then(|| {
                let end = at + (token & !KIND) as usize;
                let text = self.atoms.get(at..end).unwrap_or_default();
                at = end;
                text
            });
            let label = atom.is_some_and(|text| text.starts_with(':'));
            let depth = if let Some(parent) = frames.last_mut() {
                let depth = parent.depth + 1;
                match parent.gap(label) {
                    Gap::None => {}
                    Gap::Space => {
                        out.text(" ");
                        column += 1;
                    }
                    Gap::Line => {
                        let spaces = (2 * depth).min(MAX_INDENT);
                        out.line(spaces);
                        column = spaces;
                    }
                }
                depth
            } else {
                if docs > 0 {
                    out.line(0);
                    column = 0;
                }
                docs += 1;
                0
            };
            if let Some(text) = atom {
                out.text(text);
                column += text.chars().count();
                continue;
            }
            let width = widths.get(next).copied().unwrap_or(0);
            next += 1;
            let flat = frames.last().is_some_and(|parent| parent.flat)
                || column.saturating_add(width) <= WIDTH;
            let list = token & KIND == LIST;
            frames.push(Frame {
                flat,
                close: if list { "]" } else { ")" },
                depth,
                items: 0,
                phase: if list { Phase::Labelled } else { Phase::Head },
            });
            out.text(if list { "[" } else { "(" });
            column += 1;
        }
        out.text("\n");
    }
}

enum Gap {
    None,
    Space,
    Line,
}

enum Phase {
    Head,
    Labelled,
    Value,
}

struct Frame {
    flat: bool,
    close: &'static str,
    depth: usize,
    items: usize,
    phase: Phase,
}

impl Frame {
    fn gap(&mut self, label: bool) -> Gap {
        let first = self.items == 0;
        self.items += 1;
        if self.flat {
            return if first { Gap::None } else { Gap::Space };
        }
        match self.phase {
            Phase::Value => {
                self.phase = Phase::Labelled;
                Gap::Space
            }
            Phase::Head if !label => {
                if first {
                    Gap::None
                } else {
                    Gap::Space
                }
            }
            Phase::Head | Phase::Labelled => {
                self.phase = if label { Phase::Value } else { Phase::Labelled };
                if first && self.close == "]" {
                    Gap::None
                } else {
                    Gap::Line
                }
            }
        }
    }
}

trait Sink {
    fn text(&mut self, text: &str);
    fn line(&mut self, spaces: usize);
}

impl Sink for usize {
    fn text(&mut self, text: &str) {
        *self = self.saturating_add(text.len());
    }

    fn line(&mut self, spaces: usize) {
        *self = self.saturating_add(1 + spaces);
    }
}

impl Sink for String {
    fn text(&mut self, text: &str) {
        self.push_str(text);
    }

    fn line(&mut self, spaces: usize) {
        self.push('\n');
        self.extend(std::iter::repeat_n(' ', spaces));
    }
}
