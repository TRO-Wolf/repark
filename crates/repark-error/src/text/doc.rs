const WIDTH: usize = 100;

enum Doc {
    Atom {
        text: String,
        width: usize,
    },
    Group {
        open: char,
        items: Vec<Doc>,
        close: char,
        width: usize,
    },
}

impl Doc {
    fn width(&self) -> usize {
        match self {
            Doc::Atom { width, .. } | Doc::Group { width, .. } => *width,
        }
    }

    fn is_label(&self) -> bool {
        matches!(self, Doc::Atom { text, .. } if text.starts_with(':'))
    }
}

impl Drop for Doc {
    fn drop(&mut self) {
        let Doc::Group { items, .. } = self else {
            return;
        };
        let mut pending = std::mem::take(items);
        while let Some(mut doc) = pending.pop() {
            if let Doc::Group { items, .. } = &mut doc {
                pending.append(items);
            }
        }
    }
}

fn radix_16(mut value: u32) -> String {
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

#[derive(Default)]
pub struct Writer {
    stack: Vec<(char, Vec<Doc>, char)>,
    done: Vec<Doc>,
    limit: Option<usize>,
    cut: bool,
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

    fn opened(&mut self) {
        if self.limit.is_some_and(|limit| self.stack.len() > limit) {
            self.cut = true;
        }
    }

    fn push(&mut self, doc: Doc) {
        match self.stack.last_mut() {
            Some((_, items, _)) => items.push(doc),
            None => self.done.push(doc),
        }
    }

    pub fn atom(&mut self, atom: impl Into<String>) {
        let text = atom.into();
        let width = text.chars().count();
        self.push(Doc::Atom { text, width });
    }

    pub fn string(&mut self, value: &str) {
        self.atom(quote(value));
    }

    pub fn open(&mut self, tag: &str) {
        let head = Doc::Atom {
            text: tag.to_string(),
            width: tag.chars().count(),
        };
        self.stack.push(('(', vec![head], ')'));
        self.opened();
    }

    pub fn open_list(&mut self) {
        self.stack.push(('[', Vec::new(), ']'));
        self.opened();
    }

    pub fn close(&mut self) {
        if let Some((open, items, close)) = self.stack.pop() {
            let gaps = 2 + items.len().saturating_sub(1);
            let width = items
                .iter()
                .map(Doc::width)
                .fold(gaps, usize::saturating_add);
            self.push(Doc::Group {
                open,
                items,
                close,
                width,
            });
        }
    }

    pub fn field(&mut self, name: &str) {
        self.atom(format!(":{name}"));
    }

    #[must_use]
    pub fn finish(mut self) -> String {
        while !self.stack.is_empty() {
            self.close();
        }
        let mut out = String::new();
        for (index, doc) in self.done.iter().enumerate() {
            if index > 0 {
                out.push('\n');
            }
            render(doc, &mut out);
        }
        out.push('\n');
        out
    }
}

enum Task<'a> {
    Fit(&'a Doc),
    Flat(&'a Doc),
    Char(char),
    Line(usize),
}

fn broken(open: char, items: &[Doc], close: char, indent: usize) -> Vec<Task<'_>> {
    let mut tasks = vec![Task::Char(open)];
    let mut rest = items;
    if open == '(' {
        while let Some((item, tail)) = rest.split_first() {
            if item.is_label() {
                break;
            }
            if rest.len() < items.len() {
                tasks.push(Task::Char(' '));
            }
            tasks.push(Task::Fit(item));
            rest = tail;
        }
    }
    let mut first = open != '(';
    while let Some((item, tail)) = rest.split_first() {
        if !first {
            tasks.push(Task::Line(indent));
        }
        first = false;
        tasks.push(Task::Fit(item));
        rest = tail;
        if item.is_label()
            && let Some((value, tail)) = rest.split_first()
        {
            tasks.push(Task::Char(' '));
            tasks.push(Task::Fit(value));
            rest = tail;
        }
    }
    tasks.push(Task::Char(close));
    tasks
}

fn render(doc: &Doc, out: &mut String) {
    let mut column = 0usize;
    let mut indent = 0usize;
    let mut tasks = vec![Task::Fit(doc)];
    while let Some(task) = tasks.pop() {
        match task {
            Task::Char(character) => {
                out.push(character);
                column = column.saturating_add(1);
            }
            Task::Line(depth) => {
                out.push('\n');
                out.extend(std::iter::repeat_n(' ', depth));
                column = depth;
                indent = depth;
            }
            Task::Flat(Doc::Atom { text, width }) => {
                out.push_str(text);
                column = column.saturating_add(*width);
            }
            Task::Flat(Doc::Group {
                open, items, close, ..
            }) => {
                tasks.push(Task::Char(*close));
                for (index, item) in items.iter().enumerate().rev() {
                    tasks.push(Task::Flat(item));
                    if index > 0 {
                        tasks.push(Task::Char(' '));
                    }
                }
                tasks.push(Task::Char(*open));
            }
            Task::Fit(doc) if column.saturating_add(doc.width()) <= WIDTH => {
                tasks.push(Task::Flat(doc));
            }
            Task::Fit(doc @ Doc::Atom { .. }) => tasks.push(Task::Flat(doc)),
            Task::Fit(Doc::Group {
                open, items, close, ..
            }) => {
                tasks.extend(broken(*open, items, *close, indent + 2).into_iter().rev());
            }
        }
    }
}
