const WIDTH: usize = 100;

#[derive(Debug, Clone)]
pub(crate) enum Doc {
    Atom(String),
    Group {
        open: char,
        items: Vec<Doc>,
        close: char,
    },
}

fn is_label(doc: &Doc) -> bool {
    matches!(doc, Doc::Atom(atom) if atom.starts_with(':'))
}

fn flat(doc: &Doc, out: &mut String) {
    match doc {
        Doc::Atom(atom) => out.push_str(atom),
        Doc::Group { open, items, close } => {
            out.push(*open);
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(' ');
                }
                flat(item, out);
            }
            out.push(*close);
        }
    }
}

fn column(out: &str) -> usize {
    out.rfind('\n')
        .map_or(out.chars().count(), |at| out[at + 1..].chars().count())
}

fn line_indent(out: &str) -> usize {
    let line = out.rfind('\n').map_or(out, |at| &out[at + 1..]);
    line.chars()
        .take_while(|character| *character == ' ')
        .count()
}

fn newline(out: &mut String, indent: usize) {
    out.push('\n');
    out.extend(std::iter::repeat_n(' ', indent));
}

pub(crate) fn render(doc: &Doc, out: &mut String) {
    let start = column(out);
    let mut line = String::new();
    flat(doc, &mut line);
    if start + line.chars().count() <= WIDTH {
        out.push_str(&line);
        return;
    }
    let Doc::Group { open, items, close } = doc else {
        out.push_str(&line);
        return;
    };
    out.push(*open);
    let mut index = 0;
    let indent = line_indent(out) + 2;
    if *open == '(' {
        while index < items.len() && !is_label(&items[index]) {
            if index > 0 {
                out.push(' ');
            }
            render(&items[index], out);
            index += 1;
        }
    }
    let mut first = *open != '(';
    while index < items.len() {
        if !first {
            newline(out, indent);
        }
        first = false;
        if is_label(&items[index]) && index + 1 < items.len() {
            render(&items[index], out);
            out.push(' ');
            render(&items[index + 1], out);
            index += 2;
        } else {
            render(&items[index], out);
            index += 1;
        }
    }
    out.push(*close);
}
