#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Piece<'a> {
    Text(&'a str),
    Parameter(&'a str),
}

pub(crate) fn pieces(line: &str) -> Vec<Piece<'_>> {
    let mut found = Vec::new();
    let mut text_start = 0;
    let mut search_from = 0;
    while let Some(offset) = line.get(search_from..).and_then(|rest| rest.find('<')) {
        let open = search_from + offset;
        let name_start = open + 1;
        let name_length = line.get(name_start..).map_or(0, |rest| {
            rest.bytes().take_while(|byte| is_name_byte(*byte)).count()
        });
        let close = name_start + name_length;
        let closed = line.as_bytes().get(close) == Some(&b'>');
        let name = line
            .get(name_start..close)
            .filter(|name| closed && !name.is_empty());
        match name {
            Some(name) => {
                if let Some(text) = line.get(text_start..open)
                    && !text.is_empty()
                {
                    found.push(Piece::Text(text));
                }
                found.push(Piece::Parameter(name));
                text_start = close + 1;
                search_from = close + 1;
            }
            None => search_from = name_start,
        }
    }
    if let Some(text) = line.get(text_start..)
        && !text.is_empty()
    {
        found.push(Piece::Text(text));
    }
    found
}

pub(crate) fn render(template: &str, value_of: impl Fn(&str) -> Option<String>) -> String {
    let mut text = String::new();
    for piece in pieces(template) {
        match piece {
            Piece::Text(literal) => text.push_str(literal),
            Piece::Parameter(name) => {
                let value = value_of(name).unwrap_or_else(|| format!("<{name}>"));
                text.push_str(&value);
            }
        }
    }
    text
}

fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'
}

#[cfg(test)]
mod tests;
