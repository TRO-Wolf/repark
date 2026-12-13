use super::generate::Gen;

const PIECES: [&str; 18] = [
    "(",
    ")",
    "[",
    "]",
    "\"",
    "\\",
    " ",
    ":",
    "-",
    "@",
    "#",
    "\n",
    "nan:",
    "\\u{",
    "0",
    "99999999999999999999",
    "(struct (field \"x\" int true",
    "(array int true) [",
];

pub(super) fn mutate(text: &str, g: &mut Gen) -> String {
    let chars: Vec<char> = text.chars().collect();
    let at = g.below(chars.len() + 1);
    let to = (at + g.below(24)).min(chars.len());
    let head: String = chars[..at].iter().collect();
    let span: String = chars[at..to].iter().collect();
    let tail: String = chars[to..].iter().collect();
    let piece = PIECES[g.below(PIECES.len())];
    match g.below(7) {
        0 => format!("{head}{tail}"),
        1 => format!("{head}{piece}{span}{tail}"),
        2 => format!("{head}{piece}{tail}"),
        3 => format!("{head}{span}{span}{tail}"),
        4 => head,
        5 => {
            let digits: String = span
                .chars()
                .map(|c| if c.is_ascii_digit() { '9' } else { c })
                .collect();
            format!("{head}-{digits}{tail}")
        }
        _ => {
            let open = if g.below(2) == 0 { "(" } else { "[" };
            format!("{head}{}{span}{tail}", open.repeat(1 + g.below(64)))
        }
    }
}
