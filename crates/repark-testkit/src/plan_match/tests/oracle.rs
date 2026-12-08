use std::fmt::Write as _;

pub(super) struct Piece {
    pub(super) text: String,
    start: usize,
    end: usize,
}

pub(super) fn scan(text: &str) -> Vec<Piece> {
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let mut pieces = Vec::new();
    let mut at = 0;
    while at < chars.len() {
        let (start, character) = chars[at];
        if character.is_whitespace() {
            at += 1;
            continue;
        }
        let mut stop = at + 1;
        if character == '"' {
            while stop < chars.len() && chars[stop].1 != '"' {
                stop += if chars[stop].1 == '\\' { 2 } else { 1 };
            }
            stop += 1;
        } else if character == '(' {
            while stop < chars.len()
                && !chars[stop].1.is_whitespace()
                && !"()[]".contains(chars[stop].1)
            {
                stop += 1;
            }
        } else if !")[]".contains(character) {
            while stop < chars.len()
                && !chars[stop].1.is_whitespace()
                && !"()[]\"".contains(chars[stop].1)
            {
                stop += 1;
            }
        }
        let end = chars.get(stop).map_or(text.len(), |(offset, _)| *offset);
        pieces.push(Piece {
            text: text[start..end].to_string(),
            start,
            end,
        });
        at = stop;
    }
    pieces
}

struct Level {
    tag: Option<String>,
    field: Option<String>,
    started: usize,
}

pub(super) fn path_at(pieces: &[Piece], target: usize) -> String {
    let mut levels: Vec<Level> = Vec::new();
    for (index, piece) in pieces.iter().enumerate() {
        let opens_value = !matches!(piece.text.as_str(), ")" | "]");
        if let Some(level) = levels.last_mut()
            && level.tag.is_none()
            && opens_value
        {
            level.started += 1;
        }
        if index == target {
            break;
        }
        let text = piece.text.as_str();
        if let Some(tag) = text.strip_prefix('(') {
            levels.push(Level {
                tag: Some(tag.to_string()),
                field: None,
                started: 0,
            });
        } else if text == "[" {
            levels.push(Level {
                tag: None,
                field: None,
                started: 0,
            });
        } else if text == ")" || text == "]" {
            levels.pop();
        } else if let (Some(name), Some(level)) = (text.strip_prefix(':'), levels.last_mut()) {
            level.field = Some(name.to_string());
        }
    }
    let mut out = String::new();
    for level in &levels {
        match &level.tag {
            Some(tag) => {
                if !out.is_empty() {
                    out.push('/');
                }
                out.push_str(tag);
                if let Some(field) = &level.field {
                    out.push('.');
                    out.push_str(field);
                }
            }
            None => {
                let _ = write!(out, "[{}]", level.started - 1);
            }
        }
    }
    out
}

pub(super) struct Seeds(u64);

impl Seeds {
    pub(super) fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    pub(super) fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % u64::try_from(bound).unwrap()).unwrap()
    }
}

fn depth_at(pieces: &[Piece], target: usize) -> usize {
    let mut depth = 0usize;
    for piece in &pieces[..target] {
        if piece.text.starts_with('(') || piece.text == "[" {
            depth += 1;
        } else if piece.text == ")" || piece.text == "]" {
            depth -= 1;
        }
    }
    depth
}

fn changed_piece(text: &str) -> Option<String> {
    if text.starts_with('"') && text.len() >= 2 {
        return Some(format!("{}z\"", &text[..text.len() - 1]));
    }
    text.parse::<i64>()
        .ok()
        .map(|number| (number + 1).to_string())
}

pub(super) fn mutate(
    text: &str,
    pieces: &[Piece],
    seeds: &mut Seeds,
    valid: impl Fn(&str) -> bool,
) -> Option<(usize, String)> {
    let candidates: Vec<usize> = (0..pieces.len())
        .filter(|at| changed_piece(&pieces[*at].text).is_some())
        .collect();
    let depths: Vec<usize> = {
        let mut seen: Vec<usize> = candidates.iter().map(|at| depth_at(pieces, *at)).collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };
    for _ in 0..64 {
        let depth = depths[seeds.below(depths.len())];
        let level: Vec<usize> = candidates
            .iter()
            .copied()
            .filter(|at| depth_at(pieces, *at) == depth)
            .collect();
        let target = level[seeds.below(level.len())];
        let piece = &pieces[target];
        let replaced = format!(
            "{}{}{}",
            &text[..piece.start],
            changed_piece(&piece.text)?,
            &text[piece.end..]
        );
        if valid(&replaced) {
            return Some((target, replaced));
        }
    }
    None
}

pub(super) fn shift_origins(text: &str) -> String {
    let pieces = scan(text);
    let mut out = String::new();
    let mut last = 0;
    for piece in pieces {
        let Some(rest) = piece.text.strip_prefix('@') else {
            continue;
        };
        let Some((range, place)) = rest.split_once('/') else {
            continue;
        };
        let (Some((start, stop)), Some((line, column))) =
            (range.split_once('-'), place.split_once(':'))
        else {
            continue;
        };
        let number = |part: &str| part.parse::<usize>().unwrap();
        out.push_str(&text[last..piece.start]);
        let _ = write!(
            out,
            "@{}-{}/{}:{}",
            number(start) + 1,
            number(stop) + 1,
            number(line),
            number(column) + 1
        );
        last = piece.end;
    }
    out.push_str(&text[last..]);
    out
}
