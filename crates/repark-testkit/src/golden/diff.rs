use std::fmt::Write as _;

const CONTEXT: usize = 2;
const MAX_CELLS: usize = 4_000_000;

enum Step<'a> {
    Same(&'a str),
    Gone(&'a str),
    Added(&'a str),
}

fn steps<'a>(old: &[&'a str], new: &[&'a str]) -> Vec<Step<'a>> {
    let width = new.len() + 1;
    let mut longest = vec![0u32; (old.len() + 1) * width];
    for i in (0..old.len()).rev() {
        for j in (0..new.len()).rev() {
            longest[i * width + j] = if old[i] == new[j] {
                longest[(i + 1) * width + j + 1] + 1
            } else {
                longest[(i + 1) * width + j].max(longest[i * width + j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::new();
    while i < old.len() || j < new.len() {
        if i < old.len() && j < new.len() && old[i] == new[j] {
            out.push(Step::Same(old[i]));
            i += 1;
            j += 1;
        } else if i < old.len()
            && (j == new.len() || longest[(i + 1) * width + j] >= longest[i * width + j + 1])
        {
            out.push(Step::Gone(old[i]));
            i += 1;
        } else {
            out.push(Step::Added(new[j]));
            j += 1;
        }
    }
    out
}

fn first_difference(old: &[&str], new: &[&str]) -> String {
    let at = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    format!(
        "line {}: - {}\nline {}: + {}\n",
        at + 1,
        old.get(at).copied().unwrap_or("(end)"),
        at + 1,
        new.get(at).copied().unwrap_or("(end)")
    )
}

#[must_use]
pub fn line_diff(old: &str, new: &str) -> String {
    let old: Vec<&str> = old.lines().collect();
    let new: Vec<&str> = new.lines().collect();
    if (old.len() + 1).saturating_mul(new.len() + 1) > MAX_CELLS {
        return first_difference(&old, &new);
    }
    let steps = steps(&old, &new);
    let changed: Vec<usize> = steps
        .iter()
        .enumerate()
        .filter(|(_, step)| !matches!(step, Step::Same(_)))
        .map(|(index, _)| index)
        .collect();
    let mut out = String::new();
    let mut shown_until = 0;
    let mut old_line = 1;
    for (index, step) in steps.iter().enumerate() {
        let near = changed
            .iter()
            .any(|at| index + CONTEXT >= *at && index <= at + CONTEXT);
        if near {
            if out.is_empty() || index != shown_until {
                let _ = writeln!(out, "@@ line {old_line}");
            }
            let _ = match step {
                Step::Same(text) => writeln!(out, "  {text}"),
                Step::Gone(text) => writeln!(out, "- {text}"),
                Step::Added(text) => writeln!(out, "+ {text}"),
            };
            shown_until = index + 1;
        }
        if !matches!(step, Step::Added(_)) {
            old_line += 1;
        }
    }
    if old.len() == new.len() && old == new {
        out.push_str("  (only the final line feed differs)\n");
    }
    out
}
