use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use repark_core::StatementOrigin;

static SEQUENCE: AtomicU64 = AtomicU64::new(0);
static SINKS: Mutex<Vec<(PathBuf, Option<File>)>> = Mutex::new(Vec::new());

pub(super) struct Head {
    pub(super) origin: StatementOrigin,
    pub(super) kind: &'static str,
    pub(super) outcome: String,
    pub(super) stop: &'static str,
    pub(super) depth: Option<usize>,
    pub(super) old: Duration,
    pub(super) answered: bool,
    pub(super) examine: Option<(String, String)>,
    pub(super) bridge: Option<String>,
}

pub(super) struct Column {
    pub(super) name: String,
    pub(super) old: Option<(String, bool)>,
    pub(super) new: Option<(String, bool)>,
    pub(super) today: Option<String>,
}

pub(super) struct Compared {
    pub(super) outcome: &'static str,
    pub(super) reason: String,
    pub(super) types: Option<bool>,
    pub(super) old_rows: Option<usize>,
    pub(super) new_rows: Option<usize>,
    pub(super) spent: Duration,
}

pub(super) struct Described {
    pub(super) parts: Vec<String>,
    pub(super) how: String,
}

pub(super) fn file_name() -> String {
    format!("shadow-{}.tsv", std::process::id())
}

pub(super) fn escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '\t' => escaped.push_str("\\t"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn side(value: Option<&(String, bool)>) -> String {
    value.map_or_else(
        || "-\t-".to_string(),
        |(data_type, nullable)| format!("{}\t{}", escape(data_type), u8::from(*nullable)),
    )
}

pub(super) fn block(
    head: &Head,
    columns: &[Column],
    relations: &[Described],
    spent: Duration,
) -> String {
    let mut out = String::new();
    let origin = match head.origin {
        StatementOrigin::User => "user",
        StatementOrigin::Plumbing => "plumbing",
    };
    let _ = writeln!(
        out,
        "S\t{}\t{origin}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        SEQUENCE.fetch_add(1, Ordering::Relaxed),
        head.kind,
        escape(&head.outcome),
        head.stop,
        head.depth
            .map_or_else(|| "-".to_string(), |depth| depth.to_string()),
        head.old.as_micros(),
        spent.as_micros(),
        if head.answered { "ok" } else { "error" },
    );
    for column in columns {
        let _ = writeln!(
            out,
            "O\t{}\t{}\t{}\t{}",
            escape(&column.name),
            side(column.old.as_ref()),
            side(column.new.as_ref()),
            column
                .today
                .as_deref()
                .map_or_else(|| "-".to_string(), escape)
        );
    }
    for relation in relations {
        let _ = writeln!(
            out,
            "R\t{}\t{}",
            escape(&relation.parts.join(".")),
            escape(&relation.how)
        );
    }
    if let Some((message, text)) = &head.examine {
        let _ = writeln!(out, "X\t{}\t{}", escape(message), escape(text));
    }
    if let Some(bridge) = &head.bridge {
        out.push_str(bridge);
    }
    out.push_str(".\n");
    out
}

pub(super) fn compared(found: &Compared, said: Option<&str>) -> String {
    let count = |rows: Option<usize>| rows.map_or_else(|| "-".to_string(), |rows| rows.to_string());
    let types = match found.types {
        Some(true) => "types same",
        Some(false) => "types differ",
        None => "-",
    };
    let mut out = format!(
        "C\t{}\t{}\t{types}\t{}\t{}\t{}\n",
        found.outcome,
        escape(&found.reason),
        count(found.old_rows),
        count(found.new_rows),
        found.spent.as_micros(),
    );
    if let Some(said) = said {
        let _ = writeln!(out, "E\t{}", escape(said));
    }
    out
}

pub(super) fn append(dir: &Path, block: &str) {
    let mut sinks = SINKS.lock().unwrap_or_else(PoisonError::into_inner);
    if !sinks.iter().any(|(known, _)| known == dir) {
        let opened = std::fs::create_dir_all(dir).ok().and_then(|()| {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join(file_name()))
                .ok()
        });
        sinks.push((dir.to_path_buf(), opened));
    }
    if let Some((_, Some(file))) = sinks.iter_mut().find(|(known, _)| known == dir) {
        let _ = file.write_all(block.as_bytes());
    }
}
