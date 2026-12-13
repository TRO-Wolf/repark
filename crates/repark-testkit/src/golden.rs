mod diff;

use std::fmt;
use std::path::{Path, PathBuf};

pub use diff::line_diff;

use crate::failure::KitError;

pub const BLESS_VARIABLE: &str = "REPARK_GOLDEN_BLESS";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    Failed(String),
    Blessed,
}

#[derive(Clone, Debug, Default)]
pub struct Report {
    cases: Vec<(String, Outcome)>,
}

impl Report {
    #[must_use]
    pub fn cases(&self) -> &[(String, Outcome)] {
        &self.cases
    }

    #[must_use]
    pub fn failed(&self) -> Vec<&str> {
        self.cases
            .iter()
            .filter(|(_, outcome)| matches!(outcome, Outcome::Failed(_)))
            .map(|(name, _)| name.as_str())
            .collect()
    }

    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.failed().is_empty()
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (name, outcome) in &self.cases {
            match outcome {
                Outcome::Passed => {}
                Outcome::Blessed => writeln!(f, "{name}: rewritten, as {BLESS_VARIABLE} asked")?,
                Outcome::Failed(diff) => {
                    writeln!(
                        f,
                        "{name}: the output differs from the golden file (- golden, + now)"
                    )?;
                    f.write_str(diff)?;
                }
            }
        }
        let failed = self.failed().len();
        write!(f, "{} cases, {failed} failed", self.cases.len())
    }
}

#[must_use]
pub fn bless_list(value: Option<&str>) -> Vec<String> {
    value
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect()
}

fn case_files(dir: &Path) -> Result<Vec<(String, PathBuf)>, KitError> {
    let entries =
        std::fs::read_dir(dir).map_err(|e| KitError::new(format!("{}: {e}", dir.display())))?;
    let mut cases = Vec::new();
    for entry in entries {
        let path = entry
            .map_err(|e| KitError::new(format!("{}: {e}", dir.display())))?
            .path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("txt") {
            continue;
        }
        let name = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .ok_or_else(|| KitError::new(format!("{}: a case name is not UTF-8", path.display())))?
            .to_string();
        cases.push((name, path));
    }
    cases.sort();
    Ok(cases)
}

pub fn run(
    dir: &Path,
    bless: &[String],
    render: impl Fn(&str) -> String,
) -> Result<Report, KitError> {
    let cases = case_files(dir)?;
    if let Some(unknown) = bless
        .iter()
        .find(|name| !cases.iter().any(|(case, _)| case == *name))
    {
        return Err(KitError::new(format!(
            "{BLESS_VARIABLE} names {unknown:?}, which is no case in {}",
            dir.display()
        )));
    }
    let mut report = Report::default();
    for (name, path) in cases {
        let stored = std::fs::read_to_string(&path)
            .map_err(|e| KitError::new(format!("{}: {e}", path.display())))?;
        let (input, expected) = stored.split_once("\n\n").ok_or_else(|| {
            KitError::new(format!(
                "{name}: a case is its input, a blank line, then the expected output"
            ))
        })?;
        let actual = render(input);
        let outcome = if actual == expected {
            Outcome::Passed
        } else if bless.contains(&name) {
            std::fs::write(&path, format!("{input}\n\n{actual}"))
                .map_err(|e| KitError::new(format!("{}: {e}", path.display())))?;
            Outcome::Blessed
        } else {
            Outcome::Failed(line_diff(expected, &actual))
        };
        report.cases.push((name, outcome));
    }
    Ok(report)
}

#[cfg(test)]
mod tests;
