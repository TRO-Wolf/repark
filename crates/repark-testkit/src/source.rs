use repark_plan_spec::Origin;

use crate::failure::KitError;

pub struct Source {
    chars: Vec<char>,
}

impl Source {
    #[must_use]
    pub fn new(text: &str) -> Self {
        Self {
            chars: text.chars().collect(),
        }
    }

    fn span(&self, start: usize, length: usize) -> Origin {
        let before = &self.chars[..start.min(self.chars.len())];
        let line = 1 + before.iter().filter(|c| **c == '\n').count();
        let column = before
            .iter()
            .rposition(|c| *c == '\n')
            .map_or(start, |at| start - at - 1);
        Origin::text(start, start + length.max(1) - 1, line, column)
    }

    fn find(&self, from: usize, fragment: &str) -> Result<usize, KitError> {
        let wanted: Vec<char> = fragment.chars().collect();
        if wanted.is_empty() {
            return Err(KitError::new("an empty fragment has no place"));
        }
        let last = self.chars.len().saturating_sub(wanted.len());
        (from..=last)
            .find(|at| self.chars.get(*at..*at + wanted.len()) == Some(&wanted[..]))
            .ok_or_else(|| {
                let text: String = self.chars.iter().collect();
                KitError::new(format!(
                    "{fragment:?} is not in {text:?} after character {from}"
                ))
            })
    }

    #[must_use]
    pub fn all(&self) -> Origin {
        self.span(0, self.chars.len())
    }

    pub fn nth(&self, fragment: &str, n: usize) -> Result<Origin, KitError> {
        let mut at = self.find(0, fragment)?;
        for _ in 0..n {
            at = self.find(at + 1, fragment)?;
        }
        Ok(self.span(at, fragment.chars().count()))
    }

    pub fn at(&self, fragment: &str) -> Result<Origin, KitError> {
        self.nth(fragment, 0)
    }

    pub fn after(&self, anchor: &str, fragment: &str) -> Result<Origin, KitError> {
        let start = self.find(0, anchor)?;
        let at = self.find(start, fragment)?;
        Ok(self.span(at, fragment.chars().count()))
    }
}

#[cfg(test)]
mod tests;
