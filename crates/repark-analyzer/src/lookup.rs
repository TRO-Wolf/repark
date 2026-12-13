use std::borrow::Cow;

use repark_error::{Condition, Error};

use crate::rules::{
    Identifiers, Interpretation, LongQualifiers, NameRules, OnFailure, QualifierMatch,
};
use crate::scope::{Access, Entry, Scope, ScopeColumn, ScopeStack};

pub(crate) struct Candidate<'s> {
    pub depth: usize,
    pub entry: &'s Entry,
    pub column: &'s ScopeColumn,
    pub at: usize,
}

pub(crate) enum Found<'s, T> {
    Bound(T),
    Ambiguous(Vec<Candidate<'s>>),
    Missing,
}

#[derive(Clone, Copy)]
pub(crate) struct Lookup<'r> {
    pub names: &'r dyn NameRules,
    pub identifiers: &'r dyn Identifiers,
    pub case_sensitive: bool,
    pub soft: bool,
}

impl<'r> Lookup<'r> {
    pub(crate) fn same(&self, written: &str, declared: &str) -> bool {
        self.identifiers
            .same(written, declared, self.case_sensitive)
    }

    pub(crate) fn matches(&self, written: &[String], qualifier: &[String]) -> bool {
        let fits = match self.names.qualifier_match() {
            QualifierMatch::Suffix => qualifier.len() >= written.len(),
            QualifierMatch::Whole => qualifier.len() == written.len(),
        };
        fits && qualifier[qualifier.len() - written.len()..]
            .iter()
            .zip(written)
            .all(|(declared, part)| self.same(part, declared))
    }

    fn entry_answers(&self, entry: &Entry, written: &[String]) -> bool {
        if written.is_empty() {
            return entry.sees.unqualified;
        }
        entry.sees.qualified
            && entry
                .qualifiers
                .iter()
                .any(|qualifier| self.matches(written, qualifier))
    }

    fn order(&self, scope: &Scope, parts: usize) -> Cow<'r, [Interpretation]> {
        let LongQualifiers::EveryLength { beyond } = self.names.long_qualifiers() else {
            return Cow::Borrowed(self.names.order());
        };
        let long = scope
            .entries
            .iter()
            .flat_map(|entry| &entry.qualifiers)
            .any(|qualifier| qualifier.len() > beyond);
        if !long {
            return Cow::Borrowed(self.names.order());
        }
        let lengths = (1..parts).rev();
        lengths
            .clone()
            .map(Interpretation::Qualified)
            .chain([Interpretation::Bare])
            .chain(lengths.map(Interpretation::HiddenQualified))
            .chain([Interpretation::HiddenBare])
            .collect()
    }

    pub(crate) fn find<'s, T>(
        &self,
        stack: &'s ScopeStack,
        parts: &[String],
        mut finish: impl FnMut(&Candidate<'s>) -> Result<T, Error>,
    ) -> Result<Found<'s, T>, Error> {
        for depth in 0..stack.len() {
            let Some(scope) = stack.level(depth) else {
                break;
            };
            for interpretation in self.order(scope, parts.len()).iter() {
                let (at, wanted) = match interpretation {
                    Interpretation::Qualified(count) => (*count, Access::Visible),
                    Interpretation::Bare => (0, Access::Visible),
                    Interpretation::HiddenQualified(count) => (*count, Access::Hidden),
                    Interpretation::HiddenBare => (0, Access::Hidden),
                };
                let Some(name) = parts.get(at) else {
                    continue;
                };
                let written = &parts[..at];
                let mut found: Vec<Candidate<'s>> = Vec::new();
                for entry in &scope.entries {
                    if !self.entry_answers(entry, written) {
                        continue;
                    }
                    for column in &entry.columns {
                        let access = if column.access == Access::Qualified && at > 0 {
                            Access::Hidden
                        } else {
                            column.access
                        };
                        if access == wanted
                            && self.same(name, &column.name)
                            && !found.iter().any(|seen| seen.column.id == column.id)
                        {
                            found.push(Candidate {
                                depth,
                                entry,
                                column,
                                at,
                            });
                        }
                    }
                }
                match found.len() {
                    0 => {}
                    1 => match finish(&found[0]) {
                        Ok(bound) => return Ok(Found::Bound(bound)),
                        Err(error) if error.condition() == Condition::ReparkNotSupportedYet => {
                            return Err(error);
                        }
                        Err(_) if self.soft => return Ok(Found::Missing),
                        Err(error) => match self.names.on_failure() {
                            OnFailure::Refuse => return Err(error),
                            OnFailure::FallThrough => {}
                        },
                    },
                    _ if self.soft => return Ok(Found::Missing),
                    _ => return Ok(Found::Ambiguous(found)),
                }
            }
        }
        Ok(Found::Missing)
    }
}
