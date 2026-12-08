use repark_error::Error;

use crate::check::invalid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RowMode {
    CopyOnWrite,
    MergeOnRead,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RowChange {
    Delete,
    Update,
    Merge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Capability {
    Read,
    Append,
    OverwriteByFilter,
    OverwriteDynamic,
    Truncate,
    TimeTravel,
    Branches,
    Tags,
    SchemaEvolution,
    RowLineage,
    Delete(RowMode),
    Update(RowMode),
    Merge(RowMode),
}

impl Capability {
    #[must_use]
    pub fn row_change(self) -> Option<(RowChange, RowMode)> {
        match self {
            Capability::Delete(mode) => Some((RowChange::Delete, mode)),
            Capability::Update(mode) => Some((RowChange::Update, mode)),
            Capability::Merge(mode) => Some((RowChange::Merge, mode)),
            Capability::Read
            | Capability::Append
            | Capability::OverwriteByFilter
            | Capability::OverwriteDynamic
            | Capability::Truncate
            | Capability::TimeTravel
            | Capability::Branches
            | Capability::Tags
            | Capability::SchemaEvolution
            | Capability::RowLineage => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Capabilities(Vec<Capability>);

impl Capabilities {
    pub fn new(declared: impl IntoIterator<Item = Capability>) -> Result<Capabilities, Error> {
        let mut declared: Vec<Capability> = declared.into_iter().collect();
        declared.sort_unstable();
        declared.dedup();
        for (index, capability) in declared.iter().enumerate() {
            let Some((change, mode)) = capability.row_change() else {
                continue;
            };
            let twice = declared.iter().skip(index + 1).any(|other| {
                other
                    .row_change()
                    .is_some_and(|(other_change, other_mode)| {
                        other_change == change && other_mode != mode
                    })
            });
            if twice {
                return Err(invalid(
                    "a capability set",
                    &format!("{change:?} is declared in two modes"),
                ));
            }
        }
        Ok(Capabilities(declared))
    }

    #[must_use]
    pub fn supports(&self, capability: Capability) -> bool {
        self.0.contains(&capability)
    }

    #[must_use]
    pub fn mode(&self, change: RowChange) -> Option<RowMode> {
        self.0.iter().find_map(|capability| {
            capability
                .row_change()
                .and_then(|(found, mode)| (found == change).then_some(mode))
        })
    }

    #[must_use]
    pub fn changes_rows(&self) -> bool {
        self.0
            .iter()
            .any(|capability| capability.row_change().is_some())
    }

    pub fn iter(&self) -> impl Iterator<Item = Capability> + '_ {
        self.0.iter().copied()
    }
}

#[cfg(test)]
mod tests;
