use repark_plan_logical::ColumnId;
use repark_types::DataType;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Visible,
    Hidden,
    Qualified,
    Unreachable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sees {
    pub qualified: bool,
    pub unqualified: bool,
}

impl Sees {
    pub const ALL: Sees = Sees {
        qualified: true,
        unqualified: true,
    };
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScopeColumn {
    pub name: String,
    pub id: ColumnId,
    pub data_type: DataType,
    pub nullable: bool,
    pub access: Access,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub qualifiers: Vec<Vec<String>>,
    pub columns: Vec<ScopeColumn>,
    pub sees: Sees,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scope {
    pub entries: Vec<Entry>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ScopeStack {
    scopes: Vec<Scope>,
}

impl ScopeColumn {
    #[must_use]
    pub fn reachable(&self) -> bool {
        match self.access {
            Access::Visible | Access::Hidden | Access::Qualified => true,
            Access::Unreachable => false,
        }
    }

    #[must_use]
    pub fn expanded(&self) -> bool {
        match self.access {
            Access::Visible => true,
            Access::Hidden | Access::Qualified | Access::Unreachable => false,
        }
    }
}

impl Scope {
    #[must_use]
    pub fn of(entry: Entry) -> Scope {
        Scope {
            entries: vec![entry],
        }
    }

    pub fn columns(&self) -> impl Iterator<Item = (&Entry, &ScopeColumn)> {
        self.entries
            .iter()
            .flat_map(|entry| entry.columns.iter().map(move |column| (entry, column)))
    }
}

impl ScopeStack {
    #[must_use]
    pub fn new() -> ScopeStack {
        ScopeStack::default()
    }

    pub fn push(&mut self, scope: Scope) {
        self.scopes.push(scope);
    }

    pub fn pop(&mut self) -> Option<Scope> {
        self.scopes.pop()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.scopes.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.scopes.is_empty()
    }

    #[must_use]
    pub fn level(&self, depth: usize) -> Option<&Scope> {
        let at = self.scopes.len().checked_sub(depth.checked_add(1)?)?;
        self.scopes.get(at)
    }

    #[must_use]
    pub fn innermost(&self) -> Option<&Scope> {
        self.level(0)
    }
}
