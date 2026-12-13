use crate::expr::Expr;
use crate::id::ColumnId;
use crate::plan::{Plan, Shown};
use crate::table::{Scan, TableRef};

pub struct OutputColumn {
    pub id: ColumnId,
    pub name: String,
}

pub struct Query {
    pub input: Plan,
    pub columns: Vec<OutputColumn>,
}

pub struct Replace {
    pub target: Scan,
    pub condition: Expr,
}

pub enum InsertMode {
    Append,
    OverwriteAll,
    OverwriteDynamic,
    OverwriteWhere(Box<Replace>),
}

pub struct Insert {
    pub table: TableRef,
    pub source: Plan,
    pub values: Vec<ColumnId>,
    pub mode: InsertMode,
}

pub struct Assignment {
    pub field: u32,
    pub path: Vec<u32>,
    pub value: Expr,
    pub null_check: bool,
}

pub struct Delete {
    pub target: Scan,
    pub condition: Expr,
}

pub struct Update {
    pub target: Scan,
    pub condition: Expr,
    pub assignments: Vec<Assignment>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeWhen {
    Matched,
    NotMatched,
    NotMatchedBySource,
}

pub enum MergeAction {
    Delete,
    Update(Vec<Assignment>),
    Insert(Vec<Assignment>),
}

pub struct MergeClause {
    pub when: MergeWhen,
    pub condition: Option<Expr>,
    pub action: MergeAction,
}

pub struct Merge {
    pub target: Scan,
    pub source: Plan,
    pub on: Expr,
    pub clauses: Vec<MergeClause>,
}

pub enum Statement {
    Query(Query),
    Insert(Insert),
    Delete(Delete),
    Update(Update),
    Merge(Box<Merge>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementKind {
    Query,
    Insert,
    Delete,
    Update,
    Merge,
}

pub struct OutputShown<'a> {
    pub name: &'a str,
    pub column: Shown<'a>,
}

impl StatementKind {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            StatementKind::Query => "Query",
            StatementKind::Insert => "Insert",
            StatementKind::Delete => "Delete",
            StatementKind::Update => "Update",
            StatementKind::Merge => "Merge",
        }
    }
}

impl Statement {
    #[must_use]
    pub fn kind(&self) -> StatementKind {
        match self {
            Statement::Query(_) => StatementKind::Query,
            Statement::Insert(_) => StatementKind::Insert,
            Statement::Delete(_) => StatementKind::Delete,
            Statement::Update(_) => StatementKind::Update,
            Statement::Merge(_) => StatementKind::Merge,
        }
    }

    #[must_use]
    pub fn plans(&self) -> Vec<&Plan> {
        match self {
            Statement::Query(query) => vec![&query.input],
            Statement::Insert(insert) => vec![&insert.source],
            Statement::Merge(merge) => vec![&merge.source],
            Statement::Delete(_) | Statement::Update(_) => Vec::new(),
        }
    }

    #[must_use]
    pub fn targets(&self) -> Vec<&Scan> {
        match self {
            Statement::Query(_) => Vec::new(),
            Statement::Insert(insert) => match &insert.mode {
                InsertMode::OverwriteWhere(replace) => vec![&replace.target],
                InsertMode::Append | InsertMode::OverwriteAll | InsertMode::OverwriteDynamic => {
                    Vec::new()
                }
            },
            Statement::Delete(delete) => vec![&delete.target],
            Statement::Update(update) => vec![&update.target],
            Statement::Merge(merge) => vec![&merge.target],
        }
    }

    #[must_use]
    pub fn output(&self) -> Vec<OutputShown<'_>> {
        match self {
            Statement::Query(query) => {
                let shown = query.input.shows();
                query
                    .columns
                    .iter()
                    .filter_map(|column| {
                        shown
                            .iter()
                            .find(|s| s.id == column.id)
                            .map(|s| OutputShown {
                                name: &column.name,
                                column: *s,
                            })
                    })
                    .collect()
            }
            Statement::Insert(_)
            | Statement::Delete(_)
            | Statement::Update(_)
            | Statement::Merge(_) => Vec::new(),
        }
    }
}

repark_error::deep_leaf!(MergeWhen, StatementKind);
repark_error::deep_struct!(OutputColumn { id, name });
repark_error::deep_struct!(Query { input, columns });
repark_error::deep_struct!(Replace { target, condition });
repark_error::deep_enum!(InsertMode {
    Append,
    OverwriteAll,
    OverwriteDynamic,
    OverwriteWhere(replace),
});
repark_error::deep_struct!(Insert {
    table,
    source,
    values,
    mode
});
repark_error::deep_struct!(Assignment {
    field,
    path,
    value,
    null_check
});
repark_error::deep_struct!(Delete { target, condition });
repark_error::deep_struct!(Update {
    target,
    condition,
    assignments
});
repark_error::deep_enum!(MergeAction {
    Delete,
    Update(assignments),
    Insert(assignments),
});
repark_error::deep_struct!(MergeClause {
    when,
    condition,
    action
});
repark_error::deep_struct!(Merge {
    target,
    source,
    on,
    clauses
});
repark_error::deep_enum!(Statement {
    Query(query),
    Insert(insert),
    Delete(delete),
    Update(update),
    Merge(merge),
});
