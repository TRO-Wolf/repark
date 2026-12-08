use crate::clause::{Assignment, ColumnDef, Cte, MergeClause, NamedWindow, SortItem};
use crate::expr::Expr;
use crate::relation::Relation;
use crate::statement::Statement;
use repark_types::{DataType, Metadata, Scalar};

#[derive(Debug, Clone, Copy)]
pub enum Visit<'a> {
    Statement(&'a Statement),
    Relation(&'a Relation),
    Expr(&'a Expr),
    SortItem(&'a SortItem),
    Assignment(&'a Assignment),
    MergeClause(&'a MergeClause),
    ColumnDef(&'a ColumnDef),
    Cte(&'a Cte),
    NamedWindow(&'a NamedWindow),
}

pub trait Walk {
    fn walk<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>)) {
        let mut pending: Vec<&'a dyn Walk> = Vec::new();
        self.step(f, &mut pending);
        while let Some(item) = pending.pop() {
            item.step(f, &mut pending);
        }
    }

    fn step<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>), pending: &mut Vec<&'a dyn Walk>);
}

pub(crate) fn push_fields<'a>(pending: &mut Vec<&'a dyn Walk>, fields: &[&'a dyn Walk]) {
    pending.extend(fields.iter().rev().copied());
}

macro_rules! leaf_walk {
    ($($t:ty),*) => {
        $(impl Walk for $t {
            fn step<'a>(&'a self, _f: &mut dyn FnMut(Visit<'a>), _pending: &mut Vec<&'a dyn Walk>) {}
        })*
    };
}

leaf_walk!(
    bool, i32, i64, u32, u64, f64, char, String, Scalar, DataType, Metadata
);

impl<T: Walk> Walk for Option<T> {
    fn step<'a>(&'a self, _f: &mut dyn FnMut(Visit<'a>), pending: &mut Vec<&'a dyn Walk>) {
        if let Some(value) = self {
            pending.push(value);
        }
    }
}

impl<T: Walk> Walk for Vec<T> {
    fn step<'a>(&'a self, _f: &mut dyn FnMut(Visit<'a>), pending: &mut Vec<&'a dyn Walk>) {
        pending.extend(self.iter().rev().map(|item| item as &dyn Walk));
    }
}

impl<T: Walk> Walk for Box<T> {
    fn step<'a>(&'a self, _f: &mut dyn FnMut(Visit<'a>), pending: &mut Vec<&'a dyn Walk>) {
        pending.push(self.as_ref());
    }
}
