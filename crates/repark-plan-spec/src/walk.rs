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
    fn walk<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>));
}

macro_rules! leaf_walk {
    ($($t:ty),*) => {
        $(impl Walk for $t {
            fn walk<'a>(&'a self, _f: &mut dyn FnMut(Visit<'a>)) {}
        })*
    };
}

leaf_walk!(
    bool, i32, i64, u32, u64, f64, char, String, Scalar, DataType, Metadata
);

impl<T: Walk> Walk for Option<T> {
    fn walk<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>)) {
        if let Some(value) = self {
            value.walk(f);
        }
    }
}

impl<T: Walk> Walk for Vec<T> {
    fn walk<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>)) {
        for item in self {
            item.walk(f);
        }
    }
}

impl<T: Walk> Walk for Box<T> {
    fn walk<'a>(&'a self, f: &mut dyn FnMut(Visit<'a>)) {
        self.as_ref().walk(f);
    }
}
