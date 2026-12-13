use crate::expr::{Expr, WindowSpec};
use crate::relation::Relation;
use crate::written::WrittenType;

value_enum! {
    pub enum SortDirection {
        Ascending,
        Descending,
    }
}

value_enum! {
    pub enum NullOrder {
        NullsFirst,
        NullsLast,
    }
}

value_enum! {
    pub enum MergeWhen {
        Matched,
        NotMatched,
        NotMatchedBySource,
    }
}

value_enum! {
    pub enum MergeAction {
        Delete,
        Update { assignments: Vec<Assignment> },
        UpdateAll,
        Insert { assignments: Vec<Assignment> },
        InsertAll,
    }
}

value_enum! {
    pub enum ColumnPosition {
        First,
        After { column: String },
    }
}

value_struct! {
    pub struct Property {
        key: String,
        value: Option<Expr>,
    }
}

value_struct! {
    pub struct PartitionValue {
        column: String,
        value: Option<Expr>,
    }
}

value_struct! {
    pub struct NamedValue {
        name: String,
        value: Expr,
    }
}

node_struct! {
    pub struct SortItem {
        value: Expr,
        direction: Option<SortDirection>,
        nulls: Option<NullOrder>,
    }
}

node_struct! {
    pub struct Assignment {
        target: Expr,
        value: Expr,
    }
}

node_struct! {
    pub struct MergeClause {
        when: MergeWhen,
        condition: Option<Expr>,
        action: MergeAction,
    }
}

node_struct! {
    pub struct ColumnDef {
        name: Vec<String>,
        data_type: WrittenType,
        nullable: bool,
        comment: Option<String>,
        default: Option<Expr>,
        generated: Option<Expr>,
        position: Option<ColumnPosition>,
    }
}

node_struct! {
    pub struct Cte {
        name: String,
        columns: Vec<String>,
        query: Box<Relation>,
        max_level: Option<i32>,
    }
}

node_struct! {
    pub struct NamedWindow {
        name: String,
        spec: WindowSpec,
    }
}
