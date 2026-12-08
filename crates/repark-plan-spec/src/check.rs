use crate::clause::{MergeAction, MergeWhen};
use crate::ddl::{AlterTableAction, RefKind};
use crate::expr::{ExprKind, LikeKind};
use crate::name::Name;
use crate::origin::Origin;
use crate::relation::{JoinCondition, RelationKind, SetOp};
use crate::statement::StatementKind;
use crate::walk::{Visit, Walk};
use repark_error::Error;

fn defect(origin: &Origin, what: &str) -> Error {
    Error::internal(format!("plan spec check: {what} at {origin:?}"))
}

fn empty_name(name: &Name) -> bool {
    match name {
        Name::Parts(parts) => parts.is_empty(),
        Name::Computed(_) => false,
    }
}

fn expr_defect(kind: &ExprKind) -> Option<&'static str> {
    match kind {
        ExprKind::Column { name, .. } | ExprKind::Call { name, .. } if empty_name(name) => {
            Some("a name with no parts")
        }
        ExprKind::Alias { names, .. } if names.is_empty() => Some("an alias with no name"),
        ExprKind::Case { branches, .. } if branches.is_empty() => Some("a CASE with no branch"),
        ExprKind::InList { list, .. } if list.is_empty() => Some("an IN list with no value"),
        ExprKind::InSubquery { values, .. } if values.is_empty() => {
            Some("an IN subquery with no value")
        }
        ExprKind::LikeMulti { kind, patterns, .. }
            if *kind == LikeKind::RLike || patterns.is_empty() =>
        {
            Some("a LIKE ANY or ALL with RLIKE or no pattern")
        }
        ExprKind::Lambda { params, .. } if params.is_empty() => Some("a lambda with no parameter"),
        ExprKind::GroupingSet { sets, .. } if sets.is_empty() => {
            Some("a grouping set list with no set")
        }
        ExprKind::LambdaVariable { name }
        | ExprKind::Collate {
            collation: name, ..
        } if name.is_empty() => Some("a name with no parts"),
        ExprKind::Column { .. }
        | ExprKind::Regex { .. }
        | ExprKind::Star { .. }
        | ExprKind::Literal { .. }
        | ExprKind::Parameter { .. }
        | ExprKind::Unary { .. }
        | ExprKind::Binary { .. }
        | ExprKind::InList { .. }
        | ExprKind::InSubquery { .. }
        | ExprKind::Exists { .. }
        | ExprKind::ScalarSubquery { .. }
        | ExprKind::Like { .. }
        | ExprKind::LikeMulti { .. }
        | ExprKind::Cast { .. }
        | ExprKind::Call { .. }
        | ExprKind::NamedArgument { .. }
        | ExprKind::Alias { .. }
        | ExprKind::Case { .. }
        | ExprKind::Lambda { .. }
        | ExprKind::LambdaVariable { .. }
        | ExprKind::Window { .. }
        | ExprKind::Extract { .. }
        | ExprKind::UpdateField { .. }
        | ExprKind::GroupingSet { .. }
        | ExprKind::TableArgument { .. }
        | ExprKind::Collate { .. }
        | ExprKind::SemiStructured { .. }
        | ExprKind::InlineFunction { .. }
        | ExprKind::PipeExpression { .. }
        | ExprKind::PipeOrdinal { .. } => None,
    }
}

fn values_defect(rows: &[Vec<crate::expr::Expr>], columns: &[String]) -> Option<&'static str> {
    let width = rows.first().map(Vec::len)?;
    if rows.iter().any(|row| row.len() != width) {
        return Some("VALUES rows of different widths");
    }
    if !columns.is_empty() && columns.len() != width {
        return Some("VALUES with a column list of another width");
    }
    None
}

fn relation_defect(kind: &RelationKind) -> Option<&'static str> {
    match kind {
        RelationKind::Table { name, .. } | RelationKind::Function { name, .. }
            if empty_name(name) =>
        {
            Some("a name with no parts")
        }
        RelationKind::Values { rows, .. } if rows.is_empty() => Some("VALUES with no row"),
        RelationKind::Values { rows, columns } => values_defect(rows, columns),
        RelationKind::Join {
            condition: JoinCondition::Using { columns },
            ..
        } if columns.is_empty() => Some("a USING join with no column"),
        RelationKind::SetOperation {
            op,
            by_name,
            allow_missing,
            ..
        } if (*by_name && *op != SetOp::Union) || (*allow_missing && !*by_name) => {
            Some("BY NAME on a set operation other than UNION")
        }
        RelationKind::Alias { name, .. } if name.is_empty() => {
            Some("a relation alias with no name")
        }
        RelationKind::With { ctes, .. } if ctes.is_empty() => {
            Some("WITH and no common table expression")
        }
        RelationKind::Unpivot {
            values: Some(values),
            value_columns,
            ..
        } if values
            .iter()
            .any(|tuple| tuple.len() != value_columns.len()) =>
        {
            Some("an UNPIVOT value tuple of another width than its value columns")
        }
        RelationKind::Parameterized {
            named, positional, ..
        } if !named.is_empty() && !positional.is_empty() => {
            Some("named and positional parameters together")
        }
        RelationKind::Table { .. }
        | RelationKind::Source { .. }
        | RelationKind::OneRow {}
        | RelationKind::Range { .. }
        | RelationKind::Cached { .. }
        | RelationKind::Function { .. }
        | RelationKind::Project { .. }
        | RelationKind::Filter { .. }
        | RelationKind::Join { .. }
        | RelationKind::AsOfJoin { .. }
        | RelationKind::Aggregate { .. }
        | RelationKind::Pivot { .. }
        | RelationKind::Unpivot { .. }
        | RelationKind::Sort { .. }
        | RelationKind::Limit { .. }
        | RelationKind::Offset { .. }
        | RelationKind::Tail { .. }
        | RelationKind::SetOperation { .. }
        | RelationKind::Distinct { .. }
        | RelationKind::Alias { .. }
        | RelationKind::With { .. }
        | RelationKind::WindowDefinitions { .. }
        | RelationKind::Sample { .. }
        | RelationKind::Generate { .. }
        | RelationKind::Hint { .. }
        | RelationKind::Repartition { .. }
        | RelationKind::WithColumns { .. }
        | RelationKind::RenameColumns { .. }
        | RelationKind::DropColumns { .. }
        | RelationKind::ToColumns { .. }
        | RelationKind::ToSchema { .. }
        | RelationKind::Statistic { .. }
        | RelationKind::NaFunction { .. }
        | RelationKind::ShowText { .. }
        | RelationKind::Observe { .. }
        | RelationKind::ParseData { .. }
        | RelationKind::Transpose { .. }
        | RelationKind::Parameterized { .. }
        | RelationKind::Command { .. }
        | RelationKind::MapPartitions { .. }
        | RelationKind::GroupMap { .. }
        | RelationKind::CoGroupMap { .. }
        | RelationKind::ApplyWithState { .. }
        | RelationKind::InlineTableFunction { .. }
        | RelationKind::InlineDataSource { .. }
        | RelationKind::WithWatermark { .. }
        | RelationKind::PipeOperator { .. } => None,
    }
}

fn merge_action_fits(when: &MergeWhen, action: &MergeAction) -> bool {
    match (when, action) {
        (
            MergeWhen::Matched,
            MergeAction::Delete | MergeAction::Update { .. } | MergeAction::UpdateAll,
        )
        | (MergeWhen::NotMatched, MergeAction::Insert { .. } | MergeAction::InsertAll)
        | (MergeWhen::NotMatchedBySource, MergeAction::Delete | MergeAction::Update { .. }) => true,
        (
            MergeWhen::Matched | MergeWhen::NotMatched | MergeWhen::NotMatchedBySource,
            MergeAction::Delete
            | MergeAction::Update { .. }
            | MergeAction::UpdateAll
            | MergeAction::Insert { .. }
            | MergeAction::InsertAll,
        ) => false,
    }
}

fn statement_defect(kind: &StatementKind) -> Option<&'static str> {
    match kind {
        StatementKind::Merge { clauses, .. } if clauses.is_empty() => {
            Some("a MERGE with no clause")
        }
        StatementKind::Update { assignments, .. } if assignments.is_empty() => {
            Some("an UPDATE with no assignment")
        }
        StatementKind::MultiInsert { inserts }
            if inserts.is_empty()
                || inserts
                    .iter()
                    .any(|insert| !matches!(insert.kind, StatementKind::Insert { .. })) =>
        {
            Some("a multi-insert that holds no insert or another statement")
        }
        StatementKind::AlterTable {
            action:
                AlterTableAction::CreateRef {
                    kind: RefKind::Tag,
                    snapshots_to_keep,
                    snapshot_age_ms,
                    ..
                },
            ..
        } if snapshots_to_keep.is_some() || snapshot_age_ms.is_some() => {
            Some("a tag with snapshot retention")
        }
        StatementKind::CreateVariable { names, .. } if names.is_empty() => {
            Some("a variable declaration with no name")
        }
        StatementKind::Parameterized {
            named, positional, ..
        } if !named.is_empty() && !positional.is_empty() => {
            Some("named and positional parameters together")
        }
        StatementKind::Query { .. }
        | StatementKind::Insert { .. }
        | StatementKind::MultiInsert { .. }
        | StatementKind::Delete { .. }
        | StatementKind::Update { .. }
        | StatementKind::Merge { .. }
        | StatementKind::CreateTable { .. }
        | StatementKind::CreateView { .. }
        | StatementKind::CreateNamespace { .. }
        | StatementKind::CreateFunction { .. }
        | StatementKind::CreateVariable { .. }
        | StatementKind::Drop { .. }
        | StatementKind::AlterTable { .. }
        | StatementKind::AlterView { .. }
        | StatementKind::AlterNamespace { .. }
        | StatementKind::Describe { .. }
        | StatementKind::Show { .. }
        | StatementKind::Use { .. }
        | StatementKind::SetConfig { .. }
        | StatementKind::Reset { .. }
        | StatementKind::SetVariable { .. }
        | StatementKind::Cache { .. }
        | StatementKind::Uncache { .. }
        | StatementKind::ClearCache {}
        | StatementKind::IsCached { .. }
        | StatementKind::ObjectExists { .. }
        | StatementKind::Refresh { .. }
        | StatementKind::Analyze { .. }
        | StatementKind::Truncate { .. }
        | StatementKind::Repair { .. }
        | StatementKind::Call { .. }
        | StatementKind::Explain { .. }
        | StatementKind::ExecuteImmediate { .. }
        | StatementKind::Write { .. }
        | StatementKind::Parameterized { .. }
        | StatementKind::With { .. } => None,
    }
}

fn visit_defect(visit: Visit<'_>) -> Option<(&Origin, &'static str)> {
    match visit {
        Visit::Statement(node) => statement_defect(&node.kind).map(|what| (&node.origin, what)),
        Visit::Relation(node) => relation_defect(&node.kind).map(|what| (&node.origin, what)),
        Visit::Expr(node) => expr_defect(&node.kind).map(|what| (&node.origin, what)),
        Visit::MergeClause(node) => (!merge_action_fits(&node.when, &node.action))
            .then_some((&node.origin, "a MERGE action its clause cannot take")),
        Visit::ColumnDef(node) => node
            .name
            .is_empty()
            .then_some((&node.origin, "a column with no name")),
        Visit::Cte(node) => node
            .name
            .is_empty()
            .then_some((&node.origin, "a common table expression with no name")),
        Visit::SortItem(_) | Visit::Assignment(_) | Visit::NamedWindow(_) => None,
    }
}

pub fn check(node: &dyn Walk) -> Result<(), Error> {
    let mut first = None;
    node.walk(&mut |visit| {
        if first.is_none() {
            first = visit_defect(visit).map(|(origin, what)| defect(origin, what));
        }
    });
    first.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests;
