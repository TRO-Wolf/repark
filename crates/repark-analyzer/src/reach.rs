use repark_error::Error;
use repark_plan_spec::{ExprKind, FilterClause, Origin, Relation, RelationKind, Visit, Walk};

use crate::unsupported::{Unsupported, not_supported_yet};

fn relation_reach(kind: &RelationKind) -> Option<Unsupported> {
    match kind {
        RelationKind::Table {
            options,
            time_travel,
            streaming,
            ..
        } => {
            if !options.is_empty() {
                Some(Unsupported::RelationOptions)
            } else if time_travel.is_some() {
                Some(Unsupported::TimeTravel)
            } else if *streaming {
                Some(Unsupported::Relation("streaming Table"))
            } else {
                None
            }
        }
        RelationKind::Filter { clause, .. } => match clause {
            FilterClause::Where | FilterClause::Having => None,
            FilterClause::Qualify => Some(Unsupported::Window),
        },
        RelationKind::Alias { qualifier, .. } => {
            if qualifier.is_empty() {
                None
            } else {
                Some(Unsupported::Relation("Alias with a qualifier"))
            }
        }
        RelationKind::Join { lateral, .. } => lateral.then_some(Unsupported::LateralJoin),
        RelationKind::AsOfJoin { .. } => Some(Unsupported::Join),
        RelationKind::Pivot { .. } | RelationKind::Unpivot { .. } => {
            Some(Unsupported::Relation(kind.tag()))
        }
        RelationKind::Distinct {
            columns,
            within_watermark,
            ..
        } => (columns.is_some() || *within_watermark).then_some(Unsupported::Relation(kind.tag())),
        RelationKind::Sort { global, .. } => (!global).then_some(Unsupported::PartitionOrder),
        RelationKind::Limit { .. }
        | RelationKind::Offset { .. }
        | RelationKind::Values { .. }
        | RelationKind::Project { .. }
        | RelationKind::OneRow {}
        | RelationKind::Aggregate { .. } => None,
        RelationKind::Tail { .. } => Some(Unsupported::Limit),
        RelationKind::SetOperation { by_name, .. } => by_name.then_some(Unsupported::SetByName),
        RelationKind::With { recursive, .. } => recursive.then_some(Unsupported::RecursiveCte),
        RelationKind::WindowDefinitions { .. } => Some(Unsupported::Window),
        RelationKind::Generate { .. } | RelationKind::Range { .. } => Some(Unsupported::Generator),
        RelationKind::Source { .. }
        | RelationKind::Cached { .. }
        | RelationKind::Function { .. }
        | RelationKind::Sample { .. }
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
        | RelationKind::PipeOperator { .. } => Some(Unsupported::Relation(kind.tag())),
    }
}

fn expr_reach(kind: &ExprKind) -> Option<Unsupported> {
    match kind {
        ExprKind::Column { .. }
        | ExprKind::Star { .. }
        | ExprKind::Literal { .. }
        | ExprKind::Unary { .. }
        | ExprKind::Binary { .. }
        | ExprKind::Call { .. }
        | ExprKind::Alias { .. }
        | ExprKind::Extract { .. }
        | ExprKind::InList { .. }
        | ExprKind::Cast { .. }
        | ExprKind::Case { .. }
        | ExprKind::Collate { .. }
        | ExprKind::Like { .. } => None,
        ExprKind::InSubquery { .. } | ExprKind::Exists { .. } | ExprKind::ScalarSubquery { .. } => {
            Some(Unsupported::Subquery)
        }
        ExprKind::Window { .. } => Some(Unsupported::Window),
        ExprKind::Lambda { .. } | ExprKind::LambdaVariable { .. } => Some(Unsupported::Lambda),
        ExprKind::NamedArgument { .. } => Some(Unsupported::CallForm("named arguments")),
        ExprKind::GroupingSet { .. } => Some(Unsupported::GroupingSets),
        ExprKind::TableArgument { .. } => Some(Unsupported::Relation("TableArgument")),
        ExprKind::Regex { .. }
        | ExprKind::Parameter { .. }
        | ExprKind::LikeMulti { .. }
        | ExprKind::UpdateField { .. }
        | ExprKind::SemiStructured { .. }
        | ExprKind::InlineFunction { .. }
        | ExprKind::PipeExpression { .. }
        | ExprKind::PipeOrdinal { .. } => Some(Unsupported::Expression(kind.tag())),
    }
}

pub(crate) fn first_unsupported(query: &Relation) -> Option<(Unsupported, Origin)> {
    let mut first: Option<(Unsupported, Origin)> = None;
    query.walk(&mut |visit| {
        if first.is_some() {
            return;
        }
        first = match visit {
            Visit::Relation(relation) => {
                relation_reach(&relation.kind).map(|what| (what, relation.origin.clone()))
            }
            Visit::Expr(expr) => expr_reach(&expr.kind).map(|what| (what, expr.origin.clone())),
            Visit::Statement(statement) => Some((
                Unsupported::Statement(statement.kind.tag()),
                statement.origin.clone(),
            )),
            Visit::NamedWindow(window) => Some((Unsupported::Window, window.origin.clone())),
            Visit::SortItem(_)
            | Visit::Cte(_)
            | Visit::Assignment(_)
            | Visit::MergeClause(_)
            | Visit::ColumnDef(_) => None,
        };
    });
    first
}

pub(crate) fn reach(query: &Relation, text: Option<&str>) -> Result<(), Error> {
    match first_unsupported(query) {
        Some((what, origin)) => Err(not_supported_yet(&what, &origin, text)),
        None => Ok(()),
    }
}
