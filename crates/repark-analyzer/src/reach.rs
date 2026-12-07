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
        RelationKind::Project { .. } | RelationKind::OneRow {} => None,
        RelationKind::Filter { clause, .. } => match clause {
            FilterClause::Where => None,
            FilterClause::Having => Some(Unsupported::Aggregate),
            FilterClause::Qualify => Some(Unsupported::Window),
        },
        RelationKind::Alias {
            input, qualifier, ..
        } => {
            if !qualifier.is_empty() {
                Some(Unsupported::Relation("Alias with a qualifier"))
            } else if matches!(input.kind, RelationKind::Table { .. }) {
                None
            } else {
                Some(Unsupported::DerivedTable)
            }
        }
        RelationKind::Join { .. } | RelationKind::AsOfJoin { .. } => Some(Unsupported::Join),
        RelationKind::Aggregate { .. }
        | RelationKind::Pivot { .. }
        | RelationKind::Unpivot { .. }
        | RelationKind::Distinct { .. } => Some(Unsupported::Aggregate),
        RelationKind::Sort { .. } => Some(Unsupported::OrderBy),
        RelationKind::Limit { .. } | RelationKind::Offset { .. } | RelationKind::Tail { .. } => {
            Some(Unsupported::Limit)
        }
        RelationKind::SetOperation { .. } => Some(Unsupported::SetOperation),
        RelationKind::With { .. } => Some(Unsupported::CommonTableExpression),
        RelationKind::WindowDefinitions { .. } => Some(Unsupported::Window),
        RelationKind::Generate { .. } | RelationKind::Range { .. } => Some(Unsupported::Generator),
        RelationKind::Values { .. } => Some(Unsupported::InlineTable),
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
        ExprKind::GroupingSet { .. } => Some(Unsupported::Aggregate),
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
            Visit::Cte(cte) => Some((Unsupported::CommonTableExpression, cte.origin.clone())),
            Visit::NamedWindow(window) => Some((Unsupported::Window, window.origin.clone())),
            Visit::SortItem(_)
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
