use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowType, FieldRef, Fields};
use datafusion::common::{Column, DFSchema, Result};
use datafusion::logical_expr::{
    Cast as CastTo, Expr as Built, ExprSchemable, LogicalPlan, LogicalPlanBuilder,
};

use crate::declared;

pub(crate) fn loosened(one: &ArrowType, other: &ArrowType) -> Option<ArrowType> {
    match (one, other) {
        (ArrowType::List(item), ArrowType::List(again)) => {
            Some(ArrowType::List(field(item, again)?))
        }
        (ArrowType::LargeList(item), ArrowType::LargeList(again)) => {
            Some(ArrowType::LargeList(field(item, again)?))
        }
        (ArrowType::Map(entries, sorted), ArrowType::Map(again, also)) if sorted == also => {
            Some(ArrowType::Map(field(entries, again)?, *sorted))
        }
        (ArrowType::Struct(fields), ArrowType::Struct(again)) if fields.len() == again.len() => {
            fields
                .iter()
                .zip(again.iter())
                .map(|(field_of_one, field_of_other)| field(field_of_one, field_of_other))
                .collect::<Option<Fields>>()
                .map(ArrowType::Struct)
        }
        _ if declared::composite(one) || declared::composite(other) => None,
        _ => (one == other).then(|| one.clone()),
    }
}

fn field(one: &FieldRef, other: &FieldRef) -> Option<FieldRef> {
    if one.name() != other.name() || one.metadata() != other.metadata() {
        return None;
    }
    let data_type = loosened(one.data_type(), other.data_type())?;
    Some(Arc::new(
        one.as_ref()
            .clone()
            .with_data_type(data_type)
            .with_nullable(one.is_nullable() || other.is_nullable()),
    ))
}

fn nested(data_type: &ArrowType) -> bool {
    matches!(
        data_type,
        ArrowType::List(_) | ArrowType::LargeList(_) | ArrowType::Map(..) | ArrowType::Struct(_)
    )
}

pub(crate) fn targets(
    found: &[Option<ArrowType>],
    bound: Option<&ArrowType>,
) -> Vec<Option<ArrowType>> {
    if bound.is_some_and(declared::nanos) || found.iter().flatten().any(declared::nanos) {
        return vec![None; found.len()];
    }
    let mut groups: Vec<ArrowType> = Vec::new();
    let mut member_of = Vec::with_capacity(found.len());
    for seen in found {
        let Some(seen) = seen.as_ref().filter(|seen| nested(seen)) else {
            member_of.push(None);
            continue;
        };
        let joined = groups
            .iter()
            .enumerate()
            .find_map(|(at, group)| loosened(group, seen).map(|wider| (at, wider)));
        let at = if let Some((at, wider)) = joined {
            groups[at] = wider;
            at
        } else {
            groups.push(seen.clone());
            groups.len() - 1
        };
        member_of.push(Some(at));
    }
    if let Some(bound) = bound {
        for group in &mut groups {
            let wider = declared::flagged(group, bound).and_then(|flags| loosened(group, &flags));
            if let Some(wider) = wider {
                *group = wider;
            }
        }
    }
    found
        .iter()
        .zip(member_of)
        .map(|(seen, at)| {
            let target = &groups[at?];
            (seen.as_ref() != Some(target)).then(|| target.clone())
        })
        .collect()
}

pub(crate) fn cast(member: Built, target: Option<ArrowType>) -> Built {
    match target {
        Some(target) => Built::Cast(CastTo::new(Box::new(member), target)),
        None => member,
    }
}

pub(crate) fn scope(inputs: &[LogicalPlan]) -> Arc<DFSchema> {
    match inputs {
        [one] => Arc::clone(one.schema()),
        [left, right] => left
            .schema()
            .join(right.schema())
            .map_or_else(|_| Arc::new(DFSchema::empty()), Arc::new),
        _ => Arc::new(DFSchema::empty()),
    }
}

pub(crate) fn columns(
    found: &[Vec<Option<ArrowType>>],
    bound: &[Option<ArrowType>],
) -> Vec<Vec<Option<ArrowType>>> {
    let mut chosen: Vec<Vec<Option<ArrowType>>> =
        found.iter().map(|one| vec![None; one.len()]).collect();
    if found.iter().any(|one| one.len() != bound.len()) {
        return chosen;
    }
    for (at, bound) in bound.iter().enumerate() {
        let column: Vec<Option<ArrowType>> = found.iter().map(|one| one[at].clone()).collect();
        for (input, target) in targets(&column, bound.as_ref()).into_iter().enumerate() {
            chosen[input][at] = target;
        }
    }
    chosen
}

pub(crate) fn projected(
    inputs: Vec<LogicalPlan>,
    bound: &[Option<ArrowType>],
) -> Result<Vec<LogicalPlan>> {
    let found: Vec<Vec<Option<ArrowType>>> = inputs
        .iter()
        .map(|input| {
            input
                .schema()
                .fields()
                .iter()
                .map(|field| Some(field.data_type().clone()))
                .collect()
        })
        .collect();
    let mut built = Vec::with_capacity(inputs.len());
    for (input, targets) in inputs.into_iter().zip(columns(&found, bound)) {
        if targets.iter().all(Option::is_none) {
            built.push(input);
            continue;
        }
        let items: Vec<Built> = input
            .schema()
            .iter()
            .zip(targets)
            .map(|((qualifier, field), target)| {
                let column = Built::Column(Column::new(qualifier.cloned(), field.name()));
                match target {
                    Some(target) => {
                        cast(column, Some(target)).alias_qualified(qualifier.cloned(), field.name())
                    }
                    None => column,
                }
            })
            .collect();
        built.push(LogicalPlanBuilder::from(input).project(items)?.build()?);
    }
    Ok(built)
}

pub(crate) fn aligned(
    members: Vec<Built>,
    schema: &DFSchema,
    bound: Option<&ArrowType>,
) -> Vec<Built> {
    let found: Vec<Option<ArrowType>> = members
        .iter()
        .map(|member| member.get_type(schema).ok())
        .collect();
    members
        .into_iter()
        .zip(targets(&found, bound))
        .map(|(member, target)| cast(member, target))
        .collect()
}

#[cfg(test)]
mod property;

#[cfg(test)]
mod tests;
