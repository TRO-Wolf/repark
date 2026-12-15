use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::common::{Column as Named, ScalarValue};
use datafusion::logical_expr::{
    Aggregate as Grouped, BinaryExpr, Cast, Expr as Built, GroupingSet, LogicalPlan,
    LogicalPlanBuilder, Operator,
};
use repark_plan_logical::{Aggregate, Column};

use crate::translate::{Step, Stop, Translator};
use crate::types;

const ORDER: &str = "Aggregate of grouping sets in another key order";

impl Translator<'_> {
    pub(crate) fn grouping_sets(
        &mut self,
        node: &Aggregate,
        input: LogicalPlan,
        (sets, id): (&[Vec<u32>], &Column),
        depth: usize,
    ) -> Step<LogicalPlan> {
        let keys = self.items(&node.keys, depth)?;
        if keys.len() != node.keys.len() || !in_key_order(sets, keys.len()) {
            return Err(Stop::not(ORDER.to_string()));
        }
        let mut grouped = Vec::with_capacity(sets.len());
        for set in sets {
            let mut members = Vec::with_capacity(set.len());
            for at in set {
                let key = usize::try_from(*at)
                    .ok()
                    .and_then(|at| keys.get(at))
                    .ok_or_else(|| Stop::not(ORDER.to_string()))?;
                members.push(key.clone());
            }
            grouped.push(members);
        }
        let mut calls = Vec::with_capacity(node.aggregates.len());
        for definition in &node.aggregates {
            calls.push(
                self.aggregate(&definition.call, depth)?
                    .alias(self.naming.id(definition.column.id)),
            );
        }
        let target = types::arrow(&id.data_type).ok_or_else(|| {
            Stop::not(format!(
                "Aggregate of a {} id",
                id.data_type.simple_string()
            ))
        })?;
        let mut items: Vec<Built> = node
            .keys
            .iter()
            .map(|key| self.naming.column(key.id()))
            .collect();
        items.extend(
            node.aggregates
                .iter()
                .map(|definition| self.naming.column(definition.column.id)),
        );
        items.push(semantic_id(keys.len(), target).alias(self.naming.id(id.id)));
        Ok(LogicalPlanBuilder::from(input)
            .aggregate(
                vec![Built::GroupingSet(GroupingSet::GroupingSets(grouped))],
                calls,
            )?
            .project(items)?
            .build()?)
    }
}

fn in_key_order(sets: &[Vec<u32>], width: usize) -> bool {
    let mut first: Vec<u32> = Vec::with_capacity(width);
    for at in sets.iter().flatten() {
        if !first.contains(at) {
            first.push(*at);
        }
    }
    first.len() == width
        && first
            .iter()
            .enumerate()
            .all(|(place, at)| usize::try_from(*at).ok() == Some(place))
}

fn semantic_id(width: usize, target: ArrowType) -> Built {
    let mask = u32::try_from(width)
        .ok()
        .and_then(|width| 1_u64.checked_shl(width))
        .map_or(u64::MAX, |shifted| shifted - 1);
    let wide = Built::Cast(Cast::new(
        Box::new(Built::Column(Named::from_name(
            Grouped::INTERNAL_GROUPING_ID,
        ))),
        ArrowType::UInt64,
    ));
    let masked = Built::BinaryExpr(BinaryExpr::new(
        Box::new(wide),
        Operator::BitwiseAnd,
        Box::new(Built::Literal(ScalarValue::UInt64(Some(mask)), None)),
    ));
    Built::Cast(Cast::new(Box::new(masked), target))
}
