use std::collections::{BTreeMap, HashMap};

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::logical_expr::{JoinConstraint, LogicalPlan};
use repark_plan_logical::OutputShown;

use crate::names::Naming;
use crate::translate::Expected;
use crate::types;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    Analyze,
    Optimize,
}

impl Stage {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Stage::Analyze => "analyze",
            Stage::Optimize => "optimize",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Drift {
    pub stage: Stage,
    pub id: Option<u64>,
    pub name: String,
    pub expected: (String, bool),
    pub found: (String, bool),
}

pub(crate) struct Check<'a> {
    pub(crate) naming: Naming,
    pub(crate) expected: &'a HashMap<u64, Expected>,
    pub(crate) labels: &'a HashMap<u64, String>,
    pub(crate) output: &'a [OutputShown<'a>],
    pub(crate) renamed: bool,
}

impl Check<'_> {
    pub(crate) fn drift(&self, plan: &LogicalPlan, stage: Stage) -> Vec<Drift> {
        let mut found: BTreeMap<(u64, bool), Drift> = BTreeMap::new();
        let roots = if self.renamed {
            plan.inputs()
        } else {
            vec![plan]
        };
        for root in roots {
            self.walk(root, stage, &mut found);
        }
        let mut all: Vec<Drift> = found.into_values().collect();
        all.extend(self.output_drift(plan, stage));
        all
    }

    fn walk(&self, plan: &LogicalPlan, stage: Stage, found: &mut BTreeMap<(u64, bool), Drift>) {
        let _ = plan.apply_with_subqueries(|node| {
            for (qualifier, field) in node.schema().iter() {
                if qualifier.is_some() {
                    continue;
                }
                let Some(id) = self.naming.parse(field.name()) else {
                    continue;
                };
                let Some(expected) = self.expected.get(&id) else {
                    continue;
                };
                let typed = types::same(field.data_type(), &expected.data_type);
                let nulled = expected.nullable.contains(&field.is_nullable());
                if typed && nulled {
                    continue;
                }
                found
                    .entry((id, field.is_nullable()))
                    .or_insert_with(|| Drift {
                        stage,
                        id: Some(id),
                        name: self.labels.get(&id).cloned().unwrap_or_default(),
                        expected: (
                            expected.data_type.catalog_string(),
                            expected.nullable.contains(&true),
                        ),
                        found: (types::shown(field.data_type()), field.is_nullable()),
                    });
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }

    fn output_drift(&self, plan: &LogicalPlan, stage: Stage) -> Vec<Drift> {
        let schema = plan.schema();
        let mut all = Vec::new();
        for (position, shown) in self.output.iter().enumerate() {
            let at = if self.renamed {
                position
            } else {
                match schema.fields().iter().position(|field| {
                    self.naming.parse(field.name()) == Some(shown.column.id.get())
                }) {
                    Some(at) => at,
                    None => continue,
                }
            };
            let Some(field) = schema.fields().get(at) else {
                all.push(Drift {
                    stage,
                    id: Some(shown.column.id.get()),
                    name: shown.name.to_string(),
                    expected: (
                        shown.column.data_type.catalog_string(),
                        shown.column.nullable,
                    ),
                    found: ("missing".to_string(), false),
                });
                continue;
            };
            if types::same(field.data_type(), shown.column.data_type)
                && field.is_nullable() == shown.column.nullable
            {
                continue;
            }
            all.push(Drift {
                stage,
                id: Some(shown.column.id.get()),
                name: shown.name.to_string(),
                expected: (
                    shown.column.data_type.catalog_string(),
                    shown.column.nullable,
                ),
                found: (types::shown(field.data_type()), field.is_nullable()),
            });
        }
        all
    }
}

#[must_use]
pub fn joins_by_name(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Join(join) = node
            && join.join_constraint == JoinConstraint::Using
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}
