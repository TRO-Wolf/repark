use std::collections::{BTreeMap, HashMap};

use datafusion::common::TableReference;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Class {
    Narrowed,
    Widened,
    Retyped,
}

impl Class {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Class::Narrowed => "narrowed",
            Class::Widened => "widened",
            Class::Retyped => "retyped",
        }
    }

    fn of(typed: bool, nullable: bool) -> Class {
        match (typed, nullable) {
            (false, _) => Class::Retyped,
            (true, true) => Class::Widened,
            (true, false) => Class::Narrowed,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Drift {
    pub stage: Stage,
    pub class: Class,
    pub rule: Option<String>,
    pub id: Option<u64>,
    pub name: String,
    pub expected: (String, bool),
    pub found: (String, bool),
}

impl Drift {
    fn same_change(&self, other: &Drift) -> bool {
        self.id == other.id
            && self.name == other.name
            && self.expected == other.expected
            && self.found == other.found
    }
}

pub(crate) type Observe<'o> = &'o mut dyn FnMut(&LogicalPlan, &str);

pub(crate) struct Check<'a> {
    pub(crate) naming: Naming,
    pub(crate) expected: &'a HashMap<u64, Expected>,
    pub(crate) labels: &'a HashMap<u64, String>,
    pub(crate) output: &'a [OutputShown<'a>],
    pub(crate) renamed: bool,
    pub(crate) union_inputs: &'a HashMap<(usize, u64), u64>,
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
        for shown in self.output_drift(plan, stage) {
            if !all.iter().any(|known| known.same_change(&shown)) {
                all.push(shown);
            }
        }
        all
    }

    pub(crate) fn blame(
        &self,
        drift: &mut [Drift],
        input: &LogicalPlan,
        before: &str,
        run: impl FnOnce(Observe<'_>),
    ) {
        self.name_rule(drift, input, before);
        run(&mut |plan, rule| self.name_rule(drift, plan, rule));
    }

    fn name_rule(&self, drift: &mut [Drift], plan: &LogicalPlan, rule: &str) {
        let Some(stage) = drift
            .iter()
            .find(|known| known.rule.is_none())
            .map(|known| known.stage)
        else {
            return;
        };
        let now = self.drift(plan, stage);
        for known in drift.iter_mut().filter(|known| known.rule.is_none()) {
            if now.iter().any(|seen| seen.same_change(known)) {
                known.rule = Some(rule.to_string());
            }
        }
    }

    pub(crate) fn later(&self, earlier: &[Drift], plan: &LogicalPlan, stage: Stage) -> Vec<Drift> {
        self.drift(plan, stage)
            .into_iter()
            .filter(|found| !earlier.iter().any(|known| known.same_change(found)))
            .collect()
    }

    fn walk(&self, plan: &LogicalPlan, stage: Stage, found: &mut BTreeMap<(u64, bool), Drift>) {
        let _ = plan.apply_with_subqueries(|node| {
            for (qualifier, field) in node.schema().iter() {
                let Some(id) = self.id_of(qualifier, field.name()) else {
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
                        class: Class::of(typed, field.is_nullable()),
                        rule: None,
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

    fn id_of(&self, qualifier: Option<&TableReference>, name: &str) -> Option<u64> {
        let id = self.naming.parse(name)?;
        let Some(relation) = qualifier else {
            return Some(id);
        };
        let index = self.naming.parse_relation(relation.table())?;
        self.union_inputs.get(&(index, id)).copied()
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
                    class: Class::Retyped,
                    rule: None,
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
            let typed = types::same(field.data_type(), shown.column.data_type);
            if typed && field.is_nullable() == shown.column.nullable {
                continue;
            }
            all.push(Drift {
                stage,
                class: Class::of(typed, field.is_nullable()),
                rule: None,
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
