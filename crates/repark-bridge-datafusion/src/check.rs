use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, FieldRef};
use datafusion::common::Result as Visited;
use datafusion::common::tree_node::{TreeNodeRecursion, TreeNodeVisitor};
use datafusion::logical_expr::{JoinConstraint, LogicalPlan, Union};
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
    pub(crate) union_inputs: &'a HashMap<u64, Vec<u64>>,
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
        let mut defined = HashSet::new();
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Union(union) = node {
                defined.extend(self.ids(union));
            }
            Ok(TreeNodeRecursion::Continue)
        });
        let mut walker = Walker {
            check: self,
            stage,
            defined,
            found,
            frames: Vec::new(),
        };
        let _ = plan.visit_with_subqueries(&mut walker);
    }

    fn ids<'u>(&self, union: &'u Union) -> impl Iterator<Item = u64> + 'u {
        let naming = self.naming;
        union
            .schema
            .fields()
            .iter()
            .filter_map(move |field| naming.parse(field.name()))
    }

    fn differs(&self, id: u64, field: &Field, stage: Stage) -> Option<Drift> {
        let expected = self.expected.get(&id)?;
        let typed = types::same(field.data_type(), &expected.data_type);
        if typed && expected.nullable.contains(&field.is_nullable()) {
            return None;
        }
        Some(Drift {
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
        })
    }

    fn any_input_holds(&self, output: u64, field: &Field) -> bool {
        let mut seen = HashSet::from([output]);
        let mut next = vec![output];
        let (mut typed, mut nulled) = (false, false);
        while let Some(id) = next.pop() {
            if let Some(expected) = self.expected.get(&id) {
                typed |= types::same(field.data_type(), &expected.data_type);
                nulled |= expected.nullable.contains(&field.is_nullable());
            }
            for input in self.union_inputs.get(&id).into_iter().flatten() {
                if seen.insert(*input) {
                    next.push(*input);
                }
            }
        }
        typed && nulled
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

struct Outputs {
    inputs: Vec<(u64, Vec<u64>, FieldRef)>,
    exact: bool,
}

#[derive(Clone)]
enum Below {
    Input(u64),
    Output(FieldRef),
}

struct Frame {
    inside: HashMap<u64, Below>,
    union: Option<Outputs>,
    children: usize,
}

struct Walker<'w, 'a> {
    check: &'w Check<'a>,
    stage: Stage,
    defined: HashSet<u64>,
    found: &'w mut BTreeMap<(u64, bool), Drift>,
    frames: Vec<Frame>,
}

impl Walker<'_, '_> {
    fn inside(&mut self) -> HashMap<u64, Below> {
        let Some(parent) = self.frames.last_mut() else {
            return HashMap::new();
        };
        let mut inside = parent.inside.clone();
        if let Some(union) = &parent.union {
            let at = parent.children;
            parent.children += 1;
            for (output, inputs, own) in &union.inputs {
                let input = inputs.get(at).copied().filter(|_| union.exact);
                let below = input.map_or_else(|| Below::Output(Arc::clone(own)), Below::Input);
                inside.insert(*output, below);
            }
        }
        inside
    }

    fn outputs(&self, union: &Union) -> Outputs {
        let inputs: Vec<(u64, Vec<u64>, FieldRef)> = union
            .schema
            .fields()
            .iter()
            .filter_map(|own| {
                let output = self.check.naming.parse(own.name())?;
                let all = self.check.union_inputs.get(&output).cloned();
                Some((output, all.unwrap_or_default(), Arc::clone(own)))
            })
            .collect();
        let exact = self.stage == Stage::Analyze
            && inputs
                .iter()
                .all(|(_, all, _)| all.len() == union.inputs.len());
        Outputs { inputs, exact }
    }

    fn target(&self, id: u64, inside: &HashMap<u64, Below>) -> (u64, bool) {
        match inside.get(&id) {
            Some(Below::Input(input)) => (*input, false),
            Some(Below::Output(_)) => (id, true),
            None => {
                let gone = self.check.union_inputs.contains_key(&id) && !self.defined.contains(&id);
                (id, gone)
            }
        }
    }

    fn union_holds(&self, below: Option<&Below>, field: &Field) -> bool {
        let Some(Below::Output(own)) = below else {
            return false;
        };
        self.stage == Stage::Optimize
            && field.data_type() == own.data_type()
            && (own.is_nullable() || !field.is_nullable())
    }

    fn field(&mut self, id: u64, field: &Field, inside: &HashMap<u64, Below>) {
        let (target, any) = self.target(id, inside);
        let Some(drift) = self.check.differs(target, field, self.stage) else {
            return;
        };
        if any
            && (self.union_holds(inside.get(&id), field)
                || self.check.any_input_holds(target, field))
        {
            return;
        }
        self.found
            .entry((target, field.is_nullable()))
            .or_insert(drift);
    }
}

impl<'n> TreeNodeVisitor<'n> for Walker<'_, '_> {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: &'n LogicalPlan) -> Visited<TreeNodeRecursion> {
        let inside = self.inside();
        for (qualifier, field) in node.schema().iter() {
            if qualifier.is_some() {
                continue;
            }
            let Some(id) = self.check.naming.parse(field.name()) else {
                continue;
            };
            self.field(id, field, &inside);
        }
        let union = if let LogicalPlan::Union(union) = node {
            Some(self.outputs(union))
        } else {
            None
        };
        self.frames.push(Frame {
            inside,
            union,
            children: 0,
        });
        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, _node: &'n LogicalPlan) -> Visited<TreeNodeRecursion> {
        self.frames.pop();
        Ok(TreeNodeRecursion::Continue)
    }
}

#[cfg(test)]
#[path = "check_tests.rs"]
mod tests;
