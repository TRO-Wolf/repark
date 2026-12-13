use crate::expr::Expr;
use crate::plan::{Plan, ProjectItem};
use crate::statement::{InsertMode, MergeAction, Statement};
use crate::table::Scan;

#[derive(Clone, Copy)]
pub enum Node<'a> {
    Plan(&'a Plan),
    Scan(&'a Scan),
    Expr(&'a Expr),
}

fn defined(items: &[ProjectItem]) -> Vec<&Expr> {
    items
        .iter()
        .filter_map(|item| match item {
            ProjectItem::Define(definition) => Some(&definition.value),
            ProjectItem::Keep(_) => None,
        })
        .collect()
}

impl Plan {
    #[must_use]
    pub fn expressions(&self) -> Vec<&Expr> {
        match self {
            Plan::Scan(_) | Plan::Limit(_) | Plan::SetOperation(_) => Vec::new(),
            Plan::Values(node) => node.rows.iter().flatten().collect(),
            Plan::Project(node) => defined(&node.items),
            Plan::Filter(node) => vec![&node.condition],
            Plan::Join(node) => node.condition.iter().collect(),
            Plan::DependentJoin(node) => node.condition.iter().collect(),
            Plan::Aggregate(node) => {
                let mut all = defined(&node.keys);
                for aggregate in &node.aggregates {
                    all.extend(aggregate.call.expressions());
                }
                all
            }
            Plan::Window(node) => node
                .functions
                .iter()
                .flat_map(|f| f.call.expressions())
                .collect(),
            Plan::Generate(node) => node.call.arguments.iter().collect(),
            Plan::Sort(node) => node.keys.iter().map(|k| &k.value).collect(),
        }
    }
}

impl Statement {
    #[must_use]
    pub fn expressions(&self) -> Vec<&Expr> {
        match self {
            Statement::Query(_) => Vec::new(),
            Statement::Insert(insert) => match &insert.mode {
                InsertMode::OverwriteWhere(replace) => vec![&replace.condition],
                InsertMode::Append | InsertMode::OverwriteAll | InsertMode::OverwriteDynamic => {
                    Vec::new()
                }
            },
            Statement::Delete(delete) => vec![&delete.condition],
            Statement::Update(update) => {
                let mut all = vec![&update.condition];
                all.extend(update.assignments.iter().map(|a| &a.value));
                all
            }
            Statement::Merge(merge) => {
                let mut all = vec![&merge.on];
                for clause in &merge.clauses {
                    all.extend(clause.condition.iter());
                    match &clause.action {
                        MergeAction::Delete => {}
                        MergeAction::Update(values) | MergeAction::Insert(values) => {
                            all.extend(values.iter().map(|a| &a.value));
                        }
                    }
                }
                all
            }
        }
    }
}

pub fn walk<'a>(statement: &'a Statement, visit: &mut dyn FnMut(Node<'a>)) {
    let mut pending: Vec<Node<'a>> = Vec::new();
    for value in statement.expressions().into_iter().rev() {
        pending.push(Node::Expr(value));
    }
    for plan in statement.plans().into_iter().rev() {
        pending.push(Node::Plan(plan));
    }
    for scan in statement.targets().into_iter().rev() {
        pending.push(Node::Scan(scan));
    }
    while let Some(node) = pending.pop() {
        visit(node);
        match node {
            Node::Scan(_) => {}
            Node::Plan(plan) => {
                for input in plan.inputs().into_iter().rev() {
                    pending.push(Node::Plan(input));
                }
                for value in plan.expressions().into_iter().rev() {
                    pending.push(Node::Expr(value));
                }
            }
            Node::Expr(value) => {
                if let Some(plan) = value.subquery_plan() {
                    pending.push(Node::Plan(plan));
                }
                for child in value.children().into_iter().rev() {
                    pending.push(Node::Expr(child));
                }
            }
        }
    }
}
