use repark_plan_logical::{
    Expr, FrameBound, InsertMode, MergeAction, Plan, ProjectItem, Scan, Statement, SubqueryKind,
    WindowFunction,
};

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        usize::try_from(self.next() % (n as u64)).unwrap()
    }

    pub fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        if items.is_empty() {
            return None;
        }
        items.get(self.below(items.len()))
    }
}

#[expect(clippy::too_many_lines, reason = "one arm per operator kind")]
pub fn exprs_in_plan_mut(plan: &mut Plan, f: &mut dyn FnMut(&mut Expr)) {
    match plan {
        Plan::Scan(_) => {}
        Plan::Values(node) => {
            for row in &mut node.rows {
                for value in row {
                    expr_mut(value, f);
                }
            }
        }
        Plan::Project(node) => {
            items_mut(&mut node.items, f);
            exprs_in_plan_mut(&mut node.input, f);
        }
        Plan::Filter(node) => {
            expr_mut(&mut node.condition, f);
            exprs_in_plan_mut(&mut node.input, f);
        }
        Plan::Join(node) => {
            if let Some(condition) = &mut node.condition {
                expr_mut(condition, f);
            }
            exprs_in_plan_mut(&mut node.left, f);
            exprs_in_plan_mut(&mut node.right, f);
        }
        Plan::DependentJoin(node) => {
            if let Some(condition) = &mut node.condition {
                expr_mut(condition, f);
            }
            exprs_in_plan_mut(&mut node.outer, f);
            exprs_in_plan_mut(&mut node.inner, f);
        }
        Plan::Aggregate(node) => {
            items_mut(&mut node.keys, f);
            for aggregate in &mut node.aggregates {
                for value in &mut aggregate.call.arguments {
                    expr_mut(value, f);
                }
                if let Some(filter) = &mut aggregate.call.filter {
                    expr_mut(filter, f);
                }
                for key in &mut aggregate.call.order {
                    expr_mut(&mut key.value, f);
                }
            }
            exprs_in_plan_mut(&mut node.input, f);
        }
        Plan::Window(node) => {
            for function in &mut node.functions {
                let call = &mut function.call;
                match &mut call.function {
                    WindowFunction::Aggregate(aggregate) => {
                        for value in &mut aggregate.arguments {
                            expr_mut(value, f);
                        }
                        if let Some(filter) = &mut aggregate.filter {
                            expr_mut(filter, f);
                        }
                        for key in &mut aggregate.order {
                            expr_mut(&mut key.value, f);
                        }
                    }
                    WindowFunction::Window(inner) => {
                        for value in &mut inner.arguments {
                            expr_mut(value, f);
                        }
                    }
                }
                for value in &mut call.partition {
                    expr_mut(value, f);
                }
                for key in &mut call.order {
                    expr_mut(&mut key.value, f);
                }
                for bound in [&mut call.frame.start, &mut call.frame.end] {
                    match bound {
                        FrameBound::Preceding(value) | FrameBound::Following(value) => {
                            expr_mut(value, f);
                        }
                        FrameBound::UnboundedPreceding
                        | FrameBound::CurrentRow
                        | FrameBound::UnboundedFollowing => {}
                    }
                }
            }
            exprs_in_plan_mut(&mut node.input, f);
        }
        Plan::Generate(node) => {
            for value in &mut node.call.arguments {
                expr_mut(value, f);
            }
            exprs_in_plan_mut(&mut node.input, f);
        }
        Plan::Sort(node) => {
            for key in &mut node.keys {
                expr_mut(&mut key.value, f);
            }
            exprs_in_plan_mut(&mut node.input, f);
        }
        Plan::Limit(node) => exprs_in_plan_mut(&mut node.input, f),
        Plan::SetOperation(node) => {
            for input in &mut node.inputs {
                exprs_in_plan_mut(input, f);
            }
        }
    }
}

fn items_mut(items: &mut [ProjectItem], f: &mut dyn FnMut(&mut Expr)) {
    for item in items {
        match item {
            ProjectItem::Define(definition) => expr_mut(&mut definition.value, f),
            ProjectItem::Keep(_) => {}
        }
    }
}

pub fn expr_mut(value: &mut Expr, f: &mut dyn FnMut(&mut Expr)) {
    f(value);
    match value {
        Expr::Column(_) | Expr::Outer(_) | Expr::Variable(_) | Expr::Literal(_) => {}
        Expr::Call(call) => {
            for argument in &mut call.arguments {
                expr_mut(argument, f);
            }
        }
        Expr::Cast(cast) => expr_mut(&mut cast.input, f),
        Expr::Case(case) => {
            for branch in &mut case.branches {
                expr_mut(&mut branch.condition, f);
                expr_mut(&mut branch.value, f);
            }
            if let Some(otherwise) = &mut case.otherwise {
                expr_mut(otherwise, f);
            }
        }
        Expr::Field(access) => expr_mut(&mut access.input, f),
        Expr::Element(access) => {
            expr_mut(&mut access.input, f);
            expr_mut(&mut access.key, f);
        }
        Expr::Lambda(lambda) => expr_mut(&mut lambda.body, f),
        Expr::Subquery(subquery) => {
            match &mut subquery.kind {
                SubqueryKind::Scalar | SubqueryKind::Exists => {}
                SubqueryKind::In { values } => {
                    for value in values {
                        expr_mut(value, f);
                    }
                }
                SubqueryKind::Quantified { value, .. } => expr_mut(value, f),
            }
            exprs_in_plan_mut(&mut subquery.plan, f);
        }
    }
}

pub fn exprs_mut(statement: &mut Statement, f: &mut dyn FnMut(&mut Expr)) {
    match statement {
        Statement::Query(query) => exprs_in_plan_mut(&mut query.input, f),
        Statement::Insert(insert) => {
            if let InsertMode::OverwriteWhere(replace) = &mut insert.mode {
                expr_mut(&mut replace.condition, f);
            }
            exprs_in_plan_mut(&mut insert.source, f);
        }
        Statement::Delete(delete) => expr_mut(&mut delete.condition, f),
        Statement::Update(update) => {
            expr_mut(&mut update.condition, f);
            for assignment in &mut update.assignments {
                expr_mut(&mut assignment.value, f);
            }
        }
        Statement::Merge(merge) => {
            expr_mut(&mut merge.on, f);
            for clause in &mut merge.clauses {
                if let Some(condition) = &mut clause.condition {
                    expr_mut(condition, f);
                }
                match &mut clause.action {
                    MergeAction::Delete => {}
                    MergeAction::Update(values) | MergeAction::Insert(values) => {
                        for assignment in values {
                            expr_mut(&mut assignment.value, f);
                        }
                    }
                }
            }
            exprs_in_plan_mut(&mut merge.source, f);
        }
    }
}

pub fn plans_mut(statement: &mut Statement, f: &mut dyn FnMut(&mut Plan)) {
    let mut roots: Vec<&mut Plan> = match statement {
        Statement::Query(query) => vec![&mut query.input],
        Statement::Insert(insert) => vec![&mut insert.source],
        Statement::Merge(merge) => vec![&mut merge.source],
        Statement::Delete(_) | Statement::Update(_) => Vec::new(),
    };
    for root in &mut roots {
        plan_tree_mut(root, f);
    }
}

pub fn plan_tree_mut(plan: &mut Plan, f: &mut dyn FnMut(&mut Plan)) {
    f(plan);
    match plan {
        Plan::Scan(_) | Plan::Values(_) => {}
        Plan::Project(node) => plan_tree_mut(&mut node.input, f),
        Plan::Filter(node) => plan_tree_mut(&mut node.input, f),
        Plan::Join(node) => {
            plan_tree_mut(&mut node.left, f);
            plan_tree_mut(&mut node.right, f);
        }
        Plan::DependentJoin(node) => {
            plan_tree_mut(&mut node.outer, f);
            plan_tree_mut(&mut node.inner, f);
        }
        Plan::Aggregate(node) => plan_tree_mut(&mut node.input, f),
        Plan::Window(node) => plan_tree_mut(&mut node.input, f),
        Plan::Generate(node) => plan_tree_mut(&mut node.input, f),
        Plan::Sort(node) => plan_tree_mut(&mut node.input, f),
        Plan::Limit(node) => plan_tree_mut(&mut node.input, f),
        Plan::SetOperation(node) => {
            for input in &mut node.inputs {
                plan_tree_mut(input, f);
            }
        }
    }
}

pub fn scans_mut(statement: &mut Statement, f: &mut dyn FnMut(&mut Scan, bool)) {
    match statement {
        Statement::Delete(delete) => f(&mut delete.target, true),
        Statement::Update(update) => f(&mut update.target, true),
        Statement::Merge(merge) => f(&mut merge.target, true),
        Statement::Insert(insert) => {
            if let InsertMode::OverwriteWhere(replace) = &mut insert.mode {
                f(&mut replace.target, false);
            }
        }
        Statement::Query(_) => {}
    }
}
