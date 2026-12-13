use repark_error::stack::PLAN_NESTING_LIMIT;
use repark_error::text::print_value;
use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_plan_logical::{
    DependentKind, Explain, Expr, Invariant, Node, Plan, Statement, Subquery, SubqueryKind,
    explain, nesting, validate, walk,
};
use repark_types::{DataType, Scalar};

fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(work)
        .unwrap()
        .join()
        .unwrap();
}

fn truth() -> Expr {
    Expr::Literal(Scalar::Boolean(true))
}

fn not() -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::builtin("not").unwrap(),
        vec![DataType::Boolean],
        Output::Value {
            data_type: DataType::Boolean,
            nullable: false,
        },
        Mode::default(),
        false,
    )
    .unwrap()
}

fn filters(levels: usize, base: Plan) -> Plan {
    let mut plan = base;
    for _ in 0..levels {
        plan = plan.filter(truth());
    }
    plan
}

fn calls(levels: usize, base: Expr) -> Expr {
    let mut value = base;
    for _ in 0..levels {
        value = Expr::call(not(), vec![value]);
    }
    value
}

fn operator_chain(levels: usize) -> Statement {
    Statement::query(filters(levels, Plan::one_row()), &[])
}

fn expression_chain(levels: usize) -> Statement {
    Statement::query(Plan::one_row().filter(calls(levels, truth())), &[])
}

fn both(levels: usize) -> Statement {
    let inner = Plan::one_row().dependent_join(
        filters(1_024, Plan::one_row()),
        DependentKind::Inner,
        None,
        Vec::new(),
    );
    let exists = Expr::Subquery(Subquery {
        kind: SubqueryKind::Exists,
        plan: Box::new(inner),
        correlation: Vec::new(),
        data_type: DataType::Boolean,
        nullable: false,
    });
    let condition = calls(512, exists);
    Statement::query(filters(levels, Plan::one_row().filter(condition)), &[])
}

fn deepest(build: fn(usize) -> Statement) -> usize {
    let mut low = 1;
    let mut high = PLAN_NESTING_LIMIT;
    while low < high {
        let middle = (low + high).div_ceil(2);
        if nesting(&build(middle)).is_ok_and(|depth| depth <= PLAN_NESTING_LIMIT) {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    low
}

fn unchain(statement: Statement) {
    let Statement::Query(query) = statement else {
        return;
    };
    let mut plans = vec![query.input];
    let mut exprs: Vec<Expr> = Vec::new();
    loop {
        if let Some(plan) = plans.pop() {
            match plan {
                Plan::Filter(node) => {
                    plans.push(*node.input);
                    exprs.push(node.condition);
                }
                Plan::DependentJoin(node) => {
                    plans.push(*node.outer);
                    plans.push(*node.inner);
                }
                other => drop(other),
            }
        } else if let Some(value) = exprs.pop() {
            match value {
                Expr::Call(mut call) => exprs.append(&mut call.arguments),
                Expr::Subquery(subquery) => plans.push(*subquery.plan),
                other => drop(other),
            }
        } else {
            break;
        }
    }
}

fn at_the_limit(build: fn(usize) -> Statement) {
    on_small_stack(move || {
        let levels = deepest(build);
        let plan = build(levels);
        assert_eq!(nesting(&plan).unwrap(), PLAN_NESTING_LIMIT);
        validate(&plan).unwrap();
        let shown = explain(&plan, Explain { types: true }).unwrap();
        assert!(shown.starts_with("Query []"));
        let text = plan.to_text().unwrap();
        let back = Statement::from_text(&text).unwrap();
        assert!(back == plan, "read back unequal");
        let copy = plan.clone();
        assert!(copy == plan, "a clone compares unequal");
        let mut nodes = 0usize;
        walk(&plan, &mut |node| {
            if matches!(node, Node::Plan(_) | Node::Expr(_)) {
                nodes += 1;
            }
        });
        assert!(nodes >= levels);
        assert!(format!("{plan:?}").starts_with("Query"));
        let past = build(levels + 1);
        let error = validate(&past).unwrap_err();
        assert_eq!(Invariant::of(&error), Some(Invariant::Depth));
        assert!(
            error.message().contains("limit of 4096"),
            "{}",
            error.message()
        );
        let past_text = print_value(&past).expect("a stored text");
        let refused = Statement::from_text(&past_text).unwrap_err();
        assert!(
            refused.message().contains("limit of 4096"),
            "{}",
            refused.message()
        );
        assert!(past.to_text().is_err());
        unchain(past);
        unchain(back);
        unchain(copy);
        drop(plan);
    });
}

#[test]
fn an_operator_chain_at_the_limit_works_on_a_small_stack() {
    at_the_limit(operator_chain);
}

#[test]
fn an_expression_chain_at_the_limit_works_on_a_small_stack() {
    at_the_limit(expression_chain);
}

#[test]
fn a_dependent_join_inside_an_expression_inside_an_operator_at_the_limit() {
    at_the_limit(both);
}
