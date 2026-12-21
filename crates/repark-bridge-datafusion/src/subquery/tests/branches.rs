use datafusion::execution::session_state::SessionStateBuilder;
use repark_function_api::Mode;
use repark_plan_logical::{
    AggregateCall, AggregateDef, CastKind, Column, DependentKind, Expr, Grouping, Ids, JoinKind,
    Lambda, Plan, Subquery, SubqueryKind,
};
use repark_types::{DataType, Scalar};

use super::super::{GROUPED, OUTSIDE, UNAGGREGATED, UNEQUAL, correlated};
use super::{found, outer, query, scalar, signature};
use crate::Functions;

pub(super) type Condition = fn(&Column, &Column) -> Expr;

type Shaping = fn(&mut Ids, Plan) -> Plan;

type Placing = fn(Plan, Expr, &mut Ids, &Column) -> Plan;

type Negation = fn(&Column) -> Expr;

type Case<T> = (&'static str, T, Option<&'static str>);

pub(super) fn call(name: &str, arguments: Vec<Expr>) -> Expr {
    let types = vec![DataType::Integer; arguments.len()];
    Expr::call(signature(name, types, DataType::Boolean), arguments)
}

pub(super) fn int(value: i32) -> Expr {
    Expr::literal(Scalar::Integer(value))
}

fn cast(value: Expr) -> Expr {
    value.cast(
        DataType::Long,
        true,
        CastKind::Explicit,
        Mode::new(Vec::new()).unwrap(),
    )
}

pub(super) fn relation(ids: &mut Ids, name: &str) -> (Column, Plan) {
    let column = ids.column(name, DataType::Integer, true);
    let plan = Plan::one_row().project(vec![column.clone().define(int(1))]);
    (column, plan)
}

pub(super) fn count(ids: &mut Ids, arguments: Vec<Expr>) -> AggregateDef {
    AggregateDef {
        column: ids.column("n", DataType::Long, false),
        call: AggregateCall {
            signature: signature("count", Vec::new(), DataType::Long),
            arguments,
            distinct: false,
            filter: None,
            order: Vec::new(),
        },
    }
}

pub(super) fn counted(ids: &mut Ids, input: Plan) -> Plan {
    let counting = count(ids, Vec::new());
    input.aggregate(Vec::new(), Grouping::Plain, vec![counting])
}

pub(super) fn selected(ids: &mut Ids, a: &Column, base: Plan, inner: Plan) -> Option<String> {
    let plan = base.project(vec![
        a.keep(),
        ids.column("s", DataType::Long, true)
            .define(scalar(inner, &[a])),
    ]);
    found(&query(plan, a))
}

pub(super) fn by(condition: Condition) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let inner = counted(&mut ids, inner.filter(condition(&a, &b)));
    selected(&mut ids, &a, base, inner)
}

pub(super) fn equal(a: &Column, b: &Column) -> Expr {
    call("=", vec![b.reference(), outer(a, 1)])
}

fn shaped(shaping: Shaping) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let inner = shaping(&mut ids, inner.filter(equal(&a, &b)));
    selected(&mut ids, &a, base, inner)
}

fn place(at: Placing) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let inner = counted(&mut ids, inner.filter(equal(&a, &b)));
    let plan = at(base, scalar(inner, &[&a]), &mut ids, &a);
    found(&query(plan, &a))
}

pub(super) fn exists() -> Expr {
    Expr::Subquery(Subquery {
        kind: SubqueryKind::Exists,
        plan: Box::new(Plan::one_row()),
        correlation: Vec::new(),
        data_type: DataType::Boolean,
        nullable: false,
    })
}

fn listed(value: Expr) -> Expr {
    let mut ids = Ids::new();
    let (_, inner) = relation(&mut ids, "b");
    Expr::Subquery(Subquery {
        kind: SubqueryKind::In {
            values: vec![value],
        },
        plan: Box::new(inner),
        correlation: Vec::new(),
        data_type: DataType::Boolean,
        nullable: true,
    })
}

fn filtered(condition: Negation) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let plan = base.filter(condition(&a));
    found(&query(plan, &a))
}

fn correlations(cases: &[Case<Condition>]) {
    for (shape, condition, kind) in cases {
        assert_eq!(by(*condition).as_deref(), *kind, "{shape}");
    }
}

fn shapes(cases: &[Case<Shaping>]) {
    for (shape, shaping, kind) in cases {
        assert_eq!(shaped(*shaping).as_deref(), *kind, "{shape}");
    }
}

#[test]
fn each_comparison_or_disjunction_in_a_correlation_records_its_kind_or_reaches_the_bridge() {
    let cases: [Case<Condition>; 6] = [
        ("inner = outer", equal, None),
        (
            "outer = inner",
            |a, b| call("=", vec![outer(a, 1), b.reference()]),
            None,
        ),
        (
            "inner > outer",
            |a, b| call(">", vec![b.reference(), outer(a, 1)]),
            Some(UNEQUAL),
        ),
        (
            "inner <=> outer",
            |a, b| call("<=>", vec![b.reference(), outer(a, 1)]),
            Some(UNEQUAL),
        ),
        (
            "inner = outer OR inner IS NULL",
            |a, b| call("or", vec![equal(a, b), call("isnull", vec![b.reference()])]),
            Some(UNEQUAL),
        ),
        (
            "inner = outer OR inner = outer",
            |a, b| call("or", vec![equal(a, b), equal(a, b)]),
            Some(UNEQUAL),
        ),
    ];
    correlations(&cases);
}

#[test]
fn each_conjunction_in_a_correlation_records_its_kind_or_reaches_the_bridge() {
    let cases: [Case<Condition>; 5] = [
        (
            "inner = outer AND inner > outer",
            |a, b| {
                call(
                    "and",
                    vec![equal(a, b), call(">", vec![b.reference(), outer(a, 1)])],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "inner > outer AND inner = outer",
            |a, b| {
                call(
                    "and",
                    vec![call(">", vec![b.reference(), outer(a, 1)]), equal(a, b)],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "(inner = outer AND inner = outer) AND inner > outer",
            |a, b| {
                call(
                    "and",
                    vec![
                        call("and", vec![equal(a, b), equal(a, b)]),
                        call(">", vec![b.reference(), outer(a, 1)]),
                    ],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "inner > outer AND (inner = outer AND inner = outer)",
            |a, b| {
                call(
                    "and",
                    vec![
                        call(">", vec![b.reference(), outer(a, 1)]),
                        call("and", vec![equal(a, b), equal(a, b)]),
                    ],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "inner = outer AND inner > 1",
            |a, b| {
                call(
                    "and",
                    vec![equal(a, b), call(">", vec![b.reference(), int(1)])],
                )
            },
            None,
        ),
    ];
    correlations(&cases);
}

#[test]
fn each_side_of_a_correlation_equality_records_its_kind_or_reaches_the_bridge() {
    let cases: [Case<Condition>; 9] = [
        (
            "inner + 1 = outer",
            |a, b| {
                call(
                    "=",
                    vec![call("+", vec![b.reference(), int(1)]), outer(a, 1)],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "inner = outer + inner",
            |a, b| {
                call(
                    "=",
                    vec![b.reference(), call("+", vec![outer(a, 1), b.reference()])],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "outer + inner = inner",
            |a, b| {
                call(
                    "=",
                    vec![call("+", vec![outer(a, 1), b.reference()]), b.reference()],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "inner = outer + 1",
            |a, b| {
                call(
                    "=",
                    vec![b.reference(), call("+", vec![outer(a, 1), int(1)])],
                )
            },
            None,
        ),
        (
            "CAST(inner) = outer",
            |a, b| call("=", vec![cast(b.reference()), outer(a, 1)]),
            None,
        ),
        (
            "outer = CAST(inner)",
            |a, b| call("=", vec![outer(a, 1), cast(b.reference())]),
            None,
        ),
        (
            "CAST(inner + 1) = outer",
            |a, b| {
                call(
                    "=",
                    vec![cast(call("+", vec![b.reference(), int(1)])), outer(a, 1)],
                )
            },
            Some(UNEQUAL),
        ),
        (
            "1 = outer",
            |a, _| call("=", vec![int(1), outer(a, 1)]),
            Some(UNEQUAL),
        ),
        (
            "outer = outer",
            |a, _| call("=", vec![outer(a, 1), outer(a, 1)]),
            Some(UNEQUAL),
        ),
    ];
    correlations(&cases);
}

#[test]
fn each_projection_or_having_filter_over_an_aggregate_reaches_the_bridge_or_is_held() {
    let cases: [Case<Shaping>; 8] = [
        ("an aggregate", counted, None),
        (
            "a projection over an aggregate",
            |ids, input| {
                let top = counted(ids, input);
                top.project(vec![ids.column("p", DataType::Long, false).define(int(1))])
            },
            None,
        ),
        (
            "two projections over an aggregate",
            |ids, input| {
                let top = counted(ids, input)
                    .project(vec![ids.column("p", DataType::Long, false).define(int(1))]);
                top.project(vec![ids.column("q", DataType::Long, false).define(int(2))])
            },
            None,
        ),
        (
            "a filter over an aggregate",
            |ids, input| counted(ids, input).filter(call(">", vec![int(1), int(0)])),
            None,
        ),
        (
            "a projection over a filter over an aggregate",
            |ids, input| {
                let top = counted(ids, input).filter(call(">", vec![int(1), int(0)]));
                top.project(vec![ids.column("p", DataType::Long, false).define(int(1))])
            },
            None,
        ),
        (
            "a filter over a projection over an aggregate",
            |ids, input| {
                let top = counted(ids, input)
                    .project(vec![ids.column("p", DataType::Long, false).define(int(1))]);
                top.filter(call(">", vec![int(1), int(0)]))
            },
            None,
        ),
        (
            "a projection over a filter over a projection over an aggregate",
            |ids, input| {
                let top = counted(ids, input)
                    .project(vec![ids.column("p", DataType::Long, false).define(int(1))]);
                let top = top.filter(call(">", vec![int(1), int(0)]));
                top.project(vec![ids.column("q", DataType::Long, false).define(int(2))])
            },
            None,
        ),
        (
            "a filter over two projections over an aggregate",
            |ids, input| {
                let top = counted(ids, input)
                    .project(vec![ids.column("p", DataType::Long, false).define(int(1))]);
                let top = top.project(vec![ids.column("q", DataType::Long, false).define(int(2))]);
                top.filter(call(">", vec![int(1), int(0)]))
            },
            None,
        ),
    ];
    shapes(&cases);
}

#[test]
fn each_aggregate_content_records_its_kind_or_reaches_the_bridge() {
    let cases: [Case<Shaping>; 7] = [
        (
            "a filter over a filter over an aggregate",
            |ids, input| {
                let top = counted(ids, input).filter(call(">", vec![int(1), int(0)]));
                top.filter(call(">", vec![int(2), int(0)]))
            },
            Some(UNAGGREGATED),
        ),
        (
            "a filter over a projection over no aggregate",
            |ids, input| {
                let top =
                    input.project(vec![ids.column("p", DataType::Long, false).define(int(1))]);
                top.filter(call(">", vec![int(1), int(0)]))
            },
            Some(UNAGGREGATED),
        ),
        ("no aggregate", |_, input| input, Some(UNAGGREGATED)),
        (
            "an aggregate of no aggregate call",
            |_, input| input.aggregate(Vec::new(), Grouping::Plain, Vec::new()),
            Some(UNAGGREGATED),
        ),
        (
            "an aggregate with a key",
            |ids, input| {
                let counting = count(ids, Vec::new());
                let key = ids.column("g", DataType::Integer, false).define(int(1));
                input.aggregate(vec![key], Grouping::Plain, vec![counting])
            },
            Some(GROUPED),
        ),
        (
            "an aggregate with a key and no aggregate call",
            |ids, input| {
                let key = ids.column("g", DataType::Integer, false).define(int(1));
                input.aggregate(vec![key], Grouping::Plain, Vec::new())
            },
            Some(UNAGGREGATED),
        ),
        (
            "grouping sets of no key",
            |ids, input| {
                let counting = count(ids, Vec::new());
                let id = ids.column("gid", DataType::Long, false);
                input.aggregate(
                    Vec::new(),
                    Grouping::Sets {
                        sets: vec![Vec::new()],
                        id,
                    },
                    vec![counting],
                )
            },
            Some(GROUPED),
        ),
    ];
    shapes(&cases);
}

#[test]
fn an_outer_read_anywhere_in_the_subquery_plan_is_found() {
    let cases: [Case<Shaping>; 2] = [
        (
            "an outer read in a later projection item",
            |ids, input| {
                let b = ids.column("c", DataType::Integer, true);
                let read = ids.column("o", DataType::Integer, true);
                let kept = input.project(vec![b.define(int(1)), read.define(outer_a())]);
                counted(ids, kept)
            },
            Some(OUTSIDE),
        ),
        (
            "an outer read in an aggregate argument",
            |ids, input| {
                let counting = count(ids, vec![outer_a()]);
                input.aggregate(Vec::new(), Grouping::Plain, vec![counting])
            },
            Some(OUTSIDE),
        ),
    ];
    shapes(&cases);
}

fn outer_a() -> Expr {
    let mut ids = Ids::new();
    let a = ids.column("a", DataType::Integer, true);
    outer(&a, 1)
}

fn joined(correlation_on_right: bool, condition: Condition) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, left) = relation(&mut ids, "b");
    let (c, right) = relation(&mut ids, "c");
    let (left, right) = if correlation_on_right {
        (left, right.filter(condition(&a, &c)))
    } else {
        (left.filter(condition(&a, &b)), right)
    };
    let inner = counted(&mut ids, left.join(right, JoinKind::Inner, None));
    selected(&mut ids, &a, base, inner)
}

#[test]
fn a_correlation_on_either_input_of_a_join_inside_the_subquery_is_classified() {
    let unequal: Condition = |a, b| call(">", vec![b.reference(), outer(a, 1)]);
    assert_eq!(joined(true, unequal).as_deref(), Some(UNEQUAL));
    assert_eq!(joined(false, unequal).as_deref(), Some(UNEQUAL));
    assert_eq!(joined(true, equal), None);
    assert_eq!(joined(false, equal), None);
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, left) = relation(&mut ids, "b");
    let (_, right) = relation(&mut ids, "c");
    let on = left.join(right, JoinKind::Inner, Some(equal(&a, &b)));
    let inner = counted(&mut ids, on);
    assert_eq!(
        selected(&mut ids, &a, base, inner).as_deref(),
        Some(OUTSIDE)
    );
}

#[test]
fn a_correlated_scalar_subquery_is_held_in_every_place_but_a_projection_or_a_filter() {
    let cases: [Case<Placing>; 5] = [
        (
            "project",
            |base, value, ids, _| {
                base.project(vec![ids.column("s", DataType::Long, true).define(value)])
            },
            None,
        ),
        (
            "filter",
            |base, value, _, _| base.filter(call("=", vec![value, int(0)])),
            None,
        ),
        (
            "join",
            |base, value, ids, a| {
                let (_, right) = relation(ids, "c");
                base.join(
                    right,
                    JoinKind::Inner,
                    Some(call("=", vec![a.reference(), value])),
                )
            },
            Some("Subquery scalar correlated in Join"),
        ),
        (
            "aggregate",
            |base, value, ids, _| {
                let key = ids.column("g", DataType::Long, true).define(value);
                base.aggregate(vec![key], Grouping::Plain, Vec::new())
            },
            Some("Subquery scalar correlated in Aggregate"),
        ),
        (
            "values",
            |_, value, ids, _| {
                let column = ids.column("v", DataType::Long, true);
                Plan::values(vec![column], vec![vec![value]])
            },
            Some("Subquery scalar correlated in Values"),
        ),
    ];
    for (holder, at, kind) in cases {
        assert_eq!(place(at).as_deref(), kind, "{holder}");
    }
}

#[test]
fn a_correlated_scalar_subquery_of_no_known_place_is_held() {
    let mut ids = Ids::new();
    let (a, _) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let inner = counted(&mut ids, inner.filter(equal(&a, &b)));
    let Expr::Subquery(subquery) = scalar(inner, &[&a]) else {
        panic!("a subquery");
    };
    let state = SessionStateBuilder::new().with_default_features().build();
    assert_eq!(
        correlated(&subquery, None, &Functions::of(&state)).as_deref(),
        Some("Subquery scalar correlated in an unknown place")
    );
}

#[test]
fn only_a_direct_not_negates_a_subquery_kind() {
    let cases: [(&str, Negation, &str); 7] = [
        ("EXISTS", |_| exists(), "Subquery EXISTS"),
        (
            "NOT EXISTS",
            |_| call("not", vec![exists()]),
            "Subquery NOT EXISTS",
        ),
        (
            "NOT (a > 1 OR EXISTS)",
            |a| {
                call(
                    "not",
                    vec![call(
                        "or",
                        vec![call(">", vec![a.reference(), int(1)]), exists()],
                    )],
                )
            },
            "Subquery EXISTS",
        ),
        (
            "EXISTS IS NULL",
            |_| call("isnull", vec![exists()]),
            "Subquery EXISTS",
        ),
        ("a IN", |a| listed(a.reference()), "Subquery IN"),
        (
            "NOT a IN",
            |a| call("not", vec![listed(a.reference())]),
            "Subquery NOT IN",
        ),
        (
            "NOT (a IN AND a > 1)",
            |a| {
                call(
                    "not",
                    vec![call(
                        "and",
                        vec![
                            listed(a.reference()),
                            call(">", vec![a.reference(), int(1)]),
                        ],
                    )],
                )
            },
            "Subquery IN",
        ),
    ];
    for (shape, condition, kind) in cases {
        assert_eq!(filtered(condition).as_deref(), Some(kind), "{shape}");
    }
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let plan = base.project(vec![
        a.keep(),
        ids.column("e", DataType::Boolean, false).define(exists()),
    ]);
    assert_eq!(found(&query(plan, &a)).as_deref(), Some("Subquery EXISTS"));
}

#[test]
fn a_dependent_join_is_held_by_its_name() {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (_, inner) = relation(&mut ids, "b");
    let plan = base.dependent_join(inner, DependentKind::Single, None, Vec::new());
    assert_eq!(found(&query(plan, &a)).as_deref(), Some("DependentJoin"));
}

#[test]
fn a_lambda_is_held_by_its_name() {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let parameter = ids.column("x", DataType::Integer, true);
    let lambda = Expr::Lambda(Lambda {
        parameters: vec![parameter],
        body: Box::new(int(1)),
    });
    let plan = base.project(vec![
        a.keep(),
        ids.column("f", DataType::Integer, true).define(lambda),
    ]);
    assert_eq!(found(&query(plan, &a)).as_deref(), Some("Lambda"));
}

use repark_plan_logical::{
    Call, Frame, FrameBound, FrameUnit, SortKey, WindowCall, WindowDef, WindowFunction,
};

fn windowed(base: Plan, value: Expr, ids: &mut Ids) -> Plan {
    let call = WindowCall {
        function: WindowFunction::Aggregate(Box::new(count(ids, Vec::new()).call)),
        partition: vec![value],
        order: Vec::new(),
        frame: Frame {
            unit: FrameUnit::Rows,
            start: FrameBound::UnboundedPreceding,
            end: FrameBound::UnboundedFollowing,
        },
    };
    base.window(vec![WindowDef {
        column: ids.column("w", DataType::Long, false),
        call,
    }])
}

#[test]
fn a_correlated_scalar_subquery_in_each_plan_kind_that_holds_an_expression_records_its_place() {
    let cases: [Case<Placing>; 9] = [
        (
            "Values",
            |_, value, ids, _| {
                let column = ids.column("v", DataType::Long, true);
                Plan::values(vec![column], vec![vec![value]])
            },
            Some("Subquery scalar correlated in Values"),
        ),
        (
            "Project",
            |base, value, ids, _| {
                base.project(vec![ids.column("s", DataType::Long, true).define(value)])
            },
            None,
        ),
        (
            "Filter",
            |base, value, _, _| base.filter(call("=", vec![value, int(0)])),
            None,
        ),
        (
            "Join",
            |base, value, ids, a| {
                let (_, right) = relation(ids, "c");
                base.join(
                    right,
                    JoinKind::Inner,
                    Some(call("=", vec![a.reference(), value])),
                )
            },
            Some("Subquery scalar correlated in Join"),
        ),
        (
            "DependentJoin",
            |base, value, ids, a| {
                let (_, right) = relation(ids, "c");
                base.dependent_join(
                    right,
                    DependentKind::Inner,
                    Some(call("=", vec![a.reference(), value])),
                    Vec::new(),
                )
            },
            Some("DependentJoin"),
        ),
        (
            "Aggregate",
            |base, value, ids, _| {
                let key = ids.column("g", DataType::Long, true).define(value);
                base.aggregate(vec![key], Grouping::Plain, Vec::new())
            },
            Some("Subquery scalar correlated in Aggregate"),
        ),
        (
            "Window",
            |base, value, ids, _| windowed(base, value, ids),
            Some("Subquery scalar correlated in Window"),
        ),
        (
            "Generate",
            |base, value, ids, _| {
                let call = Call {
                    signature: signature("explode", vec![DataType::Long], DataType::Long),
                    arguments: vec![value],
                };
                base.generate(call, false, vec![ids.column("e", DataType::Long, true)])
            },
            Some("Subquery scalar correlated in Generate"),
        ),
        (
            "Sort",
            |base, value, _, _| {
                base.sort(vec![SortKey {
                    value,
                    ascending: true,
                    nulls_first: true,
                }])
            },
            Some("Subquery scalar correlated in Sort"),
        ),
    ];
    for (holder, at, kind) in cases {
        assert_eq!(place(at).as_deref(), kind, "{holder}");
    }
}

#[test]
fn an_outer_read_below_a_filter_with_no_outer_read_is_held_outside_a_filter() {
    let having: Shaping = |ids, input| {
        let counting = count(ids, vec![outer_a()]);
        let counted = counting.column.reference();
        input
            .aggregate(Vec::new(), Grouping::Plain, vec![counting])
            .filter(call(">", vec![counted, int(0)]))
    };
    assert_eq!(shaped(having).as_deref(), Some(OUTSIDE));
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let read = ids.column("o", DataType::Integer, true);
    let below = inner.project(vec![b.keep(), read.define(outer(&a, 1))]);
    let inner = counted(&mut ids, below.filter(equal(&a, &b)));
    assert_eq!(
        selected(&mut ids, &a, base, inner).as_deref(),
        Some(OUTSIDE)
    );
}
