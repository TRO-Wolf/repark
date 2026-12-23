use repark_plan_logical::{Column, Expr, Grouping, Ids, Lambda, Plan, SetKind};
use repark_types::DataType;

use super::super::{GROUPED, OUTSIDE, UNAGGREGATED, UNEQUAL};
use super::branches::{
    Condition, by, call, count, counted, equal, exists, int, relation, selected,
};
use super::{found, outer, query, scalar};

type Built = fn(&mut Ids, &Column, &Column, Plan) -> Plan;

fn lambda(ids: &mut Ids) -> Expr {
    Expr::Lambda(Lambda {
        parameters: vec![ids.column("x", DataType::Integer, true)],
        body: Box::new(int(1)),
    })
}

fn two_held(lambda_first: bool) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let value = lambda(&mut ids);
    let applied = ids.column("f", DataType::Integer, true).define(value);
    let tested = ids.column("e", DataType::Boolean, false).define(exists());
    let items = if lambda_first {
        vec![applied, tested]
    } else {
        vec![tested, applied]
    };
    found(&query(base.project(items), &a))
}

#[test]
fn of_two_held_kinds_the_first_found_is_recorded() {
    assert_eq!(two_held(true).as_deref(), Some("Lambda"));
    assert_eq!(two_held(false).as_deref(), Some("Subquery EXISTS"));
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let value = lambda(&mut ids);
    let applied = ids.column("f", DataType::Integer, true).define(value);
    let plan = base.filter(exists()).project(vec![applied]);
    assert_eq!(found(&query(plan, &a)).as_deref(), Some("Lambda"));
}

fn correlated_scalar(ids: &mut Ids, a: &Column) -> Expr {
    let (b, inner) = relation(ids, "b");
    let inner = counted(ids, inner.filter(equal(a, &b)));
    scalar(inner, &[a])
}

fn placed(at: usize, in_call: bool) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let mut values = vec![int(1), int(2), int(3)];
    values[at] = correlated_scalar(&mut ids, &a);
    let items = if in_call {
        vec![
            ids.column("s", DataType::Integer, true)
                .define(call("coalesce", values)),
        ]
    } else {
        values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                ids.column(&format!("s{index}"), DataType::Integer, true)
                    .define(value)
            })
            .collect()
    };
    found(&query(base.project(items), &a))
}

#[test]
fn a_correlated_scalar_subquery_in_any_item_argument_or_node_has_its_place() {
    for at in 0..3 {
        assert_eq!(placed(at, false), None, "projection item {at}");
        assert_eq!(placed(at, true), None, "call argument {at}");
    }
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let value = correlated_scalar(&mut ids, &a);
    let plan = base
        .filter(call("=", vec![value, int(0)]))
        .project(vec![a.keep()]);
    assert_eq!(found(&query(plan, &a)), None);
}

#[test]
fn an_uncorrelated_scalar_subquery_reaches_the_bridge_in_any_place() {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (_, inner) = relation(&mut ids, "b");
    let projected = base.project(vec![
        ids.column("s", DataType::Integer, true)
            .define(scalar(inner, &[])),
    ]);
    assert_eq!(found(&query(projected, &a)), None);
    let (_, inner) = relation(&mut ids, "c");
    let column = ids.column("v", DataType::Integer, true);
    let listed = Plan::values(vec![column], vec![vec![scalar(inner, &[])]]);
    assert_eq!(found(&query(listed, &a)), None);
}

fn read_outside(at: usize, aggregated: bool) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let mut values = vec![b.reference(), b.reference(), b.reference()];
    values[at] = outer(&a, 1);
    let input = inner.filter(equal(&a, &b));
    let inner = if aggregated {
        let counts = values
            .into_iter()
            .map(|value| count(&mut ids, vec![value]))
            .collect();
        input.aggregate(Vec::new(), Grouping::Plain, counts)
    } else {
        let items = values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                ids.column(&format!("c{index}"), DataType::Integer, true)
                    .define(value)
            })
            .collect();
        counted(&mut ids, input.project(items))
    };
    selected(&mut ids, &a, base, inner)
}

fn read_in_argument(at: usize) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let mut arguments = vec![b.reference(), b.reference(), b.reference()];
    arguments[at] = outer(&a, 1);
    let counting = count(&mut ids, vec![call("coalesce", arguments)]);
    let inner = inner
        .filter(equal(&a, &b))
        .aggregate(Vec::new(), Grouping::Plain, vec![counting]);
    selected(&mut ids, &a, base, inner)
}

#[test]
fn an_outer_read_outside_a_filter_in_an_earlier_or_middle_item_is_held() {
    for at in 0..3 {
        assert_eq!(
            read_outside(at, true).as_deref(),
            Some(OUTSIDE),
            "aggregate {at} of three reads the outer column"
        );
        assert_eq!(
            read_outside(at, false).as_deref(),
            Some(OUTSIDE),
            "projection item {at} of three reads the outer column"
        );
        assert_eq!(
            read_in_argument(at).as_deref(),
            Some(OUTSIDE),
            "argument {at} of three reads the outer column"
        );
    }
}

fn greater(a: &Column, b: &Column) -> Expr {
    call(">", vec![b.reference(), outer(a, 1)])
}

fn and(arguments: Vec<Expr>) -> Expr {
    call("and", arguments)
}

#[test]
fn an_unequal_conjunct_in_any_position_of_a_correlation_is_held() {
    let cases: [(&str, Condition); 4] = [
        (
            "(inner > outer AND inner = outer) AND inner = outer",
            |a, b| and(vec![and(vec![greater(a, b), equal(a, b)]), equal(a, b)]),
        ),
        (
            "(inner = outer AND inner > outer) AND inner = outer",
            |a, b| and(vec![and(vec![equal(a, b), greater(a, b)]), equal(a, b)]),
        ),
        (
            "(inner = outer AND inner = outer) AND inner > outer",
            |a, b| and(vec![and(vec![equal(a, b), equal(a, b)]), greater(a, b)]),
        ),
        ("AND of three arguments, the middle one unequal", |a, b| {
            and(vec![equal(a, b), greater(a, b), equal(a, b)])
        }),
    ];
    for (shape, condition) in cases {
        assert_eq!(by(condition).as_deref(), Some(UNEQUAL), "{shape}");
    }
}

fn correlated_by(build: Built) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let (b, inner) = relation(&mut ids, "b");
    let inner = build(&mut ids, &a, &b, inner);
    selected(&mut ids, &a, base, inner)
}

fn unioned(at: usize) -> Option<String> {
    let mut ids = Ids::new();
    let (a, base) = relation(&mut ids, "a");
    let mut inputs = Vec::new();
    for index in 0..3 {
        let (b, input) = relation(&mut ids, "b");
        inputs.push(if index == at {
            input.filter(greater(&a, &b))
        } else {
            input
        });
    }
    let column = ids.column("u", DataType::Integer, true);
    let union = Plan::set_operation(SetKind::Union, false, inputs, vec![column]);
    let inner = counted(&mut ids, union);
    selected(&mut ids, &a, base, inner)
}

#[test]
fn the_first_correlation_kind_from_the_top_of_the_subquery_is_recorded() {
    let cases: [(&str, Built, &str); 4] = [
        (
            "an aggregate reading outer over an unequal filter",
            |ids, a, b, inner| {
                let counting = count(ids, vec![outer(a, 1)]);
                inner
                    .filter(greater(a, b))
                    .aggregate(Vec::new(), Grouping::Plain, vec![counting])
            },
            OUTSIDE,
        ),
        (
            "an unequal HAVING over an aggregate reading outer",
            |ids, a, b, inner| {
                let counting = count(ids, vec![outer(a, 1)]);
                let total = counting.column.clone();
                inner
                    .filter(equal(a, b))
                    .aggregate(Vec::new(), Grouping::Plain, vec![counting])
                    .filter(call(">", vec![total.reference(), outer(a, 1)]))
            },
            UNEQUAL,
        ),
        (
            "no aggregate over an unequal filter",
            |_, a, b, inner| inner.filter(greater(a, b)),
            UNAGGREGATED,
        ),
        (
            "grouping keys over an unequal filter",
            |ids, a, b, inner| {
                let key = ids
                    .column("g", DataType::Integer, true)
                    .define(b.reference());
                let counting = count(ids, Vec::new());
                inner
                    .filter(greater(a, b))
                    .aggregate(vec![key], Grouping::Plain, vec![counting])
            },
            GROUPED,
        ),
    ];
    for (shape, build, kind) in cases {
        assert_eq!(correlated_by(build).as_deref(), Some(kind), "{shape}");
    }
    for at in 0..3 {
        assert_eq!(
            unioned(at).as_deref(),
            Some(UNEQUAL),
            "input {at} of a three-input union"
        );
    }
}
