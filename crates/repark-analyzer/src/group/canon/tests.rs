use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature, Setting};
use repark_plan_logical::{
    Call, Cast, CastKind, ColumnId, ElementAccess, Expr as Bound, Reference,
};
use repark_types::{DataType, DecimalType, Scalar};

use super::{Side, Verdict, same, verdict};
use crate::rules::{Canonical, Domain};

const SPARK: Canonical = Canonical {
    chained: &["+", "*", "&", "|", "^", "and", "or", "greatest", "least"],
    domains: &[
        ("+", Domain::Numeric),
        ("*", Domain::Numeric),
        ("&", Domain::Integral),
        ("|", Domain::Integral),
        ("^", Domain::Integral),
        ("and", Domain::Boolean),
        ("or", Domain::Boolean),
    ],
    unordered: &["=", "<=>"],
    mirrored: &[(">", "<"), (">=", "<=")],
    complements: &[("<", ">="), ("<=", ">"), (">", "<="), (">=", "<")],
    negation: "not",
    listed: "in",
    unsure: &["element_at", "get"],
    unsure_prefixes: &["try_"],
    summed: "+",
};

fn column(id: u64, data_type: DataType) -> Bound {
    Bound::Column(Reference {
        id: ColumnId::new(id),
        data_type,
        nullable: true,
    })
}

fn k() -> Bound {
    column(1, DataType::Integer)
}

fn id() -> Bound {
    column(2, DataType::Integer)
}

fn v() -> Bound {
    column(3, DataType::Long)
}

fn d() -> Bound {
    column(4, DataType::Decimal(DecimalType::new(10, 2).unwrap()))
}

fn int(value: i32) -> Bound {
    Bound::Literal(Scalar::Integer(value))
}

fn moded(mode: Mode, name: &str, output: DataType, arguments: Vec<Bound>) -> Bound {
    let types = arguments.iter().map(Bound::data_type).collect();
    let signature = ResolvedSignature::new(
        FunctionId::builtin(name).unwrap(),
        types,
        Output::Value {
            data_type: output,
            nullable: true,
        },
        mode,
        false,
    )
    .unwrap();
    Bound::Call(Call {
        signature,
        arguments,
    })
}

fn call(name: &str, output: DataType, arguments: Vec<Bound>) -> Bound {
    moded(Mode::default(), name, output, arguments)
}

fn add(left: Bound, right: Bound) -> Bound {
    let output = left.data_type();
    call("+", output, vec![left, right])
}

fn test(name: &str, left: Bound, right: Bound) -> Bound {
    call(name, DataType::Boolean, vec![left, right])
}

fn long(input: Bound) -> Bound {
    Bound::Cast(Cast {
        input: Box::new(input),
        data_type: DataType::Long,
        nullable: true,
        kind: CastKind::Implicit,
        mode: Mode::default(),
    })
}

fn plain(value: &Bound) -> Side<'_> {
    Side {
        value,
        varies: false,
    }
}

fn judged(written: &Bound, key: &Bound) -> Verdict {
    verdict(&plain(written), &plain(key), &SPARK)
}

#[test]
fn a_sum_with_its_operands_swapped_is_the_key() {
    assert!(same(&add(int(1), k()), &add(k(), int(1)), &SPARK));
}

#[test]
fn a_difference_with_its_operands_swapped_is_not_the_key() {
    let written = call("-", DataType::Integer, vec![int(1), k()]);
    let key = call("-", DataType::Integer, vec![k(), int(1)]);
    assert!(!same(&written, &key, &SPARK));
    assert_eq!(judged(&written, &key), Verdict::Unsure);
}

#[test]
fn a_chain_flattens_through_nesting_and_sorts_its_operands() {
    let written = add(add(int(1), id()), k());
    let key = add(k(), add(id(), int(1)));
    assert!(same(&written, &key, &SPARK));
}

#[test]
fn a_cast_splits_a_chain() {
    let written = add(add(v(), long(k())), long(id()));
    let key = add(long(add(k(), id())), v());
    assert!(!same(&written, &key, &SPARK));
    let split = add(add(long(k()), v()), long(id()));
    assert!(same(&written, &split, &SPARK));
}

#[test]
fn operands_of_two_evaluation_modes_never_merge() {
    let ansi = Mode::new(vec![Setting::Ansi(true)]).unwrap();
    let inner = |left, right| moded(ansi.clone(), "+", DataType::Integer, vec![left, right]);
    let written = add(inner(k(), int(1)), id());
    let key = add(inner(k(), id()), int(1));
    assert!(!same(&written, &key, &SPARK));
    let control = add(add(k(), int(1)), id());
    assert!(same(&control, &add(add(k(), id()), int(1)), &SPARK));
}

#[test]
fn a_call_outside_the_chained_list_keeps_its_argument_order() {
    let written = call("coalesce", DataType::Integer, vec![id(), k()]);
    let key = call("coalesce", DataType::Integer, vec![k(), id()]);
    assert!(!same(&written, &key, &SPARK));
    let swapped = call("-", DataType::Integer, vec![id(), k()]);
    assert!(!same(
        &swapped,
        &call("-", DataType::Integer, vec![k(), id()]),
        &SPARK
    ));
}

#[test]
fn equality_and_null_safe_equality_are_unordered() {
    assert!(same(&test("=", id(), k()), &test("=", k(), id()), &SPARK));
    assert!(same(
        &test("<=>", id(), k()),
        &test("<=>", k(), id()),
        &SPARK
    ));
}

#[test]
fn greater_is_written_as_the_mirrored_less() {
    assert!(same(&test(">", id(), k()), &test("<", k(), id()), &SPARK));
    assert!(same(&test(">=", id(), k()), &test("<=", k(), id()), &SPARK));
    assert!(!same(&test("<", id(), k()), &test("<", k(), id()), &SPARK));
    assert!(!same(&test(">", id(), k()), &test(">", k(), id()), &SPARK));
}

#[test]
fn not_over_an_order_comparison_is_its_complement() {
    let not = |inner| call("not", DataType::Boolean, vec![inner]);
    assert!(same(
        &not(test(">", k(), id())),
        &test("<=", k(), id()),
        &SPARK
    ));
    assert!(same(
        &not(test("<", k(), id())),
        &test(">=", k(), id()),
        &SPARK
    ));
    assert!(!same(
        &not(test(">", k(), id())),
        &test("<", k(), id()),
        &SPARK
    ));
    let twice = not(not(test("=", k(), id())));
    assert!(!same(&twice, &test("=", k(), id()), &SPARK));
}

#[test]
fn an_in_list_sorts_and_keeps_its_duplicates() {
    let listed = |values: Vec<Bound>| call("in", DataType::Boolean, values);
    let written = listed(vec![k(), int(3), int(1), int(2)]);
    assert!(same(
        &written,
        &listed(vec![k(), int(1), int(2), int(3)]),
        &SPARK
    ));
    let doubled = listed(vec![k(), int(1), int(2), int(2)]);
    assert!(!same(&doubled, &listed(vec![k(), int(1), int(2)]), &SPARK));
    let moved = listed(vec![int(1), k(), int(2)]);
    assert!(!same(&moved, &listed(vec![k(), int(1), int(2)]), &SPARK));
}

#[test]
fn an_in_list_with_other_duplicates_is_not_the_key() {
    let listed = |values: Vec<Bound>| call("in", DataType::Boolean, values);
    let written = listed(vec![k(), int(1), int(2), int(2)]);
    assert!(!same(
        &written,
        &listed(vec![k(), int(1), int(1), int(2)]),
        &SPARK
    ));
}

#[test]
fn a_literal_of_another_type_is_not_the_same_literal() {
    let written = add(v(), Bound::Literal(Scalar::Long(1)));
    assert!(!same(&written, &add(v(), int(1)), &SPARK));
}

#[test]
fn a_chained_call_without_operands_keeps_its_leaf_count() {
    let empty = call("+", DataType::Integer, Vec::new());
    let single = call("+", DataType::Integer, vec![k()]);
    assert!(!same(&add(k(), empty), &single, &SPARK));
}

#[test]
fn a_literal_keeps_its_type_in_the_form_and_not_in_the_loose_test() {
    let written = add(long(k()), Bound::Literal(Scalar::Long(1)));
    let key = add(k(), int(1));
    assert!(!same(&written, &key, &SPARK));
    assert_eq!(judged(&written, &key), Verdict::Unsure);
}

#[test]
fn a_bare_key_inside_another_expression_is_different() {
    let written = add(k(), id());
    assert_eq!(judged(&written, &k()), Verdict::Different);
    assert_eq!(judged(&add(long(k()), v()), &k()), Verdict::Unsure);
    assert_eq!(judged(&v(), &k()), Verdict::Different);
}

#[test]
fn a_regrouped_chain_is_not_the_key() {
    let written = add(add(id(), k()), int(1));
    let key = add(int(1), k());
    assert!(!same(&written, &key, &SPARK));
    assert_eq!(judged(&written, &key), Verdict::Different);
}

#[test]
fn a_varying_side_is_unsure_and_never_the_key() {
    let written = add(k(), int(7));
    let varied = Side {
        value: &written,
        varies: true,
    };
    assert_eq!(verdict(&varied, &plain(&written), &SPARK), Verdict::Unsure);
    assert_eq!(verdict(&plain(&written), &varied, &SPARK), Verdict::Unsure);
}

#[test]
fn an_element_access_a_try_call_and_a_decimal_chain_are_unsure() {
    let array = column(5, DataType::array(DataType::Integer, true));
    let element = Bound::Element(ElementAccess {
        input: Box::new(array),
        key: Box::new(int(0)),
        mode: Mode::default(),
        data_type: DataType::Integer,
        nullable: true,
    });
    assert_eq!(judged(&add(element, v()), &k()), Verdict::Unsure);
    let tried = call("try_add", DataType::Integer, vec![v(), int(1)]);
    assert_eq!(judged(&tried, &k()), Verdict::Unsure);
    let decimal = d().data_type();
    let chain = call(
        "+",
        decimal.clone(),
        vec![call("+", decimal, vec![d(), d()]), v()],
    );
    assert_eq!(judged(&chain, &k()), Verdict::Unsure);
    assert_eq!(judged(&add(d(), v()), &k()), Verdict::Different);
}

#[test]
fn the_literal_table_compares_trees_as_written() {
    assert!(!same(
        &add(int(1), k()),
        &add(k(), int(1)),
        &Canonical::LITERAL
    ));
    assert!(same(
        &add(k(), int(1)),
        &add(k(), int(1)),
        &Canonical::LITERAL
    ));
}
