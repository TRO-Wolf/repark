use repark_error::stack::PLAN_NESTING_LIMIT;
use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_types::{DataType, Field, Scalar, Schema};

use super::validate;
use crate::expr::{Expr, Subquery, SubqueryKind};
use crate::id::Ids;
use crate::invariant::Invariant;
use crate::plan::{DependentKind, JoinKind, Plan};
use crate::statement::{Delete, OutputColumn, Statement};
use crate::table::{CatalogRef, Scan, ScanSource, TableRef};

fn table(name: &str) -> TableRef {
    TableRef::new(
        CatalogRef::Named("ice".to_string()),
        &["ns", name],
        Schema::new(vec![
            Field::new("id", DataType::Integer, false),
            Field::new("k", DataType::Integer, false),
        ]),
    )
}

fn equals() -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::builtin("=").unwrap(),
        vec![DataType::Integer, DataType::Integer],
        Output::Value {
            data_type: DataType::Boolean,
            nullable: false,
        },
        Mode::default(),
        false,
    )
    .unwrap()
}

fn rejected(statement: &Statement) -> Invariant {
    let error = validate(statement).expect_err("a broken plan was accepted");
    Invariant::of(&error).unwrap_or_else(|| panic!("no invariant named: {}", error.message()))
}

fn exists(plan: Plan, correlation: Vec<crate::id::ColumnId>) -> Expr {
    Expr::Subquery(Subquery {
        kind: SubqueryKind::Exists,
        plan: Box::new(plan),
        correlation,
        data_type: DataType::Boolean,
        nullable: false,
    })
}

fn correlated(depth: u32, correlation: Option<Vec<crate::id::ColumnId>>) -> Statement {
    let mut ids = Ids::new();
    let outer = Plan::Scan(Scan::of(&mut ids, table("t"), &[0, 1], None));
    let k = outer.shows()[1].id;
    let inner = Plan::Scan(Scan::of(&mut ids, table("su"), &[1], None));
    let mut reference = outer.shows()[1].outer(1);
    if let Expr::Outer(r) = &mut reference {
        r.depth = depth;
    }
    let condition = Expr::call(equals(), vec![inner.shows()[0].reference(), reference]);
    let subquery = exists(inner.filter(condition), correlation.unwrap_or(vec![k]));
    let filtered = outer.filter(subquery);
    let id = filtered.shows()[0].id;
    Statement::query(filtered, &[(id, "id")])
}

#[test]
fn a_correlated_plan_is_valid() {
    validate(&correlated(1, None)).unwrap();
}

#[test]
fn invariant_2_a_second_producer_is_rejected() {
    let mut ids = Ids::new();
    let left = Scan::of(&mut ids, table("t"), &[0], None);
    let mut right = Scan::of(&mut ids, table("t"), &[0], None);
    right.columns[0].column.id = left.columns[0].column.id;
    let plan = Plan::Scan(left).join(Plan::Scan(right), JoinKind::Inner, None);
    let id = plan.shows()[0].id;
    assert_eq!(
        rejected(&Statement::query(plan, &[(id, "id")])),
        Invariant::OneProducer
    );
}

#[test]
fn invariant_2_a_column_the_operator_cannot_see_is_rejected() {
    let mut ids = Ids::new();
    let left = Plan::Scan(Scan::of(&mut ids, table("t"), &[0], None));
    let right = Plan::Scan(Scan::of(&mut ids, table("u"), &[0], None));
    let unseen = right.shows()[0].reference();
    let plan = left.filter(Expr::call(equals(), vec![unseen.clone(), unseen]));
    assert_eq!(
        rejected(&Statement::query(plan, &[])),
        Invariant::OneProducer
    );
}

#[test]
fn invariant_3_a_nullability_too_strict_above_a_left_join_is_rejected() {
    let mut ids = Ids::new();
    let left = Plan::Scan(Scan::of(&mut ids, table("t"), &[0], None));
    let right = Plan::Scan(Scan::of(&mut ids, table("u"), &[0], None));
    let right_id = right.shows()[0].reference();
    let joined = left.join(right, JoinKind::Left, None);
    let above = joined.reference(joined.shows()[1].id).unwrap();
    assert!(above.nullable(), "a left join nulls its right side");
    let valid = joined.filter(Expr::call(
        ResolvedSignature::new(
            FunctionId::builtin("isnull").unwrap(),
            vec![DataType::Integer],
            Output::Value {
                data_type: DataType::Boolean,
                nullable: false,
            },
            Mode::default(),
            false,
        )
        .unwrap(),
        vec![above],
    ));
    validate(&Statement::query(valid, &[])).unwrap();
    let mut ids = Ids::new();
    let left = Plan::Scan(Scan::of(&mut ids, table("t"), &[0], None));
    let right = Plan::Scan(Scan::of(&mut ids, table("u"), &[0], None));
    let joined = left.join(right, JoinKind::Left, None);
    let strict = right_id;
    let plan = joined.filter(Expr::call(equals(), vec![strict.clone(), strict]));
    assert_eq!(rejected(&Statement::query(plan, &[])), Invariant::Types);
}

#[test]
fn invariant_3_an_argument_unlike_its_signature_is_rejected() {
    let mut ids = Ids::new();
    let plan = Plan::Scan(Scan::of(&mut ids, table("t"), &[0], None));
    let id = plan.shows()[0].reference();
    let wide = id.clone().cast(
        DataType::Long,
        false,
        crate::expr::CastKind::Implicit,
        Mode::default(),
    );
    let filtered = plan.filter(Expr::call(equals(), vec![id, wide]));
    assert_eq!(rejected(&Statement::query(filtered, &[])), Invariant::Types);
}

#[test]
fn invariant_4_an_outer_reference_one_level_off_is_rejected() {
    assert_eq!(rejected(&correlated(2, None)), Invariant::Correlation);
    assert_eq!(rejected(&correlated(0, None)), Invariant::Correlation);
}

#[test]
fn invariant_4_a_correlation_that_leaves_out_a_used_column_is_rejected() {
    assert_eq!(
        rejected(&correlated(1, Some(Vec::new()))),
        Invariant::Correlation
    );
    let mut ids = Ids::new();
    let outer = Plan::Scan(Scan::of(&mut ids, table("t"), &[0], None));
    let inner = Plan::Scan(Scan::of(&mut ids, table("u"), &[0], None));
    let used = outer.shows()[0].outer(1);
    let condition = Expr::call(equals(), vec![inner.shows()[0].reference(), used]);
    let plan = outer.dependent_join(
        inner.filter(condition),
        DependentKind::Inner,
        None,
        Vec::new(),
    );
    assert_eq!(
        rejected(&Statement::query(plan, &[])),
        Invariant::Correlation
    );
}

#[test]
fn invariant_5_a_row_change_needs_its_row_identifier_and_hides_it() {
    let mut ids = Ids::new();
    let target = Scan::of(&mut ids, table("t"), &[0, 1], None);
    let delete = Statement::Delete(Delete {
        target,
        condition: Expr::Literal(Scalar::Boolean(true)),
    });
    assert_eq!(rejected(&delete), Invariant::RowChange);
    let mut ids = Ids::new();
    let scan = Scan::of(&mut ids, table("t"), &[0], Some(DataType::Long));
    assert!(matches!(scan.columns[1].source, ScanSource::RowId));
    let row_id = scan.columns[1].column.id;
    let plan = Plan::Scan(scan);
    validate(&Statement::query(
        Plan::Scan(Scan::of(
            &mut Ids::starting_at(9),
            table("t"),
            &[0],
            Some(DataType::Long),
        )),
        &[],
    ))
    .unwrap();
    assert_eq!(
        rejected(&Statement::query(plan, &[(row_id, "_row_id")])),
        Invariant::RowChange
    );
}

#[test]
fn invariant_6_a_scan_of_a_field_the_table_lacks_is_rejected() {
    let mut ids = Ids::new();
    let mut scan = Scan::of(&mut ids, table("t"), &[0], None);
    scan.columns[0].source = ScanSource::Field(2);
    assert_eq!(
        rejected(&Statement::query(Plan::Scan(scan), &[])),
        Invariant::ByReference
    );
}

#[test]
fn invariant_8_an_output_naming_an_id_its_input_does_not_show_is_rejected() {
    let mut ids = Ids::new();
    let plan = Plan::Scan(Scan::of(&mut ids, table("t"), &[0], None));
    let mut query = Statement::query(plan, &[]);
    if let Statement::Query(inner) = &mut query {
        inner.columns.push(OutputColumn {
            id: ids.mint(),
            name: "id".to_string(),
        });
    }
    assert_eq!(rejected(&query), Invariant::OutputNames);
}

#[test]
fn invariant_10_a_plan_one_past_the_limit_is_rejected_with_the_limit() {
    let mut plan = Plan::one_row();
    for _ in 0..PLAN_NESTING_LIMIT {
        plan = plan.limit(0, None);
    }
    let statement = Statement::query(plan, &[]);
    let error = validate(&statement).expect_err("a plan past the limit was accepted");
    assert_eq!(Invariant::of(&error), Some(Invariant::Depth));
    assert!(
        error.message().contains("limit of 4096 groups"),
        "{}",
        error.message()
    );
    let Statement::Query(query) = statement else {
        return;
    };
    let mut current = query.input;
    while let Plan::Limit(node) = current {
        current = *node.input;
    }
}

#[test]
fn every_invariant_has_a_number_and_a_title() {
    let numbers: Vec<u32> = Invariant::ALL.iter().map(|i| i.number()).collect();
    assert_eq!(numbers, (1..=10).collect::<Vec<u32>>());
    assert_eq!(Invariant::Types.label(), "3 (types are written and agree)");
}
