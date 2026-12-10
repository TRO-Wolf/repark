use repark_error::stack::PLAN_NESTING_LIMIT;
use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_types::{DataType, Field, Scalar, Schema};

use super::validate;
use crate::expr::Reference;
use crate::expr::{CastKind, Expr, Lambda, Subquery, SubqueryKind};
use crate::id::Ids;
use crate::invariant::Invariant;
use crate::plan::{DependentKind, Grouping, JoinKind, Plan, ProjectItem, SetKind};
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

fn cast_over(input_nullable: bool, kind: CastKind, stored_nullable: bool) -> Statement {
    let mut ids = Ids::new();
    let value = if input_nullable {
        Scalar::Null(DataType::Integer)
    } else {
        Scalar::Integer(1)
    };
    let column = ids.column("v", DataType::Integer, input_nullable);
    let input = column.reference();
    let values = Plan::values(vec![column], vec![vec![Expr::literal(value)]]);
    let cast = input.cast(DataType::Long, stored_nullable, kind, Mode::default());
    let defined = ids.column("c", DataType::Long, stored_nullable);
    let id = defined.id;
    Statement::query(values.project(vec![defined.define(cast)]), &[(id, "c")])
}

#[test]
fn invariant_3_a_cast_stored_not_null_over_a_nullable_input_is_rejected() {
    for kind in [CastKind::Explicit, CastKind::Implicit, CastKind::Store] {
        assert_eq!(rejected(&cast_over(true, kind, false)), Invariant::Types);
        validate(&cast_over(true, kind, true)).unwrap();
        validate(&cast_over(false, kind, false)).unwrap();
    }
}

#[test]
fn invariant_3_a_try_cast_stored_not_null_over_a_nullable_input_is_rejected() {
    assert_eq!(
        rejected(&cast_over(true, CastKind::Try, false)),
        Invariant::Types
    );
    validate(&cast_over(true, CastKind::Try, true)).unwrap();
}

#[test]
fn invariant_3_a_try_cast_keeps_the_not_null_the_dialect_gives_a_not_null_input() {
    validate(&cast_over(false, CastKind::Try, false)).unwrap();
    validate(&cast_over(false, CastKind::Try, true)).unwrap();
}

fn set_side(ids: &mut Ids, contains_null: bool) -> Plan {
    let data_type = DataType::array(DataType::Integer, contains_null);
    let column = ids.column("v", data_type.clone(), true);
    Plan::values(
        vec![column],
        vec![vec![Expr::literal(Scalar::Null(data_type))]],
    )
}

fn set_of(kind: SetKind, first: bool, later: bool, output: bool) -> Statement {
    let mut ids = Ids::new();
    let inputs = vec![set_side(&mut ids, first), set_side(&mut ids, later)];
    let column = ids.column("v", DataType::array(DataType::Integer, output), true);
    let id = column.id;
    let plan = Plan::set_operation(kind, true, inputs, vec![column]);
    Statement::query(plan, &[(id, "v")])
}

#[test]
fn invariant_3_a_union_input_wider_than_its_output_is_rejected() {
    assert_eq!(
        rejected(&set_of(SetKind::Union, false, true, false)),
        Invariant::Types
    );
    validate(&set_of(SetKind::Union, false, true, true)).unwrap();
}

#[test]
fn invariant_3_an_intersect_whose_first_input_does_not_fit_the_output_is_rejected() {
    for kind in [SetKind::Intersect, SetKind::Except] {
        assert_eq!(
            rejected(&set_of(kind, true, false, false)),
            Invariant::Types
        );
        validate(&set_of(kind, true, false, true)).unwrap();
    }
}

#[test]
fn invariant_3_a_later_intersect_or_except_input_is_compared_without_nullability() {
    for kind in [SetKind::Intersect, SetKind::Except] {
        validate(&set_of(kind, false, true, false)).unwrap();
    }
}

fn fields(names: &[&str], nullable: bool) -> DataType {
    DataType::Struct(
        names
            .iter()
            .map(|name| Field::new(*name, DataType::Integer, nullable))
            .collect(),
    )
}

fn struct_side(ids: &mut Ids, data_type: DataType) -> Plan {
    let column = ids.column("v", data_type.clone(), true);
    Plan::values(
        vec![column],
        vec![vec![Expr::literal(Scalar::Null(data_type))]],
    )
}

fn structs_of(kind: SetKind, first: DataType, later: DataType, output: DataType) -> Statement {
    let mut ids = Ids::new();
    let inputs = vec![struct_side(&mut ids, first), struct_side(&mut ids, later)];
    let column = ids.column("v", output, true);
    let id = column.id;
    let plan = Plan::set_operation(kind, false, inputs, vec![column]);
    Statement::query(plan, &[(id, "v")])
}

#[test]
fn invariant_3_a_later_union_input_named_apart_fits_by_position() {
    let output = || fields(&["a", "b"], false);
    for later in [&["b", "a"], &["c", "d"], &["A", "B"]] {
        let statement = structs_of(SetKind::Union, output(), fields(later, false), output());
        validate(&statement).unwrap();
    }
    let nested = |names: &[&str]| DataType::array(fields(names, false), true);
    let statement = structs_of(
        SetKind::Union,
        nested(&["a", "b"]),
        nested(&["c", "d"]),
        nested(&["a", "b"]),
    );
    validate(&statement).unwrap();
}

#[test]
fn invariant_3_a_later_union_input_with_another_field_count_is_rejected() {
    let output = || fields(&["a", "b"], false);
    for later in [fields(&["c"], false), fields(&["c", "d", "e"], false)] {
        let statement = structs_of(SetKind::Union, output(), later, output());
        assert_eq!(rejected(&statement), Invariant::Types);
    }
}

#[test]
fn invariant_3_a_union_input_named_apart_wider_than_its_output_or_first_is_rejected() {
    let output = || fields(&["a", "b"], false);
    let wider = structs_of(
        SetKind::Union,
        output(),
        fields(&["c", "d"], true),
        output(),
    );
    assert_eq!(rejected(&wider), Invariant::Types);
    let first = structs_of(
        SetKind::Union,
        fields(&["b", "a"], false),
        output(),
        output(),
    );
    assert_eq!(rejected(&first), Invariant::Types);
    let long = DataType::Struct(vec![
        Field::new("c", DataType::Long, false),
        Field::new("d", DataType::Integer, false),
    ]);
    let typed = structs_of(SetKind::Union, output(), long, output());
    assert_eq!(rejected(&typed), Invariant::Types);
}

#[test]
fn invariant_3_a_later_union_input_unlike_its_output_in_a_map_or_an_array_is_rejected() {
    let shapes: [fn(DataType) -> DataType; 4] = [
        |inner| DataType::map(inner, DataType::Integer, false),
        |inner| DataType::map(DataType::Integer, inner, false),
        |inner| DataType::array(inner, false),
        |inner| DataType::Struct(vec![Field::new("p", DataType::array(inner, false), false)]),
    ];
    let long = || {
        DataType::Struct(vec![
            Field::new("c", DataType::Long, false),
            Field::new("d", DataType::Integer, false),
        ])
    };
    let output = || fields(&["a", "b"], false);
    for shape in shapes {
        let apart = structs_of(
            SetKind::Union,
            shape(output()),
            shape(fields(&["c", "d"], false)),
            shape(output()),
        );
        validate(&apart).unwrap();
        for later in [long(), fields(&["c"], false), DataType::Integer] {
            let statement = structs_of(
                SetKind::Union,
                shape(output()),
                shape(later),
                shape(output()),
            );
            assert_eq!(rejected(&statement), Invariant::Types);
        }
    }
}

#[test]
fn invariant_3_a_later_intersect_or_except_input_named_apart_is_rejected() {
    for kind in [SetKind::Intersect, SetKind::Except] {
        let output = || fields(&["a", "b"], false);
        let statement = structs_of(kind, output(), fields(&["b", "a"], false), output());
        assert_eq!(rejected(&statement), Invariant::Types);
    }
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

fn grouped_by_sets(sets: Vec<Vec<u32>>, id_nullable: bool, above_nullable: bool) -> Statement {
    grouped_by(sets, DataType::Long, id_nullable, above_nullable)
}

fn grouped_by(
    sets: Vec<Vec<u32>>,
    id_type: DataType,
    id_nullable: bool,
    above_nullable: bool,
) -> Statement {
    let mut ids = Ids::new();
    let column = ids.column("k", DataType::Integer, false);
    let id = column.id;
    let values = Plan::values(vec![column], vec![vec![Expr::literal(Scalar::Integer(1))]]);
    let key = values.shows()[0].keep();
    let grouping = Grouping::Sets {
        sets,
        id: ids.column("spark_grouping_id", id_type, id_nullable),
    };
    let above = ProjectItem::Keep(Reference {
        id,
        data_type: DataType::Integer,
        nullable: above_nullable,
    });
    let plan = values
        .aggregate(vec![key], grouping, Vec::new())
        .project(vec![above]);
    Statement::query(plan, &[(id, "k")])
}

#[test]
fn invariant_2_a_grouping_set_that_names_a_key_the_aggregate_lacks_is_rejected() {
    validate(&grouped_by_sets(vec![vec![0], Vec::new()], false, true)).unwrap();
    assert_eq!(
        rejected(&grouped_by_sets(vec![vec![1], Vec::new()], false, true)),
        Invariant::OneProducer
    );
}

#[test]
fn invariant_3_a_grouping_id_that_may_be_null_is_rejected() {
    validate(&grouped_by_sets(vec![vec![0]], false, false)).unwrap();
    assert_eq!(
        rejected(&grouped_by_sets(vec![vec![0]], true, false)),
        Invariant::Types
    );
}

#[test]
fn invariant_3_a_grouping_id_that_is_not_bigint_is_rejected() {
    validate(&grouped_by(vec![vec![0]], DataType::Long, false, false)).unwrap();
    assert_eq!(
        rejected(&grouped_by(vec![vec![0]], DataType::Integer, false, false)),
        Invariant::Types
    );
}

#[test]
fn invariant_3_a_key_a_set_leaves_out_is_nullable_above_and_a_key_in_every_set_is_not() {
    validate(&grouped_by_sets(vec![vec![0], Vec::new()], false, true)).unwrap();
    assert_eq!(
        rejected(&grouped_by_sets(vec![vec![0], Vec::new()], false, false)),
        Invariant::Types
    );
    validate(&grouped_by_sets(vec![vec![0], vec![0]], false, false)).unwrap();
    assert_eq!(
        rejected(&grouped_by_sets(vec![vec![0], vec![0]], false, true)),
        Invariant::Types
    );
}

fn lambda_filter(inside: bool) -> Statement {
    let mut ids = Ids::new();
    let scan = Plan::Scan(Scan::of(&mut ids, table("t"), &[0, 1], None));
    let k = scan.shows()[1].reference();
    let x = ids.column("x", DataType::Integer, false);
    let variable = Expr::Variable(Reference {
        id: x.id,
        data_type: DataType::Integer,
        nullable: false,
    });
    let body = Expr::call(equals(), vec![variable, k.clone()]);
    let condition = if inside {
        let exists = ResolvedSignature::new(
            FunctionId::builtin("exists").unwrap(),
            vec![DataType::Integer, DataType::Boolean],
            Output::Value {
                data_type: DataType::Boolean,
                nullable: false,
            },
            Mode::default(),
            false,
        )
        .unwrap();
        let lambda = Expr::Lambda(Lambda {
            parameters: vec![x],
            body: Box::new(body),
        });
        Expr::call(exists, vec![k, lambda])
    } else {
        body
    };
    let filtered = scan.filter(condition);
    let id = filtered.shows()[0].id;
    Statement::query(filtered, &[(id, "id")])
}

#[test]
fn a_lambda_variable_read_inside_its_lambda_is_valid() {
    validate(&lambda_filter(true)).unwrap();
}

#[test]
fn invariant_2_a_lambda_variable_read_outside_its_lambda_is_rejected() {
    assert_eq!(rejected(&lambda_filter(false)), Invariant::OneProducer);
}
