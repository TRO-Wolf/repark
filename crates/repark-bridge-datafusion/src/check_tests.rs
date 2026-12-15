use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowType, Field as ArrowField, TimeUnit};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, Union, lit};
use repark_plan_logical::ColumnId;
use repark_types::DataType;

use super::{Check, Class, Drift, Stage};
use crate::names::Naming;
use crate::translate::Expected;

const NAMING: Naming = Naming::Hash;
const OUTPUT: u64 = 3;

fn input(value: ScalarValue) -> LogicalPlan {
    LogicalPlanBuilder::empty(true)
        .project(vec![lit(value).alias(NAMING.id(ColumnId::new(OUTPUT)))])
        .unwrap()
        .build()
        .unwrap()
}

fn union(inputs: Vec<LogicalPlan>, data_type: ArrowType, nullable: bool) -> LogicalPlan {
    let name = NAMING.id(ColumnId::new(OUTPUT));
    let fields = vec![ArrowField::new(name, data_type, nullable)];
    let schema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new()).unwrap();
    LogicalPlan::Union(Union {
        inputs: inputs.into_iter().map(Arc::new).collect(),
        schema: Arc::new(schema),
    })
}

fn integer(nullable: bool) -> Expected {
    Expected {
        data_type: DataType::Integer,
        nullable: BTreeSet::from([nullable]),
    }
}

fn drift(plan: &LogicalPlan, output_nullable: bool) -> Vec<Drift> {
    let expected = HashMap::from([
        (1, integer(false)),
        (2, integer(false)),
        (OUTPUT, integer(output_nullable)),
    ]);
    let labels = HashMap::new();
    let union_inputs = HashMap::from([(OUTPUT, vec![1, 2])]);
    let check = Check {
        naming: NAMING,
        expected: &expected,
        labels: &labels,
        output: &[],
        renamed: false,
        union_inputs: &union_inputs,
    };
    check.drift(plan, Stage::Optimize)
}

fn seen(found: &[Drift]) -> Vec<(Class, Option<u64>, (String, bool))> {
    found
        .iter()
        .map(|one| (one.class, one.id, one.found.clone()))
        .collect()
}

#[test]
fn a_union_whose_own_field_drifts_is_recorded_once_though_its_inputs_hold_that_type() {
    let long = || ScalarValue::Int64(Some(7));
    let plan = union(vec![input(long()), input(long())], ArrowType::Int64, true);
    assert_eq!(
        seen(&drift(&plan, true)),
        [(Class::Retyped, Some(OUTPUT), ("bigint".to_string(), true))]
    );
}

#[test]
fn a_nullable_column_below_a_union_whose_field_is_not_nullable_is_recorded() {
    let plan = union(
        vec![
            input(ScalarValue::Int32(Some(7))),
            input(ScalarValue::Int32(None)),
        ],
        ArrowType::Int32,
        false,
    );
    assert_eq!(
        seen(&drift(&plan, false)),
        [(Class::Widened, Some(OUTPUT), ("int".to_string(), true))]
    );
}

fn utc() -> Option<Arc<str>> {
    Some(Arc::from("UTC"))
}

#[test]
fn the_nanosecond_types_map_to_the_arrow_types_of_todays_route() {
    let wall = ArrowType::Timestamp(TimeUnit::Nanosecond, None);
    let instant = ArrowType::Timestamp(TimeUnit::Nanosecond, utc());
    assert_eq!(
        crate::types::arrow(&DataType::TimestampNs),
        Some(wall.clone())
    );
    assert_eq!(
        crate::types::arrow(&DataType::TimestampTzNs),
        Some(instant.clone())
    );
    assert_eq!(crate::types::logical(&wall), Some(DataType::TimestampNs));
    assert_eq!(
        crate::types::logical(&instant),
        Some(DataType::TimestampTzNs)
    );
    assert!(crate::types::same(&wall, &DataType::TimestampNs));
    assert!(!crate::types::same(&wall, &DataType::TimestampTzNs));
    assert!(!crate::types::same(
        &ArrowType::Timestamp(TimeUnit::Microsecond, None),
        &DataType::TimestampNs
    ));
    assert_eq!(
        crate::types::scalar(&repark_types::Scalar::Null(DataType::TimestampTzNs)),
        Some(ScalarValue::TimestampNanosecond(None, utc()))
    );
    assert_eq!(
        crate::types::scalar(&repark_types::Scalar::Null(DataType::TimestampNs)),
        Some(ScalarValue::TimestampNanosecond(None, None))
    );
}
