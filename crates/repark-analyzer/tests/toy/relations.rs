use repark_analyzer::{
    AggregateRules, CommonNames, GroupSource, JoinKind, JoinRules, JoinSide, LimitValue, Misplaced,
    Offending, OnFailure, RelationKind, RelationRules, RelationSource, SetOperation, SortRules,
    SortSource, UsingKey,
};
use repark_conf::Snapshot;
use repark_error::Error;
use repark_plan_logical::{Plan, Statement};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, Scalar};

use crate::{Toy, bind_with};

pub struct ToyRelations;

pub struct ToySorts;

pub struct ToyAggregates;

impl AggregateRules for ToyAggregates {
    fn sources(&self) -> &[GroupSource] {
        &[GroupSource::Input]
    }

    fn aliases(&self, _settings: &Snapshot) -> bool {
        false
    }

    fn ordinal(&self, _value: &Scalar, _settings: &Snapshot) -> Option<i64> {
        None
    }

    fn out_of_range(&self, ordinal: i64, count: usize) -> Error {
        Error::internal(format!("toy: key {ordinal} of {count}"))
    }

    fn all(&self) -> Option<&'static str> {
        None
    }

    fn missing(&self, sql: &str, _grouped: bool) -> Error {
        Error::internal(format!("toy: {sql} is no key"))
    }

    fn misplaced(&self, place: Misplaced, _offending: &Offending) -> Error {
        Error::internal(format!("toy: an aggregate in {place:?}"))
    }

    fn groupable(&self, _data_type: &DataType, _sql: &str) -> Result<(), Error> {
        Ok(())
    }

    fn having(&self) -> &[repark_analyzer::HavingSource] {
        &[repark_analyzer::HavingSource::Output]
    }

    fn spelled(&self, _written: &str, _count: usize) -> Option<(String, usize)> {
        None
    }
}

impl SortRules for ToySorts {
    fn sources(&self) -> &[SortSource] {
        &[SortSource::Output]
    }

    fn on_failure(&self) -> OnFailure {
        OnFailure::Refuse
    }

    fn ascending(&self) -> bool {
        true
    }

    fn nulls_first(&self, ascending: bool) -> bool {
        !ascending
    }

    fn ordinal(&self, _value: &Scalar, _settings: &Snapshot) -> Option<i64> {
        None
    }

    fn out_of_range(&self, ordinal: i64, count: usize) -> Error {
        Error::internal(format!("toy: position {ordinal} of {count}"))
    }

    fn all(&self) -> Option<&'static str> {
        None
    }

    fn orderable(
        &self,
        data_type: &DataType,
        _sql: &str,
        _ascending: bool,
        _nulls_first: bool,
    ) -> Result<(), Error> {
        match data_type {
            DataType::Boolean => Err(Error::internal("toy: booleans have no order")),
            _ => Ok(()),
        }
    }

    fn distinct(&self, _names: &[String], _types: &[DataType]) -> Result<(), Error> {
        Ok(())
    }
}

impl RelationRules for ToyRelations {
    fn order(&self) -> &[RelationSource] {
        &[RelationSource::CommonTable, RelationSource::Catalog]
    }

    fn renamed(&self, _kind: RelationKind, alias: &str, columns: usize, names: usize) -> Error {
        Error::internal(format!("toy: {alias} has {columns} columns, not {names}"))
    }

    fn inline_name(&self, position: usize) -> String {
        format!("v{position}")
    }

    fn inline_arity(&self, expected: usize, found: usize, row: usize) -> Error {
        Error::internal(format!("toy: row {row} has {found} values, not {expected}"))
    }

    fn inline_value(&self, sql: &str) -> Error {
        Error::internal(format!("toy: {sql} is no constant"))
    }

    fn evaluated_late(&self, _function: &str) -> bool {
        false
    }

    fn limit(&self, value: &LimitValue<'_>) -> Result<Option<u64>, Error> {
        match value.value {
            Some(repark_types::Scalar::Long(rows)) => Ok(u64::try_from(*rows).ok()),
            Some(_) | None => Err(Error::internal("toy: a limit is a long literal")),
        }
    }

    fn limit_and_offset(&self, _limit: u64, _offset: u64) -> Result<(), Error> {
        Ok(())
    }

    fn travel_time(&self, _at: &repark_plan_spec::Expr, _zone: &str) -> Result<i64, Error> {
        Err(Error::internal("toy: no time travel"))
    }

    fn set_arity(&self, _operation: SetOperation, first: usize, found: usize) -> Error {
        Error::internal(format!("toy: {found} columns against {first}"))
    }
}

fn toy(text: &str) -> Result<Statement, Error> {
    let functions = MemoryFunctions::new(Vec::new()).unwrap();
    bind_with(&Toy, &functions, text)
}

fn bound(text: &str) -> Statement {
    toy(text).unwrap()
}

fn names(statement: &Statement) -> Vec<String> {
    let Statement::Query(query) = statement else {
        return Vec::new();
    };
    query
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect()
}

#[test]
fn a_derived_table_answers_to_its_alias_and_never_to_the_table_inside() {
    assert!(toy("SELECT q.k FROM (SELECT k FROM ice.ns.t) q").is_ok());
    assert!(toy("SELECT q.k FROM (SELECT k FROM ice.ns.t AS r) q").is_ok());
    for inner in ["r.k", "ice.ns.t.k", "ns.t.k"] {
        let text = format!("SELECT {inner} FROM (SELECT k FROM ice.ns.t AS r) q");
        assert!(toy(&text).is_err(), "{text}");
    }
}

#[test]
fn a_column_alias_list_renames_and_another_length_is_the_dialect_error() {
    let statement = bound("SELECT * FROM (SELECT k, k AS j FROM ice.ns.t) q(a, b)");
    assert_eq!(names(&statement), ["a", "b"]);
    let error = toy("SELECT * FROM (SELECT k FROM ice.ns.t) q(a, b)").unwrap_err();
    assert!(
        error.message().contains("toy: q has 1 columns, not 2"),
        "{}",
        error.message()
    );
}

#[test]
fn a_common_table_expression_shadows_a_table_and_an_inner_one_shadows_an_outer_one() {
    let statement = bound("WITH t AS (SELECT k AS z FROM ice.ns.t) SELECT * FROM t");
    assert_eq!(names(&statement), ["z"]);
    let statement = bound(
        "WITH c AS (SELECT k AS z FROM ice.ns.t) SELECT * FROM (WITH c AS (SELECT k AS y FROM ice.ns.t) SELECT * FROM c) q",
    );
    assert_eq!(names(&statement), ["y"]);
    assert!(
        toy("WITH b AS (SELECT * FROM a), a AS (SELECT k FROM ice.ns.t) SELECT * FROM b").is_err()
    );
}

#[test]
fn an_unread_common_table_expression_is_still_bound() {
    assert!(toy("WITH c AS (SELECT nope FROM ice.ns.t) SELECT k FROM ice.ns.t").is_err());
}

#[test]
fn a_derived_table_reads_its_body_once_with_the_body_ids() {
    let statement = bound("SELECT * FROM (SELECT k FROM ice.ns.t) q");
    let Statement::Query(query) = &statement else {
        panic!("a query");
    };
    let Plan::Project(outer) = &query.input else {
        panic!("a projection");
    };
    assert!(matches!(outer.input.as_ref(), Plan::Project(_)));
}

#[test]
fn an_inline_table_takes_its_names_and_its_common_type_from_the_dialect() {
    let statement = bound("SELECT * FROM VALUES (1, 2), (3, 4)");
    assert_eq!(names(&statement), ["v0", "v1"]);
    let statement = bound("SELECT * FROM VALUES (1, 2) AS q(a, b)");
    assert_eq!(names(&statement), ["a", "b"]);
    assert!(toy("SELECT * FROM VALUES (1), (2L)").is_err());
    let error = toy("SELECT * FROM VALUES (1, 2), (3)").unwrap_err();
    assert!(
        error.message().contains("toy: row 1 has 1 values, not 2"),
        "{}",
        error.message()
    );
}

#[test]
fn a_limit_takes_its_value_from_the_dialect() {
    assert!(toy("SELECT k FROM ice.ns.t LIMIT 1L").is_ok());
    assert!(toy("SELECT k FROM ice.ns.t OFFSET 2L").is_ok());
    assert!(toy("SELECT k FROM ice.ns.t LIMIT 1").is_err());
}

fn produced(plan: &Plan, out: &mut Vec<u64>) {
    match plan {
        Plan::Scan(scan) => out.extend(scan.columns.iter().map(|read| read.column.id.get())),
        Plan::Values(values) => out.extend(values.columns.iter().map(|column| column.id.get())),
        Plan::Project(project) => produced(&project.input, out),
        Plan::Filter(filter) => produced(&filter.input, out),
        Plan::Limit(limit) => produced(&limit.input, out),
        Plan::SetOperation(node) => {
            out.extend(node.columns.iter().map(|column| column.id.get()));
            for input in &node.inputs {
                produced(input, out);
            }
        }
        Plan::Join(_)
        | Plan::DependentJoin(_)
        | Plan::Aggregate(_)
        | Plan::Window(_)
        | Plan::Generate(_)
        | Plan::Sort(_) => {}
    }
}

#[test]
fn a_common_table_expression_read_twice_mints_new_ids_for_each_read() {
    let statement =
        bound("WITH c AS (SELECT k FROM ice.ns.t) SELECT * FROM c UNION ALL SELECT * FROM c");
    let Statement::Query(query) = &statement else {
        panic!("a query");
    };
    let mut ids = Vec::new();
    produced(&query.input, &mut ids);
    let count = ids.len();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), count, "{ids:?}");
    assert!(count > 2);
}

#[test]
fn a_set_operation_is_nullable_by_its_kind_over_both_sides() {
    let nullable = |text: &str| {
        let statement = bound(text);
        statement.output()[0].column.nullable
    };
    assert!(nullable(
        "SELECT * FROM VALUES (1) UNION ALL SELECT k FROM ice.ns.t"
    ));
    assert!(nullable(
        "SELECT k FROM ice.ns.t UNION ALL SELECT * FROM VALUES (1)"
    ));
    assert!(!nullable(
        "SELECT * FROM VALUES (1) INTERSECT SELECT k FROM ice.ns.t"
    ));
    assert!(!nullable(
        "SELECT * FROM VALUES (1) EXCEPT SELECT k FROM ice.ns.t"
    ));
    assert!(nullable(
        "SELECT k FROM ice.ns.t EXCEPT SELECT * FROM VALUES (1)"
    ));
    let error = toy("SELECT k, k FROM ice.ns.t UNION SELECT k FROM ice.ns.t").unwrap_err();
    assert!(
        error.message().contains("toy: 1 columns against 2"),
        "{}",
        error.message()
    );
}

#[test]
fn the_toy_looks_up_a_sort_key_in_the_output_only_and_puts_nulls_last() {
    let functions = MemoryFunctions::new(Vec::new()).unwrap();
    let bound = bind_with(&Toy, &functions, "SELECT k AS j FROM ice.ns.t ORDER BY j").unwrap();
    let Statement::Query(query) = &bound else {
        panic!("a query");
    };
    let Plan::Sort(sort) = &query.input else {
        panic!("a sort on top");
    };
    assert!(sort.keys[0].ascending && !sort.keys[0].nulls_first);
    let refused = bind_with(&Toy, &functions, "SELECT k FROM ice.ns.t ORDER BY b").unwrap_err();
    assert_eq!(
        refused.condition().name(),
        "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    );
    let refused = bind_with(&Toy, &functions, "SELECT b FROM ice.ns.t ORDER BY b").unwrap_err();
    assert!(refused.message().contains("toy: booleans have no order"));
}

pub struct ToyJoins;

impl JoinRules for ToyJoins {
    fn not_boolean(&self, sql: &str, _data_type: &DataType) -> Error {
        Error::internal(format!("toy: {sql} is no condition"))
    }

    fn not_deterministic(&self, sql: &str) -> Error {
        Error::internal(format!("toy: {sql} differs per row"))
    }

    fn using_missing(&self, name: &str, _side: JoinSide, _columns: &[String]) -> Error {
        Error::internal(format!("toy: no {name} to join on"))
    }

    fn using_key(&self, kind: JoinKind) -> UsingKey {
        match kind {
            JoinKind::Full => UsingKey::Merged,
            JoinKind::Right => UsingKey::Right,
            JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti => UsingKey::Left,
        }
    }

    fn merge(&self) -> &'static str {
        "coalesce"
    }

    fn natural(&self) -> CommonNames {
        CommonNames::Lookup
    }

    fn natural_kinds(&self) -> &[JoinKind] {
        &[JoinKind::Inner, JoinKind::Left]
    }

    fn qualified_star_hidden(&self) -> bool {
        false
    }
}

pub struct ToyWindows;

impl repark_analyzer::WindowRules for ToyWindows {
    fn default_frame(
        &self,
        _ordered: bool,
    ) -> (
        repark_analyzer::FrameUnit,
        repark_analyzer::Edge,
        repark_analyzer::Edge,
    ) {
        (
            repark_analyzer::FrameUnit::Rows,
            repark_analyzer::Edge::UnboundedPreceding,
            repark_analyzer::Edge::UnboundedFollowing,
        )
    }

    fn fixed(&self, _function: &str) -> Option<repark_analyzer::FixedFrame> {
        None
    }

    fn padded(&self, _function: &str, _count: usize) -> Vec<repark_types::Scalar> {
        Vec::new()
    }

    fn null_flag(&self, _function: &str) -> Option<usize> {
        None
    }

    fn flag_suffix(&self, _function: &str) -> Option<&'static str> {
        None
    }

    fn refuse(&self, _refusal: &repark_analyzer::WindowRefusal) -> repark_error::Error {
        repark_error::Error::internal("the toy dialect has no window rules")
    }

    fn range_cast(&self, _key: &repark_types::DataType) -> bool {
        false
    }

    fn takes_order(&self, _function: &str) -> bool {
        false
    }

    fn range_pair(&self, _key: &repark_types::DataType, _bound: &repark_types::DataType) -> bool {
        false
    }

    fn accepts(&self, _unit: repark_analyzer::FrameUnit, _bound: &repark_types::DataType) -> bool {
        false
    }

    fn name(&self, name: &repark_analyzer::WindowName<'_>) -> String {
        name.function.clone()
    }
}
