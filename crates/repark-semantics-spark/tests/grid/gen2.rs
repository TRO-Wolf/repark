use std::collections::{BTreeMap, BTreeSet};

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{Expr, Plan, Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, DecimalType, Field, Scalar, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

struct Cell {
    id: String,
    text: String,
    names: String,
    types: String,
    wanted: String,
    group: String,
    measured: String,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("gen2.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, _, names, types, wanted, group, measured] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            Cell {
                id: id.to_string(),
                text: text.replace("\\n", "\n"),
                names: names.to_string(),
                types: types.to_string(),
                wanted: wanted.to_string(),
                group: group.to_string(),
                measured: measured.to_string(),
            }
        })
        .collect()
}

fn column(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn main_table_fields() -> Vec<Field> {
    let decimal = DataType::Decimal(DecimalType::new(10, 2).unwrap());
    let ab_nullable = DataType::Struct(vec![
        column("a", DataType::Integer, true),
        column("b", DataType::string(), true),
    ]);
    let ab_nn = DataType::Struct(vec![
        column("a", DataType::Integer, false),
        column("b", DataType::string(), false),
    ]);
    let ab_mixed = DataType::Struct(vec![
        column("a", DataType::Integer, false),
        column("b", DataType::string(), true),
    ]);
    let inner_mixed = DataType::Struct(vec![
        column("x", DataType::Integer, false),
        column("y", DataType::string(), true),
    ]);
    let inner_nn = DataType::Struct(vec![
        column("x", DataType::Integer, false),
        column("y", DataType::string(), false),
    ]);
    let strict_nest = DataType::Struct(vec![
        column("k", DataType::Integer, false),
        column("inner", inner_mixed, false),
    ]);
    let nullable_nest = DataType::Struct(vec![
        column("k", DataType::Integer, false),
        column("inner", inner_nn, false),
    ]);
    let deep_st = DataType::Struct(vec![
        column("a", DataType::array(DataType::Integer, false), false),
        column(
            "m",
            DataType::map(DataType::string(), DataType::Integer, false),
            false,
        ),
        column(
            "s",
            DataType::Struct(vec![column("x", DataType::Integer, false)]),
            false,
        ),
    ]);
    let odd_st = DataType::Struct(vec![
        column("a b", DataType::Integer, false),
        column("1col", DataType::string(), true),
        column("A", DataType::Integer, false),
    ]);
    let dup_st = DataType::Struct(vec![
        column("a", DataType::Integer, false),
        column("a", DataType::string(), true),
    ]);
    let one_st = DataType::Struct(vec![column("only", DataType::Integer, false)]);
    let empty_st = DataType::Struct(Vec::new());
    vec![
        column("id", DataType::Integer, false),
        column("i", DataType::Integer, true),
        column("l", DataType::Long, true),
        column("db", DataType::Double, true),
        column("dc", decimal, true),
        column("s", DataType::string(), true),
        column("dt", DataType::Date, true),
        column("bo", DataType::Boolean, true),
        column("arr", DataType::array(ab_nullable.clone(), true), true),
        column("arr_nn", DataType::array(ab_nn.clone(), false), false),
        column("arr_elem_null", DataType::array(ab_nn, true), false),
        column("arr_mixed_null", DataType::array(ab_mixed, false), true),
        column("arr_nest_nn", DataType::array(strict_nest, false), false),
        column("arr_nest_cn", DataType::array(nullable_nest, true), true),
        column(
            "arr_deep_nn",
            DataType::array(deep_st.clone(), false),
            false,
        ),
        column("arr_deep_cn", DataType::array(deep_st, true), true),
        column("arr_odd", DataType::array(odd_st, false), true),
        column("arr_dup", DataType::array(dup_st, false), false),
        column("arr_one", DataType::array(one_st, false), false),
        column("arr_empty", DataType::array(empty_st, false), false),
        column("arr_int", DataType::array(DataType::Integer, true), true),
        column(
            "m",
            DataType::map(DataType::string(), DataType::Integer, true),
            true,
        ),
        column("st", ab_nullable.clone(), true),
        column("arr_null", DataType::array(ab_nullable, true), true),
    ]
}

fn tables() -> Vec<(&'static str, Vec<Field>)> {
    let col12 = DataType::Struct(vec![
        column("col1", DataType::Integer, false),
        column("col2", DataType::string(), false),
    ]);
    vec![
        ("t", main_table_fields()),
        (
            "array_struct",
            vec![
                column("id", DataType::Integer, false),
                column("arr", DataType::array(col12, false), false),
            ],
        ),
        (
            "t1",
            vec![
                column("c1", DataType::Integer, false),
                column("c2", DataType::Integer, false),
            ],
        ),
        (
            "t3",
            vec![
                column("c1", DataType::Integer, true),
                column("c2", DataType::array(DataType::Integer, false), false),
            ],
        ),
    ]
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    for (name, fields) in tables() {
        let mut described = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            Schema::new(fields),
        );
        described.metadata = Schema::new(iceberg_metadata());
        catalog.table(described, 0).unwrap();
    }
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

fn bind_mode(
    world: &World,
    text: &str,
    ansi: bool,
    lookup: &MemoryFunctions,
) -> Result<Statement, Error> {
    let statement = parse(text)?;
    let context = world.context.clone().with_case_sensitive(false);
    let loaded = loaded(world, &context, &statement);
    let mut settings = Settings::new();
    settings.set("spark.sql.caseSensitive", "false").unwrap();
    settings
        .set(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .unwrap();
    let settings = settings.snapshot();
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions: lookup,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound).unwrap();
    Ok(bound)
}

fn flag(nullable: bool) -> char {
    if nullable { 'Y' } else { 'N' }
}

fn full_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Array {
            element,
            contains_null,
        } => {
            let cn = if *contains_null { "True" } else { "False" };
            format!("array<{},cn={cn}>", full_type(element))
        }
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => {
            let vcn = if *value_contains_null {
                "True"
            } else {
                "False"
            };
            format!("map<{},{},vcn={vcn}>", full_type(key), full_type(value))
        }
        DataType::Struct(fields) => {
            let parts: Vec<String> = fields
                .iter()
                .map(|field| {
                    format!(
                        "{}:{}:{}",
                        field.name(),
                        full_type(field.data_type()),
                        flag(field.nullable())
                    )
                })
                .collect();
            format!("struct<{}>", parts.join(","))
        }
        other => other.simple_string(),
    }
}

fn shown(statement: &Statement) -> String {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| full_type(column.column.data_type))
        .collect();
    let flags: String = output.iter().map(|c| flag(c.column.nullable)).collect();
    format!("bound;{flags};{};{}", types.join("|"), names.join("|"))
}

fn spark_error(cell: &Cell) -> (String, BTreeMap<String, String>) {
    let head = cell.measured.split("; ansi off").next().unwrap_or_default();
    let (condition, body) = head.split_once(' ').unwrap_or((head, ""));
    let body = body.trim_start_matches("{\"").trim_end_matches("\"}");
    let pairs: BTreeMap<String, String> = body
        .split("\", \"")
        .filter_map(|pair| pair.split_once("\": \""))
        .map(|(key, value)| (key.to_string(), value.replace("\\\"", "\"")))
        .collect();
    (condition.to_string(), pairs)
}

fn refused(condition: &str, pairs: &BTreeMap<String, String>) -> String {
    let values: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("error;{condition};{}", values.join(";"))
}

fn wanted(cell: &Cell) -> String {
    match cell.wanted.as_str() {
        "spark" => {
            let flags = cell.measured.trim_start_matches("nullable=");
            let flags = flags.split(';').next().unwrap_or_default();
            format!("bound;{flags};{};{}", cell.types, cell.names)
        }
        "error" => {
            let (condition, pairs) = spark_error(cell);
            refused(&condition, &pairs)
        }
        other => other.to_string(),
    }
}

fn mine(error: &Error) -> String {
    let pairs: BTreeMap<String, String> = error
        .parameters()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    refused(error.condition().name(), &pairs)
}

fn outcome(cell: &Cell, world: &World, ansi: bool, lookup: &MemoryFunctions) -> String {
    match bind_mode(world, &cell.text, ansi, lookup) {
        Ok(statement) => shown(&statement),
        Err(error) if is_not_yet(&error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => mine(&error),
    }
}

fn judged() -> Vec<(Cell, String, String)> {
    let lookup = every_function();
    let world = world();
    cells()
        .into_iter()
        .map(|cell| {
            let on = outcome(&cell, &world, true, &lookup);
            let off = outcome(&cell, &world, false, &lookup);
            (cell, on, off)
        })
        .collect()
}

fn wrong(all: &[(Cell, String, String)], keep: impl Fn(&Cell) -> bool) -> (usize, Vec<String>) {
    let chosen: Vec<&(Cell, String, String)> =
        all.iter().filter(|(cell, _, _)| keep(cell)).collect();
    let mut off = Vec::new();
    for (cell, ansi_on, ansi_off) in &chosen {
        let expect = wanted(cell);
        if *ansi_on != expect {
            off.push(format!(
                "{} [ansi=on] {}: {ansi_on} WHERE {expect}",
                cell.id, cell.group
            ));
        }
        if *ansi_off != expect {
            off.push(format!(
                "{} [ansi=off] {}: {ansi_off} WHERE {expect}",
                cell.id, cell.group
            ));
        }
    }
    (chosen.len(), off)
}

fn by_groups<'a>(groups: &'a [&'a str]) -> impl Fn(&Cell) -> bool + 'a {
    move |cell| groups.contains(&cell.group.as_str())
}

fn checked(all: &[(Cell, String, String)], groups: &[&str]) {
    let (count, bad) = wrong(all, by_groups(groups));
    assert_eq!(count, groups.len());
    assert!(bad.is_empty(), "{bad:#?}");
}

#[test]
fn every_gen2_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged();
    let (count, bad) = wrong(&all, |_| true);
    assert!(bad.is_empty(), "{bad:#?}");
    let bound = all
        .iter()
        .filter(|(_, on, _)| on.starts_with("bound;"))
        .count();
    let refused = all
        .iter()
        .filter(|(_, on, _)| on.starts_with("error;"))
        .count();
    let not_yet = all
        .iter()
        .filter(|(_, on, _)| on.starts_with("not yet:"))
        .count();
    assert_eq!((count, bound, refused, not_yet), (206, 92, 39, 75));
}

#[test]
fn stack_output_column_names_types_and_nullability() {
    let all = judged();
    checked(
        &all,
        &[
            "stack.sel.basic",
            "stack.sel.uneven",
            "stack.sel.more_rows",
            "stack.sel.one_row",
            "stack.sel.nonnull_lit",
            "stack.sel.nonnull_col",
            "stack.sel.exact_nonnull_cols",
            "stack.sel.beside",
            "stack.sel.beside_alias",
            "stack.sel.alias",
            "stack.sel.single_alias",
            "corpus.k932",
            "corpus.k9858",
            "corpus.k20348",
        ],
    );
}

#[test]
fn stack_retypes_untyped_null_literals_and_refuses_mismatched_columns() {
    let all = judged();
    checked(
        &all,
        &[
            "stack.type.int_bigint",
            "stack.type.int_double",
            "stack.type.int_decimal",
            "stack.type.int_string",
            "stack.type.int_date",
            "stack.type.dec_diff_ps",
            "stack.type.col1_mismatch",
            "stack.type.null_then_int",
            "stack.type.int_then_null",
            "stack.type.all_null",
            "stack.type.all_null_3",
            "stack.type.null_int_bigint",
            "stack.type.null_str_int",
            "stack.type.multi_col_nulls",
            "stack.type.typed_null_match",
            "stack.type.typed_null_mismatch",
            "stack.type.nonlit_null",
            "stack.type.collation_mix",
            "stack.type.collation_same",
            "stack.type.collation_null",
            "stack.type.array_nullability",
            "stack.type.map_same",
            "stack.type.map_vcn_diff",
            "stack.type.struct_nullability",
            "stack.type.struct_diff_names",
            "stack.type.struct_diff_case",
            "stack.type.null_and_col_diff",
            "stack.type.decimal_lit_mix",
            "corpus.k18051",
            "corpus.k36284",
            "corpus.k61895",
        ],
    );
}

#[test]
fn stack_checks_arity_n_type_foldability_and_range_in_spark_order() {
    let all = judged();
    checked(
        &all,
        &[
            "stack.n.zero",
            "stack.n.neg",
            "stack.n.min_int",
            "stack.n.max_int",
            "stack.n.null_untyped",
            "stack.n.null_int",
            "stack.n.tinyint",
            "stack.n.smallint",
            "stack.n.bigint",
            "stack.n.double",
            "stack.n.decimal",
            "stack.n.string",
            "stack.n.bool",
            "stack.n.add",
            "stack.n.cast_int",
            "stack.n.cast_str_int",
            "stack.n.col_int",
            "stack.n.col_int_nn",
            "stack.n.col_bigint",
            "stack.n.col_string",
            "stack.n.zero_bad_col",
            "stack.n.nonfold_bad_col",
            "stack.n.badtype_nonfold",
            "stack.n.arity0",
            "stack.n.arity1_valid",
            "stack.n.arity1_zero",
            "stack.n.arity1_col",
            "stack.n.arity1_str",
            "stack.n.named_arg",
            "stack.tvf.arity0",
            "corpus.k3823",
            "corpus.k26176",
            "corpus.k41645",
        ],
    );
}

#[test]
fn stack_converts_untyped_null_literals_in_the_bound_plan() {
    let lookup = every_function();
    let world = world();
    let statement = bind_mode(
        &world,
        "SELECT stack(2, 1, 1.1, NULL, 2, NULL, 'b')",
        true,
        &lookup,
    )
    .unwrap();
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let Plan::Project(project) = &query.input else {
        panic!("expected project");
    };
    let Plan::Generate(generate) = project.input.as_ref() else {
        panic!("expected generate");
    };
    assert!(!generate.outer);
    assert_eq!(generate.call.arguments.len(), 7);
    assert!(matches!(
        &generate.call.arguments[3],
        Expr::Literal(Scalar::Null(DataType::String(_)))
    ));
    assert!(matches!(
        &generate.call.arguments[5],
        Expr::Literal(Scalar::Null(DataType::Decimal(d))) if d.precision() == 2 && d.scale() == 1
    ));
}

#[test]
fn inline_preserves_struct_field_names_types_and_nullability_when_elements_are_not_null() {
    let all = judged();
    checked(
        &all,
        &[
            "inline.sel.nn_arr",
            "inline.sel.mixed_null",
            "inline.sel.beside",
            "inline.sel.beside_alias",
            "inline.sel.alias",
            "inline.sel.single_col_alias",
            "inline.sel.nest_nn",
            "inline.sel.deep_nn",
            "inline.sel.odd_names",
            "inline.sel.dup_names",
            "inline.sel.collated_field",
            "corpus.k20897",
            "corpus.k31194",
        ],
    );
}

#[test]
fn inline_marks_nested_types_recursively_nullable_when_array_elements_may_be_null() {
    let all = judged();
    checked(
        &all,
        &[
            "inline.sel.nullable_arr",
            "inline.sel.elem_null",
            "inline.sel.null_arr_col",
            "inline.sel.cast_null",
            "inline.sel.nest_cn",
            "inline.sel.deep_cn",
            "inline_outer.sel.deep_cn",
            "corpus.k35783",
        ],
    );
}

fn generate_node(statement: &Statement) -> &repark_plan_logical::Generate {
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let Plan::Project(project) = &query.input else {
        panic!("expected project");
    };
    let Plan::Generate(generate) = project.input.as_ref() else {
        panic!("expected generate");
    };
    generate
}

fn generate_outer(world: &World, sql: &str, lookup: &MemoryFunctions) -> bool {
    let statement = bind_mode(world, sql, true, lookup).unwrap();
    generate_node(&statement).outer
}

fn signature_nullables(world: &World, sql: &str, lookup: &MemoryFunctions) -> Vec<bool> {
    let statement = bind_mode(world, sql, true, lookup).unwrap();
    let repark_function_api::Output::Columns(columns) =
        generate_node(&statement).call.signature.output()
    else {
        panic!("expected columns output");
    };
    columns.iter().map(|column| column.nullable).collect()
}

#[test]
fn inline_outer_and_lateral_view_outer_mark_only_top_level_columns_nullable() {
    let all = judged();
    checked(
        &all,
        &[
            "inline.lv.outer",
            "inline.lv.outer_nest",
            "inline.lv.outer_deep",
            "inline_outer.sel.nullable_arr",
            "inline_outer.sel.nn_arr",
            "inline_outer.sel.mixed_null",
            "inline_outer.sel.nest_nn",
            "inline_outer.sel.deep_nn",
            "inline_outer.sel.beside",
            "inline_outer.sel.alias",
            "inline_outer.sel.odd_names",
            "inline_outer.lv.basic",
            "inline_outer.lv.outer",
            "inline_outer.tvf.basic",
            "inline_outer.tvf.alias",
            "inline_outer.lat.join",
            "corpus.k5396",
            "corpus.k53226",
        ],
    );
    let lookup = every_function();
    let world = world();
    assert!(!generate_outer(
        &world,
        "SELECT inline(arr_nn) FROM t",
        &lookup
    ));
    assert!(generate_outer(
        &world,
        "SELECT inline_outer(arr_nn) FROM t",
        &lookup
    ));
    assert!(generate_outer(
        &world,
        "SELECT id, da, dm, ds FROM t LATERAL VIEW OUTER inline(arr_deep_nn) v AS da, dm, ds",
        &lookup
    ));
    assert_eq!(
        signature_nullables(&world, "SELECT inline(arr_nn) FROM t", &lookup),
        vec![false, false]
    );
    assert_eq!(
        signature_nullables(&world, "SELECT inline_outer(arr_nn) FROM t", &lookup),
        vec![true, true]
    );
}

#[test]
fn inline_and_inline_outer_refuse_non_array_of_struct_and_empty_struct_falls_back() {
    let all = judged();
    checked(
        &all,
        &[
            "inline.sel.empty_struct",
            "inline.err.int",
            "inline.err.null",
            "inline.err.arr_int",
            "inline.err.arr_null_elem",
            "inline.err.struct",
            "inline.err.map",
            "inline.err.arity0",
            "inline.err.arity2",
            "inline_outer.err.int",
            "inline_outer.err.null",
            "inline_outer.err.arr_int",
            "inline_outer.err.struct",
            "inline_outer.err.arity0",
            "inline_outer.err.arity2",
            "corpus.k62256",
        ],
    );
}

#[test]
fn stack_inline_and_inline_outer_bind_and_refuse_in_every_generator_place() {
    let all = judged();
    checked(
        &all,
        &[
            "stack.sel.alias_mismatch_few",
            "stack.sel.alias_mismatch_many",
            "stack.sel.alias_uneven_mismatch",
            "stack.sel.multi_gen",
            "stack.sel.multi_gen_inline",
            "stack.lv.basic",
            "stack.lv.no_alias",
            "stack.lv.outer",
            "stack.lv.alias_mismatch",
            "stack.tvf.basic",
            "stack.tvf.alias",
            "stack.tvf.alias_mismatch",
            "stack.lat.comma",
            "stack.lat.cross",
            "stack.lat.join",
            "stack.lat.join_on",
            "stack.lat.left_true",
            "stack.lat.left_no_on",
            "stack.lat.left_pred",
            "stack.lat.nonfoldable",
            "inline.sel.alias_mismatch",
            "inline.sel.named_arg",
            "inline.lv.basic",
            "inline.lv.no_alias",
            "inline.tvf.basic",
            "inline.tvf.alias",
            "inline.tvf.alias_mismatch",
            "inline.tvf.named_arg",
            "inline.lat.comma",
            "inline.lat.join",
            "inline.lat.join_on",
            "inline.lat.left_true",
            "inline.lat.left_pred",
            "inline_outer.sel.alias_mismatch",
            "inline_outer.sel.named_arg",
            "place.nested.stack_expr",
            "place.nested.inline_expr",
            "place.nested.explode_in_stack",
            "place.nested.inline_in_stack",
            "place.nested.stack_in_agg",
            "place.nested.inline_in_agg",
            "place.nested.stack_in_win",
            "place.nested.inline_in_win",
            "place.where.stack",
            "place.where.inline",
            "place.join_on.stack",
            "place.orderby.inline",
            "place.having.stack",
            "place.subquery.stack",
            "place.subquery.inline",
            "place.grouped_sel.stack",
            "place.grouped_sel.inline",
            "corpus.k6586",
            "corpus.k8144",
            "corpus.k8649",
            "corpus.k14355",
            "corpus.k16384",
            "corpus.k22207",
            "corpus.k26187",
            "corpus.k48383",
            "corpus.k49343",
            "corpus.k56304",
        ],
    );
}

#[test]
fn stack_count_with_outer_reference_falls_back_while_local_count_refuses() {
    let lookup = every_function();
    let world = world();
    let fallback = [
        "SELECT u.* FROM t, LATERAL stack(i, id) u",
        "SELECT u.* FROM t, LATERAL stack(i + 1, id) u",
        "SELECT u.* FROM t x, LATERAL (SELECT stack(x.i, 1)) u",
        "SELECT u.* FROM t x, LATERAL (SELECT stack(x.i + 1, 1)) u",
        "SELECT (SELECT stack(x.i, 1)) FROM t x",
    ];
    let local = [
        (
            "SELECT stack(i, 1, 2) FROM t",
            "\"i\"",
            "\"stack(i, 1, 2)\"",
        ),
        (
            "SELECT id, v FROM t LATERAL VIEW stack(i, 1, 2) g AS v",
            "\"i\"",
            "\"stack(i, 1, 2)\"",
        ),
        (
            "SELECT u.* FROM t, LATERAL stack(CAST(rand() AS INT), 1) u",
            "\"CAST(rand() AS INT)\"",
            "\"stack(CAST(rand() AS INT), 1)\"",
        ),
        (
            "SELECT u.* FROM t x, LATERAL (SELECT stack(y.i, 1) FROM t y) u",
            "\"i\"",
            "\"stack(i, 1)\"",
        ),
    ];
    for ansi in [true, false] {
        for text in fallback {
            let error = bind_mode(&world, text, ansi, &lookup).unwrap_err();
            assert!(is_not_yet(&error), "{text} ansi={ansi}: {error:?}");
            assert_eq!(
                error.parameter("construct"),
                Some("a stack count that is an outer reference"),
                "{text} ansi={ansi}"
            );
        }
        for (text, input_expr, sql_expr) in local {
            let error = bind_mode(&world, text, ansi, &lookup).unwrap_err();
            assert_eq!(
                error.condition().name(),
                "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
                "{text} ansi={ansi}: {error:?}"
            );
            assert_eq!(error.parameter("inputName"), Some("`n`"), "{text}");
            assert_eq!(error.parameter("inputType"), Some("\"INT\""), "{text}");
            assert_eq!(error.parameter("inputExpr"), Some(input_expr), "{text}");
            assert_eq!(error.parameter("sqlExpr"), Some(sql_expr), "{text}");
        }
        let arity = bind_mode(
            &world,
            "SELECT u.* FROM t, LATERAL stack(i) u",
            ansi,
            &lookup,
        )
        .unwrap_err();
        assert_eq!(
            arity.condition().name(),
            "WRONG_NUM_ARGS.WITHOUT_SUGGESTION"
        );
        let range = bind_mode(
            &world,
            "SELECT u.* FROM t, LATERAL stack(0, id) u",
            ansi,
            &lookup,
        )
        .unwrap_err();
        assert_eq!(
            range.condition().name(),
            "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE"
        );
    }
}

#[test]
fn a_scalar_subquery_in_a_table_function_argument_falls_back_while_values_refuses() {
    let all = judged();
    checked(
        &all,
        &[
            "from.subquery.stack_value",
            "from.subquery.stack_second_row",
            "from.subquery.stack_count",
            "from.subquery.inline_field",
            "from.subquery.inline_array",
            "from.subquery.inline_outer_array",
            "from.subquery.explode_element",
            "from.subquery.explode_array",
            "from.subquery.posexplode_element",
            "from.subquery.range_end",
            "from.subquery.values_cell",
        ],
    );
    let lookup = every_function();
    let world = world();
    let bound = [
        ("SELECT stack(1, (SELECT 1))", "bound;Y;int;col0"),
        (
            "SELECT x.* FROM t1, LATERAL stack(1, (SELECT 1)) x",
            "bound;Y;int;col0",
        ),
        (
            "SELECT * FROM explode(array(1)) WHERE col = (SELECT 1)",
            "bound;N;int;col",
        ),
    ];
    for ansi in [true, false] {
        let error = bind_mode(
            &world,
            "SELECT * FROM VALUES ((SELECT 1)) AS v(x)",
            ansi,
            &lookup,
        )
        .unwrap_err();
        assert_eq!(
            error.condition().name(),
            "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SCALAR_SUBQUERY_IN_VALUES"
        );
        assert_eq!(error.parameters().count(), 0);
        for (text, shape) in bound {
            let statement = bind_mode(&world, text, ansi, &lookup).unwrap();
            assert_eq!(shown(&statement), shape, "{text} ansi={ansi}");
        }
    }
}

#[test]
fn the_cells_name_each_group_once() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
}
