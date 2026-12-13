use std::collections::BTreeSet;

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{
    Context, Relation, RelationName, TableDescription, ViewDescription, ViewKind,
};
use repark_error::Error;
use repark_plan_logical::{AggregateCall, Plan, Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, DayTimeField, DecimalType, Field, Schema, YearMonthField};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

struct Cell {
    id: String,
    text: String,
    names: String,
    types: String,
    wanted: String,
    group: String,
    measured: String,
    time_enabled: bool,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("fwg1.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, _, names, types, wanted, group, measured] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            let (time_enabled, measured) = if let Some(rest) = measured.strip_prefix("time=true; ")
            {
                (true, rest)
            } else if let Some(rest) = measured.strip_prefix("time=false; ") {
                (false, rest)
            } else {
                (false, measured)
            };
            Cell {
                id: id.to_string(),
                text: text.replace("\\n", "\n"),
                names: names.to_string(),
                types: types.to_string(),
                wanted: wanted.to_string(),
                group: group.to_string(),
                measured: measured.to_string(),
                time_enabled,
            }
        })
        .collect()
}

fn column(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn corpus_tables(
    month: DataType,
    second: DataType,
    minute: DataType,
) -> Vec<(&'static str, Vec<Field>)> {
    vec![
        (
            "testData",
            vec![
                column("a", DataType::Integer, true),
                column("b", DataType::Integer, true),
            ],
        ),
        (
            "dept",
            vec![
                column("dept_id", DataType::Integer, false),
                column("dept_name", DataType::string(), false),
                column("state", DataType::string(), false),
            ],
        ),
        (
            "emp",
            vec![
                column("id", DataType::Integer, false),
                column("emp_name", DataType::string(), false),
                column("hiredate", DataType::Date, false),
                column("salary", DataType::Double, false),
                column("dept_id", DataType::Integer, true),
            ],
        ),
        (
            "FilterExpressionTestData",
            vec![
                column("num1", DataType::Integer, false),
                column("num2", DataType::Integer, false),
                column("str", DataType::string(), false),
            ],
        ),
        (
            "testRegression",
            vec![
                column("k", DataType::Integer, false),
                column("y", DataType::Integer, true),
                column("x", DataType::Integer, true),
            ],
        ),
        (
            "basic_pays",
            vec![
                column("employee_name", DataType::string(), false),
                column("department", DataType::string(), false),
                column("salary", DataType::Integer, false),
            ],
        ),
        (
            "intervals",
            vec![
                column("k", DataType::Integer, false),
                column("dt", month, true),
                column("ym", second, true),
                column("dt2", minute, true),
            ],
        ),
        (
            "aggr",
            vec![
                column("k", DataType::Integer, false),
                column("v", DataType::Integer, true),
            ],
        ),
        (
            "df",
            vec![
                column("col1", DataType::string(), true),
                column("col2", DataType::string(), true),
            ],
        ),
    ]
}

fn tables() -> Vec<(&'static str, Vec<Field>)> {
    let dec32 = DataType::Decimal(DecimalType::new(3, 2).unwrap());
    let month = DataType::year_month(YearMonthField::Month, YearMonthField::Month).unwrap();
    let second = DataType::day_time(DayTimeField::Second, DayTimeField::Second).unwrap();
    let minute = DataType::day_time(DayTimeField::Minute, DayTimeField::Minute).unwrap();
    let mut all = vec![
        (
            "t",
            vec![
                column("id", DataType::Integer, false),
                column("g", DataType::Integer, false),
                column("i", DataType::Integer, true),
                column("l", DataType::Long, true),
                column("dc", dec32, true),
                column("db", DataType::Double, true),
                column("fl", DataType::Float, true),
                column("s", DataType::string(), true),
                column("dt", DataType::Date, true),
                column("ts", DataType::Timestamp, true),
                column("bn", DataType::Binary, true),
                column("bo", DataType::Boolean, true),
                column("ym", month.clone(), true),
                column("dti", second.clone(), true),
                column("arr", DataType::array(DataType::Integer, false), true),
                column(
                    "m",
                    DataType::map(DataType::string(), DataType::Integer, false),
                    true,
                ),
                column(
                    "st",
                    DataType::Struct(vec![
                        column("a", DataType::Integer, false),
                        column("b", DataType::string(), false),
                    ]),
                    true,
                ),
            ],
        ),
        (
            "u",
            vec![
                column("g", DataType::Integer, false),
                column("i", DataType::Integer, false),
                column("s", DataType::string(), false),
            ],
        ),
        (
            "v_tm",
            vec![
                column("tm", DataType::time(6).unwrap(), true),
                column("i", DataType::Integer, false),
                column("s", DataType::string(), false),
            ],
        ),
    ];
    all.extend(corpus_tables(month, second, minute));
    all
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    for (name, fields) in tables() {
        let schema = Schema::new(fields);
        let mut described = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            schema.clone(),
        );
        described.metadata = Schema::new(iceberg_metadata());
        catalog.table(described, 0).unwrap();
        let view = ViewDescription::new(
            RelationName::session(&[], name),
            ViewKind::Temporary,
            &format!("SELECT * FROM ice.ns.{name}"),
            ("spark_catalog", &["default"]),
            schema,
        );
        catalog.temporary(Relation::View(view)).unwrap();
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
    bind_mode_time(world, text, ansi, false, lookup)
}

fn bind_mode_time(
    world: &World,
    text: &str,
    ansi: bool,
    time_enabled: bool,
    lookup: &MemoryFunctions,
) -> Result<Statement, Error> {
    let statement = parse(text)?;
    let context = world.context.clone().with_case_sensitive(false);
    let loaded = loaded(world, &context, &statement);
    let mut settings = Settings::new();
    settings
        .set(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .unwrap();
    settings
        .set(
            repark_conf::keys::TIME_TYPE_ENABLED.key,
            if time_enabled { "true" } else { "false" },
        )
        .unwrap();
    let snapshot = settings.snapshot();
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions: lookup,
        dialect: &Spark,
        settings: &snapshot,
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

fn shown(statement: &Statement) -> String {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| column.column.data_type.simple_string())
        .collect();
    let flags: String = output.iter().map(|c| flag(c.column.nullable)).collect();
    format!("bound;{flags};{};{}", types.join("|"), names.join("|"))
}

fn unescape_json_string(chars: &mut std::str::Chars<'_>) -> String {
    let mut out = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => break,
            '\\' => match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('r') => out.push('\r'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => break,
            },
            other => out.push(other),
        }
    }
    out
}

fn parse_json_map(body: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let mut chars = body.trim().chars();
    if chars.next() != Some('{') {
        return pairs;
    }
    loop {
        let mut key_start = false;
        for ch in chars.by_ref() {
            match ch {
                '"' => {
                    key_start = true;
                    break;
                }
                '}' => return pairs,
                _ => {}
            }
        }
        if !key_start {
            break;
        }
        let key = unescape_json_string(&mut chars);
        let mut val_start = false;
        for ch in chars.by_ref() {
            if ch == '"' {
                val_start = true;
                break;
            }
        }
        if !val_start {
            break;
        }
        let value = unescape_json_string(&mut chars);
        pairs.push((key, value));
    }
    pairs.sort();
    pairs
}

fn spark_error(cell: &Cell) -> (String, Vec<(String, String)>) {
    let head = cell.measured.split("; ansi off").next().unwrap_or_default();
    let (condition, body) = head.split_once(' ').unwrap_or((head, "{}"));
    (condition.to_string(), parse_json_map(body))
}

fn refused(condition: &str, pairs: &[(String, String)]) -> String {
    let values: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("error;{condition};{}", values.join(";"))
}

fn wanted(cell: &Cell, ansi: bool) -> String {
    match cell.wanted.as_str() {
        "spark" => {
            if !ansi
                && let Some(off) = cell.measured.split("ansi off: bound(").nth(1)
                && let Some(inner) = off.strip_suffix(')')
                && let Some((types, flags)) = inner.rsplit_once(',')
            {
                return format!("bound;{flags};{types};{}", cell.names);
            }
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
    let mut found: Vec<(String, String)> = error
        .parameters()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    found.sort();
    refused(error.condition().name(), &found)
}

fn outcome(cell: &Cell, world: &World, ansi: bool, lookup: &MemoryFunctions) -> String {
    match bind_mode_time(world, &cell.text, ansi, cell.time_enabled, lookup) {
        Ok(statement) => shown(&statement),
        Err(error) if is_not_yet(&error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => mine(&error),
    }
}

fn aggregates_in(statement: &Statement) -> Vec<&AggregateCall> {
    let mut found = Vec::new();
    let Statement::Query(query) = statement else {
        return found;
    };
    let mut plans: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = plans.pop() {
        plans.extend(plan.inputs());
        if let Plan::Aggregate(node) = plan {
            for def in &node.aggregates {
                found.push(&def.call);
            }
        }
        let mut pending = plan.expressions();
        while let Some(expr) = pending.pop() {
            pending.extend(expr.children());
            if let Some(sub) = expr.subquery_plan() {
                plans.push(sub);
            }
        }
    }
    found
}

#[test]
fn every_fwg1_cell_matches_spark_in_both_ansi_modes() {
    let lookup = every_function();
    let world = world();
    let all = cells();
    let mut off = Vec::new();
    for cell in &all {
        for ansi in [true, false] {
            let found = outcome(cell, &world, ansi, &lookup);
            let want = wanted(cell, ansi);
            if found != want {
                off.push(format!(
                    "{} ({}) ansi={ansi}: found [{found}] wanted [{want}]",
                    cell.id, cell.group
                ));
            }
        }
    }
    assert!(off.is_empty(), "{} off:\n{}", off.len(), off.join("\n"));
}

#[test]
fn no_fwg1_cell_binds_where_spark_refuses_or_refuses_where_spark_binds() {
    let lookup = every_function();
    let world = world();
    let mut wrong = Vec::new();
    for cell in cells() {
        let spark_refuses = !cell.measured.starts_with("nullable=");
        for ansi in [true, false] {
            match bind_mode_time(&world, &cell.text, ansi, cell.time_enabled, &lookup) {
                Ok(_) if spark_refuses => {
                    wrong.push(format!(
                        "{} ansi={ansi}: bound where Spark refuses",
                        cell.id
                    ));
                }
                Err(error) if !is_not_yet(&error) && !spark_refuses => {
                    wrong.push(format!(
                        "{} ansi={ansi}: refused {} where Spark binds",
                        cell.id,
                        error.condition().name()
                    ));
                }
                Ok(_) | Err(_) => {}
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn bound_filter_and_within_group_calls_keep_their_clauses_in_the_plan() {
    let lookup = every_function();
    let world = world();
    let mut filtered_checked = 0usize;
    let mut ordered_checked = 0usize;
    for cell in cells() {
        if cell.wanted != "spark" {
            continue;
        }
        let statement =
            bind_mode_time(&world, &cell.text, true, cell.time_enabled, &lookup).unwrap();
        let aggs = aggregates_in(&statement);
        let upper = cell.text.to_ascii_uppercase();
        if upper.contains("FILTER (") || upper.contains("FILTER(") {
            assert!(
                aggs.iter().any(|call| call
                    .filter
                    .as_ref()
                    .is_some_and(|expr| expr.data_type() == DataType::Boolean)),
                "{} lost Boolean FILTER in bound plan",
                cell.id
            );
            filtered_checked += 1;
        }
        if upper.contains("WITHIN GROUP") {
            assert!(
                aggs.iter().any(|call| !call.order.is_empty()),
                "{} lost WITHIN GROUP order in bound plan",
                cell.id
            );
            ordered_checked += 1;
        }
    }
    assert!(
        filtered_checked >= 45,
        "filtered_checked={filtered_checked}"
    );
    assert!(ordered_checked >= 35, "ordered_checked={ordered_checked}");

    let pc_desc = bind_mode(
        &world,
        "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY i DESC) FILTER (WHERE g = 1) FROM t",
        true,
        &lookup,
    )
    .unwrap();
    let pc_aggs = aggregates_in(&pc_desc);
    assert_eq!(pc_aggs.len(), 1);
    assert_eq!(pc_aggs[0].arguments.len(), 1);
    assert!(pc_aggs[0].filter.is_some());
    assert_eq!(pc_aggs[0].order.len(), 1);
    assert!(!pc_aggs[0].order[0].ascending);
    assert!(!pc_aggs[0].order[0].nulls_first);

    let mode_asc = bind_mode(
        &world,
        "SELECT mode() WITHIN GROUP (ORDER BY i) FROM t",
        true,
        &lookup,
    )
    .unwrap();
    let mode_aggs = aggregates_in(&mode_asc);
    assert_eq!(mode_aggs.len(), 1);
    assert!(mode_aggs[0].arguments.is_empty());
    assert_eq!(mode_aggs[0].order.len(), 1);
    assert!(mode_aggs[0].order[0].ascending);
    assert!(mode_aggs[0].order[0].nulls_first);

    let listagg_two = bind_mode(
        &world,
        "SELECT listagg(s, ',') WITHIN GROUP (ORDER BY i DESC NULLS FIRST, s ASC NULLS LAST) FROM t",
        true,
        &lookup,
    )
    .unwrap();
    let la_aggs = aggregates_in(&listagg_two);
    assert_eq!(la_aggs.len(), 1);
    assert_eq!(la_aggs[0].arguments.len(), 2);
    assert_eq!(la_aggs[0].order.len(), 2);
    assert!(!la_aggs[0].order[0].ascending);
    assert!(la_aggs[0].order[0].nulls_first);
    assert!(la_aggs[0].order[1].ascending);
    assert!(!la_aggs[0].order[1].nulls_first);
}

#[test]
fn filter_refusals_hold_sparks_precedence_and_window_check() {
    let lookup = every_function();
    let world = world();

    let not_bool = bind_mode(
        &world,
        "SELECT sum(i) FILTER (WHERE i) FROM t",
        true,
        &lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&not_bool));
    assert!(
        not_bool
            .parameter("construct")
            .unwrap_or_default()
            .contains("INVALID_AGGREGATE_FILTER.NOT_BOOLEAN")
    );

    let win_bad = bind_mode(
        &world,
        "SELECT id, sum(i) FILTER (WHERE i) OVER (PARTITION BY g) FROM t",
        true,
        &lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&win_bad));
    assert!(
        win_bad
            .parameter("construct")
            .unwrap_or_default()
            .contains("INVALID_AGGREGATE_FILTER.NOT_BOOLEAN")
    );

    let win_good = bind_mode(
        &world,
        "SELECT id, sum(i) FILTER (WHERE g = 1) OVER (PARTITION BY g) FROM t",
        true,
        &lookup,
    )
    .unwrap_err();
    assert_eq!(win_good.condition().name(), "_LEGACY_ERROR_TEMP_1030");

    let scalar = bind_mode(
        &world,
        "SELECT abs(i) FILTER (WHERE g = 1) FROM t",
        true,
        &lookup,
    )
    .unwrap_err();
    assert_eq!(
        scalar.condition().name(),
        "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX"
    );
    assert_eq!(scalar.parameter("prettyName"), Some("`abs`"));
    assert_eq!(scalar.parameter("syntax"), Some("FILTER CLAUSE"));

    let where_bad = bind_mode(
        &world,
        "SELECT id FROM t WHERE sum(i) FILTER (WHERE nosuch = 1) > 0",
        true,
        &lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&where_bad));

    let groupby_filter = bind_mode(
        &world,
        "SELECT id FROM t GROUP BY sum(i) FILTER (WHERE g = 1)",
        true,
        &lookup,
    )
    .unwrap_err();
    assert_eq!(groupby_filter.condition().name(), "GROUP_BY_AGGREGATE");
    assert_eq!(
        groupby_filter.parameter("sqlExpr"),
        Some("sum(t.i) FILTER (WHERE (t.g = 1))")
    );
}

fn assert_within_group_refusals(world: &World, lookup: &MemoryFunctions) {
    let distinct_cast = bind_mode(
        world,
        "SELECT listagg(DISTINCT i) WITHIN GROUP (ORDER BY i) FROM t",
        true,
        lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&distinct_cast));
    assert!(
        distinct_cast
            .parameter("construct")
            .unwrap_or_default()
            .contains("INVALID_WITHIN_GROUP_EXPRESSION.MISMATCH_WITH_DISTINCT_INPUT")
    );

    let mode_map = bind_mode(world, "SELECT mode(m, true) FROM t", true, lookup).unwrap();
    assert_eq!(
        mode_map.output()[0].name,
        "mode() WITHIN GROUP (ORDER BY m DESC)"
    );
    let mode_wg_map = bind_mode(
        world,
        "SELECT mode() WITHIN GROUP (ORDER BY m) FROM t",
        true,
        lookup,
    )
    .unwrap_err();
    assert_eq!(
        mode_wg_map.condition().name(),
        "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE"
    );

    let where_wg_bad = bind_mode(
        world,
        "SELECT id FROM t WHERE percentile_cont(0.5) WITHIN GROUP (ORDER BY nosuch) > 0",
        true,
        lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&where_wg_bad));

    let groupby_wg = bind_mode(
        world,
        "SELECT id FROM t GROUP BY mode() WITHIN GROUP (ORDER BY i)",
        true,
        lookup,
    )
    .unwrap_err();
    assert_eq!(groupby_wg.condition().name(), "GROUP_BY_AGGREGATE");
    assert_eq!(
        groupby_wg.parameter("sqlExpr"),
        Some("mode() WITHIN GROUP (ORDER BY t.i DESC)")
    );
}

#[test]
fn within_group_refusals_and_output_names_match_spark() {
    let lookup = every_function();
    let world = world();

    let mode_bound = bind_mode(
        &world,
        "SELECT mode() WITHIN GROUP (ORDER BY i), mode() WITHIN GROUP (ORDER BY i DESC), mode(i, true), mode(i, false) FROM t",
        true,
        &lookup,
    )
    .unwrap();
    let names: Vec<&str> = mode_bound.output().iter().map(|c| c.name).collect();
    assert_eq!(
        names,
        vec![
            "mode() WITHIN GROUP (ORDER BY i DESC)",
            "mode() WITHIN GROUP (ORDER BY i)",
            "mode() WITHIN GROUP (ORDER BY i DESC)",
            "mode(i)",
        ]
    );

    let sa_bound = bind_mode(
        &world,
        "SELECT string_agg(s), string_agg(s) WITHIN GROUP (ORDER BY i) FROM t",
        true,
        &lookup,
    )
    .unwrap();
    let sa_names: Vec<&str> = sa_bound.output().iter().map(|c| c.name).collect();
    assert_eq!(
        sa_names,
        vec![
            "string_agg(s, NULL)",
            "listagg(s, NULL) WITHIN GROUP (ORDER BY i ASC NULLS FIRST)",
        ]
    );

    let sa_err = bind_mode(&world, "SELECT string_agg(bn, ',') FROM t", true, &lookup).unwrap_err();
    assert_eq!(
        sa_err.condition().name(),
        "DATATYPE_MISMATCH.DATA_DIFF_TYPES"
    );
    assert_eq!(sa_err.parameter("functionName"), Some("`string_agg`"));
    assert_eq!(sa_err.parameter("sqlExpr"), Some("\"string_agg(bn, ,)\""));

    let sa_wg_err = bind_mode(
        &world,
        "SELECT string_agg(bn, ',') WITHIN GROUP (ORDER BY i) FROM t",
        true,
        &lookup,
    )
    .unwrap_err();
    assert_eq!(
        sa_wg_err.condition().name(),
        "DATATYPE_MISMATCH.DATA_DIFF_TYPES"
    );
    assert_eq!(sa_wg_err.parameter("functionName"), Some("`listagg`"));
    assert_eq!(
        sa_wg_err.parameter("sqlExpr"),
        Some("\"listagg(bn, ,, i ASC NULLS FIRST)\"")
    );
    assert_within_group_refusals(&world, &lookup);
}

fn assert_collation_cast_rendering() {
    use repark_function_api::Mode;
    use repark_plan_logical::{Cast, CastKind, ColumnId, Expr, Reference};
    use repark_types::{Collation, DataType};

    let col_id = ColumnId::new(1);
    let columns = [col_id];
    let str_col = Expr::Column(Reference {
        id: col_id,
        data_type: DataType::string(),
        nullable: true,
    });
    let int_col = Expr::Column(Reference {
        id: col_id,
        data_type: DataType::Integer,
        nullable: true,
    });
    let lcase = DataType::String(Collation::from_name("UTF8_LCASE").unwrap());
    let cast = |input: Expr, data_type: DataType, kind: CastKind| {
        Expr::Cast(Cast {
            input: Box::new(input),
            data_type,
            nullable: true,
            kind,
            mode: Mode::default(),
        })
    };

    let explicit_collate = cast(str_col.clone(), lcase.clone(), CastKind::Explicit);
    assert_eq!(
        crate::aggregated::render(&explicit_collate, &columns, &crate::aggregated::Seen::new()),
        "(Collate (col 0) (ResolvedCollation))"
    );
    assert_eq!(
        crate::aggregated::render(
            &explicit_collate,
            &columns,
            &crate::aggregated::Seen::with_targets()
        ),
        "(Collate (col 0) (ResolvedCollation))"
    );

    let implicit_collate = cast(str_col.clone(), lcase.clone(), CastKind::Implicit);
    assert_eq!(
        crate::aggregated::render(
            &implicit_collate,
            &columns,
            &crate::aggregated::Seen::with_targets()
        ),
        "(Cast (col 0) STRING COLLATE UTF8_LCASE)"
    );

    let same_collation_cast = cast(str_col, DataType::string(), CastKind::Explicit);
    assert_eq!(
        crate::aggregated::render(
            &same_collation_cast,
            &columns,
            &crate::aggregated::Seen::new()
        ),
        "(Cast (col 0))"
    );

    let int_to_collated_str = cast(int_col, lcase, CastKind::Explicit);
    assert_eq!(
        crate::aggregated::render(
            &int_to_collated_str,
            &columns,
            &crate::aggregated::Seen::with_targets()
        ),
        "(Cast (col 0) STRING COLLATE UTF8_LCASE)"
    );
}

#[test]
fn call_parts_renders_within_group_orders_and_collation_casts_as_spark() {
    let lookup = every_function();
    let world = world();

    for (sql, expected) in [
        (
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY c) FROM VALUES (1) AS v(c)",
            "(aggregate percentilecont all (col 0) (cast (lit 0.5BD)))",
        ),
        (
            "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY c DESC) FROM VALUES (1) AS v(c)",
            "(aggregate percentiledisc all (col 0) (cast (lit 0.5BD)))",
        ),
        (
            "SELECT mode() WITHIN GROUP (ORDER BY c) FROM VALUES (1) AS v(c)",
            "(aggregate mode all (col 0))",
        ),
        (
            "SELECT mode(c, true) FROM VALUES (1) AS v(c)",
            "(aggregate mode all (col 0))",
        ),
        (
            "SELECT lower(listagg(DISTINCT c1 COLLATE utf8_lcase) WITHIN GROUP (ORDER BY c1 COLLATE utf8_lcase)) FROM (VALUES ('a'), ('B')) AS t(c1)",
            "(aggregate listagg distinct (collate (col 0) (resolvedcollation)) (lit NULL) (sortorder (collate (col 0) (resolvedcollation))))",
        ),
    ] {
        let statement = bind_mode(&world, sql, true, &lookup).unwrap();
        let [_, _, aggregates] = crate::aggregated::engine_lines(&statement);
        assert_eq!(aggregates, vec![expected.to_string()], "{sql}");
    }

    assert_collation_cast_rendering();
}

#[test]
fn filter_and_within_group_collation_rules_match_spark() {
    let lookup = every_function();
    let world = world();

    for ansi in [true, false] {
        let q1 = bind_mode(
            &world,
            "SELECT max(s) FILTER (WHERE (s COLLATE UTF8_LCASE) = 'alpha') = ('ALPHA' COLLATE UNICODE) FROM t",
            ansi,
            &lookup,
        )
        .unwrap();
        assert_eq!(
            shown(&q1),
            "bound;Y;boolean;(max(s) FILTER (WHERE (collate(s, UTF8_LCASE) = 'alpha' collate UTF8_LCASE)) = collate(ALPHA, UNICODE))"
        );

        let q2 = bind_mode(
            &world,
            "SELECT concat(max(s) FILTER (WHERE (s COLLATE UTF8_LCASE) = 'alpha'), 'x' COLLATE UNICODE) FROM t",
            ansi,
            &lookup,
        )
        .unwrap();
        assert_eq!(
            shown(&q2),
            "bound;Y;string collate UNICODE;concat(max(s) FILTER (WHERE (collate(s, UTF8_LCASE) = 'alpha' collate UTF8_LCASE)), collate(x, UNICODE))"
        );

        let q3 = bind_mode(
            &world,
            "SELECT listagg(s) WITHIN GROUP (ORDER BY s COLLATE UTF8_LCASE) = ('a' COLLATE UNICODE) FROM t",
            ansi,
            &lookup,
        )
        .unwrap_err();
        assert_eq!(q3.condition().name(), "COLLATION_MISMATCH.EXPLICIT");
        assert_eq!(
            q3.parameter("explicitTypes"),
            Some("\"STRING COLLATE UTF8_LCASE\", \"STRING COLLATE UNICODE\"")
        );

        let q10 = bind_mode(
            &world,
            "SELECT concat(listagg(s, ',') WITHIN GROUP (ORDER BY s COLLATE UNICODE), s COLLATE UTF8_LCASE) FROM t GROUP BY s",
            ansi,
            &lookup,
        )
        .unwrap_err();
        assert_eq!(q10.condition().name(), "COLLATION_MISMATCH.EXPLICIT");
        assert_eq!(
            q10.parameter("explicitTypes"),
            Some("\"STRING COLLATE UNICODE\", \"STRING COLLATE UTF8_LCASE\"")
        );

        let plain_concat = bind_mode(
            &world,
            "SELECT concat(listagg(s) WITHIN GROUP (ORDER BY s COLLATE UTF8_LCASE), 'x') FROM t",
            ansi,
            &lookup,
        )
        .unwrap();
        assert_eq!(
            plain_concat.output()[0].column.data_type.simple_string(),
            "string"
        );

        let imp_arg_exp_key = bind_mode(
            &world,
            "SELECT concat(listagg(sc) WITHIN GROUP (ORDER BY s COLLATE UNICODE), 'x') FROM (SELECT s COLLATE UTF8_LCASE AS sc, s FROM t) v",
            ansi,
            &lookup,
        )
        .unwrap();
        assert_eq!(
            imp_arg_exp_key.output()[0].column.data_type.simple_string(),
            "string collate UNICODE"
        );
    }
}

#[test]
fn the_fwg1_cells_name_each_group_once() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
}
