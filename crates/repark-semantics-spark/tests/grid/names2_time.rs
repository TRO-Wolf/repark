use repark_analyzer::{
    AggregateRules, Branches, CastForm, ChangeRules, Collating, Dialect, GeneratorRules,
    Identifiers, Inputs, JoinRules, NameRules, Operand, Operators, OutputNames, Precedence,
    RelationRules, Rules, SetOperation, SortRules, Strength, SubqueryRules, TypeRules, Unsupported,
    WindowRules, analyze,
};
use repark_conf::{Settings, Snapshot};
use repark_error::Error;
use repark_function_api::{Argument, FunctionId, Mode};
use repark_semantics_spark::{Spark, SparkTypes};
use repark_types::DataType;

use crate::names2::{bind_with, world};
use crate::support::{every_function, is_not_yet, loaded, parse};

struct SeededMissTypes {
    permissive: SparkTypes,
    real: SparkTypes,
}

impl TypeRules for SeededMissTypes {
    fn written(&self, written: &DataType) -> Result<DataType, Error> {
        self.permissive.written(written)
    }

    fn cast(
        &self,
        input: &Operand<'_>,
        to: &DataType,
        form: CastForm,
        mode: &Mode,
    ) -> Result<bool, Error> {
        self.permissive.cast(input, to, form, mode)
    }

    fn case(&self, branches: &Branches<'_>, mode: &Mode) -> Result<DataType, Error> {
        self.permissive.case(branches, mode)
    }

    fn element(
        &self,
        container: &Operand<'_>,
        key: &Operand<'_>,
        mode: &Mode,
    ) -> Result<Option<DataType>, Error> {
        self.permissive.element(container, key, mode)
    }

    fn may_be_null(&self, from: &DataType, to: &DataType, mode: &Mode) -> bool {
        self.permissive.may_be_null(from, to, mode)
    }

    fn chained(
        &self,
        function: &FunctionId,
        arguments: &[Argument],
        mode: &Mode,
    ) -> Vec<Option<DataType>> {
        self.permissive.chained(function, arguments, mode)
    }

    fn spelled(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<String> {
        self.permissive.spelled(function, types, mode)
    }

    fn fails(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<bool> {
        self.permissive.fails(function, types, mode)
    }

    fn collate(&self, input: &Operand<'_>, collation: &str) -> Result<DataType, Error> {
        self.permissive.collate(input, collation)
    }

    fn collated(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error> {
        self.permissive.collated(site, strengths, types)
    }

    fn inline_column(
        &self,
        types: &[DataType],
        name: &str,
        mode: &Mode,
    ) -> Result<DataType, Error> {
        self.permissive.inline_column(types, name, mode)
    }

    fn set_column(
        &self,
        operation: SetOperation,
        position: usize,
        types: &[DataType],
        mode: &Mode,
    ) -> Result<DataType, Error> {
        self.permissive.set_column(operation, position, types, mode)
    }

    fn set_output(
        &self,
        operation: SetOperation,
        names: &[String],
        types: &[DataType],
    ) -> Result<(), Error> {
        self.permissive.set_output(operation, names, types)
    }

    fn set_merged(&self, operation: SetOperation, left: &DataType, right: &DataType) -> DataType {
        self.permissive.set_merged(operation, left, right)
    }

    fn set_resolved(&self, operation: SetOperation, types: &[DataType]) -> bool {
        self.permissive.set_resolved(operation, types)
    }

    fn implicit_cast(&self, _to: &DataType) -> Result<(), Error> {
        Ok(())
    }

    fn check_call(
        &self,
        _function: &FunctionId,
        _arguments: &[Argument],
        _mode: &Mode,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn allow_cast(&self, to: &DataType) -> bool {
        self.real.allow_cast(to)
    }

    fn allow_call(&self, function: &FunctionId, arguments: &[Argument], mode: &Mode) -> bool {
        self.real.allow_call(function, arguments, mode)
    }
}

struct SeededMissDialect;

impl Dialect for SeededMissDialect {
    fn joins(&self) -> &dyn JoinRules {
        Spark.joins()
    }

    fn names(&self) -> &dyn NameRules {
        Spark.names()
    }

    fn identifiers(&self) -> &dyn Identifiers {
        Spark.identifiers()
    }

    fn output(&self) -> &dyn OutputNames {
        Spark.output()
    }

    fn operators(&self) -> &dyn Operators {
        Spark.operators()
    }

    fn relations(&self) -> &dyn RelationRules {
        Spark.relations()
    }

    fn sorts(&self) -> &dyn SortRules {
        Spark.sorts()
    }

    fn aggregates(&self) -> &dyn AggregateRules {
        Spark.aggregates()
    }

    fn windows(&self) -> &dyn WindowRules {
        Spark.windows()
    }

    fn subqueries(&self) -> &dyn SubqueryRules {
        Spark.subqueries()
    }

    fn generators(&self) -> &dyn GeneratorRules {
        Spark.generators()
    }

    fn changes(&self) -> &dyn ChangeRules {
        Spark.changes()
    }

    fn precedence(&self) -> &dyn Precedence {
        Spark.precedence()
    }

    fn rules(&self, settings: &Snapshot) -> Result<Rules<'_>, Unsupported> {
        let mut rules = Spark.rules(settings)?;
        let case_sensitive = settings.get(&repark_conf::keys::CASE_SENSITIVE);
        let time = settings.get(&repark_conf::keys::TIME_TYPE_ENABLED);
        rules.types = Box::new(SeededMissTypes {
            permissive: SparkTypes {
                case_sensitive,
                time: true,
            },
            real: SparkTypes {
                case_sensitive,
                time,
            },
        });
        Ok(rules)
    }
}

#[test]
fn time_disabled_single_cast_gate_covers_every_site_and_binds_when_enabled() {
    let lookup = every_function();
    let world = world();
    let always_refused_when_off = [
        "SELECT coalesce(TIME'01:02:03', NULL)",
        "SELECT nvl(TIME'01:02:03', NULL)",
        "SELECT nvl2(1, TIME'01:02:03', NULL)",
        "SELECT if(true, TIME'01:02:03', NULL)",
        "SELECT greatest(TIME'01:02:03', NULL)",
        "SELECT least(TIME'01:02:03', NULL)",
        "SELECT array(TIME'01:02:03', NULL)",
        "SELECT map(1, TIME'01:02:03', 2, NULL)",
        "SELECT TIME'01:02:03' IN (NULL, TIME'01:02:03')",
        "SELECT TIME'01:02:03' IN (SELECT NULL)",
        "SELECT array(array(TIME'01:02:03'), array(NULL))",
        "SELECT array(named_struct('a', TIME'01:02:03'), named_struct('a', NULL))",
        "SELECT CASE TIME'01:02:03' WHEN '01:02:03' THEN 1 END",
        "SELECT TIME'01:02:03' UNION SELECT NULL",
        "SELECT TIME'01:02:03' EXCEPT SELECT NULL",
        "SELECT TIME'01:02:03' INTERSECT SELECT NULL",
        "SELECT map(TIME'01:02:03', 1)[NULL]",
    ];
    for sql in always_refused_when_off {
        for ansi in [true, false] {
            let off_err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert_eq!(
                off_err.condition().name(),
                "UNSUPPORTED_TIME_TYPE",
                "{sql} (ansi {ansi}, time false)"
            );
            assert!(
                bind_with(&world, sql, ansi, true, &lookup).is_ok(),
                "{sql} (ansi {ansi}, time true)"
            );
        }
    }
    let ansi_on_refused_when_off = [
        "SELECT coalesce(TIME'01:02:03', '04:05:06')",
        "SELECT array(TIME'01:02:03', '04:05:06')",
        "SELECT map(1, TIME'01:02:03', 2, '04:05:06')",
        "SELECT TIME'01:02:03' IN ('01:02:03')",
        "SELECT TIME'01:02:03' IN (SELECT CAST('01:02:03' AS STRING))",
        "SELECT CASE WHEN length('a') = 1 THEN TIME'01:02:03' ELSE '01:02:03' END",
        "SELECT TIME'01:02:03' UNION ALL SELECT '01:02:03'",
    ];
    for sql in ansi_on_refused_when_off {
        let on_off = bind_with(&world, sql, true, false, &lookup).unwrap_err();
        assert_eq!(on_off.condition().name(), "UNSUPPORTED_TIME_TYPE", "{sql}");
        assert!(
            bind_with(&world, sql, false, false, &lookup).is_ok(),
            "{sql}"
        );
        assert!(bind_with(&world, sql, true, true, &lookup).is_ok(), "{sql}");
        assert!(
            bind_with(&world, sql, false, true, &lookup).is_ok(),
            "{sql}"
        );
    }
    for sql in [
        "SELECT * FROM VALUES (NULL), (TIME'01:02:03')",
        "SELECT CASE WHEN length('a') = 1 THEN TIME'01:02:03' END",
        "SELECT TIME'01:02:03' UNION SELECT TIME'04:05:06'",
        "SELECT TIME'01:02:03' IN (TIME'01:02:03')",
        "SELECT TIME'01:02:03' IN (SELECT TIME'01:02:03')",
    ] {
        for ansi in [true, false] {
            for time_enabled in [false, true] {
                assert!(
                    bind_with(&world, sql, ansi, time_enabled, &lookup).is_ok(),
                    "{sql} (ansi {ansi}, time {time_enabled})"
                );
            }
        }
    }
}

#[test]
fn time_expression_gate_refuses_before_argument_checks_and_allows_current_time() {
    let lookup = every_function();
    let world = world();
    let refused_when_off = [
        "SELECT to_time('12:34:56')",
        "SELECT to_time(1)",
        "SELECT try_to_time('12:34:56')",
        "SELECT try_to_time(1)",
        "SELECT hour(TIME'12:34:56')",
        "SELECT minute(TIME'12:34:56')",
        "SELECT second(TIME'12:34:56')",
        "SELECT extract(HOUR FROM TIME'12:34:56')",
        "SELECT extract(MINUTE FROM TIME'12:34:56')",
        "SELECT extract(SECOND FROM TIME'12:34:56')",
        "SELECT date_part('HOUR', TIME'12:34:56')",
        "SELECT datepart('HOUR', TIME'12:34:56')",
        "SELECT make_time(1, 2, 3)",
        "SELECT make_time('a', 2, 3)",
        "SELECT TIME'12:30:00' + INTERVAL '1' HOUR",
        "SELECT INTERVAL '1' HOUR + TIME'12:30:00'",
        "SELECT TIME'12:30:00' - INTERVAL '1' HOUR",
        "SELECT TIME'08:30' + NULL",
        "SELECT NULL + TIME'08:30'",
        "SELECT TIME'12:30:41' - TIME'10:00'",
        "SELECT TIME'08:30' - NULL",
        "SELECT NULL - TIME'10:32'",
        "SELECT time_diff('SECOND', TIME'00:00:00', TIME'12:34:56')",
        "SELECT time_diff('SECOND', '01:02:03', TIME'04:05:06')",
        "SELECT time_trunc('HOUR', TIME'12:34:56')",
        "SELECT time_trunc('HOUR', 1)",
    ];
    for sql in refused_when_off {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert_eq!(
                err.condition().name(),
                "UNSUPPORTED_TIME_TYPE",
                "{sql} (ansi {ansi})"
            );
        }
    }
    for ansi in [true, false] {
        let f3_true = bind_with(
            &world,
            "SELECT time_diff('SECOND', '01:02:03', TIME'04:05:06')",
            ansi,
            true,
            &lookup,
        )
        .unwrap_err();
        assert_eq!(
            f3_true.condition().name(),
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"
        );
        for time_enabled in [false, true] {
            let ct =
                bind_with(&world, "SELECT current_time()", ansi, time_enabled, &lookup).unwrap();
            assert_eq!(ct.output()[0].column.data_type.simple_string(), "time(6)");
            assert!(
                bind_with(
                    &world,
                    "SELECT extract(NULL, TIME'12:34:56')",
                    ansi,
                    time_enabled,
                    &lookup
                )
                .is_ok()
            );
        }
    }
}

#[test]
fn backstop_catches_seeded_time_misses_when_time_disabled() {
    let lookup = every_function();
    let world = world();
    let seeded_cases = [
        "SELECT make_time(1, 2, 3)",
        "SELECT to_time('12:34:56')",
        "SELECT time_diff('SECOND', TIME'00:00:00', TIME'01:00:00')",
        "SELECT time_trunc('HOUR', TIME'12:34:56')",
        "SELECT hour(TIME'12:34:56')",
        "SELECT extract(HOUR FROM TIME'12:34:56')",
        "SELECT TIME'12:30:00' + INTERVAL '1' HOUR",
        "SELECT TIME'12:30:00' - TIME'10:00:00'",
        "SELECT CAST('01:02:03' AS TIME)",
        "SELECT coalesce(TIME'01:02:03', NULL)",
        "SELECT coalesce(TIME'01:02:03', '04:05:06')",
        "SELECT TIME'01:02:03' UNION SELECT NULL",
        "SELECT * FROM VALUES (TIME'01:02:03', current_date()), (NULL, current_date())",
    ];
    for sql in seeded_cases {
        let statement = parse(sql).unwrap();
        let context = world.context.clone().with_case_sensitive(false);
        let loaded = loaded(&world, &context, &statement);
        let mut settings = Settings::new();
        settings.set("spark.sql.caseSensitive", "false").unwrap();
        settings.set("spark.sql.ansi.enabled", "true").unwrap();
        settings.set("spark.sql.timeType.enabled", "false").unwrap();
        let settings = settings.snapshot();
        let inputs = Inputs {
            relations: &loaded.descriptions,
            context: &context,
            views: &loaded.views,
            functions: &lookup,
            dialect: &SeededMissDialect,
            settings: &settings,
            variables: &[],
            text: Some(sql),
        };
        let err = analyze(&statement, &inputs).unwrap_err();
        assert!(is_not_yet(&err), "{sql}: {}", err.message());
        assert_eq!(
            err.parameter("construct"),
            Some("a TIME expression with the TIME type off"),
            "{sql}"
        );
    }
    for allowed_sql in [
        "SELECT TIME'01:02:03'",
        "SELECT * FROM VALUES (NULL), (TIME'01:02:03')",
        "SELECT * FROM VALUES (TIME'01:02:03'), (NULL)",
        "SELECT * FROM VALUES (array(TIME'01:02:03')), (array(NULL))",
        "SELECT current_time()",
    ] {
        let statement = parse(allowed_sql).unwrap();
        let context = world.context.clone().with_case_sensitive(false);
        let loaded = loaded(&world, &context, &statement);
        let mut settings = Settings::new();
        settings.set("spark.sql.caseSensitive", "false").unwrap();
        settings.set("spark.sql.ansi.enabled", "true").unwrap();
        settings.set("spark.sql.timeType.enabled", "false").unwrap();
        let settings = settings.snapshot();
        let inputs = Inputs {
            relations: &loaded.descriptions,
            context: &context,
            views: &loaded.views,
            functions: &lookup,
            dialect: &SeededMissDialect,
            settings: &settings,
            variables: &[],
            text: Some(allowed_sql),
        };
        assert!(analyze(&statement, &inputs).is_ok(), "{allowed_sql}");
    }
}

#[test]
fn second_error_precedence_with_time_disabled_matches_spark() {
    let lookup = every_function();
    let world = world();
    for sql in [
        "SELECT no_such_col, make_time(1, 2, 3) FROM data",
        "SELECT make_time(1, 2, 3), no_such_col FROM data",
        "SELECT no_such_col, CAST('01:02:03' AS TIME) FROM data",
        "SELECT no_such_col, coalesce(TIME'01:02:03', NULL) FROM data",
        "SELECT abs(DATE'2020-01-01'), make_time(1, 2, 3)",
        "SELECT CAST(DATE'2020-01-01' AS INT), make_time(1, 2, 3)",
        "SELECT CAST(DATE'2020-01-01' AS INT), CAST('01:02:03' AS TIME)",
        "SELECT * FROM v_time_call",
        "SELECT no_such_col FROM (SELECT make_time(1, 2, 3) AS t1)",
        "WITH c AS (SELECT make_time(1, 2, 3) AS t1) SELECT no_such_col FROM c",
        "SELECT make_time(1, 2, 3) FROM n WHERE nope = 1",
        "SELECT make_time(1, 2, 3) FROM n WHERE abs(dt) = 1",
        "SELECT i FROM n WHERE abs(dt) = 1 GROUP BY i HAVING make_time(1, 2, 3) IS NULL",
        "SELECT CAST('01:02:03' AS TIME) AS t FROM n WHERE nope = 1",
        "SELECT CAST('01:02:03' AS TIME) AS t FROM n WHERE abs(dt) = 1",
        "SELECT i FROM n WHERE abs(dt) = 1 GROUP BY i HAVING CAST('01:02:03' AS TIME) IS NULL",
        "SELECT nope FROM n ORDER BY CAST('01:02:03' AS TIME)",
        "SELECT abs(dt) FROM n ORDER BY CAST('01:02:03' AS TIME)",
    ] {
        let err = bind_with(&world, sql, true, false, &lookup).unwrap_err();
        assert_eq!(err.condition().name(), "UNSUPPORTED_TIME_TYPE", "{sql}");
    }
    for sql in [
        "SELECT time_diff('SECOND', no_such_col, TIME'01:02:03') FROM data",
        "SELECT CAST(no_such_col AS TIME) FROM data",
        "SELECT CAST('01:02:03' AS TIME) FROM n WHERE nope = 1",
        "SELECT coalesce(TIME'01:02:03', NULL) FROM n WHERE nope = 1",
    ] {
        let err = bind_with(&world, sql, true, false, &lookup).unwrap_err();
        assert_eq!(
            err.condition().name(),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            "{sql}"
        );
    }
    for sql in [
        "SELECT CAST('01:02:03' AS TIME) FROM n WHERE abs(dt) = 1",
        "SELECT coalesce(TIME'01:02:03', NULL) FROM n WHERE abs(dt) = 1",
    ] {
        let err = bind_with(&world, sql, true, false, &lookup).unwrap_err();
        assert_eq!(
            err.condition().name(),
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "{sql}"
        );
    }
    let nested_on = bind_with(
        &world,
        "SELECT time_diff('SECOND', CAST(DATE'2020-01-01' AS INT), TIME'01:02:03')",
        true,
        false,
        &lookup,
    )
    .unwrap_err();
    assert_eq!(
        nested_on.condition().name(),
        "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION"
    );
    let nested_off = bind_with(
        &world,
        "SELECT time_diff('SECOND', CAST(DATE'2020-01-01' AS INT), TIME'01:02:03')",
        false,
        false,
        &lookup,
    )
    .unwrap_err();
    assert_eq!(nested_off.condition().name(), "UNSUPPORTED_TIME_TYPE");
    for sql in [
        "SELECT no_such_fn(1), make_time(1, 2, 3)",
        "SELECT make_time(1, 2, 3), no_such_fn(1)",
        "SELECT abs(1, 2), make_time(1, 2, 3)",
        "SELECT make_time(1, 2, 3), abs(1, 2)",
        "SELECT coalesce(TIME'01:02:03', NULL), abs(1, 2) FROM n",
        "SELECT make_time(1, 2)",
    ] {
        let err = bind_with(&world, sql, true, false, &lookup).unwrap_err();
        assert!(is_not_yet(&err), "{sql}: {}", err.message());
    }
}

#[test]
fn inline_early_eval_binds_and_late_eval_refuses_when_time_disabled() {
    let lookup = every_function();
    let world = world();
    let early = [
        (
            "SELECT * FROM VALUES (array(TIME'01:02:03')), (array(NULL))",
            "array<time(6)>",
        ),
        (
            "SELECT * FROM VALUES (array(TIME'01:02:03')), (array())",
            "array<time(6)>",
        ),
        (
            "SELECT * FROM VALUES (map(1, TIME'01:02:03')), (map(1, NULL))",
            "map<int,time(6)>",
        ),
        (
            "SELECT * FROM VALUES (named_struct('t', TIME'01:02:03')), (named_struct('t', NULL))",
            "struct<t:time(6)>",
        ),
        (
            "SELECT * FROM VALUES (array(array(TIME'01:02:03'))), (array(array(NULL)))",
            "array<array<time(6)>>",
        ),
        ("SELECT * FROM VALUES (TIME'01:02:03'), (NULL)", "time(6)"),
        (
            "SELECT * FROM VALUES (NULL, DATE'2020-01-01'), (TIME'01:02:03', DATE'2020-01-01')",
            "time(6)",
        ),
        (
            "SELECT * FROM VALUES (TIME'01:02:03', TIMESTAMP'2020-01-01 00:00:00'), (NULL, TIMESTAMP'2020-01-01 00:00:00')",
            "time(6)",
        ),
        (
            "SELECT * FROM VALUES (TIME'01:02:03', NULL), (NULL, DATE'2020-01-01')",
            "time(6)",
        ),
    ];
    for (sql, ty) in early {
        for ansi in [true, false] {
            for time_enabled in [false, true] {
                let bound =
                    bind_with(&world, sql, ansi, time_enabled, &lookup).unwrap_or_else(|e| {
                        panic!("{sql} (ansi {ansi}, time {time_enabled}): {}", e.message())
                    });
                assert_eq!(bound.output()[0].column.data_type.simple_string(), ty);
            }
        }
    }
    let late = [
        "SELECT * FROM VALUES (TIME'01:02:03', current_date()), (NULL, current_date())",
        "SELECT * FROM VALUES (NULL, current_date()), (TIME'01:02:03', current_date())",
        "SELECT * FROM VALUES (TIME'01:02:03', current_timestamp()), (NULL, current_timestamp())",
        "SELECT * FROM VALUES (TIME'01:02:03', NULL), (NULL, current_date())",
        "SELECT * FROM VALUES (CAST(NULL AS TIME))",
    ];
    for sql in late {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert_eq!(
                err.condition().name(),
                "UNSUPPORTED_TIME_TYPE",
                "{sql} (ansi {ansi})"
            );
            assert!(
                bind_with(&world, sql, ansi, true, &lookup).is_ok(),
                "{sql} (ansi {ansi}, time true)"
            );
        }
    }
    for sql in [
        "SELECT * FROM VALUES (coalesce(TIME'01:02:03', NULL))",
        "SELECT * FROM VALUES (make_time(1, 2, 3))",
    ] {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert_eq!(
                err.condition().name(),
                "UNSUPPORTED_TIME_TYPE",
                "{sql} (ansi {ansi})"
            );
            let err_true = bind_with(&world, sql, ansi, true, &lookup).unwrap_err();
            assert!(is_not_yet(&err_true), "{sql} (ansi {ansi}, time true)");
        }
    }
}

#[test]
fn relations_with_time_columns_fall_back_when_time_disabled() {
    let lookup = every_function();
    let world = world();
    for sql in [
        "SELECT 0.0000001 * i FROM tv",
        "SELECT i FROM tv",
        "SELECT x FROM tv",
        "SELECT id FROM pt_time",
        "SELECT id FROM pt_arr_time",
        "SELECT id FROM pt_map_time",
        "SELECT id FROM pt_struct_time",
    ] {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert!(is_not_yet(&err), "{sql}: {}", err.message());
            assert_eq!(
                err.parameter("construct"),
                Some("a relation with a TIME column with the TIME type off"),
                "{sql}"
            );
            assert!(
                bind_with(&world, sql, ansi, true, &lookup).is_ok(),
                "{sql} (ansi {ansi}, time true)"
            );
        }
    }
    for sql in [
        "WITH c AS (SELECT TIME'01:02:03' AS x) SELECT x FROM c",
        "SELECT * FROM VALUES (TIME'01:02:03')",
        "SELECT id FROM pt_plain",
    ] {
        for ansi in [true, false] {
            for time_enabled in [false, true] {
                assert!(
                    bind_with(&world, sql, ansi, time_enabled, &lookup).is_ok(),
                    "{sql} (ansi {ansi}, time {time_enabled})"
                );
            }
        }
    }
}

#[test]
fn lag_and_lead_empty_array_default_matches_spark() {
    let lookup = every_function();
    let world = world();
    for sql in [
        "SELECT lag(array(TIME'01:02:03'), 1, array()) OVER (ORDER BY i) FROM n",
        "SELECT lead(array(TIME'01:02:03'), 1, array()) OVER (ORDER BY i) FROM n",
    ] {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert_eq!(
                err.condition().name(),
                "UNSUPPORTED_TIME_TYPE",
                "{sql} (ansi {ansi})"
            );
            let bound = bind_with(&world, sql, ansi, true, &lookup)
                .unwrap_or_else(|e| panic!("{sql} (ansi {ansi}, time true): {}", e.message()));
            assert_eq!(
                bound.output()[0].column.data_type.simple_string(),
                "array<time(6)>"
            );
            assert!(!bound.output()[0].column.nullable);
        }
    }
}

#[test]
fn dml_assignments_with_time_columns_follow_relation_and_time_rules() {
    let lookup = every_function();
    let world = world();
    for sql in [
        "UPDATE pt_time SET tm = NULL",
        "UPDATE pt_time SET tm = TIME'01:02:03'",
        "UPDATE pt_time SET tm = tm3",
        "UPDATE pt_time SET tm = CAST('01:02:03' AS TIME(3))",
        "UPDATE pt_time SET s = 'a'",
        "DELETE FROM pt_time WHERE id = 1",
        "MERGE INTO pt_time USING n ON pt_time.id = n.i WHEN MATCHED THEN UPDATE SET tm = NULL",
        "MERGE INTO pt_time USING n ON pt_time.id = n.i WHEN MATCHED THEN UPDATE SET tm = TIME'01:02:03'",
        "MERGE INTO pt_time USING n ON pt_time.id = n.i WHEN MATCHED THEN UPDATE SET tm = tm3",
        "MERGE INTO pt_time USING n ON pt_time.id = n.i WHEN NOT MATCHED THEN INSERT (id, tm, tm3, s) VALUES (1, CAST('01:02:03' AS TIME(3)), TIME'01:02:03', 'a')",
    ] {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert!(is_not_yet(&err), "{sql}: {}", err.message());
            assert_eq!(
                err.parameter("construct"),
                Some("a relation with a TIME column with the TIME type off"),
                "{sql}"
            );
            assert!(
                bind_with(&world, sql, ansi, true, &lookup).is_ok(),
                "{sql} (ansi {ansi}, time true)"
            );
        }
    }
    for (sql, true_construct) in [
        (
            "UPDATE pt_time SET tm = '01:02:03'",
            "the error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST, which the condition table does not hold",
        ),
        (
            "MERGE INTO pt_time USING n ON pt_time.id = n.i WHEN NOT MATCHED THEN INSERT (id, tm, tm3, s) VALUES (1, '01:02:03', NULL, 'a')",
            "the error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST, which the condition table does not hold",
        ),
        (
            "UPDATE pt_arr_time SET ta = array(NULL)",
            "a struct, array or map value of another type stored into a column",
        ),
    ] {
        for ansi in [true, false] {
            let err_false = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert!(is_not_yet(&err_false), "{sql}: {}", err_false.message());
            assert_eq!(
                err_false.parameter("construct"),
                Some("a relation with a TIME column with the TIME type off"),
                "{sql}"
            );
            let err_true = bind_with(&world, sql, ansi, true, &lookup).unwrap_err();
            assert!(is_not_yet(&err_true), "{sql}: {}", err_true.message());
            assert_eq!(
                err_true.parameter("construct"),
                Some(true_construct),
                "{sql}"
            );
        }
    }
}

#[test]
fn dml_on_plain_table_with_time_expressions_matches_spark() {
    let lookup = every_function();
    let world = world();
    for sql in [
        "INSERT INTO pt_time VALUES (1, NULL, NULL, 'a')",
        "INSERT INTO pt_time VALUES (1, '01:02:03', NULL, 'a')",
        "INSERT INTO pt_time VALUES (1, CAST('01:02:03' AS TIME(3)), TIME'01:02:03', 'a')",
        "INSERT INTO pt_plain VALUES (1, TIME'01:02:03')",
    ] {
        for ansi in [true, false] {
            for time_enabled in [false, true] {
                let err = bind_with(&world, sql, ansi, time_enabled, &lookup).unwrap_err();
                assert!(is_not_yet(&err), "{sql}: {}", err.message());
                assert_eq!(
                    err.parameter("construct"),
                    Some("the row change Insert"),
                    "{sql}"
                );
            }
        }
    }
    for sql in [
        "UPDATE pt_plain SET s = TIME'01:02:03'",
        "MERGE INTO pt_plain USING (SELECT 1 AS id, TIME'01:02:03' AS x) src ON pt_plain.id = src.id WHEN MATCHED THEN UPDATE SET s = src.x",
    ] {
        for ansi in [true, false] {
            for time_enabled in [false, true] {
                assert!(
                    bind_with(&world, sql, ansi, time_enabled, &lookup).is_ok(),
                    "{sql} (ansi {ansi}, time {time_enabled})"
                );
            }
        }
    }
    for sql in [
        "UPDATE pt_plain SET s = make_time(1, 2, 3)",
        "UPDATE pt_plain SET s = CAST('01:02:03' AS TIME)",
    ] {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert_eq!(
                err.condition().name(),
                "UNSUPPORTED_TIME_TYPE",
                "{sql} (ansi {ansi})"
            );
            assert!(
                bind_with(&world, sql, ansi, true, &lookup).is_ok(),
                "{sql} (ansi {ansi}, time true)"
            );
        }
    }
}
