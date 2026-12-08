use repark_error::Condition;
use repark_plan_spec::{
    AlterTableAction, ColumnDef, ConfigAction, CreateMode, Expr, ExprKind, Name, Statement,
    StatementKind,
};
use repark_types::Scalar;

use crate::ParseOptions;

fn parsed(text: &str) -> Statement {
    match crate::parse_statement(text, &ParseOptions::default()) {
        Ok(statement) => statement,
        Err(error) => panic!("{text}: {}", error.message()),
    }
}

fn refused(text: &str) -> Condition {
    match crate::parse_statement(text, &ParseOptions::default()) {
        Ok(_) => panic!("{text}: parsed"),
        Err(error) => error.condition(),
    }
}

fn config(text: &str) -> ConfigAction {
    let StatementKind::SetConfig { action } = parsed(text).kind else {
        panic!("{text}: not a SET");
    };
    action
}

fn assigned(key: &str, value: &str) -> ConfigAction {
    ConfigAction::Assign {
        key: key.to_string(),
        value: value.to_string(),
    }
}

#[test]
fn a_set_keeps_the_raw_value_spark_keeps() {
    let cases = [
        ("SET a.b=c", assigned("a.b", "c")),
        ("SET   a.b   =   c   ", assigned("a.b", "c")),
        ("SET a.b = c ;;", assigned("a.b", "c")),
        ("SET a.b = c -- note", assigned("a.b", "c -- note")),
        ("SET a.b = c -- note\n", assigned("a.b", "c -- note")),
        ("SET a.b = c /* x */", assigned("a.b", "c /* x */")),
        (
            "SET a.b = 'quoted value'",
            assigned("a.b", "'quoted value'"),
        ),
        ("SET a.b = \"dq\"", assigned("a.b", "\"dq\"")),
        ("SET a.b = x\ny", assigned("a.b", "x\ny")),
        ("SET a.b = x\r\n", assigned("a.b", "x")),
        ("SET a.b = c\t", assigned("a.b", "c")),
        ("SET\ta.b\t=\tc", assigned("a.b", "c")),
        ("SET a.b=", assigned("a.b", "")),
        ("SET a.b==c", assigned("a.b", "=c")),
        ("SET a.b = c = d", assigned("a.b", "c = d")),
        ("SET a.b = v1, v2", assigned("a.b", "v1, v2")),
        ("SET a.b = 'x' 'y'", assigned("a.b", "'x' 'y'")),
        ("SET k:x = 1", assigned("k:x", "1")),
        ("SET a\\b = 1", assigned("a\\b", "1")),
        ("SET `a b` = c d", assigned("a b", "c d")),
        ("SET `a.b` = `x y`", assigned("a.b", "x y")),
        ("SET a.b = `x y`", assigned("a.b", "x y")),
        ("SET VAR = 1", assigned("VAR", "1")),
        (
            "SET a.b",
            ConfigAction::Get {
                key: "a.b".to_string(),
            },
        ),
        (
            "SET a.b ",
            ConfigAction::Get {
                key: "a.b".to_string(),
            },
        ),
        (
            "SET `a b`",
            ConfigAction::Get {
                key: "a b".to_string(),
            },
        ),
        (
            "SET CATALOG",
            ConfigAction::Get {
                key: "CATALOG".to_string(),
            },
        ),
        ("SET", ConfigAction::List { verbose: false }),
        ("SET  -v ", ConfigAction::List { verbose: true }),
        (
            "SET TIME ZONE INTERVAL 1 SECOND",
            assigned("spark.sql.session.timeZone", "+00:00:01"),
        ),
        (
            "SET TIME ZONE INTERVAL -3 HOURS",
            assigned("spark.sql.session.timeZone", "-03:00"),
        ),
        (
            "SET TIME ZONE INTERVAL '05:30' HOUR TO MINUTE",
            assigned("spark.sql.session.timeZone", "+05:30"),
        ),
    ];
    for (text, expected) in cases {
        assert_eq!(config(text), expected, "{text}");
    }
}

#[test]
fn a_set_or_reset_spark_cannot_split_is_refused_with_its_condition() {
    for (text, condition) in [
        ("SET a b", Condition::InvalidSetSyntax),
        ("SET a.b = c;d", Condition::InvalidSetSyntax),
        ("SET /* lead */ a.b = c", Condition::InvalidSetSyntax),
        ("SET `a`b` = 1", Condition::InvalidSetSyntax),
        ("SET a b = `c`", Condition::InvalidPropertyKey),
        ("SET `a.b` = c;d", Condition::InvalidPropertyValue),
        ("RESET a b", Condition::InvalidResetCommandFormat),
        ("RESET a.b -- c", Condition::InvalidResetCommandFormat),
        (
            "SET TIME ZONE INTERVAL 19 HOURS",
            Condition::InvalidIntervalFormatTimezoneIntervalOutOfRange,
        ),
        ("SET TIME ZONE 1", Condition::LegacyErrorTemp0045),
        ("SET ROLE admin", Condition::InvalidStatementOrClause),
    ] {
        assert_eq!(refused(text), condition, "{text}");
    }
}

#[test]
fn a_reset_keeps_the_key_spark_keeps() {
    for (text, key) in [
        ("RESET", None),
        ("RESET a.b;", Some("a.b")),
        ("RESET  a.b  ", Some("a.b")),
        ("RESET `a b`", Some("a b")),
        ("RESET ALL", Some("ALL")),
    ] {
        let StatementKind::Reset { key: found } = parsed(text).kind else {
            panic!("{text}");
        };
        assert_eq!(found.as_deref(), key, "{text}");
    }
}

fn create_table(text: &str) -> (CreateMode, Vec<ColumnDef>, Vec<Expr>) {
    let StatementKind::CreateTable {
        mode,
        columns,
        partition_by,
        ..
    } = parsed(text).kind
    else {
        panic!("{text}: not a CREATE TABLE");
    };
    (mode, columns, partition_by)
}

#[test]
fn if_not_exists_is_kept_on_a_create() {
    let (mode, ..) = create_table("CREATE TABLE IF NOT EXISTS t (a INT)");
    assert_eq!(mode, CreateMode::CreateIfNotExists);
    let (mode, ..) = create_table("CREATE TABLE t (a INT)");
    assert_eq!(mode, CreateMode::Create);
    let StatementKind::CreateNamespace { if_not_exists, .. } =
        parsed("CREATE NAMESPACE IF NOT EXISTS n").kind
    else {
        panic!("a namespace");
    };
    assert!(if_not_exists);
}

#[test]
fn a_columns_not_null_is_kept() {
    let (_, columns, _) = create_table("CREATE TABLE t (a INT NOT NULL, b INT)");
    let nullable: Vec<bool> = columns.iter().map(|column| column.nullable).collect();
    assert_eq!(nullable, vec![false, true]);
}

#[test]
fn a_partition_transform_keeps_its_argument_order() {
    let (_, _, partition_by) = create_table("CREATE TABLE t (a INT) PARTITIONED BY (bucket(4, a))");
    let [transform] = partition_by.as_slice() else {
        panic!("one transform");
    };
    let ExprKind::Call { args, .. } = &transform.kind else {
        panic!("a call");
    };
    assert!(matches!(
        args.first().map(|arg| &arg.kind),
        Some(ExprKind::Literal {
            value: Scalar::Integer(4)
        })
    ));
    assert!(matches!(
        args.get(1).map(|arg| &arg.kind),
        Some(ExprKind::Column { name: Name::Parts(parts), .. }) if parts == &["a"]
    ));
}

#[test]
fn or_replace_is_kept_on_a_view() {
    for (text, expected) in [
        (
            "CREATE OR REPLACE VIEW v AS SELECT 1",
            CreateMode::CreateOrReplace,
        ),
        ("CREATE VIEW v AS SELECT 1", CreateMode::Create),
        (
            "CREATE OR REPLACE TEMPORARY VIEW v AS SELECT 1",
            CreateMode::CreateOrReplace,
        ),
    ] {
        let StatementKind::CreateView { mode, .. } = parsed(text).kind else {
            panic!("{text}");
        };
        assert_eq!(mode, expected, "{text}");
    }
}

#[test]
fn a_branch_keeps_its_snapshot_id() {
    let StatementKind::AlterTable { action, .. } =
        parsed("ALTER TABLE t CREATE BRANCH b AS OF VERSION 7 RETAIN 2 DAYS").kind
    else {
        panic!("an alter");
    };
    let AlterTableAction::CreateRef {
        snapshot_id,
        ref_age_ms,
        ..
    } = action
    else {
        panic!("a branch");
    };
    assert_eq!(snapshot_id, Some(7));
    assert_eq!(ref_age_ms, Some(2 * 24 * 60 * 60 * 1000));
}

#[test]
fn an_extension_statement_spark_refuses_falls_back_to_sparks_error() {
    assert_eq!(
        refused("ALTER TABLE t WRITE ORDERED BY bucket(x, id)"),
        Condition::ParseSyntaxError
    );
    assert_eq!(
        refused("ALTER TABLE t FROBNICATE"),
        Condition::ParseSyntaxError
    );
}

const SMALL_STACK: usize = 2 << 20;

fn on_small_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("a thread")
        .join()
        .expect("no abort")
}

fn statement_parses(text: String) -> Result<(), Condition> {
    on_small_stack(move || {
        crate::parse_statement(&text, &ParseOptions::default())
            .map(|_| ())
            .map_err(|error| error.condition())
    })
}

fn deepest_statement(make: fn(usize) -> String) -> usize {
    let (mut low, mut high) = (1, crate::DEPTH_LIMIT + 2);
    while low + 1 < high {
        let middle = low.midpoint(high);
        if statement_parses(make(middle)).is_ok() {
            low = middle;
        } else {
            high = middle;
        }
    }
    low
}

fn statement_round_trip(text: String) {
    on_small_stack(move || {
        let statement = crate::parse_statement(&text, &ParseOptions::default()).expect("parses");
        let printed = statement.to_text().expect("a stored text");
        let back = Statement::from_text(&printed).expect("reads back");
        assert!(back == statement, "read back unequal");
        let copy = statement.clone();
        drop(back);
        drop(statement);
        drop(copy);
    });
}

fn statement_at_the_type_limit(name: &str, make: fn(usize) -> String) {
    let levels = deepest_statement(make);
    assert_eq!(levels, repark_types::MAX_NESTING, "{name}");
    assert_eq!(
        statement_parses(make(levels + 1)),
        Err(Condition::ReparkTypeNestingTooDeep),
        "{name}: one past {levels}"
    );
    statement_round_trip(make(levels));
}

fn statement_at_the_parser_limit(name: &str, make: fn(usize) -> String) {
    let levels = deepest_statement(make);
    assert_eq!(
        statement_parses(make(levels + 1)),
        Err(Condition::FailedToParseTooComplex),
        "{name}: one past {levels}"
    );
    statement_round_trip(make(levels));
    println!("{name}: {levels} levels");
}

#[test]
fn nested_column_types_stop_at_the_limit_on_a_small_stack() {
    statement_at_the_type_limit("array column", |n| {
        format!(
            "CREATE TABLE t (a {}INT{})",
            "ARRAY<".repeat(n),
            ">".repeat(n)
        )
    });
    statement_at_the_type_limit("struct column", |n| {
        format!(
            "CREATE TABLE t (a {}INT{})",
            "STRUCT<a: ".repeat(n),
            ">".repeat(n)
        )
    });
    statement_at_the_type_limit("map column", |n| {
        format!(
            "ALTER TABLE t ADD COLUMN a {}INT{}",
            "MAP<INT, ".repeat(n),
            ">".repeat(n)
        )
    });
}

#[test]
fn a_view_query_in_parentheses_stops_at_the_limit_on_a_small_stack() {
    statement_at_the_parser_limit("view parentheses", |n| {
        format!(
            "CREATE VIEW v AS SELECT {}1{}",
            "(".repeat(n),
            ")".repeat(n)
        )
    });
}

#[test]
fn a_view_query_of_subqueries_stops_at_the_limit_on_a_small_stack() {
    statement_at_the_parser_limit("view subqueries", |n| {
        format!(
            "CREATE VIEW v AS {}SELECT 1{}",
            "SELECT * FROM (".repeat(n),
            ")".repeat(n)
        )
    });
}

#[test]
fn a_table_as_select_stops_at_the_limit_on_a_small_stack() {
    statement_at_the_parser_limit("table as select", |n| {
        format!(
            "CREATE TABLE t AS {}SELECT 1{}",
            "SELECT * FROM (".repeat(n),
            ")".repeat(n)
        )
    });
}

#[test]
fn nested_explains_stop_at_the_limit_on_a_small_stack() {
    statement_at_the_parser_limit("explain", |n| format!("{}SELECT 1", "EXPLAIN ".repeat(n)));
}
