use repark_error::Error;
use repark_plan_logical::Statement;
use repark_testkit::stored::Typed;

use super::harness::{Mine, first_item, normalized, rendered, tree_can_fail, typing_sets};

pub struct Difference {
    pub reason: &'static str,
    pub kind: &'static str,
    pub field: &'static str,
    pub cells: &'static [&'static str],
    pub holds: fn(&Typed, &Result<Statement, Error>) -> bool,
}

const BINARY_OP_DIFF_TYPES: &str = "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES";
const DATA_DIFF_TYPES: &str = "DATATYPE_MISMATCH.DATA_DIFF_TYPES";
const INDETERMINATE: &str = "INDETERMINATE_COLLATION_IN_EXPRESSION";

pub const DIFFERENCES: &[Difference] = &[
    Difference {
        reason: "S1-4: BETWEEN over structs whose strings differ in collation; Spark casts the value to the bound's struct, the engine refuses BINARY_OP_DIFF_TYPES",
        kind: "refuses where Spark answers",
        field: "outcome",
        cells: &["vd.sc.betw"],
        holds: struct_between,
    },
    Difference {
        reason: "S1-4: BETWEEN over a struct and an array of structs; both refuse BINARY_OP_DIFF_TYPES, Spark's left type carries the bound's collation, the engine's the value's own",
        kind: "refusal text",
        field: "parameter left",
        cells: &["vd.sc.betw"],
        holds: left_collation,
    },
    Difference {
        reason: "S1-4: BETWEEN over maps whose strings differ in collation; Spark reports INVALID_ORDERING_TYPE after the collation step, the engine BINARY_OP_DIFF_TYPES on the same comparison",
        kind: "another condition",
        field: "condition",
        cells: &["vd.sc.betw"],
        holds: map_between,
    },
    Difference {
        reason: "S2-1: collations inside structs; Spark refuses INDETERMINATE_COLLATION_IN_EXPRESSION, the engine BINARY_OP_DIFF_TYPES on the same expression",
        kind: "another condition",
        field: "condition",
        cells: &["vh.eqcast"],
        holds: struct_collations,
    },
    Difference {
        reason: "S2-2: two failures in one BETWEEN; Spark reports INDETERMINATE_COLLATION_IN_EXPRESSION on one comparison, the engine BINARY_OP_DIFF_TYPES on the other",
        kind: "another failure reported",
        field: "refusal",
        cells: &["vk.betwcat"],
        holds: other_failure,
    },
    Difference {
        reason: "S3-1: BETWEEN's shared value; Spark casts a string literal to the bound's collation, the engine retypes the literal in place",
        kind: "tree shape",
        field: "tree",
        cells: &["va.collu.betwlit"],
        holds: literal_retyped,
    },
    Difference {
        reason: "S3-1: BETWEEN's shared value; where the comparison is refused, the engine prints the retyped literal in sqlExpr where Spark prints commonexpressionref()",
        kind: "refusal text",
        field: "parameter sqlExpr",
        cells: &["va.collu.betwlit"],
        holds: literal_in_place_of_shared,
    },
    Difference {
        reason: "S3-2: IN over a struct and a collated literal; the engine lists the plain literal with the collation and prints it collated in sqlExpr",
        kind: "refusal text",
        field: "parameters",
        cells: &["va.collu.inmix"],
        holds: literal_collated_in_text,
    },
];

fn refused<'a>(found: &'a Result<Statement, Error>, condition: &str) -> Option<&'a Error> {
    match found {
        Err(error) if error.condition().name() == condition => Some(error),
        Ok(_) | Err(_) => None,
    }
}

fn spark_refused<'a>(spark: &'a Typed, wanted: &str) -> Option<&'a [(String, String)]> {
    match spark {
        Typed::Refused {
            condition,
            parameters,
        } if condition == wanted => Some(parameters),
        Typed::Refused { .. } | Typed::Typed { .. } | Typed::Unheld(_) => None,
    }
}

fn parameter<'a>(all: &'a [(String, String)], name: &str) -> Option<&'a str> {
    all.iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

fn struct_between(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    matches!(spark, Typed::Typed { .. }) && refused(found, BINARY_OP_DIFF_TYPES).is_some()
}

fn without_collations(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(" COLLATE ") {
        out.push_str(&rest[..at]);
        let after = &rest[at + " COLLATE ".len()..];
        let skip = after.find([' ', '>', ',', '"']).unwrap_or(after.len());
        rest = &after[skip..];
    }
    out.push_str(rest);
    out
}

fn left_collation(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    let (Some(wanted), Some(error)) = (
        spark_refused(spark, BINARY_OP_DIFF_TYPES),
        refused(found, BINARY_OP_DIFF_TYPES),
    ) else {
        return false;
    };
    let (Some(spark_left), Some(mine_left)) = (parameter(wanted, "left"), error.parameter("left"))
    else {
        return false;
    };
    parameter(wanted, "right") == error.parameter("right")
        && parameter(wanted, "sqlExpr") == error.parameter("sqlExpr")
        && spark_left != mine_left
        && without_collations(spark_left) == without_collations(mine_left)
}

fn map_between(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    let (Some(wanted), Some(error)) = (
        spark_refused(spark, "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE"),
        refused(found, BINARY_OP_DIFF_TYPES),
    ) else {
        return false;
    };
    parameter(wanted, "dataType").is_some_and(|types| types.starts_with("\"MAP<"))
        && parameter(wanted, "sqlExpr").is_some()
        && parameter(wanted, "sqlExpr") == error.parameter("sqlExpr")
}

fn literal_in_place_of_shared(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    let (Some(wanted), Some(error)) = (
        spark_refused(spark, BINARY_OP_DIFF_TYPES),
        refused(found, BINARY_OP_DIFF_TYPES),
    ) else {
        return false;
    };
    let (Some(spark_text), Some(mine_text)) =
        (parameter(wanted, "sqlExpr"), error.parameter("sqlExpr"))
    else {
        return false;
    };
    let Some(shared) = spark_text.strip_prefix("\"(commonexpressionref() ") else {
        return false;
    };
    let retyped = mine_text
        .strip_prefix("\"('")
        .and_then(|rest| rest.split_once("' collate "))
        .and_then(|(_, rest)| rest.split_once(' '))
        .map(|(_, rest)| rest);
    parameter(wanted, "left") == error.parameter("left")
        && parameter(wanted, "right") == error.parameter("right")
        && retyped == Some(shared)
}

fn struct_collations(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    let (Some(wanted), Some(error)) = (
        spark_refused(spark, INDETERMINATE),
        refused(found, BINARY_OP_DIFF_TYPES),
    ) else {
        return false;
    };
    parameter(wanted, "expr").is_some() && parameter(wanted, "expr") == error.parameter("sqlExpr")
}

fn other_failure(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    let (Some(wanted), Some(error)) = (
        spark_refused(spark, INDETERMINATE),
        refused(found, BINARY_OP_DIFF_TYPES),
    ) else {
        return false;
    };
    parameter(wanted, "expr") != error.parameter("sqlExpr")
}

pub fn literal_as_cast(tree: &str) -> String {
    let mut out = String::with_capacity(tree.len());
    let mut rest = tree;
    while let Some(at) = rest.find("(lit '") {
        out.push_str(&rest[..at]);
        let after = &rest[at + "(lit ".len()..];
        let Some(close) = after[1..].find('\'') else {
            out.push_str(&rest[at..]);
            return out;
        };
        let quoted = &after[..close + 2];
        let tail = &after[close + 2..];
        let Some(named) = tail.strip_prefix(" collate ") else {
            out.push_str("(lit ");
            rest = after;
            continue;
        };
        let name: String = named.chars().take_while(|c| *c != ' ').collect();
        let typed = format!(" (string \"{name}\"))");
        let Some(next) = named[name.len()..].strip_prefix(typed.as_str()) else {
            out.push_str("(lit ");
            rest = after;
            continue;
        };
        out.push_str("(cast (string \"");
        out.push_str(&name);
        out.push_str("\") (lit ");
        out.push_str(quoted);
        out.push_str(" string))");
        rest = next;
    }
    out.push_str(rest);
    out
}

fn literal_retyped(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    let (
        Typed::Typed {
            tree,
            data_type,
            nullable,
            name,
        },
        Ok(statement),
    ) = (spark, found)
    else {
        return false;
    };
    let Some(mine) = rendered(statement) else {
        return false;
    };
    mine.data_type == *data_type
        && mine.nullable == *nullable
        && mine.name == *name
        && normalized(tree) != normalized(&mine.tree)
        && normalized(tree) == normalized(&literal_as_cast(&mine.tree))
}

fn plain_literals(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('\'') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        let Some(close) = after.find('\'') else {
            out.push_str(&rest[at..]);
            return out;
        };
        let value = &after[..close];
        let tail = &after[close + 1..];
        if let Some(named) = tail.strip_prefix(" collate ") {
            let skip = named.find([',', ')']).unwrap_or(named.len());
            out.push_str(value);
            rest = &named[skip..];
        } else {
            out.push('\'');
            out.push_str(value);
            out.push('\'');
            rest = tail;
        }
    }
    out.push_str(rest);
    out
}

fn literal_collated_in_text(spark: &Typed, found: &Result<Statement, Error>) -> bool {
    let (Some(wanted), Some(error)) = (
        spark_refused(spark, DATA_DIFF_TYPES),
        refused(found, DATA_DIFF_TYPES),
    ) else {
        return false;
    };
    let (Some(spark_text), Some(mine_text)) =
        (parameter(wanted, "sqlExpr"), error.parameter("sqlExpr"))
    else {
        return false;
    };
    parameter(wanted, "functionName") == error.parameter("functionName")
        && spark_text != mine_text
        && plain_literals(mine_text) == spark_text
        && parameter(wanted, "dataType") != error.parameter("dataType")
}

pub fn known(cell: &str, spark: &Typed, found: &Result<Statement, Error>) -> Option<&'static str> {
    DIFFERENCES
        .iter()
        .find(|difference| difference.cells.contains(&cell) && (difference.holds)(spark, found))
        .map(|difference| difference.reason)
}

pub fn only_the_data_type_differs(wanted: &[(String, String)], mine: &[(String, String)]) -> bool {
    let others = |all: &[(String, String)]| -> Vec<(String, String)> {
        all.iter()
            .filter(|(key, _)| key != "dataType")
            .cloned()
            .collect()
    };
    let spark_types = parameter(wanted, "dataType").unwrap_or_default();
    let mine_types = parameter(mine, "dataType").unwrap_or_default();
    others(wanted) == others(mine)
        && spark_types.contains("COLLATE NULL")
        && !mine_types.contains("COLLATE NULL")
}

#[test]
fn second_review_grids_have_no_cell_off() {
    let mut off = 0;
    for prefix in ["va.", "vd.", "vf.", "vg.", "vh.", "vk.", "vl.", "vw."] {
        let (total, found, _) = super::report(prefix);
        assert!(total > 0, "{prefix}");
        off += found;
    }
    assert_eq!(off, 0);
}

const OVER_DECLARED: &[(&str, &str)] = &[
    ("over.001", "S3-3: CAST(TIME AS INT) under ANSI"),
    ("over.002", "S3-3: CAST(TIME AS BIGINT) under ANSI"),
    ("over.003", "S3-3: CAST(TIME(6) AS TIME(0)) under ANSI"),
    ("over.004", "S3-3: TIME - TIME under ANSI"),
    ("over.005", "S3-3: DECIMAL(10,2) + DECIMAL(10,2) under ANSI"),
    ("over.006", "S3-3: CAST(BIGINT AS DECIMAL(19,0)) under ANSI"),
    (
        "over.007",
        "S3-3: DECIMAL(38,38) cast to DECIMAL(38,0) in < under ANSI",
    ),
    (
        "over.008",
        "S3-3: DECIMAL(20,0) cast to DECIMAL(38,18) in = under ANSI",
    ),
];

#[test]
fn the_known_over_declared_failures_stay_as_recorded() {
    let mine = Mine::new();
    let mut declared = Vec::new();
    for set in typing_sets() {
        for answer in set.answers().iter().filter(|a| a.id().starts_with("over.")) {
            assert!(answer.rows().is_ok(), "{}: Spark failed", answer.id());
            let statement = super::harness::bind_settled(answer, true, &mine)
                .unwrap_or_else(|error| panic!("{}: {}", answer.id(), error.message()));
            let expr = first_item(&statement).unwrap();
            if tree_can_fail(expr) {
                declared.push(answer.id().trim_end_matches(".ansi").to_string());
            }
        }
    }
    let listed: Vec<String> = OVER_DECLARED
        .iter()
        .map(|(id, _)| (*id).to_string())
        .collect();
    assert_eq!(declared, listed);
}

#[test]
fn every_known_difference_names_its_field_and_is_counted() {
    for difference in DIFFERENCES {
        assert!(!difference.kind.is_empty() && !difference.field.is_empty());
        let counted: usize = super::excuses::EXCUSES
            .iter()
            .filter(|(at, reason, _)| {
                difference.cells.iter().any(|cell| cell.starts_with(at))
                    && reason.strip_prefix("known: ") == Some(difference.reason)
            })
            .map(|(_, _, found)| found)
            .sum();
        assert!(counted > 0, "{}", difference.reason);
    }
}
