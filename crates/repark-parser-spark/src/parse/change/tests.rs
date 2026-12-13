use repark_error::Condition;
use repark_plan_spec::{
    ExprKind, InsertMode, InsertTarget, MergeAction, MergeClause, MergeWhen, Name, Origin,
    RelationKind, Statement, StatementKind, Visit, Walk,
};

use crate::options::ParseOptions;
use crate::parse::{DEPTH_LIMIT, parse_statement};

fn statement(text: &str) -> Statement {
    match parse_statement(text, &ParseOptions::default()) {
        Ok(statement) => statement,
        Err(error) => panic!("{text}: {error}"),
    }
}

fn refusal(text: &str) -> Condition {
    match parse_statement(text, &ParseOptions::default()) {
        Ok(_) => panic!("{text}: accepted"),
        Err(error) => error.condition(),
    }
}

fn span(origin: &Origin) -> (usize, usize) {
    origin.span().map_or((0, 0), |span| (span.start, span.stop))
}

fn column_parts(kind: &ExprKind) -> Vec<String> {
    if let ExprKind::Column {
        name: Name::Parts(parts),
        ..
    } = kind
    {
        parts.clone()
    } else {
        Vec::new()
    }
}

#[derive(Clone, Copy)]
struct Variant {
    key: &'static str,
    when: u8,
    action: u8,
    text: &'static str,
}

const VARIANTS: [Variant; 7] = [
    Variant {
        key: "md",
        when: 0,
        action: 0,
        text: "WHEN MATCHED{} THEN DELETE",
    },
    Variant {
        key: "mu",
        when: 0,
        action: 1,
        text: "WHEN MATCHED{} THEN UPDATE SET a = s.a, t.b.c = s.b",
    },
    Variant {
        key: "ms",
        when: 0,
        action: 2,
        text: "WHEN MATCHED{} THEN UPDATE SET *",
    },
    Variant {
        key: "ni",
        when: 1,
        action: 3,
        text: "WHEN NOT MATCHED{} THEN INSERT (a, b) VALUES (s.a, DEFAULT)",
    },
    Variant {
        key: "ns",
        when: 1,
        action: 4,
        text: "WHEN NOT MATCHED{} THEN INSERT *",
    },
    Variant {
        key: "sd",
        when: 2,
        action: 0,
        text: "WHEN NOT MATCHED BY SOURCE{} THEN DELETE",
    },
    Variant {
        key: "su",
        when: 2,
        action: 1,
        text: "WHEN NOT MATCHED BY SOURCE{} THEN UPDATE SET a = 1",
    },
];

fn when_number(when: &MergeWhen) -> u8 {
    match when {
        MergeWhen::Matched => 0,
        MergeWhen::NotMatched => 1,
        MergeWhen::NotMatchedBySource => 2,
    }
}

fn action_number(action: &MergeAction) -> u8 {
    match action {
        MergeAction::Delete => 0,
        MergeAction::Update { .. } => 1,
        MergeAction::UpdateAll => 2,
        MergeAction::Insert { .. } => 3,
        MergeAction::InsertAll => 4,
    }
}

fn expected(clauses: &[(Variant, bool)]) -> Result<(), Condition> {
    let ordered = clauses
        .windows(2)
        .all(|pair| pair[0].0.when <= pair[1].0.when);
    if !ordered {
        return Err(Condition::ParseSyntaxError);
    }
    for (when, condition) in [
        (0, Condition::NonLastMatchedClauseOmitCondition),
        (1, Condition::NonLastNotMatchedByTargetClauseOmitCondition),
        (2, Condition::NonLastNotMatchedBySourceClauseOmitCondition),
    ] {
        let kind: Vec<bool> = clauses
            .iter()
            .filter(|(variant, _)| variant.when == when)
            .map(|(_, conditioned)| *conditioned)
            .collect();
        if kind.len() >= 2
            && kind[..kind.len() - 1]
                .iter()
                .any(|conditioned| !conditioned)
        {
            return Err(condition);
        }
    }
    Ok(())
}

fn check_combination(clauses: &[(Variant, bool)]) -> Result<(), String> {
    let body: Vec<String> = clauses
        .iter()
        .map(|(variant, conditioned)| {
            variant
                .text
                .replace("{}", if *conditioned { " AND s.id > 1" } else { "" })
        })
        .collect();
    let text = format!("MERGE INTO t USING s ON t.id = s.id {}", body.join(" "));
    let parsed = parse_statement(&text, &ParseOptions::default());
    match (expected(clauses), parsed) {
        (Err(condition), Err(error)) if error.condition() == condition => Ok(()),
        (Ok(()), Ok(statement)) => {
            let StatementKind::Merge { clauses: built, .. } = &statement.kind else {
                return Err(format!("{text}: not a merge"));
            };
            let shape: Vec<(u8, u8, bool)> = built
                .iter()
                .map(|clause: &MergeClause| {
                    (
                        when_number(&clause.when),
                        action_number(&clause.action),
                        clause.condition.is_some(),
                    )
                })
                .collect();
            let wanted: Vec<(u8, u8, bool)> = clauses
                .iter()
                .map(|(variant, conditioned)| (variant.when, variant.action, *conditioned))
                .collect();
            if shape == wanted {
                Ok(())
            } else {
                Err(format!("{text}: {shape:?} instead of {wanted:?}"))
            }
        }
        (wanted, got) => Err(format!(
            "{text}: wanted {wanted:?}, got {:?}",
            got.map(|_| ()).map_err(|error| error.condition())
        )),
    }
}

#[test]
fn every_merge_clause_combination_parses_as_the_clause_table_says() {
    let mut single: Vec<(Variant, bool)> = Vec::new();
    for variant in VARIANTS {
        single.push((variant, false));
        single.push((variant, true));
    }
    let mut failures = Vec::new();
    let mut checked = 0;
    let mut stack: Vec<Vec<(Variant, bool)>> = single.iter().map(|one| vec![*one]).collect();
    while let Some(combination) = stack.pop() {
        checked += 1;
        if let Err(failure) = check_combination(&combination) {
            failures.push(failure);
        }
        if combination.len() < 4 {
            for next in &single {
                let mut longer = combination.clone();
                longer.push(*next);
                stack.push(longer);
            }
        }
    }
    let keys: Vec<&str> = VARIANTS.iter().map(|variant| variant.key).collect();
    assert_eq!(keys.len(), 7);
    assert_eq!(checked, 14 + 196 + 2_744 + 38_416);
    assert!(
        failures.is_empty(),
        "{} differ: {:#?}",
        failures.len(),
        &failures[..failures.len().min(10)]
    );
}

#[test]
fn every_action_kind_in_every_clause_kind_is_accepted_or_refused_as_spark_does() {
    let whens = [
        ("WHEN MATCHED", [true, true, true, false, false]),
        ("WHEN NOT MATCHED", [false, false, false, true, true]),
        (
            "WHEN NOT MATCHED BY TARGET",
            [false, false, false, true, true],
        ),
        (
            "WHEN NOT MATCHED BY SOURCE",
            [true, true, false, false, false],
        ),
    ];
    let actions = [
        "DELETE",
        "UPDATE SET a = s.a",
        "UPDATE SET *",
        "INSERT (a) VALUES (s.a)",
        "INSERT *",
    ];
    for (when, allowed) in whens {
        for (action, accepted) in actions.iter().zip(allowed) {
            for condition in ["", " AND s.id > 1"] {
                let text =
                    format!("MERGE INTO t USING s ON t.id = s.id {when}{condition} THEN {action}");
                let parsed = parse_statement(&text, &ParseOptions::default());
                if accepted {
                    assert!(parsed.is_ok(), "{text}");
                } else {
                    assert_eq!(
                        parsed.map(|_| ()).map_err(|error| error.condition()),
                        Err(Condition::ParseSyntaxError),
                        "{text}"
                    );
                }
            }
        }
    }
}

#[test]
fn a_merge_with_no_clause_and_a_column_alias_refuse_as_spark_does() {
    assert_eq!(
        refusal("MERGE INTO t USING s ON t.a = s.a"),
        Condition::MergeWithoutWhen
    );
    assert_eq!(
        refusal("MERGE INTO t USING s ON t.a = s.a WHEN NOT MATCHED THEN INSERT (a, b) VALUES (1)"),
        Condition::LegacyInsertedValueNumber
    );
    assert_eq!(
        refusal("DELETE FROM t x (a) WHERE 1 = 1"),
        Condition::ColumnAliasesNotAllowed
    );
    assert_eq!(
        refusal("MERGE INTO t x (a) USING s ON t.a = s.a"),
        Condition::MergeWithoutWhen
    );
}

#[test]
fn the_capture_statement_keeps_the_target_and_the_subquery_alias_apart() {
    let text = "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)";
    let built = statement(text);
    let StatementKind::Delete { target, condition } = &built.kind else {
        panic!("a delete");
    };
    let RelationKind::Table { name, .. } = &target.kind else {
        panic!("the target is the table itself, with no alias");
    };
    assert_eq!(
        name,
        &Name::Parts(vec!["ice".into(), "ns".into(), "t".into()])
    );
    assert_eq!(span(&target.origin), (12, 19));
    let mut aliases = Vec::new();
    let mut columns = Vec::new();
    if let Some(condition) = condition {
        condition.walk(&mut |visit| {
            if let Visit::Relation(relation) = visit
                && let RelationKind::Alias { name, .. } = &relation.kind
            {
                aliases.push((name.clone(), span(&relation.origin)));
            }
            if let Visit::Expr(expr) = visit {
                let parts = column_parts(&expr.kind);
                if !parts.is_empty() {
                    columns.push((parts, span(&expr.origin)));
                }
            }
        });
    }
    assert_eq!(aliases, vec![("t".to_string(), (49, 62))]);
    let inner = columns
        .iter()
        .find(|(parts, _)| parts == &["t", "k"])
        .expect("the subquery alias's column");
    let outer = columns
        .iter()
        .find(|(parts, _)| parts == &["ice", "ns", "t", "k"])
        .expect("the target's column");
    assert_eq!(inner.1, (70, 72));
    assert_eq!(outer.1, (76, 85));
    assert_ne!(inner, outer);
}

#[test]
fn an_update_assignment_keeps_its_whole_target_path() {
    let built = statement("UPDATE t SET a.b.c = 1, t.d = 2");
    let StatementKind::Update { assignments, .. } = &built.kind else {
        panic!("an update");
    };
    let targets: Vec<Vec<String>> = assignments
        .iter()
        .map(|assignment| column_parts(&assignment.target.kind))
        .collect();
    assert_eq!(targets, vec![vec!["a", "b", "c"], vec!["t", "d"]]);
}

#[test]
fn insert_overwrite_stays_an_overwrite() {
    for (text, overwrite) in [
        ("INSERT OVERWRITE t SELECT 1", true),
        ("INSERT OVERWRITE TABLE t PARTITION (p = 1) SELECT 1", true),
        ("INSERT INTO t SELECT 1", false),
        ("FROM s INSERT OVERWRITE TABLE t SELECT a", true),
    ] {
        let built = statement(text);
        let StatementKind::Insert { mode, .. } = &built.kind else {
            panic!("{text}: an insert");
        };
        assert_eq!(matches!(mode, InsertMode::Overwrite), overwrite, "{text}");
    }
}

#[test]
fn a_partition_value_is_kept() {
    let built = statement("INSERT INTO t PARTITION (p = 1, q, r = 'x') SELECT 1");
    let StatementKind::Insert { partition, .. } = &built.kind else {
        panic!("an insert");
    };
    let shown: Vec<(String, bool)> = partition
        .iter()
        .map(|value| (value.column.clone(), value.value.is_some()))
        .collect();
    assert_eq!(
        shown,
        vec![
            ("p".to_string(), true),
            ("q".to_string(), false),
            ("r".to_string(), true)
        ]
    );
}

#[test]
fn by_name_is_kept() {
    let built = statement("INSERT INTO t BY NAME SELECT 1 AS a");
    let StatementKind::Insert {
        by_name, target, ..
    } = &built.kind
    else {
        panic!("an insert");
    };
    assert!(by_name);
    assert!(matches!(target, InsertTarget::Table { .. }));
    let plain = statement("INSERT INTO t SELECT 1 AS a");
    assert!(matches!(
        plain.kind,
        StatementKind::Insert { by_name: false, .. }
    ));
}

#[test]
fn a_cte_before_a_row_change_wraps_the_statement() {
    let built = statement("WITH c AS (SELECT 1 AS a) DELETE FROM t WHERE a IN (SELECT a FROM c)");
    let StatementKind::With {
        ctes, statement, ..
    } = &built.kind
    else {
        panic!("a statement under WITH");
    };
    assert_eq!(ctes.len(), 1);
    assert!(matches!(statement.kind, StatementKind::Delete { .. }));
}

fn on_small_stack(text: String) -> Result<Statement, Condition> {
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            parse_statement(&text, &ParseOptions::default()).map_err(|error| error.condition())
        })
        .expect("a thread")
        .join()
        .expect("no panic")
}

fn nested_condition(form: &str, depth: usize) -> String {
    let (open, close) = match form {
        "exists" => ("EXISTS (SELECT 1 FROM u WHERE ", ")"),
        "scalar" => ("a > (SELECT max(b) FROM u WHERE ", ")"),
        _ => ("a IN (SELECT b FROM u WHERE ", ")"),
    };
    let condition = format!("{}true{}", open.repeat(depth), close.repeat(depth));
    if form == "merge" {
        format!("MERGE INTO t USING s ON t.a = s.a WHEN MATCHED AND {condition} THEN DELETE")
    } else {
        format!("DELETE FROM t WHERE {condition}")
    }
}

#[test]
fn subqueries_nested_in_a_condition_stop_at_the_limit() {
    for (form, least) in [("in", 100), ("exists", 100), ("scalar", 90), ("merge", 100)] {
        let (mut low, mut high) = (1, DEPTH_LIMIT);
        while low + 1 < high {
            let middle = low.midpoint(high);
            if on_small_stack(nested_condition(form, middle)).is_ok() {
                low = middle;
            } else {
                high = middle;
            }
        }
        println!("{form}: {low}");
        assert!(low >= least, "{form}: {low}");
        assert!(
            on_small_stack(nested_condition(form, low)).is_ok(),
            "{form} at {low}"
        );
        assert_eq!(
            on_small_stack(nested_condition(form, low + 1)).map(|_| ()),
            Err(Condition::FailedToParseTooComplex),
            "{form} past {low}"
        );
    }
}

#[test]
fn a_merge_with_two_thousand_clauses_fits_a_two_mebibyte_stack() {
    let clauses = "WHEN MATCHED AND s.a > 1 THEN UPDATE SET a = s.a ".repeat(2_000);
    let text = format!("MERGE INTO t USING s ON t.a = s.a {clauses}WHEN MATCHED THEN DELETE");
    let outcome = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let built = parse_statement(&text, &ParseOptions::default())
                .map_err(|error| error.condition())?;
            let printed = built.to_text().expect("a stored text");
            let read = Statement::from_text(&printed).map_err(|error| error.condition())?;
            let count = if let StatementKind::Merge { clauses, .. } = &read.kind {
                clauses.len()
            } else {
                0
            };
            Ok::<_, Condition>((read == built, count))
        })
        .expect("a thread")
        .join()
        .expect("no panic");
    assert_eq!(outcome, Ok((true, 2_001)));
}
