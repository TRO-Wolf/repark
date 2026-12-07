use crate::Case;
use crate::support::{alias, aliased, call, col, filter, int, not, op, select, spark, table, text};
use repark_plan_spec::{
    Assignment, BinaryOp, Expr, InsertMode, MergeAction, MergeClause, MergeWhen, PartitionValue,
    Relation, Statement, StatementKind, UnaryOp,
};
use repark_types::DataType;

fn values_row(origin: repark_plan_spec::Origin, row: Vec<Expr>) -> Relation {
    Relation::values(origin, vec![row], &[])
}

fn subquery_delete(s: &crate::Src, negated: bool) -> Statement {
    let inner_from = aliased(
        s.at("ice.ns.su AS t"),
        table(s.at("ice.ns.su"), &["ice", "ns", "su"]),
        "t",
    );
    let correlated = op(
        s.at("t.k = ice.ns.t.k"),
        BinaryOp::Eq,
        col(s.after("AS t WHERE ", "t.k"), &["t", "k"]),
        col(s.at("ice.ns.t.k"), &["ice", "ns", "t", "k"]),
    );
    let bound = op(
        s.at("t.y > 20"),
        BinaryOp::Gt,
        col(s.at("t.y"), &["t", "y"]),
        int(s.at("20"), 20),
    );
    let condition = op(
        s.at("t.k = ice.ns.t.k AND t.y > 20"),
        BinaryOp::And,
        correlated,
        bound,
    );
    let inner_text = "SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20";
    let inner = select(
        s.at(inner_text),
        filter(s.at(inner_text), inner_from, condition),
        vec![int(s.after("SELECT ", "1"), 1)],
    );
    let exists_text = format!("EXISTS ({inner_text})");
    let mut predicate = Expr::exists(s.at(&exists_text), inner);
    if negated {
        predicate = not(s.at(&format!("NOT {exists_text}")), predicate);
    }
    Statement::delete(
        s.all(),
        table(s.at("ice.ns.t"), &["ice", "ns", "t"]),
        Some(predicate),
    )
}

fn merge_source(s: &crate::Src, select_text: &str, items: Vec<Expr>, alias_text: &str) -> Relation {
    aliased(
        s.at(alias_text),
        select(
            s.at(select_text),
            Relation::one_row(s.at(select_text)),
            items,
        ),
        "s",
    )
}

#[expect(clippy::too_many_lines, reason = "one entry per corpus statement")]
pub fn cases() -> Vec<Case> {
    vec![
        (
            "insert-values",
            "INSERT INTO hd.dq.refused VALUES (4, \"x\")",
            |s| {
                let source = values_row(
                    s.at("VALUES (4, \"x\")"),
                    vec![int(s.at("4"), 4), text(s.at("\"x\""), "x")],
                );
                Statement::insert(
                    s.all(),
                    table(s.at("hd.dq.refused"), &["hd", "dq", "refused"]),
                    InsertMode::Into,
                    source,
                )
            },
        ),
        (
            "insert-columns",
            "INSERT INTO ice.ns.t (id, k) VALUES (1, 0)",
            |s| {
                let source = values_row(
                    s.at("VALUES (1, 0)"),
                    vec![int(s.at("1"), 1), int(s.at("0"), 0)],
                );
                let mut insert = Statement::insert(
                    s.all(),
                    table(s.at("ice.ns.t"), &["ice", "ns", "t"]),
                    InsertMode::Into,
                    source,
                );
                if let StatementKind::Insert { columns, .. } = &mut insert.kind {
                    *columns = vec!["id".to_string(), "k".to_string()];
                }
                insert
            },
        ),
        (
            "insert-overwrite",
            "INSERT OVERWRITE ice.ns.t SELECT id, v FROM runs",
            |s| {
                let source = select(
                    s.at("SELECT id, v FROM runs"),
                    table(s.at("runs"), &["runs"]),
                    vec![col(s.at("id"), &["id"]), col(s.at("v FROM"), &["v"])],
                );
                Statement::insert(
                    s.all(),
                    table(s.at("ice.ns.t"), &["ice", "ns", "t"]),
                    InsertMode::Overwrite,
                    source,
                )
            },
        ),
        (
            "insert-replace-where",
            "INSERT INTO mem.ns.oracle REPLACE WHERE i < 2 SELECT 9, 'z'",
            |s| {
                let source = select(
                    s.at("SELECT 9, 'z'"),
                    Relation::one_row(s.at("SELECT 9, 'z'")),
                    vec![int(s.at("9"), 9), text(s.at("'z'"), "z")],
                );
                let condition = op(
                    s.at("i < 2"),
                    BinaryOp::Lt,
                    col(s.after("WHERE ", "i"), &["i"]),
                    int(s.at("2"), 2),
                );
                Statement::insert(
                    s.all(),
                    table(s.at("mem.ns.oracle"), &["mem", "ns", "oracle"]),
                    InsertMode::ReplaceWhere { condition },
                    source,
                )
            },
        ),
        (
            "insert-static-partition",
            "INSERT INTO mem.ns.static PARTITION (cat = 'q') SELECT 9, 'z'",
            |s| {
                let source = select(
                    s.at("SELECT 9, 'z'"),
                    Relation::one_row(s.at("SELECT 9, 'z'")),
                    vec![int(s.at("9"), 9), text(s.at("'z'"), "z")],
                );
                let mut insert = Statement::insert(
                    s.all(),
                    table(s.at("mem.ns.static"), &["mem", "ns", "static"]),
                    InsertMode::Into,
                    source,
                );
                if let StatementKind::Insert { partition, .. } = &mut insert.kind {
                    *partition = vec![PartitionValue::new("cat", Some(text(s.at("'q'"), "q")))];
                }
                insert
            },
        ),
        (
            "insert-by-name",
            "INSERT INTO ice.ns.t BY NAME SELECT v, id FROM runs",
            |s| {
                let source = select(
                    s.at("SELECT v, id FROM runs"),
                    table(s.at("runs"), &["runs"]),
                    vec![
                        col(s.after("SELECT ", "v"), &["v"]),
                        col(s.at("id"), &["id"]),
                    ],
                );
                let mut insert = Statement::insert(
                    s.all(),
                    table(s.at("ice.ns.t"), &["ice", "ns", "t"]),
                    InsertMode::Into,
                    source,
                );
                if let StatementKind::Insert { by_name, .. } = &mut insert.kind {
                    *by_name = true;
                }
                insert
            },
        ),
        (
            "insert-from-first",
            "FROM a INSERT OVERWRITE TABLE t SELECT id, 'z'",
            |s| {
                let source = select(
                    s.at("SELECT id, 'z'"),
                    table(s.after("FROM ", "a"), &["a"]),
                    vec![col(s.at("id"), &["id"]), text(s.at("'z'"), "z")],
                );
                Statement::insert(
                    s.all(),
                    table(s.after("TABLE ", "t"), &["t"]),
                    InsertMode::Overwrite,
                    source,
                )
            },
        ),
        (
            "insert-default",
            "INSERT INTO ice.g.pin VALUES (9, DEFAULT)",
            |s| {
                let source = values_row(
                    s.at("VALUES (9, DEFAULT)"),
                    vec![int(s.at("9"), 9), col(s.at("DEFAULT"), &["DEFAULT"])],
                );
                Statement::insert(
                    s.all(),
                    table(s.at("ice.g.pin"), &["ice", "g", "pin"]),
                    InsertMode::Into,
                    source,
                )
            },
        ),
        (
            "delete-struct-field",
            "DELETE FROM ice.ns.t14 WHERE st.a IS NULL",
            |s| {
                let condition = Expr::unary(
                    s.at("st.a IS NULL"),
                    UnaryOp::IsNull,
                    col(s.at("st.a"), &["st", "a"]),
                );
                Statement::delete(
                    s.all(),
                    table(s.at("ice.ns.t14"), &["ice", "ns", "t14"]),
                    Some(condition),
                )
            },
        ),
        (
            "update-in-subquery",
            "UPDATE ice.ns.t93 SET flag = 'upd' WHERE id IN (SELECT id FROM ice.ns.src)",
            |s| {
                let set = Assignment::new(
                    s.at("flag = 'upd'"),
                    col(s.at("flag"), &["flag"]),
                    text(s.at("'upd'"), "upd"),
                );
                let inner = select(
                    s.at("SELECT id FROM ice.ns.src"),
                    table(s.at("ice.ns.src"), &["ice", "ns", "src"]),
                    vec![col(s.nth("id", 1), &["id"])],
                );
                let condition = Expr::in_subquery(
                    s.at("id IN (SELECT id FROM ice.ns.src)"),
                    vec![col(s.nth("id", 0), &["id"])],
                    inner,
                );
                Statement::update(
                    s.all(),
                    table(s.at("ice.ns.t93"), &["ice", "ns", "t93"]),
                    vec![set],
                    Some(condition),
                )
            },
        ),
        (
            "merge-update-insert",
            "MERGE INTO ice.szc.d64 AS t USING (SELECT CAST(1 AS BIGINT) AS id, 'm' AS v) AS s ON t.id = s.id WHEN MATCHED AND CAST('-0.0' AS FLOAT) = CAST('0.0' AS FLOAT) THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
            |s| {
                let target = aliased(
                    s.at("ice.szc.d64 AS t"),
                    table(s.at("ice.szc.d64"), &["ice", "szc", "d64"]),
                    "t",
                );
                let cast_one = Expr::cast(
                    s.at("CAST(1 AS BIGINT)"),
                    int(s.after("CAST(", "1"), 1),
                    spark(DataType::Long),
                );
                let items = vec![
                    alias(s.at("CAST(1 AS BIGINT) AS id"), cast_one, "id"),
                    alias(s.at("'m' AS v"), text(s.at("'m'"), "m"), "v"),
                ];
                let select_text = "SELECT CAST(1 AS BIGINT) AS id, 'm' AS v";
                let source = merge_source(s, select_text, items, &format!("({select_text}) AS s"));
                let on = op(
                    s.at("t.id = s.id"),
                    BinaryOp::Eq,
                    col(s.at("t.id"), &["t", "id"]),
                    col(s.nth("s.id", 0), &["s", "id"]),
                );
                let zero = Expr::cast(
                    s.at("CAST('-0.0' AS FLOAT)"),
                    text(s.at("'-0.0'"), "-0.0"),
                    spark(DataType::Float),
                );
                let other = Expr::cast(
                    s.at("CAST('0.0' AS FLOAT)"),
                    text(s.at("'0.0'"), "0.0"),
                    spark(DataType::Float),
                );
                let when = op(
                    s.at("CAST('-0.0' AS FLOAT) = CAST('0.0' AS FLOAT)"),
                    BinaryOp::Eq,
                    zero,
                    other,
                );
                let update = MergeClause::new(
                    s.at("WHEN MATCHED AND CAST('-0.0' AS FLOAT) = CAST('0.0' AS FLOAT) THEN UPDATE SET v = s.v"),
                    MergeWhen::Matched,
                    Some(when),
                    MergeAction::Update { assignments: vec![Assignment::new(s.at("v = s.v"), col(s.after("SET ", "v"), &["v"]), col(s.nth("s.v", 0), &["s", "v"]))] },
                );
                let insert = MergeClause::new(
                    s.at("WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"),
                    MergeWhen::NotMatched,
                    None,
                    MergeAction::Insert {
                        assignments: vec![
                            Assignment::new(
                                s.after("INSERT (", "id"),
                                col(s.after("INSERT (", "id"), &["id"]),
                                col(s.nth("s.id", 1), &["s", "id"]),
                            ),
                            Assignment::new(
                                s.after("INSERT (id, ", "v"),
                                col(s.after("INSERT (id, ", "v"), &["v"]),
                                col(s.nth("s.v", 1), &["s", "v"]),
                            ),
                        ],
                    },
                );
                Statement::merge(s.all(), target, source, on, vec![update, insert])
            },
        ),
        (
            "merge-not-matched-by-source",
            "MERGE INTO sc.ns.mu t USING (SELECT 0 AS id) s ON t.id = s.id WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN UPDATE SET c = map()",
            |s| {
                let target = aliased(
                    s.at("sc.ns.mu t"),
                    table(s.at("sc.ns.mu"), &["sc", "ns", "mu"]),
                    "t",
                );
                let source = merge_source(
                    s,
                    "SELECT 0 AS id",
                    vec![alias(s.at("0 AS id"), int(s.at("0"), 0), "id")],
                    "(SELECT 0 AS id) s",
                );
                let on = op(
                    s.at("t.id = s.id"),
                    BinaryOp::Eq,
                    col(s.nth("t.id", 0), &["t", "id"]),
                    col(s.at("s.id"), &["s", "id"]),
                );
                let when = op(
                    s.at("t.id = 2"),
                    BinaryOp::Eq,
                    col(s.nth("t.id", 1), &["t", "id"]),
                    int(s.at("2"), 2),
                );
                let set = Assignment::new(
                    s.at("c = map()"),
                    col(s.after("SET ", "c"), &["c"]),
                    call(s.at("map()"), "map", Vec::new()),
                );
                let clause = MergeClause::new(
                    s.at("WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN UPDATE SET c = map()"),
                    MergeWhen::NotMatchedBySource,
                    Some(when),
                    MergeAction::Update {
                        assignments: vec![set],
                    },
                );
                Statement::merge(s.all(), target, source, on, vec![clause])
            },
        ),
        (
            "merge-delete",
            "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
            |s| {
                let source = merge_source(
                    s,
                    "SELECT 1 AS id",
                    vec![alias(s.at("1 AS id"), int(s.at("1"), 1), "id")],
                    "(SELECT 1 AS id) s",
                );
                let on = op(
                    s.at("t.id = s.id"),
                    BinaryOp::Eq,
                    col(s.at("t.id"), &["t", "id"]),
                    col(s.at("s.id"), &["s", "id"]),
                );
                let clause = MergeClause::new(
                    s.at("WHEN MATCHED THEN DELETE"),
                    MergeWhen::Matched,
                    None,
                    MergeAction::Delete,
                );
                Statement::merge(
                    s.all(),
                    table(s.after("INTO ", "t"), &["t"]),
                    source,
                    on,
                    vec![clause],
                )
            },
        ),
        (
            "capture-exists-alias",
            "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)",
            |s| subquery_delete(s, false),
        ),
        (
            "capture-not-exists-alias",
            "DELETE FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)",
            |s| subquery_delete(s, true),
        ),
        (
            "capture-exists-upper-alias",
            "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS T WHERE T.k = ice.ns.t.k AND T.y > 20)",
            |s| {
                let inner_from = aliased(
                    s.at("ice.ns.su AS T"),
                    table(s.at("ice.ns.su"), &["ice", "ns", "su"]),
                    "T",
                );
                let correlated = op(
                    s.at("T.k = ice.ns.t.k"),
                    BinaryOp::Eq,
                    col(s.at("T.k"), &["T", "k"]),
                    col(s.at("ice.ns.t.k"), &["ice", "ns", "t", "k"]),
                );
                let bound = op(
                    s.at("T.y > 20"),
                    BinaryOp::Gt,
                    col(s.at("T.y"), &["T", "y"]),
                    int(s.at("20"), 20),
                );
                let inner_text = "SELECT 1 FROM ice.ns.su AS T WHERE T.k = ice.ns.t.k AND T.y > 20";
                let condition = op(
                    s.at("T.k = ice.ns.t.k AND T.y > 20"),
                    BinaryOp::And,
                    correlated,
                    bound,
                );
                let inner = select(
                    s.at(inner_text),
                    filter(s.at(inner_text), inner_from, condition),
                    vec![int(s.after("SELECT ", "1"), 1)],
                );
                let predicate = Expr::exists(s.at(&format!("EXISTS ({inner_text})")), inner);
                Statement::delete(
                    s.all(),
                    table(s.at("ice.ns.t"), &["ice", "ns", "t"]),
                    Some(predicate),
                )
            },
        ),
        (
            "capture-aliased-target",
            "DELETE FROM ice.ns.t AS a WHERE EXISTS (SELECT 1 FROM ice.ns.su AS a WHERE a.k = ice.ns.t.k AND a.y > 20)",
            |s| {
                let target = aliased(
                    s.at("ice.ns.t AS a"),
                    table(s.at("ice.ns.t"), &["ice", "ns", "t"]),
                    "a",
                );
                let inner_from = aliased(
                    s.at("ice.ns.su AS a"),
                    table(s.at("ice.ns.su"), &["ice", "ns", "su"]),
                    "a",
                );
                let correlated = op(
                    s.at("a.k = ice.ns.t.k"),
                    BinaryOp::Eq,
                    col(s.at("a.k"), &["a", "k"]),
                    col(s.at("ice.ns.t.k"), &["ice", "ns", "t", "k"]),
                );
                let bound = op(
                    s.at("a.y > 20"),
                    BinaryOp::Gt,
                    col(s.at("a.y"), &["a", "y"]),
                    int(s.at("20"), 20),
                );
                let inner_text = "SELECT 1 FROM ice.ns.su AS a WHERE a.k = ice.ns.t.k AND a.y > 20";
                let condition = op(
                    s.at("a.k = ice.ns.t.k AND a.y > 20"),
                    BinaryOp::And,
                    correlated,
                    bound,
                );
                let inner = select(
                    s.at(inner_text),
                    filter(s.at(inner_text), inner_from, condition),
                    vec![int(s.after("SELECT ", "1"), 1)],
                );
                let predicate = Expr::exists(s.at(&format!("EXISTS ({inner_text})")), inner);
                Statement::delete(s.all(), target, Some(predicate))
            },
        ),
        (
            "update-where",
            "UPDATE ice.ns.t0 SET c = src WHERE id = 1",
            |s| {
                let set = Assignment::new(
                    s.at("c = src"),
                    col(s.after("SET ", "c"), &["c"]),
                    col(s.at("src"), &["src"]),
                );
                let condition = op(
                    s.at("id = 1"),
                    BinaryOp::Eq,
                    col(s.at("id"), &["id"]),
                    int(s.at("1"), 1),
                );
                Statement::update(
                    s.all(),
                    table(s.at("ice.ns.t0"), &["ice", "ns", "t0"]),
                    vec![set],
                    Some(condition),
                )
            },
        ),
        (
            "insert-select-alias",
            "INSERT INTO audit_temp_cell SELECT 1 AS v",
            |s| {
                let source = select(
                    s.at("SELECT 1 AS v"),
                    Relation::one_row(s.at("SELECT 1 AS v")),
                    vec![alias(s.at("1 AS v"), int(s.at("1"), 1), "v")],
                );
                Statement::insert(
                    s.all(),
                    table(s.at("audit_temp_cell"), &["audit_temp_cell"]),
                    InsertMode::Into,
                    source,
                )
            },
        ),
        (
            "delete-double-quoted-string",
            "DELETE FROM hd.dq.refused WHERE \"s\" = 's'",
            |s| {
                let condition = op(
                    s.at("\"s\" = 's'"),
                    BinaryOp::Eq,
                    text(s.at("\"s\""), "s"),
                    text(s.at("'s'"), "s"),
                );
                Statement::delete(
                    s.all(),
                    table(s.at("hd.dq.refused"), &["hd", "dq", "refused"]),
                    Some(condition),
                )
            },
        ),
    ]
}
