use repark_plan_logical::{
    Assignment, CastKind, Delete, Expr, Ids, Insert, InsertMode, Merge, MergeAction, MergeClause,
    MergeWhen, Plan, Replace, Statement, Subquery, SubqueryKind, TableRef, Update,
};
use repark_types::{DataType, Scalar};

use super::queries::Build;
use super::support::{
    and, ansi, boolean, call, col, compare, iceberg, int, lit_int, lit_text, long, not, scan, seen,
    session, target, text,
};

fn insert(table: TableRef, source: Plan, mode: InsertMode) -> Statement {
    let values = source.shows().iter().map(|s| s.id).collect();
    Statement::Insert(Insert {
        table,
        source,
        values,
        mode,
    })
}

fn values(ids: &mut Ids, row: Vec<(Expr, bool)>) -> Plan {
    let mut columns = Vec::new();
    let mut exprs = Vec::new();
    for (index, (value, nullable)) in row.into_iter().enumerate() {
        columns.push(ids.column(&format!("col{}", index + 1), value.data_type(), nullable));
        exprs.push(value);
    }
    Plan::values(columns, vec![exprs])
}

fn constants(ids: &mut Ids, values: Vec<(&str, Expr)>) -> Plan {
    let items = values
        .into_iter()
        .map(|(label, value)| {
            let column = ids.column(label, value.data_type(), value.nullable());
            column.define(value)
        })
        .collect();
    Plan::one_row().project(items)
}

fn s31(ids: &mut Ids) -> Statement {
    let table = iceberg(&["hd", "dq", "refused"], &[("id", int()), ("s", text())]);
    let source = values(ids, vec![(lit_int(4), false), (lit_text("x"), false)]);
    insert(table, source, InsertMode::Append)
}

fn s32(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "ns", "t"], &[("id", int()), ("k", int())]);
    let source = values(ids, vec![(lit_int(1), false), (lit_int(0), false)]);
    insert(table, source, InsertMode::Append)
}

fn runs(ids: &mut Ids) -> Plan {
    Plan::Scan(scan(
        ids,
        session("runs", &[("id", int()), ("v", text())]),
        &[0, 1],
    ))
}

fn s33(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "ns", "t"], &[("id", int()), ("v", text())]);
    insert(table, runs(ids), InsertMode::OverwriteAll)
}

fn s34(ids: &mut Ids) -> Statement {
    let table = iceberg(&["mem", "ns", "oracle"], &[("i", int()), ("s", text())]);
    let source = constants(ids, vec![("9", lit_int(9)), ("z", lit_text("z"))]);
    let replace_scan = scan(ids, table.clone(), &[0]);
    let condition = compare("<", col(&replace_scan, 0).reference(), lit_int(2));
    insert(
        table,
        source,
        InsertMode::OverwriteWhere(Box::new(Replace {
            target: replace_scan,
            condition,
        })),
    )
}

fn s35(ids: &mut Ids) -> Statement {
    let table = iceberg(
        &["mem", "ns", "static"],
        &[("id", int()), ("v", text()), ("cat", text())],
    );
    let source = constants(
        ids,
        vec![
            ("9", lit_int(9)),
            ("z", lit_text("z")),
            ("cat", lit_text("q")),
        ],
    );
    insert(table, source, InsertMode::Append)
}

fn s36(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "ns", "t"], &[("id", int()), ("v", text())]);
    insert(table, runs(ids), InsertMode::Append)
}

fn s37(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "ns", "t"], &[("id", int()), ("s", text())]);
    let a = Plan::Scan(scan(ids, session("a", &[("id", int())]), &[0]));
    let keep = a.shows()[0].keep();
    let z = ids.column("z", text(), false);
    let source = a.project(vec![keep, z.define(lit_text("z"))]);
    insert(table, source, InsertMode::OverwriteAll)
}

fn s38(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "g", "pin"], &[("id", int()), ("v", int())]);
    let source = values(
        ids,
        vec![
            (lit_int(9), false),
            (Expr::Literal(Scalar::Null(int())), true),
        ],
    );
    insert(table, source, InsertMode::Append)
}

fn s39(ids: &mut Ids) -> Statement {
    let fields = DataType::Struct(vec![
        repark_types::Field::new("a", int(), true).with_id(repark_types::FieldId::new(3)),
        repark_types::Field::new("b", int(), true).with_id(repark_types::FieldId::new(4)),
    ]);
    let table = iceberg(&["ice", "ns", "t14"], &[("id", int()), ("st", fields)]);
    let target = target(ids, table);
    let a = col(&target, 1).reference().get_field(0).unwrap();
    let condition = call("isnull", vec![a], boolean(), false);
    Statement::Delete(Delete { target, condition })
}

fn s40(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "ns", "t93"], &[("id", int()), ("flag", text())]);
    let target = target(ids, table);
    let src = Plan::Scan(scan(
        ids,
        iceberg(&["ice", "ns", "src"], &[("id", int())]),
        &[0],
    ));
    let condition = Expr::Subquery(Subquery {
        kind: SubqueryKind::In {
            values: vec![col(&target, 0).reference()],
        },
        plan: Box::new(src),
        correlation: Vec::new(),
        data_type: boolean(),
        nullable: true,
    });
    let assignments = vec![Assignment {
        field: 1,
        path: Vec::new(),
        value: lit_text("upd"),
        null_check: false,
    }];
    Statement::Update(Update {
        target,
        condition,
        assignments,
    })
}

fn s41(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "szc", "d64"], &[("id", long()), ("v", text())]);
    let target = target(ids, table);
    let one = lit_int(1).cast(long(), false, CastKind::Explicit, ansi());
    let source = constants(ids, vec![("id", one), ("v", lit_text("m"))]);
    let (sid, sv) = (source.shows()[0].id, source.shows()[1].id);
    let on = compare("=", col(&target, 0).reference(), seen(&source, sid));
    let float =
        |text: &str| lit_text(text).cast(DataType::Float, false, CastKind::Explicit, ansi());
    let clauses = vec![
        MergeClause {
            when: MergeWhen::Matched,
            condition: Some(compare("=", float("-0.0"), float("0.0"))),
            action: MergeAction::Update(vec![Assignment {
                field: 1,
                path: Vec::new(),
                value: seen(&source, sv),
                null_check: false,
            }]),
        },
        MergeClause {
            when: MergeWhen::NotMatched,
            condition: None,
            action: MergeAction::Insert(vec![
                Assignment {
                    field: 0,
                    path: Vec::new(),
                    value: seen(&source, sid),
                    null_check: false,
                },
                Assignment {
                    field: 1,
                    path: Vec::new(),
                    value: seen(&source, sv),
                    null_check: false,
                },
            ]),
        },
    ];
    Statement::Merge(Box::new(Merge {
        target,
        source,
        on,
        clauses,
    }))
}

fn s42(ids: &mut Ids) -> Statement {
    let map_type = DataType::map(text(), int(), true);
    let table = iceberg(
        &["sc", "ns", "mu"],
        &[("id", int()), ("c", map_type.clone())],
    );
    let target = target(ids, table);
    let source = constants(ids, vec![("id", lit_int(0))]);
    let sid = source.shows()[0].id;
    let on = compare("=", col(&target, 0).reference(), seen(&source, sid));
    let empty = call(
        "map",
        Vec::new(),
        DataType::map(DataType::Null, DataType::Null, false),
        false,
    );
    let stored = empty.cast(map_type, false, CastKind::Store, ansi());
    let clauses = vec![MergeClause {
        when: MergeWhen::NotMatchedBySource,
        condition: Some(compare("=", col(&target, 0).reference(), lit_int(2))),
        action: MergeAction::Update(vec![Assignment {
            field: 1,
            path: Vec::new(),
            value: stored,
            null_check: false,
        }]),
    }];
    Statement::Merge(Box::new(Merge {
        target,
        source,
        on,
        clauses,
    }))
}

fn s43(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "ns", "t"], &[("id", int()), ("v", text())]);
    let target = target(ids, table);
    let source = constants(ids, vec![("id", lit_int(1))]);
    let sid = source.shows()[0].id;
    let on = compare("=", col(&target, 0).reference(), seen(&source, sid));
    let clauses = vec![MergeClause {
        when: MergeWhen::Matched,
        condition: None,
        action: MergeAction::Delete,
    }];
    Statement::Merge(Box::new(Merge {
        target,
        source,
        on,
        clauses,
    }))
}

pub fn capture(ids: &mut Ids, negated: bool) -> Statement {
    let table = iceberg(&["ice", "ns", "t"], &[("id", int()), ("k", int())]);
    let target = target(ids, table);
    let target_k = col(&target, 1);
    let su = Plan::Scan(scan(
        ids,
        iceberg(&["ice", "ns", "su"], &[("k", int()), ("y", int())]),
        &[0, 1],
    ));
    let (inner_k, y) = (su.shows()[0].id, su.shows()[1].id);
    let outer_k = Expr::Outer(repark_plan_logical::OuterReference {
        id: target_k.id,
        depth: 1,
        data_type: int(),
        nullable: true,
    });
    let condition = and(
        compare("=", seen(&su, inner_k), outer_k),
        compare(">", seen(&su, y), lit_int(20)),
    );
    let one = ids.column("1", int(), false);
    let plan = su.filter(condition).project(vec![one.define(lit_int(1))]);
    let exists = Expr::Subquery(Subquery {
        kind: SubqueryKind::Exists,
        plan: Box::new(plan),
        correlation: vec![target_k.id],
        data_type: boolean(),
        nullable: false,
    });
    let condition = if negated { not(exists) } else { exists };
    Statement::Delete(Delete { target, condition })
}

fn s44(ids: &mut Ids) -> Statement {
    capture(ids, false)
}

fn s45(ids: &mut Ids) -> Statement {
    capture(ids, true)
}

fn s48(ids: &mut Ids) -> Statement {
    let table = iceberg(
        &["ice", "ns", "t0"],
        &[("id", int()), ("c", text()), ("src", text())],
    );
    let target = target(ids, table);
    let condition = compare("=", col(&target, 0).reference(), lit_int(1));
    let assignments = vec![Assignment {
        field: 1,
        path: Vec::new(),
        value: col(&target, 2).reference(),
        null_check: false,
    }];
    Statement::Update(Update {
        target,
        condition,
        assignments,
    })
}

fn s49(ids: &mut Ids) -> Statement {
    let table = iceberg(&["ice", "ns", "audit_temp_cell"], &[("v", int())]);
    let source = constants(ids, vec![("v", lit_int(1))]);
    insert(table, source, InsertMode::Append)
}

fn s50(ids: &mut Ids) -> Statement {
    let table = iceberg(&["hd", "dq", "refused"], &[("id", int()), ("s", text())]);
    let target = target(ids, table);
    let condition = compare("=", lit_text("s"), lit_text("s"));
    Statement::Delete(Delete { target, condition })
}

#[expect(clippy::too_many_lines, reason = "one row per golden statement")]
pub fn cases() -> Vec<(&'static str, &'static str, &'static str, Build)> {
    vec![
        (
            "31",
            "insert-values",
            "INSERT INTO hd.dq.refused VALUES (4, \"x\")",
            s31,
        ),
        (
            "32",
            "insert-columns",
            "INSERT INTO ice.ns.t (id, k) VALUES (1, 0)",
            s32,
        ),
        (
            "33",
            "insert-overwrite",
            "INSERT OVERWRITE ice.ns.t SELECT id, v FROM runs",
            s33,
        ),
        (
            "34",
            "insert-replace-where",
            "INSERT INTO mem.ns.oracle REPLACE WHERE i < 2 SELECT 9, 'z'",
            s34,
        ),
        (
            "35",
            "insert-static-partition",
            "INSERT INTO mem.ns.static PARTITION (cat = 'q') SELECT 9, 'z'",
            s35,
        ),
        (
            "36",
            "insert-by-name",
            "INSERT INTO ice.ns.t BY NAME SELECT v, id FROM runs",
            s36,
        ),
        (
            "37",
            "insert-from-first",
            "FROM a INSERT OVERWRITE TABLE t SELECT id, 'z'",
            s37,
        ),
        (
            "38",
            "insert-default",
            "INSERT INTO ice.g.pin VALUES (9, DEFAULT)",
            s38,
        ),
        (
            "39",
            "delete-struct-field",
            "DELETE FROM ice.ns.t14 WHERE st.a IS NULL",
            s39,
        ),
        (
            "40",
            "update-in-subquery",
            "UPDATE ice.ns.t93 SET flag = 'upd' WHERE id IN (SELECT id FROM ice.ns.src)",
            s40,
        ),
        (
            "41",
            "merge-update-insert",
            "MERGE INTO ice.szc.d64 AS t USING (SELECT CAST(1 AS BIGINT) AS id, 'm' AS v) AS s ON t.id = s.id WHEN MATCHED AND CAST('-0.0' AS FLOAT) = CAST('0.0' AS FLOAT) THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
            s41,
        ),
        (
            "42",
            "merge-not-matched-by-source",
            "MERGE INTO sc.ns.mu t USING (SELECT 0 AS id) s ON t.id = s.id WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN UPDATE SET c = map()",
            s42,
        ),
        (
            "43",
            "merge-delete",
            "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
            s43,
        ),
        (
            "44",
            "capture-exists-alias",
            "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)",
            s44,
        ),
        (
            "45",
            "capture-not-exists-alias",
            "DELETE FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)",
            s45,
        ),
        (
            "46",
            "capture-exists-upper-alias",
            "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS T WHERE T.k = ice.ns.t.k AND T.y > 20)",
            s44,
        ),
        (
            "48",
            "update-where",
            "UPDATE ice.ns.t0 SET c = src WHERE id = 1",
            s48,
        ),
        (
            "49",
            "insert-select-alias",
            "INSERT INTO audit_temp_cell SELECT 1 AS v",
            s49,
        ),
        (
            "50",
            "delete-double-quoted-string",
            "DELETE FROM hd.dq.refused WHERE \"s\" = 's'",
            s50,
        ),
    ]
}
