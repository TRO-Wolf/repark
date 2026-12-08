use crate::Case;
use crate::support::{
    alias, aliased, call, col, decimal, filter, int, join, not, op, select, sort_item, spark,
    table, text,
};
use repark_plan_spec::{
    BinaryOp, CastMode, Cte, Expr, ExprKind, FilterClause, FrameBound, FrameKind, GroupingKind,
    JoinCondition, JoinKind, LikeKind, Relation, RelationKind, SetOp, Statement, TimeTravel,
    UnaryOp, WindowFrame, WindowSpec,
};
use repark_types::{DataType, Scalar};

fn query(source: &crate::Src, relation: Relation) -> Statement {
    Statement::query(source.all(), relation)
}

#[expect(clippy::too_many_lines, reason = "one entry per corpus statement")]
pub fn cases() -> Vec<Case> {
    vec![
        (
            "join-left-on",
            "SELECT * FROM l LEFT JOIN r ON l.id = r.k",
            |s| {
                let on = op(
                    s.at("l.id = r.k"),
                    BinaryOp::Eq,
                    col(s.at("l.id"), &["l", "id"]),
                    col(s.at("r.k"), &["r", "k"]),
                );
                let joined = join(
                    s.at("l LEFT JOIN r ON l.id = r.k"),
                    table(s.after("FROM ", "l"), &["l"]),
                    table(s.after("JOIN ", "r"), &["r"]),
                    JoinKind::LeftOuter,
                    on,
                );
                query(s, select(s.all(), joined, vec![Expr::star(s.at("*"), &[])]))
            },
        ),
        (
            "join-using",
            "SELECT lid, rid FROM lv_l l JOIN lv_r r USING (k)",
            |s| {
                let left = aliased(s.at("lv_l l"), table(s.at("lv_l"), &["lv_l"]), "l");
                let right = aliased(s.at("lv_r r"), table(s.at("lv_r"), &["lv_r"]), "r");
                let joined = Relation::join(
                    s.at("lv_l l JOIN lv_r r USING (k)"),
                    left,
                    right,
                    JoinKind::Inner,
                    JoinCondition::Using {
                        columns: vec!["k".to_string()],
                    },
                );
                query(
                    s,
                    select(
                        s.all(),
                        joined,
                        vec![col(s.at("lid"), &["lid"]), col(s.at("rid"), &["rid"])],
                    ),
                )
            },
        ),
        (
            "union-all",
            "SELECT a FROM l UNION ALL SELECT a FROM r",
            |s| {
                let left = select(
                    s.at("SELECT a FROM l"),
                    table(s.after("FROM ", "l"), &["l"]),
                    vec![col(s.nth("a", 0), &["a"])],
                );
                let right = select(
                    s.at("SELECT a FROM r"),
                    table(s.after("FROM r", "r"), &["r"]),
                    vec![col(s.nth("a", 1), &["a"])],
                );
                query(
                    s,
                    Relation::set_operation(s.all(), left, right, SetOp::Union, true),
                )
            },
        ),
        (
            "intersect",
            "SELECT a FROM l INTERSECT SELECT a FROM r",
            |s| {
                let left = select(
                    s.at("SELECT a FROM l"),
                    table(s.after("FROM ", "l"), &["l"]),
                    vec![col(s.nth("a", 0), &["a"])],
                );
                let right = select(
                    s.at("SELECT a FROM r"),
                    table(s.after("FROM r", "r"), &["r"]),
                    vec![col(s.nth("a", 1), &["a"])],
                );
                query(
                    s,
                    Relation::set_operation(s.all(), left, right, SetOp::Intersect, false),
                )
            },
        ),
        (
            "except-all",
            "SELECT a FROM l EXCEPT ALL SELECT a FROM r",
            |s| {
                let left = select(
                    s.at("SELECT a FROM l"),
                    table(s.after("FROM ", "l"), &["l"]),
                    vec![col(s.nth("a", 0), &["a"])],
                );
                let right = select(
                    s.at("SELECT a FROM r"),
                    table(s.after("FROM r", "r"), &["r"]),
                    vec![col(s.nth("a", 1), &["a"])],
                );
                query(
                    s,
                    Relation::set_operation(s.all(), left, right, SetOp::Except, true),
                )
            },
        ),
        ("cte", "WITH c AS (SELECT m FROM d2) SELECT m FROM c", |s| {
            let inner = select(
                s.at("SELECT m FROM d2"),
                table(s.at("d2"), &["d2"]),
                vec![col(s.nth("m", 0), &["m"])],
            );
            let cte = Cte::new(s.at("c AS (SELECT m FROM d2)"), "c", inner);
            let outer = select(
                s.at("SELECT m FROM c"),
                table(s.after("FROM c", "c"), &["c"]),
                vec![col(s.nth("m", 1), &["m"])],
            );
            query(s, Relation::with(s.all(), outer, vec![cte]))
        }),
        (
            "window-partition",
            "SELECT id, sum(v) OVER (PARTITION BY g) AS s FROM base",
            |s| {
                let spec = Expr::over(vec![col(s.after("BY ", "g"), &["g"])], Vec::new());
                let window = Expr::window(
                    s.at("sum(v) OVER (PARTITION BY g)"),
                    call(
                        s.at("sum(v)"),
                        "sum",
                        vec![col(s.after("sum(", "v"), &["v"])],
                    ),
                    spec,
                );
                let items = vec![
                    col(s.at("id"), &["id"]),
                    alias(s.at("sum(v) OVER (PARTITION BY g) AS s"), window, "s"),
                ];
                query(s, select(s.all(), table(s.at("base"), &["base"]), items))
            },
        ),
        (
            "window-rows-frame",
            "SELECT avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS w FROM t",
            |s| {
                let frame = WindowFrame {
                    kind: FrameKind::Rows,
                    lower: FrameBound::Value {
                        offset: Box::new(Expr::unary(
                            s.at("10 PRECEDING"),
                            UnaryOp::Negate,
                            int(s.at("10"), 10),
                        )),
                    },
                    upper: FrameBound::CurrentRow,
                };
                let spec = WindowSpec::Inline {
                    partition_by: Vec::new(),
                    order_by: vec![sort_item(s.at("id"), col(s.at("id"), &["id"]))],
                    frame: Some(frame),
                };
                let over = "avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW)";
                let window = Expr::window(
                    s.at(over),
                    call(
                        s.at("avg(v)"),
                        "avg",
                        vec![col(s.after("avg(", "v"), &["v"])],
                    ),
                    spec,
                );
                query(
                    s,
                    select(
                        s.all(),
                        table(s.after("FROM ", "t"), &["t"]),
                        vec![alias(s.at(&format!("{over} AS w")), window, "w")],
                    ),
                )
            },
        ),
        (
            "exists-correlated",
            "SELECT id FROM t o WHERE EXISTS (SELECT 1 FROM t i WHERE i.b = o.a)",
            |s| {
                let inner_from = aliased(s.at("t i"), table(s.after("FROM t i", "t"), &["t"]), "i");
                let inner = filter(
                    s.at("SELECT 1 FROM t i WHERE i.b = o.a"),
                    inner_from,
                    op(
                        s.at("i.b = o.a"),
                        BinaryOp::Eq,
                        col(s.at("i.b"), &["i", "b"]),
                        col(s.at("o.a"), &["o", "a"]),
                    ),
                );
                let inner = select(
                    s.at("SELECT 1 FROM t i WHERE i.b = o.a"),
                    inner,
                    vec![int(s.at("1"), 1)],
                );
                let outer = filter(
                    s.all(),
                    aliased(s.at("t o"), table(s.after("FROM ", "t"), &["t"]), "o"),
                    Expr::exists(s.at("EXISTS (SELECT 1 FROM t i WHERE i.b = o.a)"), inner),
                );
                query(s, select(s.all(), outer, vec![col(s.at("id"), &["id"])]))
            },
        ),
        (
            "in-subquery",
            "SELECT id FROM t WHERE a IN (SELECT b FROM t)",
            |s| {
                let inner = select(
                    s.at("SELECT b FROM t"),
                    table(s.after("SELECT b FROM ", "t"), &["t"]),
                    vec![col(s.at("b"), &["b"])],
                );
                let condition = Expr::in_subquery(
                    s.at("a IN (SELECT b FROM t)"),
                    vec![col(s.after("WHERE ", "a"), &["a"])],
                    inner,
                );
                query(
                    s,
                    select(
                        s.all(),
                        filter(s.all(), table(s.after("FROM ", "t"), &["t"]), condition),
                        vec![col(s.at("id"), &["id"])],
                    ),
                )
            },
        ),
        (
            "scalar-subquery",
            "SELECT id, (SELECT max(budget) FROM dept) mb FROM emp",
            |s| {
                let inner = select(
                    s.at("SELECT max(budget) FROM dept"),
                    table(s.at("dept"), &["dept"]),
                    vec![call(
                        s.at("max(budget)"),
                        "max",
                        vec![col(s.at("budget"), &["budget"])],
                    )],
                );
                let sub = Expr::scalar_subquery(s.at("(SELECT max(budget) FROM dept)"), inner);
                query(
                    s,
                    select(
                        s.all(),
                        table(s.at("emp"), &["emp"]),
                        vec![
                            col(s.at("id"), &["id"]),
                            alias(s.at("(SELECT max(budget) FROM dept) mb"), sub, "mb"),
                        ],
                    ),
                )
            },
        ),
        (
            "group-having",
            "SELECT k,count(*) AS n FROM sql_a GROUP BY k HAVING n>1",
            |s| {
                let items = vec![
                    col(s.after("SELECT ", "k"), &["k"]),
                    alias(
                        s.at("count(*) AS n"),
                        call(s.at("count(*)"), "count", vec![int(s.at("*"), 1)]),
                        "n",
                    ),
                ];
                let grouped = Relation::aggregate(
                    s.all(),
                    table(s.at("sql_a"), &["sql_a"]),
                    vec![col(s.after("GROUP BY ", "k"), &["k"])],
                    items,
                );
                let having = op(
                    s.at("n>1"),
                    BinaryOp::Gt,
                    col(s.after("HAVING ", "n"), &["n"]),
                    int(s.at("1"), 1),
                );
                query(
                    s,
                    Relation::filter(s.all(), grouped, having, FilterClause::Having),
                )
            },
        ),
        (
            "group-cube",
            "SELECT x, count(*) AS n FROM q GROUP BY CUBE(x)",
            |s| {
                let cube = Expr::new(
                    s.at("CUBE(x)"),
                    ExprKind::GroupingSet {
                        kind: GroupingKind::Cube,
                        sets: vec![vec![col(s.after("CUBE(", "x"), &["x"])]],
                        given: Vec::new(),
                    },
                );
                let items = vec![
                    col(s.at("x"), &["x"]),
                    alias(
                        s.at("count(*) AS n"),
                        call(s.at("count(*)"), "count", vec![int(s.at("*"), 1)]),
                        "n",
                    ),
                ];
                query(
                    s,
                    Relation::aggregate(
                        s.all(),
                        table(s.after("FROM ", "q"), &["q"]),
                        vec![cube],
                        items,
                    ),
                )
            },
        ),
        (
            "lateral-view",
            "SELECT id, x FROM explode_cells LATERAL VIEW explode(arr) g AS x",
            |s| {
                let generate = Relation::new(
                    s.at("LATERAL VIEW explode(arr) g AS x"),
                    RelationKind::Generate {
                        input: Box::new(table(s.at("explode_cells"), &["explode_cells"])),
                        generator: call(
                            s.at("explode(arr)"),
                            "explode",
                            vec![col(s.at("arr"), &["arr"])],
                        ),
                        outer: false,
                        alias: Some("g".to_string()),
                        columns: vec!["x".to_string()],
                    },
                );
                query(
                    s,
                    select(
                        s.all(),
                        generate,
                        vec![col(s.at("id"), &["id"]), col(s.after("id, ", "x"), &["x"])],
                    ),
                )
            },
        ),
        (
            "inline-values",
            "SELECT * FROM VALUES (9, 1.7) AS v(id, c)",
            |s| {
                let values = Relation::values(
                    s.at("VALUES (9, 1.7)"),
                    vec![vec![int(s.at("9"), 9), decimal(s.at("1.7"), 17, 2, 1)]],
                    &[],
                );
                let named = Relation::new(
                    s.at("VALUES (9, 1.7) AS v(id, c)"),
                    RelationKind::Alias {
                        input: Box::new(values),
                        name: "v".to_string(),
                        columns: vec!["id".to_string(), "c".to_string()],
                        qualifier: Vec::new(),
                    },
                );
                query(s, select(s.all(), named, vec![Expr::star(s.at("*"), &[])]))
            },
        ),
        (
            "time-travel-version",
            "SELECT * FROM bs.ns.t_version VERSION AS OF 'b0'",
            |s| {
                let read = Relation::new(
                    s.at("bs.ns.t_version VERSION AS OF 'b0'"),
                    RelationKind::Table {
                        name: repark_plan_spec::Name::of(&["bs", "ns", "t_version"]),
                        options: Vec::new(),
                        time_travel: Some(TimeTravel::Version {
                            version: "b0".to_string(),
                        }),
                        streaming: false,
                    },
                );
                query(s, select(s.all(), read, vec![Expr::star(s.at("*"), &[])]))
            },
        ),
        (
            "hint-broadcast",
            "SELECT /*+ BROADCAST(b) */ a.k,b.v FROM sql_a a JOIN sql_b b ON a.k=b.k",
            |s| {
                let left = aliased(s.at("sql_a a"), table(s.at("sql_a"), &["sql_a"]), "a");
                let right = aliased(s.at("sql_b b"), table(s.at("sql_b"), &["sql_b"]), "b");
                let on = op(
                    s.at("a.k=b.k"),
                    BinaryOp::Eq,
                    col(s.nth("a.k", 1), &["a", "k"]),
                    col(s.after("a.k=", "b.k"), &["b", "k"]),
                );
                let joined = join(
                    s.at("sql_a a JOIN sql_b b ON a.k=b.k"),
                    left,
                    right,
                    JoinKind::Inner,
                    on,
                );
                let projected = select(
                    s.all(),
                    joined,
                    vec![
                        col(s.nth("a.k", 0), &["a", "k"]),
                        col(s.at("b.v"), &["b", "v"]),
                    ],
                );
                let hinted = Relation::new(
                    s.at("/*+ BROADCAST(b) */"),
                    RelationKind::Hint {
                        input: Box::new(projected),
                        name: "BROADCAST".to_string(),
                        parameters: vec![col(s.after("BROADCAST(", "b"), &["b"])],
                    },
                );
                query(s, hinted)
            },
        ),
        (
            "lambda-filter",
            "SELECT filter(array(1,2,3), x -> x > 1) AS r",
            |s| {
                let array = call(
                    s.at("array(1,2,3)"),
                    "array",
                    vec![
                        int(s.after("array(", "1"), 1),
                        int(s.at("2"), 2),
                        int(s.at("3"), 3),
                    ],
                );
                let body = op(
                    s.at("x > 1"),
                    BinaryOp::Gt,
                    Expr::lambda_variable(s.after("-> ", "x"), &["x"]),
                    int(s.after("> ", "1"), 1),
                );
                let lambda = Expr::lambda(s.at("x -> x > 1"), &["x"], body);
                let filtered = call(
                    s.at("filter(array(1,2,3), x -> x > 1)"),
                    "filter",
                    vec![array, lambda],
                );
                query(
                    s,
                    select(
                        s.all(),
                        Relation::one_row(s.all()),
                        vec![alias(
                            s.at("filter(array(1,2,3), x -> x > 1) AS r"),
                            filtered,
                            "r",
                        )],
                    ),
                )
            },
        ),
        (
            "distinct-order",
            "SELECT DISTINCT s FROM sc.ns.z ORDER BY ts",
            |s| {
                let projected = select(
                    s.at("SELECT DISTINCT s FROM sc.ns.z"),
                    table(s.at("sc.ns.z"), &["sc", "ns", "z"]),
                    vec![col(s.after("DISTINCT ", "s"), &["s"])],
                );
                let distinct =
                    Relation::distinct(s.at("SELECT DISTINCT s FROM sc.ns.z"), projected);
                query(
                    s,
                    Relation::sort(
                        s.all(),
                        distinct,
                        vec![sort_item(s.at("ts"), col(s.at("ts"), &["ts"]))],
                    ),
                )
            },
        ),
        (
            "limit-zero",
            "SELECT * FROM mem.ns.conf_partial LIMIT 0",
            |s| {
                let projected = select(
                    s.at("SELECT * FROM mem.ns.conf_partial"),
                    table(s.at("mem.ns.conf_partial"), &["mem", "ns", "conf_partial"]),
                    vec![Expr::star(s.at("*"), &[])],
                );
                query(s, Relation::limit(s.all(), projected, int(s.at("0"), 0)))
            },
        ),
        (
            "struct-field-path",
            "SELECT t.s.a FROM (SELECT named_struct('a', id, 'b', id + 1) AS s FROM nums) t",
            |s| {
                let fields = vec![
                    text(s.at("'a'"), "a"),
                    col(s.nth("id", 0), &["id"]),
                    text(s.at("'b'"), "b"),
                    op(
                        s.at("id + 1"),
                        BinaryOp::Add,
                        col(s.nth("id", 1), &["id"]),
                        int(s.at("1"), 1),
                    ),
                ];
                let built = call(
                    s.at("named_struct('a', id, 'b', id + 1)"),
                    "named_struct",
                    fields,
                );
                let inner = select(
                    s.at("SELECT named_struct('a', id, 'b', id + 1) AS s FROM nums"),
                    table(s.at("nums"), &["nums"]),
                    vec![alias(
                        s.at("named_struct('a', id, 'b', id + 1) AS s"),
                        built,
                        "s",
                    )],
                );
                let from = aliased(
                    s.at("(SELECT named_struct('a', id, 'b', id + 1) AS s FROM nums) t"),
                    inner,
                    "t",
                );
                query(
                    s,
                    select(s.all(), from, vec![col(s.at("t.s.a"), &["t", "s", "a"])]),
                )
            },
        ),
        (
            "aggregate-filter",
            "SELECT sum(v) FILTER (WHERE k > 0) AS s FROM v_ok",
            |s| {
                let mut sum = call(
                    s.at("sum(v) FILTER (WHERE k > 0)"),
                    "sum",
                    vec![col(s.after("sum(", "v"), &["v"])],
                );
                if let ExprKind::Call { filter, .. } = &mut sum.kind {
                    *filter = Some(Box::new(op(
                        s.at("k > 0"),
                        BinaryOp::Gt,
                        col(s.at("k"), &["k"]),
                        int(s.at("0"), 0),
                    )));
                }
                query(
                    s,
                    select(
                        s.all(),
                        table(s.at("v_ok"), &["v_ok"]),
                        vec![alias(s.at("sum(v) FILTER (WHERE k > 0) AS s"), sum, "s")],
                    ),
                )
            },
        ),
        (
            "case-when",
            "SELECT CASE WHEN a THEN x ELSE y END AS v FROM rw_physical",
            |s| {
                let case = Expr::case(
                    s.at("CASE WHEN a THEN x ELSE y END"),
                    vec![(
                        col(s.after("WHEN ", "a"), &["a"]),
                        col(s.after("THEN ", "x"), &["x"]),
                    )],
                    Some(col(s.after("ELSE ", "y"), &["y"])),
                );
                query(
                    s,
                    select(
                        s.all(),
                        table(s.at("rw_physical"), &["rw_physical"]),
                        vec![alias(s.at("CASE WHEN a THEN x ELSE y END AS v"), case, "v")],
                    ),
                )
            },
        ),
        (
            "between",
            "SELECT id FROM t WHERE c0 BETWEEN c AND c",
            |s| {
                let between = call(
                    s.at("c0 BETWEEN c AND c"),
                    "between",
                    vec![
                        col(s.at("c0"), &["c0"]),
                        col(s.after("BETWEEN ", "c"), &["c"]),
                        col(s.after("AND ", "c"), &["c"]),
                    ],
                );
                query(
                    s,
                    select(
                        s.all(),
                        filter(s.all(), table(s.after("FROM ", "t"), &["t"]), between),
                        vec![col(s.at("id"), &["id"])],
                    ),
                )
            },
        ),
        (
            "not-like",
            "SELECT NOT (s LIKE 'a%') AS v FROM rw_physical",
            |s| {
                let like = Expr::new(
                    s.at("s LIKE 'a%'"),
                    ExprKind::Like {
                        kind: LikeKind::Like,
                        value: Box::new(col(s.after("(", "s"), &["s"])),
                        pattern: Box::new(text(s.at("'a%'"), "a%")),
                        escape: None,
                    },
                );
                query(
                    s,
                    select(
                        s.all(),
                        table(s.at("rw_physical"), &["rw_physical"]),
                        vec![alias(
                            s.at("NOT (s LIKE 'a%') AS v"),
                            not(s.at("NOT (s LIKE 'a%')"), like),
                            "v",
                        )],
                    ),
                )
            },
        ),
        (
            "lateral-subquery",
            "SELECT * FROM emp e, LATERAL (SELECT e.sal * 2 AS dbl) t",
            |s| {
                let inner = select(
                    s.at("SELECT e.sal * 2 AS dbl"),
                    Relation::one_row(s.at("SELECT e.sal * 2 AS dbl")),
                    vec![alias(
                        s.at("e.sal * 2 AS dbl"),
                        op(
                            s.at("e.sal * 2"),
                            BinaryOp::Multiply,
                            col(s.at("e.sal"), &["e", "sal"]),
                            int(s.at("2"), 2),
                        ),
                        "dbl",
                    )],
                );
                let right = aliased(s.at("LATERAL (SELECT e.sal * 2 AS dbl) t"), inner, "t");
                let left = aliased(s.at("emp e"), table(s.at("emp"), &["emp"]), "e");
                let joined = Relation::new(
                    s.at("emp e, LATERAL (SELECT e.sal * 2 AS dbl) t"),
                    RelationKind::Join {
                        left: Box::new(left),
                        right: Box::new(right),
                        kind: JoinKind::Inner,
                        condition: JoinCondition::Absent,
                        lateral: true,
                    },
                );
                query(s, select(s.all(), joined, vec![Expr::star(s.at("*"), &[])]))
            },
        ),
        (
            "table-argument",
            "SELECT * FROM count_udtf(TABLE(emp))",
            |s| {
                let argument = Expr::new(
                    s.at("TABLE(emp)"),
                    ExprKind::TableArgument {
                        query: Box::new(table(s.at("emp"), &["emp"])),
                        partition_by: Vec::new(),
                        order_by: Vec::new(),
                        single_partition: false,
                    },
                );
                let function = Relation::function(
                    s.at("count_udtf(TABLE(emp))"),
                    &["count_udtf"],
                    vec![argument],
                );
                query(
                    s,
                    select(s.all(), function, vec![Expr::star(s.at("*"), &[])]),
                )
            },
        ),
        (
            "try-cast-date",
            "SELECT try_cast(DATE '2020-01-01' AS INT) AS n",
            |s| {
                let date = Expr::literal(s.at("DATE '2020-01-01'"), Scalar::Date(18_262));
                let cast = Expr::new(
                    s.at("try_cast(DATE '2020-01-01' AS INT)"),
                    ExprKind::Cast {
                        value: Box::new(date),
                        to: spark(DataType::Integer),
                        mode: CastMode::Try,
                    },
                );
                query(
                    s,
                    select(
                        s.all(),
                        Relation::one_row(s.all()),
                        vec![alias(
                            s.at("try_cast(DATE '2020-01-01' AS INT) AS n"),
                            cast,
                            "n",
                        )],
                    ),
                )
            },
        ),
        (
            "range-bitwise",
            "SELECT id,(-id) & id AS v FROM range(1,4)",
            |s| {
                let negated =
                    Expr::unary(s.at("-id"), UnaryOp::Negate, col(s.nth("id", 1), &["id"]));
                let both = op(
                    s.at("(-id) & id"),
                    BinaryOp::BitwiseAnd,
                    negated,
                    col(s.nth("id", 2), &["id"]),
                );
                let range = Relation::function(
                    s.at("range(1,4)"),
                    &["range"],
                    vec![int(s.after("range(", "1"), 1), int(s.at("4"), 4)],
                );
                query(
                    s,
                    select(
                        s.all(),
                        range,
                        vec![
                            col(s.nth("id", 0), &["id"]),
                            alias(s.at("(-id) & id AS v"), both, "v"),
                        ],
                    ),
                )
            },
        ),
        (
            "order-collate",
            "SELECT name FROM t ORDER BY name COLLATE UNICODE_CI",
            |s| {
                let collated = Expr::new(
                    s.at("name COLLATE UNICODE_CI"),
                    ExprKind::Collate {
                        value: Box::new(col(s.nth("name", 1), &["name"])),
                        collation: vec!["UNICODE_CI".to_string()],
                    },
                );
                let projected = select(
                    s.at("SELECT name FROM t"),
                    table(s.after("FROM ", "t"), &["t"]),
                    vec![col(s.nth("name", 0), &["name"])],
                );
                query(
                    s,
                    Relation::sort(
                        s.all(),
                        projected,
                        vec![sort_item(s.at("name COLLATE UNICODE_CI"), collated)],
                    ),
                )
            },
        ),
    ]
}
