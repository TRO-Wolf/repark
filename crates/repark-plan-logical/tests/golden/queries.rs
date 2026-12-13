use repark_function_api::Origin;
use repark_plan_logical::{
    AggregateDef, Case, DependentKind, Expr, Frame, FrameBound, FrameUnit, Grouping, Ids, JoinKind,
    Lambda, Plan, Selector, SetKind, Statement, Subquery, SubqueryKind, When, WindowCall,
    WindowDef, WindowFunction,
};
use repark_types::{Collation, DataType, DecimalValue, Scalar};

use super::support::{
    aggregate, boolean, call, compare, double, generator, iceberg, implicit, int, lit_int,
    lit_text, long, not, query, scan, seen, session, shown_in, text,
};

pub type Build = fn(&mut Ids) -> Statement;

fn l_and_r(ids: &mut Ids, fields: &[u32]) -> (Plan, Plan) {
    let l = scan(ids, session("l", &[("id", int()), ("a", int())]), fields);
    let r = scan(ids, session("r", &[("k", int()), ("a", int())]), fields);
    (Plan::Scan(l), Plan::Scan(r))
}

fn s01(ids: &mut Ids) -> Statement {
    let (l, r) = l_and_r(ids, &[0, 1]);
    let condition = compare(
        "=",
        seen(&l, l.produced()[0].id),
        seen(&r, r.produced()[0].id),
    );
    query(
        l.join(r, JoinKind::Left, Some(condition)),
        &["id", "a", "k", "a"],
    )
}

fn s02(ids: &mut Ids) -> Statement {
    let l = Plan::Scan(scan(
        ids,
        session("lv_l", &[("lid", int()), ("k", int())]),
        &[0, 1],
    ));
    let r = Plan::Scan(scan(
        ids,
        session("lv_r", &[("rid", int()), ("k", int())]),
        &[0, 1],
    ));
    let (lid, lk) = (l.produced()[0].id, l.produced()[1].id);
    let (rid, rk) = (r.produced()[0].id, r.produced()[1].id);
    let condition = compare("=", seen(&l, lk), seen(&r, rk));
    let joined = l.join(r, JoinKind::Inner, Some(condition));
    let items = vec![shown_in(&joined, lid).keep(), shown_in(&joined, rid).keep()];
    query(joined.project(items), &["lid", "rid"])
}

fn set_operation(ids: &mut Ids, kind: SetKind, distinct: bool) -> Statement {
    let (l, r) = l_and_r(ids, &[1]);
    let a = ids.column("a", int(), false);
    query(
        Plan::set_operation(kind, distinct, vec![l, r], vec![a]),
        &["a"],
    )
}

fn s03(ids: &mut Ids) -> Statement {
    set_operation(ids, SetKind::Union, false)
}

fn s04(ids: &mut Ids) -> Statement {
    set_operation(ids, SetKind::Intersect, true)
}

fn s05(ids: &mut Ids) -> Statement {
    set_operation(ids, SetKind::Except, false)
}

fn s06(ids: &mut Ids) -> Statement {
    let d2 = Plan::Scan(scan(ids, session("d2", &[("m", int())]), &[0]));
    let keep = d2.shows()[0].keep();
    query(d2.project(vec![keep]), &["m"])
}

fn base(ids: &mut Ids) -> Plan {
    Plan::Scan(scan(
        ids,
        session("base", &[("id", int()), ("g", text()), ("v", double())]),
        &[0, 1, 2],
    ))
}

fn window(
    column: repark_plan_logical::Column,
    function: WindowFunction,
    partition: Vec<Expr>,
    order: Vec<repark_plan_logical::SortKey>,
    start: FrameBound,
    end: FrameBound,
) -> WindowDef {
    WindowDef {
        column,
        call: WindowCall {
            function,
            partition,
            order,
            frame: Frame {
                unit: FrameUnit::Rows,
                start,
                end,
            },
        },
    }
}

fn s07(ids: &mut Ids) -> Statement {
    let input = base(ids);
    let (id, g, v) = (
        input.produced()[0].id,
        input.produced()[1].id,
        input.produced()[2].id,
    );
    let s = ids.column("s", double(), true);
    let sum = aggregate("sum", vec![seen(&input, v)], double(), true);
    let function = window(
        s,
        WindowFunction::Aggregate(Box::new(sum)),
        vec![seen(&input, g)],
        Vec::new(),
        FrameBound::UnboundedPreceding,
        FrameBound::UnboundedFollowing,
    );
    let s_id = function.column.id;
    let windowed = input.window(vec![function]);
    let items = vec![
        shown_in(&windowed, id).keep(),
        shown_in(&windowed, s_id).keep(),
    ];
    query(windowed.project(items), &["id", "s"])
}

fn t_table() -> repark_plan_logical::TableRef {
    session(
        "t",
        &[
            ("id", int()),
            ("v", double()),
            ("a", int()),
            ("b", int()),
            ("c0", int()),
            ("c", int()),
            ("name", text()),
        ],
    )
}

fn s08(ids: &mut Ids) -> Statement {
    let input = Plan::Scan(scan(ids, t_table(), &[0, 1]));
    let (id, v) = (input.produced()[0].id, input.produced()[1].id);
    let w = ids.column("w", double(), true);
    let average = aggregate("avg", vec![seen(&input, v)], double(), true);
    let order = vec![seen(&input, id).sort(true, true)];
    let function = window(
        w,
        WindowFunction::Aggregate(Box::new(average)),
        Vec::new(),
        order,
        FrameBound::Preceding(lit_int(10)),
        FrameBound::CurrentRow,
    );
    let w_id = function.column.id;
    let windowed = input.window(vec![function]);
    let keep = shown_in(&windowed, w_id).keep();
    query(windowed.project(vec![keep]), &["w"])
}

fn exists(plan: Plan, correlation: Vec<repark_plan_logical::ColumnId>) -> Expr {
    Expr::Subquery(Subquery {
        kind: SubqueryKind::Exists,
        plan: Box::new(plan),
        correlation,
        data_type: boolean(),
        nullable: false,
    })
}

fn s09(ids: &mut Ids) -> Statement {
    let outer = Plan::Scan(scan(ids, t_table(), &[0, 2]));
    let (id, a) = (outer.produced()[0].id, outer.produced()[1].id);
    let inner = Plan::Scan(scan(ids, t_table(), &[3]));
    let b = inner.produced()[0].id;
    let condition = compare("=", seen(&inner, b), shown_in(&outer, a).outer(1));
    let one = ids.column("1", int(), false);
    let subquery = inner
        .filter(condition)
        .project(vec![one.define(lit_int(1))]);
    let filtered = outer.filter(exists(subquery, vec![a]));
    let keep = shown_in(&filtered, id).keep();
    query(filtered.project(vec![keep]), &["id"])
}

fn s10(ids: &mut Ids) -> Statement {
    let outer = Plan::Scan(scan(ids, t_table(), &[0, 2]));
    let (id, a) = (outer.produced()[0].id, outer.produced()[1].id);
    let inner = Plan::Scan(scan(ids, t_table(), &[3]));
    let value = seen(&outer, a);
    let condition = Expr::Subquery(Subquery {
        kind: SubqueryKind::In {
            values: vec![value],
        },
        plan: Box::new(inner),
        correlation: Vec::new(),
        data_type: boolean(),
        nullable: false,
    });
    let filtered = outer.filter(condition);
    let keep = shown_in(&filtered, id).keep();
    query(filtered.project(vec![keep]), &["id"])
}

fn s11(ids: &mut Ids) -> Statement {
    let emp = Plan::Scan(scan(
        ids,
        session("emp", &[("id", int()), ("sal", int()), ("dept_id", int())]),
        &[0],
    ));
    let id = emp.produced()[0].id;
    let dept = Plan::Scan(scan(
        ids,
        session("dept", &[("dept_id", int()), ("budget", long())]),
        &[1],
    ));
    let budget = dept.produced()[0].id;
    let max = aggregate("max", vec![seen(&dept, budget)], long(), true);
    let column = ids.column("max(budget)", long(), true);
    let inner = dept.aggregate(
        Vec::new(),
        Grouping::Plain,
        vec![AggregateDef { column, call: max }],
    );
    let scalar = Expr::Subquery(Subquery {
        kind: SubqueryKind::Scalar,
        plan: Box::new(inner),
        correlation: Vec::new(),
        data_type: long(),
        nullable: true,
    });
    let mb = ids.column("mb", long(), true);
    let keep = shown_in(&emp, id).keep();
    query(emp.project(vec![keep, mb.define(scalar)]), &["id", "mb"])
}

fn count(ids: &mut Ids) -> AggregateDef {
    let column = ids.column("n", long(), false);
    AggregateDef {
        column,
        call: aggregate("count", vec![lit_int(1)], long(), false),
    }
}

fn s12(ids: &mut Ids) -> Statement {
    let input = Plan::Scan(scan(ids, session("sql_a", &[("k", int())]), &[0]));
    let keep = input.shows()[0].keep();
    let n = count(ids);
    let n_id = n.column.id;
    let grouped = input.aggregate(vec![keep], Grouping::Plain, vec![n]);
    let condition = compare(">", seen(&grouped, n_id), implicit(lit_int(1), long()));
    query(grouped.filter(condition), &["k", "n"])
}

fn s13(ids: &mut Ids) -> Statement {
    let input = Plan::Scan(scan(ids, session("q", &[("x", text())]), &[0]));
    let keep = input.shows()[0].keep();
    let n = count(ids);
    let n_id = n.column.id;
    let gid = ids.column("spark_grouping_id", long(), false);
    let grouped = input.aggregate(
        vec![keep],
        Grouping::Sets {
            sets: vec![vec![0], Vec::new()],
            id: gid,
        },
        vec![n],
    );
    let x = grouped.shows()[0].keep();
    let n_keep = shown_in(&grouped, n_id).keep();
    query(grouped.project(vec![x, n_keep]), &["x", "n"])
}

fn s14(ids: &mut Ids) -> Statement {
    let input = Plan::Scan(scan(
        ids,
        session(
            "explode_cells",
            &[("id", int()), ("arr", DataType::array(int(), false))],
        ),
        &[0, 1],
    ));
    let (id, arr) = (input.produced()[0].id, input.produced()[1].id);
    let explode = generator(
        Origin::Builtin,
        "explode",
        &[DataType::array(int(), false)],
        &[("col", int(), false)],
    );
    let x = ids.column("x", int(), false);
    let x_id = x.id;
    let generated = input.generate(
        repark_plan_logical::Call {
            signature: explode,
            arguments: vec![seen_static(arr, DataType::array(int(), false))],
        },
        false,
        vec![x],
    );
    let items = vec![
        shown_in(&generated, id).keep(),
        shown_in(&generated, x_id).keep(),
    ];
    query(generated.project(items), &["id", "x"])
}

fn seen_static(id: repark_plan_logical::ColumnId, data_type: DataType) -> Expr {
    Expr::Column(repark_plan_logical::Reference {
        id,
        data_type,
        nullable: false,
    })
}

fn s15(ids: &mut Ids) -> Statement {
    let decimal = DataType::decimal(2, 1).unwrap();
    let id = ids.column("id", int(), false);
    let c = ids.column("c", decimal.clone(), false);
    let value = match &decimal {
        DataType::Decimal(d) => Scalar::Decimal(DecimalValue::new(17, *d).unwrap()),
        _ => Scalar::Null(decimal.clone()),
    };
    let values = Plan::values(vec![id, c], vec![vec![lit_int(9), Expr::Literal(value)]]);
    query(values, &["id", "c"])
}

fn s16(ids: &mut Ids) -> Statement {
    let mut table = iceberg(&["bs", "ns", "t_version"], &[("id", int()), ("v", text())]);
    table.selector = Selector::Version("b0".to_string());
    query(Plan::Scan(scan(ids, table, &[0, 1])), &["id", "v"])
}

fn s17(ids: &mut Ids) -> Statement {
    let a = Plan::Scan(scan(ids, session("sql_a", &[("k", int())]), &[0]));
    let b = Plan::Scan(scan(
        ids,
        session("sql_b", &[("k", int()), ("v", text())]),
        &[0, 1],
    ));
    let (ak, bk, bv) = (a.produced()[0].id, b.produced()[0].id, b.produced()[1].id);
    let condition = compare("=", seen(&a, ak), seen(&b, bk));
    let joined = a.join(b, JoinKind::Inner, Some(condition));
    let items = vec![shown_in(&joined, ak).keep(), shown_in(&joined, bv).keep()];
    query(joined.project(items), &["k", "v"])
}

fn s18(ids: &mut Ids) -> Statement {
    let array_type = DataType::array(int(), false);
    let array = call(
        "array",
        vec![lit_int(1), lit_int(2), lit_int(3)],
        array_type.clone(),
        false,
    );
    let x = ids.column("x", int(), false);
    let variable = Expr::Variable(repark_plan_logical::Reference {
        id: x.id,
        data_type: int(),
        nullable: false,
    });
    let body = compare(">", variable, lit_int(1));
    let lambda = Expr::Lambda(Lambda {
        parameters: vec![x],
        body: Box::new(body),
    });
    let filter = call("filter", vec![array, lambda], array_type.clone(), false);
    let r = ids.column("r", array_type, false);
    query(Plan::one_row().project(vec![r.define(filter)]), &["r"])
}

fn s20(ids: &mut Ids) -> Statement {
    let table = iceberg(
        &["mem", "ns", "conf_partial"],
        &[("id", int()), ("v", text())],
    );
    query(
        Plan::Scan(scan(ids, table, &[0, 1])).limit(0, Some(0)),
        &["id", "v"],
    )
}

fn s21(ids: &mut Ids) -> Statement {
    let nums = Plan::Scan(scan(ids, session("nums", &[("id", long())]), &[0]));
    let id = nums.produced()[0].id;
    let plus = call(
        "+",
        vec![seen(&nums, id), implicit(lit_int(1), long())],
        long(),
        false,
    );
    let fields = DataType::Struct(vec![
        repark_types::Field::new("a", long(), false),
        repark_types::Field::new("b", long(), false),
    ]);
    let named = call(
        "named_struct",
        vec![lit_text("a"), seen(&nums, id), lit_text("b"), plus],
        fields.clone(),
        false,
    );
    let s = ids.column("s", fields, false);
    let s_id = s.id;
    let inner = nums.project(vec![s.define(named)]);
    let a = seen(&inner, s_id).get_field(0).unwrap();
    let column = ids.column("a", long(), false);
    query(inner.project(vec![column.define(a)]), &["a"])
}

fn s22(ids: &mut Ids) -> Statement {
    let input = Plan::Scan(scan(
        ids,
        session("v_ok", &[("k", int()), ("v", int())]),
        &[0, 1],
    ));
    let (k, v) = (input.produced()[0].id, input.produced()[1].id);
    let mut sum = aggregate("sum", vec![seen(&input, v)], long(), true);
    sum.filter = Some(compare(">", seen(&input, k), lit_int(0)));
    let s = ids.column("s", long(), true);
    query(
        input.aggregate(
            Vec::new(),
            Grouping::Plain,
            vec![AggregateDef {
                column: s,
                call: sum,
            }],
        ),
        &["s"],
    )
}

fn rw_physical(ids: &mut Ids, fields: &[u32]) -> Plan {
    Plan::Scan(scan(
        ids,
        session(
            "rw_physical",
            &[("a", boolean()), ("x", int()), ("y", int()), ("s", text())],
        ),
        fields,
    ))
}

fn s23(ids: &mut Ids) -> Statement {
    let input = rw_physical(ids, &[0, 1, 2]);
    let (a, x, y) = (
        input.produced()[0].id,
        input.produced()[1].id,
        input.produced()[2].id,
    );
    let case = Expr::Case(Case {
        branches: vec![When {
            condition: seen(&input, a),
            value: seen(&input, x),
        }],
        otherwise: Some(Box::new(seen(&input, y))),
        data_type: int(),
        nullable: false,
    });
    let v = ids.column("v", int(), false);
    query(input.project(vec![v.define(case)]), &["v"])
}

fn s24(ids: &mut Ids) -> Statement {
    let input = Plan::Scan(scan(ids, t_table(), &[0, 4, 5]));
    let (id, c0, c) = (
        input.produced()[0].id,
        input.produced()[1].id,
        input.produced()[2].id,
    );
    let between = call(
        "between",
        vec![seen(&input, c0), seen(&input, c), seen(&input, c)],
        boolean(),
        false,
    );
    let filtered = input.filter(between);
    let keep = shown_in(&filtered, id).keep();
    query(filtered.project(vec![keep]), &["id"])
}

fn s25(ids: &mut Ids) -> Statement {
    let input = rw_physical(ids, &[3]);
    let s = input.produced()[0].id;
    let like = call(
        "like",
        vec![seen(&input, s), lit_text("a%")],
        boolean(),
        false,
    );
    let v = ids.column("v", boolean(), false);
    query(input.project(vec![v.define(not(like))]), &["v"])
}

fn emp(ids: &mut Ids) -> Plan {
    Plan::Scan(scan(
        ids,
        session("emp", &[("id", int()), ("sal", int()), ("dept_id", int())]),
        &[0, 1, 2],
    ))
}

fn s26(ids: &mut Ids) -> Statement {
    let outer = emp(ids);
    let sal = outer.produced()[1].id;
    let doubled = call(
        "*",
        vec![shown_in(&outer, sal).outer(1), lit_int(2)],
        int(),
        false,
    );
    let dbl = ids.column("dbl", int(), false);
    let inner = Plan::one_row().project(vec![dbl.define(doubled)]);
    query(
        outer.dependent_join(inner, DependentKind::Inner, None, vec![sal]),
        &["id", "sal", "dept_id", "dbl"],
    )
}

fn s27(ids: &mut Ids) -> Statement {
    let input = emp(ids);
    let fields = DataType::Struct(vec![
        repark_types::Field::new("id", int(), false),
        repark_types::Field::new("sal", int(), false),
        repark_types::Field::new("dept_id", int(), false),
    ]);
    let mut arguments = Vec::new();
    for (index, name) in ["id", "sal", "dept_id"].iter().enumerate() {
        arguments.push(lit_text(name));
        arguments.push(seen(&input, input.produced()[index].id));
    }
    let named = call("named_struct", arguments, fields.clone(), false);
    let c = ids.column("c", fields.clone(), false);
    let c_id = c.id;
    let outer = input.project(vec![c.define(named)]);
    let udtf = generator(
        Origin::Session(1),
        "count_udtf",
        &[fields],
        &[("n", int(), true)],
    );
    let n = ids.column("n", int(), true);
    let n_id = n.id;
    let inner = Plan::one_row().generate(
        repark_plan_logical::Call {
            signature: udtf,
            arguments: vec![shown_in(&outer, c_id).outer(1)],
        },
        false,
        vec![n],
    );
    let joined = outer.dependent_join(inner, DependentKind::Inner, None, vec![c_id]);
    let keep = shown_in(&joined, n_id).keep();
    query(joined.project(vec![keep]), &["n"])
}

fn s29(ids: &mut Ids) -> Statement {
    let range = generator(
        Origin::Builtin,
        "range",
        &[int(), int()],
        &[("id", long(), false)],
    );
    let id = ids.column("id", long(), false);
    let id_id = id.id;
    let generated = Plan::one_row().generate(
        repark_plan_logical::Call {
            signature: range,
            arguments: vec![lit_int(1), lit_int(4)],
        },
        false,
        vec![id],
    );
    let negative = call("negative", vec![seen(&generated, id_id)], long(), false);
    let and = call("&", vec![negative, seen(&generated, id_id)], long(), false);
    let v = ids.column("v", long(), false);
    let keep = shown_in(&generated, id_id).keep();
    query(generated.project(vec![keep, v.define(and)]), &["id", "v"])
}

fn s30(ids: &mut Ids) -> Statement {
    let input = Plan::Scan(scan(ids, t_table(), &[6]));
    let name = input.produced()[0].id;
    let collated = DataType::String(Collation::from_name("UNICODE_CI").unwrap());
    let key = call(
        "collate",
        vec![seen(&input, name), lit_text("UNICODE_CI")],
        collated,
        false,
    );
    query(input.sort(vec![key.sort(true, true)]), &["name"])
}

#[expect(clippy::too_many_lines, reason = "one row per golden statement")]
pub fn cases() -> Vec<(&'static str, &'static str, &'static str, Build)> {
    vec![
        (
            "01",
            "join-left-on",
            "SELECT * FROM l LEFT JOIN r ON l.id = r.k",
            s01,
        ),
        (
            "02",
            "join-using",
            "SELECT lid, rid FROM lv_l l JOIN lv_r r USING (k)",
            s02,
        ),
        (
            "03",
            "union-all",
            "SELECT a FROM l UNION ALL SELECT a FROM r",
            s03,
        ),
        (
            "04",
            "intersect",
            "SELECT a FROM l INTERSECT SELECT a FROM r",
            s04,
        ),
        (
            "05",
            "except-all",
            "SELECT a FROM l EXCEPT ALL SELECT a FROM r",
            s05,
        ),
        (
            "06",
            "cte",
            "WITH c AS (SELECT m FROM d2) SELECT m FROM c",
            s06,
        ),
        (
            "07",
            "window-partition",
            "SELECT id, sum(v) OVER (PARTITION BY g) AS s FROM base",
            s07,
        ),
        (
            "08",
            "window-rows-frame",
            "SELECT avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS w FROM t",
            s08,
        ),
        (
            "09",
            "exists-correlated",
            "SELECT id FROM t o WHERE EXISTS (SELECT 1 FROM t i WHERE i.b = o.a)",
            s09,
        ),
        (
            "10",
            "in-subquery",
            "SELECT id FROM t WHERE a IN (SELECT b FROM t)",
            s10,
        ),
        (
            "11",
            "scalar-subquery",
            "SELECT id, (SELECT max(budget) FROM dept) mb FROM emp",
            s11,
        ),
        (
            "12",
            "group-having",
            "SELECT k,count(*) AS n FROM sql_a GROUP BY k HAVING n>1",
            s12,
        ),
        (
            "13",
            "group-cube",
            "SELECT x, count(*) AS n FROM q GROUP BY CUBE(x)",
            s13,
        ),
        (
            "14",
            "lateral-view",
            "SELECT id, x FROM explode_cells LATERAL VIEW explode(arr) g AS x",
            s14,
        ),
        (
            "15",
            "inline-values",
            "SELECT * FROM VALUES (9, 1.7) AS v(id, c)",
            s15,
        ),
        (
            "16",
            "time-travel-version",
            "SELECT * FROM bs.ns.t_version VERSION AS OF 'b0'",
            s16,
        ),
        (
            "17",
            "hint-broadcast",
            "SELECT /*+ BROADCAST(b) */ a.k,b.v FROM sql_a a JOIN sql_b b ON a.k=b.k",
            s17,
        ),
        (
            "18",
            "lambda-filter",
            "SELECT filter(array(1,2,3), x -> x > 1) AS r",
            s18,
        ),
        (
            "20",
            "limit-zero",
            "SELECT * FROM mem.ns.conf_partial LIMIT 0",
            s20,
        ),
        (
            "21",
            "struct-field-path",
            "SELECT t.s.a FROM (SELECT named_struct('a', id, 'b', id + 1) AS s FROM nums) t",
            s21,
        ),
        (
            "22",
            "aggregate-filter",
            "SELECT sum(v) FILTER (WHERE k > 0) AS s FROM v_ok",
            s22,
        ),
        (
            "23",
            "case-when",
            "SELECT CASE WHEN a THEN x ELSE y END AS v FROM rw_physical",
            s23,
        ),
        (
            "24",
            "between",
            "SELECT id FROM t WHERE c0 BETWEEN c AND c",
            s24,
        ),
        (
            "25",
            "not-like",
            "SELECT NOT (s LIKE 'a%') AS v FROM rw_physical",
            s25,
        ),
        (
            "26",
            "lateral-subquery",
            "SELECT * FROM emp e, LATERAL (SELECT e.sal * 2 AS dbl) t",
            s26,
        ),
        (
            "27",
            "table-argument",
            "SELECT * FROM count_udtf(TABLE(emp))",
            s27,
        ),
        (
            "29",
            "range-bitwise",
            "SELECT id,(-id) & id AS v FROM range(1,4)",
            s29,
        ),
        (
            "30",
            "order-collate",
            "SELECT name FROM t ORDER BY name COLLATE UNICODE_CI",
            s30,
        ),
    ]
}
