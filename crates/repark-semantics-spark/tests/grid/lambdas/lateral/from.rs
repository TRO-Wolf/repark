use repark_plan_logical::{Expr, Plan};

use super::{dependent_shape, top};
use crate::lambdas::table;
use crate::support::{bind, every_function, is_not_yet};

const NESTED: &str = "a LATERAL subquery with an outer reference in a nested LATERAL join";
const SIDE: &str =
    "a LATERAL subquery with an outer reference on the inner side of an outer, semi or anti join";
const KIND: &str = "a LATERAL subquery with an outer reference in a right or full join";
const CALL: &str =
    "a LATERAL subquery with an outer reference in a table function or VALUES in its FROM";
const ONLY: &str = "a LATERAL subquery with a join condition that reads only the outer row";

fn outer_depths(plan: &Plan, out: &mut Vec<u32>) {
    let mut open: Vec<&Expr> = plan.expressions();
    while let Some(expr) = open.pop() {
        if let Expr::Outer(found) = expr {
            out.push(found.depth);
        }
        open.extend(expr.children());
    }
    for input in plan.inputs() {
        outer_depths(input, out);
    }
}

fn inside(text: &str, shape: fn(&Plan) -> Option<String>) -> String {
    let bound = bind(&table(), text, false, &every_function()).unwrap();
    let Plan::DependentJoin(node) = top(&bound) else {
        return "another plan".to_string();
    };
    let mut open = vec![node.inner.as_ref()];
    while let Some(next) = open.pop() {
        if let Some(found) = shape(next) {
            return found;
        }
        open.extend(next.inputs());
    }
    "none".to_string()
}

fn nested(plan: &Plan) -> Option<String> {
    let Plan::DependentJoin(node) = plan else {
        return None;
    };
    let (mut outer, mut inner) = (Vec::new(), Vec::new());
    outer_depths(&node.outer, &mut outer);
    outer_depths(&node.inner, &mut inner);
    Some(format!(
        "{:?} lists {} outer side {outer:?} inner side {inner:?}",
        node.kind,
        node.correlation.len()
    ))
}

fn join(plan: &Plan) -> Option<String> {
    let Plan::Join(node) = plan else {
        return None;
    };
    let mut depths = Vec::new();
    let mut open: Vec<&Expr> = node.condition.iter().collect();
    while let Some(expr) = open.pop() {
        if let Expr::Outer(found) = expr {
            depths.push(found.depth);
        }
        open.extend(expr.children());
    }
    Some(format!("{:?} condition reads {depths:?}", node.kind))
}

#[test]
fn a_lateral_subquery_reads_the_outer_row_inside_its_from_one_level_out() {
    let h = "ice.ns.h";
    let left = format!("SELECT x.id, s.* FROM {h} x");
    let derived = format!("(SELECT y.id AS v FROM {h} y WHERE y.id = x.k) d");
    let cases = [
        (
            format!("{left}, LATERAL (SELECT d.v FROM {derived}) s"),
            "Inner [k] none",
        ),
        (
            format!("{left}, LATERAL (SELECT d.v FROM (SELECT y.id + x.k AS v FROM {h} y) d) s"),
            "Inner [k] none",
        ),
        (
            format!("{left}, LATERAL (SELECT e.v FROM (SELECT d.v FROM {derived}) e) s"),
            "Inner [k] none",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT y.id AS v FROM {h} y JOIN {h} z ON y.id = z.k AND z.id = x.k) s"
            ),
            "Inner [k] none",
        ),
        (
            format!("{left}, LATERAL (SELECT y.id AS v FROM {h} y JOIN {h} z ON y.id < x.id) s"),
            "Inner [id] none",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT l.c + r.c AS t FROM (SELECT count(*) AS c FROM {h} y WHERE y.id = x.k) l JOIN (SELECT count(*) AS c FROM {h} z WHERE z.k = x.id) r) s"
            ),
            "Inner [id && k] none",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT u.v FROM (SELECT y.id AS v FROM {h} y WHERE y.id = x.k UNION ALL SELECT z.k FROM {h} z WHERE z.id = x.id) u) s"
            ),
            "Inner [id && k] none",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT y.id AS v FROM {h} y LEFT SEMI JOIN {h} z ON z.k = y.id AND z.id = x.k) s"
            ),
            "Inner [k] none",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT d.v, t.w FROM {derived}, LATERAL (SELECT d.v + 1 AS w) t) s"
            ),
            "Inner [k] none",
        ),
        (
            format!(
                "{left} LEFT JOIN LATERAL (SELECT d.v, t.w FROM {derived} LEFT JOIN LATERAL (SELECT z.id AS w FROM {h} z WHERE z.k = d.v) t) s"
            ),
            "Left [k] none",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT y.id AS v, t.w FROM {h} y JOIN {h} z ON z.id = y.id AND z.k = x.k, LATERAL (SELECT z.id + 1 AS w) t) s"
            ),
            "Inner [k] none",
        ),
    ];
    let mut wrong = Vec::new();
    for (text, wanted) in cases {
        let found = dependent_shape(&text);
        if found != wanted {
            wrong.push(format!("{text}: {found} where {wanted}"));
        }
    }
    let nested_cases = [
        (
            format!(
                "{left}, LATERAL (SELECT d.v, t.w FROM {derived}, LATERAL (SELECT d.v + 1 AS w) t) s"
            ),
            "Inner lists 1 outer side [1] inner side [1]",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT y.id AS v, t.w FROM {h} y JOIN {h} z ON z.id = y.id AND z.k = x.k, LATERAL (SELECT z.id + 1 AS w) t) s"
            ),
            "Inner lists 1 outer side [1] inner side [1]",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT t.w FROM {h} y, LATERAL (SELECT d.w FROM (SELECT z.id AS w FROM {h} z WHERE z.id = y.k) d) t WHERE y.id = x.id) s"
            ),
            "Inner lists 1 outer side [] inner side [1]",
        ),
    ];
    for (text, wanted) in nested_cases {
        let found = inside(&text, nested);
        if found != wanted {
            wrong.push(format!("{text}: {found} where {wanted}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_join_inside_a_lateral_subquery_keeps_the_outer_condition_on_the_join() {
    let h = "ice.ns.h";
    let left = format!("SELECT x.id, s.* FROM {h} x, LATERAL (SELECT y.id AS v FROM {h} y");
    let cases = [
        (
            format!("{left} LEFT JOIN {h} z ON z.id = y.k AND z.id = x.k) s"),
            "Left condition reads [1]",
        ),
        (
            format!("{left} LEFT SEMI JOIN {h} z ON z.k = y.id AND z.id = x.k) s"),
            "Semi condition reads [1]",
        ),
        (
            format!("{left} LEFT ANTI JOIN {h} z ON z.k = y.id AND z.id = x.k) s"),
            "Anti condition reads [1]",
        ),
        (
            format!("{left} JOIN {h} z ON y.id < x.id) s"),
            "Inner condition reads [1]",
        ),
    ];
    let mut wrong = Vec::new();
    for (text, wanted) in cases {
        let found = inside(&text, join);
        if found != wanted {
            wrong.push(format!("{text}: {found} where {wanted}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn refused_joins(h: &str) -> Vec<(String, &'static str)> {
    let j = format!("SELECT * FROM {h} x, LATERAL");
    let derived = format!("(SELECT y.id AS v FROM {h} y WHERE y.id = x.k) d");
    vec![
        (
            format!(
                "{j} (SELECT y.id AS v FROM {h} y LEFT JOIN (SELECT z.id AS w FROM {h} z WHERE z.id = x.k) d ON d.w = y.id) s"
            ),
            SIDE,
        ),
        (
            format!(
                "{j} (SELECT sum(l.v) AS t FROM (SELECT y.id AS v FROM {h} y WHERE y.id <= x.id) l LEFT SEMI JOIN (SELECT z.k AS w FROM {h} z WHERE z.id > x.k) r ON l.v = r.w) s"
            ),
            SIDE,
        ),
        (
            format!("{j} (SELECT y.id AS v FROM {h} y LEFT ANTI JOIN {derived} ON d.v = y.id) s"),
            SIDE,
        ),
        (
            format!(
                "{j} (SELECT y.id AS v FROM {h} y RIGHT JOIN {h} z ON y.id = z.k AND y.id = x.k) s"
            ),
            KIND,
        ),
        (
            format!(
                "{j} (SELECT y.id AS v FROM {h} y FULL JOIN {h} z ON y.id = z.k AND y.id = x.k) s"
            ),
            KIND,
        ),
        (
            format!("{j} (SELECT d.v FROM {derived} RIGHT JOIN {h} z ON z.id = d.v) s"),
            KIND,
        ),
        (format!("{j} (SELECT e.c FROM explode(x.a) e(c)) s"), CALL),
        (format!("{j} (SELECT d.c FROM (VALUES (x.k)) d(c)) s"), CALL),
        (format!("{j} (SELECT r.id AS c FROM range(x.k) r) s"), CALL),
        (
            format!("{j} (SELECT t.w FROM {h} y, LATERAL (SELECT x.id + y.id AS w) t) s"),
            NESTED,
        ),
        (
            format!("{j} (SELECT e.c FROM {h} y, LATERAL explode(x.a) e(c)) s"),
            NESTED,
        ),
        (
            format!("{j} (SELECT t.w FROM {h} y JOIN LATERAL (SELECT y.id AS w) t ON t.w = x.k) s"),
            NESTED,
        ),
        (
            format!(
                "{j} (SELECT t.w FROM {h} y, LATERAL (SELECT d.w FROM (SELECT z.id AS w FROM {h} z WHERE z.id = x.k) d) t) s"
            ),
            NESTED,
        ),
        (
            format!("{j} (SELECT y.id AS v FROM {h} y JOIN {h} z ON x.id > 3) s"),
            ONLY,
        ),
        (
            format!(
                "{j} (SELECT y.id AS v FROM {h} y JOIN {h} z ON z.id = y.id AND (SELECT max(q.id) FROM {h} q) = x.id) s"
            ),
            ONLY,
        ),
    ]
}

fn refused_clauses(h: &str) -> Vec<(String, &'static str)> {
    let j = format!("SELECT * FROM {h} x, LATERAL");
    let first =
        format!("SELECT * FROM {h} z JOIN {h} w ON z.nosuch = 1 CROSS JOIN (SELECT * FROM {h} x,");
    let derived = format!("(SELECT y.id AS v FROM {h} y WHERE y.id = x.k) d");
    vec![
        (
            format!(
                "{j} (SELECT d.c FROM (SELECT count(*) AS c FROM {h} y GROUP BY y.k + x.k) d) s"
            ),
            "a LATERAL subquery with an outer reference in its GROUP BY",
        ),
        (
            format!(
                "{j} (SELECT d.g FROM (SELECT y.k AS g FROM {h} y GROUP BY y.k HAVING max(y.id) > x.k) d) s"
            ),
            "a LATERAL subquery with an outer reference in its HAVING or ORDER BY",
        ),
        (
            format!(
                "{j} (SELECT d.v FROM (SELECT y.id AS v FROM {h} y ORDER BY y.id + x.k LIMIT 2) d) s"
            ),
            "a LATERAL subquery with an outer reference in its HAVING or ORDER BY",
        ),
        (
            format!("{j} (SELECT d.c FROM (SELECT sum(y.id + x.k) AS c FROM {h} y) d) s"),
            "a LATERAL subquery with an outer reference in an aggregate query",
        ),
        (
            format!(
                "{j} (SELECT d.c FROM (SELECT sum(y.id) OVER (ORDER BY x.k) AS c FROM {h} y) d) s"
            ),
            "a LATERAL subquery with an outer reference in a window function",
        ),
        (
            format!(
                "{j} (SELECT d.v FROM (WITH c AS (SELECT y.id AS v FROM {h} y) SELECT c.v FROM c WHERE c.v = x.k) d) s"
            ),
            "a LATERAL subquery that starts with WITH",
        ),
        (
            format!(
                "SELECT * FROM (SELECT id AS lid, k AS lk FROM {h}) x, LATERAL (SELECT y.k FROM {h} y LEFT JOIN (SELECT z.id FROM {h} z WHERE z.id = lk) d ON d.id = y.id) s"
            ),
            "a LATERAL subquery with an outer reference in its FROM",
        ),
        (
            format!(
                "SELECT * FROM (SELECT id AS lid, k AS lk FROM {h}) x, LATERAL (SELECT y.k FROM {h} y RIGHT JOIN {h} z ON z.id = lk) s"
            ),
            "a LATERAL subquery with an outer reference in its FROM",
        ),
        (
            format!("{first} LATERAL (SELECT d.v FROM {derived}) s) q"),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            format!(
                "{first} LATERAL (SELECT y.id AS v FROM {h} y RIGHT JOIN {derived} ON d.v = y.id) s) q"
            ),
            KIND,
        ),
        (
            format!(
                "{first} LATERAL (SELECT d.c FROM (SELECT count(*) AS c FROM {h} y GROUP BY y.k + x.k) d) s) q"
            ),
            "a LATERAL subquery with an outer reference in its GROUP BY",
        ),
        (
            format!(
                "SELECT w.id FROM {h} w WHERE EXISTS (SELECT 1 FROM {h} x, LATERAL (SELECT y.id FROM {h} y RIGHT JOIN {h} z ON y.id = x.k) s)"
            ),
            KIND,
        ),
        (
            format!(
                "SELECT w.id FROM {h} w WHERE EXISTS (SELECT 1 FROM {h} x, LATERAL (SELECT d.v FROM (SELECT y.id AS v FROM {h} y WHERE y.id = w.k) d) s)"
            ),
            "an outer reference",
        ),
        (
            format!(
                "SELECT x.id, (SELECT max(d.v) FROM (SELECT y.id AS v FROM {h} y WHERE y.id = x.k) d) AS m FROM {h} x"
            ),
            "an outer reference",
        ),
        (
            format!(
                "SELECT x.id FROM {h} x WHERE x.id IN (SELECT y.id FROM {h} y JOIN {h} z ON z.id = x.k)"
            ),
            "an outer reference",
        ),
    ]
}

#[test]
fn a_lateral_subquery_with_an_outer_reference_in_its_from_falls_back_by_the_name_of_its_form() {
    let world = table();
    let lookup = every_function();
    let mut wrong = Vec::new();
    let mut cases = refused_joins("ice.ns.h");
    cases.extend(refused_clauses("ice.ns.h"));
    for (text, wanted) in cases {
        match bind(&world, &text, false, &lookup) {
            Err(error) if is_not_yet(&error) => {
                let construct = error.parameter("construct").unwrap_or_default();
                if construct != wanted {
                    wrong.push(format!("{text}: {construct} where {wanted}"));
                }
            }
            Err(error) if error.condition().name() == wanted => {}
            Err(error) => wrong.push(format!(
                "{text}: {} where {wanted}",
                error.condition().name()
            )),
            Ok(_) => wrong.push(format!("{text}: binds where {wanted}")),
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
