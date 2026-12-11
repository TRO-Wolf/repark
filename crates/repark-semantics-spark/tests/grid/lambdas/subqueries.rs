use repark_plan_logical::{ColumnId, Expr, Plan, Statement, SubqueryKind};

use super::table;
use crate::support::{bind, every_function, is_not_yet};

const FIXTURE: &str = "subqueries.rows.tsv";

#[test]
fn a_subquery_reading_the_outer_row_in_its_from_binds_to_sparks_names_types_and_rows() {
    let wrong = super::checked_in(FIXTURE, &['q'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_subquery_form_spark_refuses_or_the_engine_cannot_bind_gives_sparks_condition_or_its_own_name()
{
    let wrong = super::checked_in(FIXTURE, &['q'], false);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_generator_over_the_outer_row_binds_only_where_its_select_has_no_from() {
    let lookup = every_function();
    let world = table();
    let cells = std::fs::read_to_string(crate::support::fixture(FIXTURE)).unwrap();
    let mut wrong = Vec::new();
    let mut seen = 0;
    for line in cells.lines().filter(|line| line.starts_with("qry.G")) {
        let fields: Vec<&str> = line.split('\t').collect();
        seen += 1;
        let found = match bind(&world, fields[1], false, &lookup) {
            Ok(_) => "binds".to_string(),
            Err(error) => error.parameter("construct").unwrap_or_default().to_string(),
        };
        let wanted = if fields[6] == "rows" {
            "binds"
        } else {
            fields[6]
        };
        if found != wanted {
            wrong.push(format!("{}: {found} where {wanted}", fields[0]));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(seen >= 15, "{seen} generator cells");
}

fn labels(plan: &Plan, nested: bool, out: &mut Vec<(ColumnId, String)>) {
    if let Plan::Scan(scan) = plan {
        let prefix = if nested { "y" } else { "x" };
        out.extend(scan.columns.iter().map(|column| {
            (
                column.column.id,
                format!("{prefix}.{}", column.column.label),
            )
        }));
    }
    for expr in plan.expressions() {
        visit(expr, &mut |found| {
            if let Some(found) = found.subquery_plan() {
                labels(found, true, out);
            }
        });
    }
    if let Plan::DependentJoin(join) = plan {
        labels(&join.outer, nested, out);
        labels(&join.inner, true, out);
        return;
    }
    for input in plan.inputs() {
        labels(input, nested, out);
    }
}

fn visit<'a>(expr: &'a Expr, each: &mut dyn FnMut(&'a Expr)) {
    each(expr);
    for child in expr.children() {
        visit(child, each);
    }
}

fn outers(plan: &Plan, out: &mut Vec<(u32, ColumnId)>) {
    for expr in plan.expressions() {
        visit(expr, &mut |found| {
            if let Expr::Outer(reference) = found {
                out.push((reference.depth, reference.id));
            }
        });
    }
    for input in plan.inputs() {
        outers(input, out);
    }
}

fn subqueries(plan: &Plan, named: &[(ColumnId, String)], out: &mut Vec<String>) {
    for expr in plan.expressions() {
        visit(expr, &mut |found| {
            if let Expr::Subquery(node) = found {
                let name = |id: &ColumnId| {
                    named
                        .iter()
                        .find(|(at, _)| at == id)
                        .map_or_else(|| "?".to_string(), |(_, label)| label.clone())
                };
                let kind = match node.kind {
                    SubqueryKind::Scalar => "scalar",
                    SubqueryKind::Exists => "exists",
                    SubqueryKind::In { .. } => "in",
                    SubqueryKind::Quantified { .. } => "quantified",
                };
                let listed: Vec<String> = node.correlation.iter().map(name).collect();
                let mut read = Vec::new();
                outers(&node.plan, &mut read);
                read.sort_unstable();
                read.dedup();
                let read: Vec<String> = read
                    .iter()
                    .map(|(depth, id)| format!("{}@{depth}", name(id)))
                    .collect();
                out.push(format!(
                    "{kind} [{}] reads {}",
                    listed.join(" "),
                    read.join(" ")
                ));
                subqueries(&node.plan, named, out);
            }
        });
    }
    if let Plan::DependentJoin(join) = plan {
        out.push(format!("lateral [{}]", join.correlation.len()));
    }
    for input in plan.inputs() {
        subqueries(input, named, out);
    }
}

fn correlations(text: &str) -> String {
    let bound = bind(&table(), text, false, &every_function()).unwrap();
    let Statement::Query(query) = &bound else {
        panic!("not a query");
    };
    let mut named = Vec::new();
    labels(&query.input, false, &mut named);
    let mut out = Vec::new();
    subqueries(&query.input, &named, &mut out);
    out.join("; ")
}

#[test]
fn a_subquery_lists_every_outer_column_its_from_reads_at_depth_one() {
    let h = "ice.ns.h";
    let t = "ice.ns.t";
    let side = |op: &str| {
        format!(
            "SELECT y.id AS c FROM {h} y WHERE y.k = x.k {op} SELECT t.k FROM {t} t WHERE t.k = x.id"
        )
    };
    let cases = [
        (
            format!(
                "SELECT x.id, (SELECT sum(c) FROM ({})) FROM {h} x",
                side("UNION ALL")
            ),
            "scalar [x.id x.k] reads x.id@1 x.k@1",
        ),
        (
            format!("SELECT x.id FROM {h} x WHERE EXISTS ({})", side("EXCEPT")),
            "exists [x.id x.k] reads x.id@1 x.k@1",
        ),
        (
            format!(
                "SELECT x.id FROM {h} x WHERE x.k IN (SELECT d.v FROM (SELECT y.id AS v FROM {h} y WHERE y.id >= x.id) d)"
            ),
            "in [x.id] reads x.id@1",
        ),
        (
            format!(
                "SELECT x.id, (SELECT max(d.v) FROM (SELECT y.k + x.id AS v FROM {t} y) d) FROM {h} x"
            ),
            "scalar [x.id] reads x.id@1",
        ),
        (
            format!(
                "SELECT x.id, (SELECT sum(d.v) FROM (SELECT y.id AS v FROM {h} y JOIN {t} t ON y.k = t.k AND y.id = x.id) d) FROM {h} x"
            ),
            "scalar [x.id] reads x.id@1",
        ),
        (
            format!(
                "SELECT x.id, (SELECT max(d.c) FROM (SELECT (SELECT count(*) FROM {t} t WHERE t.k = y.k) AS c FROM {h} y WHERE y.id = x.id) d) FROM {h} x"
            ),
            "scalar [x.id] reads x.id@1; scalar [y.k] reads y.k@1",
        ),
        (
            format!(
                "SELECT x.id, s.c FROM {h} x, LATERAL (SELECT (SELECT count(*) FROM (SELECT t.k FROM {t} t WHERE t.k = y.k) d) AS c FROM {h} y WHERE y.id = x.id) s"
            ),
            "lateral [1]; scalar [y.k] reads y.k@1",
        ),
        (
            format!(
                "SELECT x.id FROM {h} x WHERE EXISTS (SELECT 1 FROM (SELECT y.id FROM {h} y WHERE y.k = x.k AND y.id IN (SELECT t.k FROM {t} t WHERE t.k = y.id)) d)"
            ),
            "exists [x.k] reads x.k@1; in [y.id] reads y.id@1",
        ),
    ];
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(text, wanted)| {
            let found = correlations(text);
            (found != *wanted).then(|| format!("{text}: {found} where {wanted}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn position_cases(h: &str, t: &str) -> Vec<(String, String)> {
    let named =
        |what: &str| format!("a scalar, EXISTS or IN subquery with an outer reference {what}");
    let aggregate = named("in an aggregate query");
    let from = named("in its FROM");
    let grouped = named("in its GROUP BY");
    let ordered = named("in its HAVING or ORDER BY");
    let outside = "a scalar, EXISTS or IN subquery with an outer reference outside a WHERE or an ungrouped select list".to_string();
    let joined = "a scalar, EXISTS or IN subquery in a join condition with an outer reference outside its WHERE".to_string();
    let map = named("of a map type");
    vec![
        (
            format!("SELECT x.id, (SELECT sum(x.id) FROM {t} t) FROM {h} x"),
            aggregate.clone(),
        ),
        (
            format!(
                "SELECT x.id, (SELECT sum(d) FROM (SELECT sum(t0.k) + x.id AS d FROM {t} t0)) FROM {h} x"
            ),
            aggregate.clone(),
        ),
        (
            format!("SELECT x.id FROM {h} x WHERE EXISTS (SELECT max(y.id) + x.k FROM {h} y)"),
            aggregate,
        ),
        (
            format!(
                "SELECT x.id, (SELECT count(*) FROM {h} y WHERE y.k = x.k GROUP BY x.k) FROM {h} x"
            ),
            grouped,
        ),
        (
            format!(
                "SELECT x.id, (SELECT y.id FROM {h} y ORDER BY y.id + x.id LIMIT 1) FROM {h} x"
            ),
            ordered.clone(),
        ),
        (
            format!(
                "SELECT x.id, (SELECT count(*) FROM {h} y GROUP BY y.k HAVING y.k = x.k) FROM {h} x"
            ),
            ordered,
        ),
        (
            format!(
                "SELECT x.id, (SELECT count(*) FROM {h} y LEFT JOIN (SELECT t.k FROM {t} t WHERE t.k = x.k) d ON y.k = d.k) FROM {h} x"
            ),
            from.clone(),
        ),
        (
            format!(
                "SELECT x.id FROM {h} x WHERE EXISTS (SELECT 1 FROM {h} y RIGHT JOIN {t} t ON y.k = t.k AND y.id = x.id)"
            ),
            from.clone(),
        ),
        (
            format!(
                "SELECT x.id, (SELECT count(*) FROM (SELECT t.k FROM {t} t WHERE t.k = x.k) d RIGHT JOIN {h} y ON y.k = d.k) FROM {h} x"
            ),
            from,
        ),
        (
            format!(
                "SELECT x.k FROM {h} x GROUP BY x.k HAVING (SELECT count(*) FROM {h} y WHERE y.k = x.k) > 0"
            ),
            outside.clone(),
        ),
        (
            format!(
                "SELECT x.k, (SELECT count(*) FROM {h} y WHERE y.k = x.k) AS c FROM {h} x GROUP BY x.k"
            ),
            outside,
        ),
        (
            format!(
                "SELECT x.id, t.k FROM {h} x JOIN {t} t ON EXISTS (SELECT 1 FROM (SELECT y.id FROM {h} y WHERE y.id = x.k AND y.k = t.k) d)"
            ),
            joined,
        ),
        (
            format!(
                "SELECT x.id, (SELECT count(*) FROM (SELECT y.id FROM {h} y WHERE size(x.m) > y.id) d) FROM {h} x"
            ),
            map,
        ),
    ]
}

fn nested_and_earlier_cases(h: &str, t: &str) -> Vec<(String, String)> {
    let star = "CANNOT_RESOLVE_STAR_EXPAND".to_string();
    vec![
        (
            format!(
                "SELECT x.id, (SELECT max(y.id) FROM {h} y WHERE EXISTS (SELECT 1 FROM {t} t WHERE t.k = x.k)) FROM {h} x"
            ),
            "an outer reference".to_string(),
        ),
        (
            format!("SELECT x.id FROM {h} x WHERE EXISTS (SELECT x.* FROM {t} t)"),
            star,
        ),
        (
            format!(
                "SELECT x.nosuch, (SELECT count(*) FROM (SELECT y.id FROM {h} y WHERE size(x.m) > y.id) d) FROM {h} x"
            ),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION".to_string(),
        ),
        (
            format!(
                "SELECT x.id FROM {h} x WHERE x.nosuch = 1 AND EXISTS (SELECT 1 FROM {h} y LEFT JOIN (SELECT t.k FROM {t} t WHERE t.k = x.k) d ON y.k = d.k)"
            ),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION".to_string(),
        ),
    ]
}

#[test]
fn a_subquery_the_engine_cannot_bind_falls_back_by_the_name_of_its_position() {
    let h = "ice.ns.h";
    let t = "ice.ns.t";
    let mut cases = position_cases(h, t);
    cases.extend(nested_and_earlier_cases(h, t));
    let world = table();
    let lookup = every_function();
    let mut wrong = Vec::new();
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
