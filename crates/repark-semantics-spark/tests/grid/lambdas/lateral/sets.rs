use repark_plan_logical::{ColumnId, Expr, Limit, Plan, ProjectItem, Sort};

fn outer_reads(plan: &Plan, out: &mut Vec<ColumnId>) {
    let mut open: Vec<&Expr> = plan.expressions();
    while let Some(expr) = open.pop() {
        if let Expr::Outer(found) = expr {
            out.push(found.id);
        }
        open.extend(expr.children());
    }
    for input in plan.inputs() {
        outer_reads(input, out);
    }
}

pub(super) fn set_shape(plan: &Plan, named: &[(ColumnId, String)]) -> String {
    let mut node = plan;
    while let Plan::Sort(Sort { input, .. }) | Plan::Limit(Limit { input, .. }) = node {
        node = input;
    }
    let Plan::SetOperation(set) = node else {
        return String::new();
    };
    let sides: Vec<String> = set
        .inputs
        .iter()
        .map(|input| {
            let mut ids = Vec::new();
            outer_reads(input, &mut ids);
            ids.sort_unstable();
            ids.dedup();
            let read: Vec<&str> = ids
                .iter()
                .map(|id| named.iter().find(|(at, _)| at == id).map_or("?", |(_, label)| label))
                .collect();
            let cast = matches!(input, Plan::Project(project) if project.items.iter().any(|item| {
                matches!(item, ProjectItem::Define(definition) if matches!(definition.value, Expr::Cast(_)))
            }));
            format!("[{}]{}", read.join(" && "), if cast { " cast" } else { "" })
        })
        .collect();
    let distinct = if set.distinct { "distinct" } else { "all" };
    format!(" | {:?} {distinct} {}", set.kind, sides.join(" "))
}

pub(super) fn set_cases(table: &str) -> Vec<(String, &'static str)> {
    let left = format!("SELECT x.id, s.v FROM {table} x");
    let derived = format!("SELECT s.* FROM (SELECT id, k FROM {table}) x");
    let one = format!("SELECT y.id AS v FROM {table} y");
    let two = format!("SELECT z.id FROM {table} z");
    vec![
        (
            format!("{left}, LATERAL ({one} WHERE y.k = x.k UNION ALL {two} WHERE z.id = x.id) s"),
            "Inner [id && k] none | Union all [k] [id]",
        ),
        (
            format!("{left}, LATERAL ({one} WHERE y.id > 3 UNION ALL {two} WHERE z.k = x.k) s"),
            "Inner [k] none | Union all [] [k]",
        ),
        (
            format!("{left}, LATERAL ({one} WHERE y.k = x.k UNION {two} WHERE z.id = x.id) s"),
            "Inner [id && k] none | Union distinct [k] [id]",
        ),
        (
            format!("{left}, LATERAL ({one} WHERE y.k = x.k INTERSECT {two}) s"),
            "Inner [k] none | Intersect distinct [k] []",
        ),
        (
            format!("{left}, LATERAL ({one} INTERSECT ALL {two} WHERE z.id = x.k) s"),
            "Inner [k] none | Intersect all [] [k]",
        ),
        (
            format!("{left}, LATERAL ({one} WHERE y.k = x.k EXCEPT {two}) s"),
            "Inner [k] none | Except distinct [k] []",
        ),
        (
            format!("{left}, LATERAL ({one} EXCEPT ALL {two} WHERE z.id = x.k) s"),
            "Inner [k] none | Except all [] [k]",
        ),
        (
            format!(
                "{left}, LATERAL ({one} WHERE y.id = x.id UNION ALL SELECT x.k + 10000000000) s"
            ),
            "Inner [id && k] none | Union all [id] cast [k]",
        ),
        (
            format!(
                "{left}, LATERAL (SELECT x.k + 10000000000 AS v UNION ALL {one} WHERE y.id = x.id) s"
            ),
            "Inner [id && k] none | Union all [k] [id] cast",
        ),
        (
            format!(
                "{left} LEFT JOIN LATERAL ({one} WHERE y.k = x.k UNION ALL SELECT 9) s ON true"
            ),
            "Left [k] left false right false outer false | Union all [k] []",
        ),
        (
            format!(
                "{left}, LATERAL ((SELECT x.k AS v UNION ALL SELECT 1) INTERSECT SELECT y.k FROM {table} y WHERE y.id >= x.id) s"
            ),
            "Inner [id && k] none | Intersect distinct [k] [id]",
        ),
        (
            format!(
                "{left}, LATERAL ({one} WHERE y.id > x.id UNION ALL {two} WHERE z.k < x.id ORDER BY v LIMIT 2) s"
            ),
            "Inner [id] none | Union all [id] [id]",
        ),
        (
            format!("{left}, LATERAL ({one} UNION ALL {two} UNION ALL SELECT x.k + 1) s"),
            "Inner [k] none | Union all [] [k]",
        ),
        (
            format!("{derived}, LATERAL (SELECT x.*) s"),
            "Inner [id && k] none",
        ),
        (
            format!("{derived}, LATERAL (SELECT x.* FROM {table} y WHERE y.id = 1) s"),
            "Inner [id && k] none",
        ),
        (
            format!(
                "{derived}, LATERAL (SELECT x.* UNION ALL SELECT y.id, y.k FROM {table} y WHERE y.id = x.k) s"
            ),
            "Inner [id && k] none | Union all [id && k] [k]",
        ),
    ]
}
