use super::super::*;
use super::common::*;

use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::logical_expr::{Expr, LogicalPlan};

#[derive(Debug, Default)]
struct CountsTheSource {
    seen: AtomicUsize,
    refuse_computed: bool,
}

impl datafusion::optimizer::AnalyzerRule for CountsTheSource {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _: &datafusion::config::ConfigOptions,
    ) -> datafusion::common::Result<LogicalPlan> {
        let LogicalPlan::Projection(projection) = &plan else {
            return Ok(plan);
        };
        let mut input = projection.input.as_ref();
        while let LogicalPlan::Filter(filter) = input {
            input = filter.input.as_ref();
        }
        if !matches!(input, LogicalPlan::TableScan(scan) if scan.table_name.table() == "later") {
            return Ok(plan);
        }
        self.seen.fetch_add(1, Ordering::SeqCst);
        let computed = |item: &Expr| !matches!(item, Expr::Alias(_) | Expr::Column(_));
        if self.refuse_computed && projection.expr.iter().any(computed) {
            return datafusion::common::plan_err!("a computed source");
        }
        Ok(plan)
    }

    fn name(&self) -> &'static str {
        "counts_the_source"
    }
}

enum Outcome {
    Rows([&'static str; 3]),
    Refused(&'static str),
}

const SOURCES: [(&str, &str, usize, Outcome); 4] = [
    (
        "SELECT id, upper(name) FROM {from} WHERE {cut}",
        "SELECT id, upper(name) FROM {from} WHERE {cut}",
        1,
        Outcome::Rows(["1, D", "2, E", "3, F"]),
    ),
    (
        "SELECT *, upper(name) FROM {from} WHERE {cut}",
        "SELECT *, upper(name) FROM {from} WHERE {cut}",
        1,
        Outcome::Rows(["1, d, D", "2, e, E", "3, f, F"]),
    ),
    (
        "SELECT id, upper(name) AS loud FROM {from} WHERE {cut}",
        "SELECT id, upper(name) AS loud FROM {from} WHERE {cut}",
        0,
        Outcome::Rows(["1, D", "2, E", "3, F"]),
    ),
    (
        "SELECT id, upper(name) FROM {from} WHERE {cut}",
        "SELECT id, upper(name) AS loud FROM {from} WHERE {cut}",
        1,
        Outcome::Refused("UNRESOLVED_COLUMN"),
    ),
];

async fn merged_back(
    made: &str,
    merged: &str,
    rule: Arc<CountsTheSource>,
    index: usize,
) -> (usize, std::result::Result<Vec<String>, String>) {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    register_source(&ctx, "later", &[(1, "d"), (2, "e"), (3, "f")]);
    ctx.add_analyzer_rule(Arc::clone(&rule) as _);
    let table = format!("ice.sales.plannings_{index}");
    let first = made.replace("{from}", "src").replace("{cut}", "id <= 2");
    run(&ctx, &catalogs, &format!("CREATE TABLE {table} AS {first}")).await;
    let again = merged
        .replace("{from}", "later")
        .replace("{cut}", "id >= 1");
    let before = rule.seen.load(Ordering::SeqCst);
    let merge = format!(
        "MERGE INTO {table} t USING ({again}) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    );
    let outcome = match execute(&ctx, &catalogs, &merge).await {
        Ok(frame) => match frame.collect().await {
            Ok(_) => Ok(values_of(&ctx, &catalogs, &format!("SELECT * FROM {table}")).await),
            Err(error) => Err(error.to_string()),
        },
        Err(error) => Err(error.to_string()),
    };
    (rule.seen.load(Ordering::SeqCst) - before, outcome)
}

#[tokio::test]
async fn a_merge_star_into_a_table_a_ctas_made_plans_its_source_once_for_the_names() {
    for (index, (made, merged, plannings, expected)) in SOURCES.iter().enumerate() {
        let rule = Arc::new(CountsTheSource::default());
        let (seen, outcome) = merged_back(made, merged, rule, index).await;
        assert_eq!(seen, *plannings, "{merged}");
        match (expected, outcome) {
            (Outcome::Rows(rows), Ok(values)) => assert_eq!(values, *rows, "{merged}"),
            (Outcome::Refused(needle), Err(error)) => assert!(error.contains(needle), "{error}"),
            (_, outcome) => panic!("{merged}: {outcome:?}"),
        }
    }
}

#[tokio::test]
async fn a_source_whose_first_analysis_refuses_keeps_the_answer_it_had() {
    let rule = Arc::new(CountsTheSource {
        refuse_computed: true,
        ..CountsTheSource::default()
    });
    let (seen, outcome) = merged_back(SOURCES[0].0, SOURCES[0].1, rule, 0).await;
    assert_eq!(seen, 3);
    let error = outcome.unwrap_err();
    assert!(error.contains("UNRESOLVED_COLUMN"), "{error}");
}
