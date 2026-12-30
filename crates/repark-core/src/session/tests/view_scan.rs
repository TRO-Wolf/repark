use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::{TableType, ViewTable};
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect, displayable};
use datafusion::prelude::SessionContext;
use tempfile::TempDir;

use super::second_pass::{created, planned, run, text, written};
use crate::ReparkSession;

const FILES: i64 = 4;
const ROWS: i64 = 40_000;

const READS: [(&str, &str, bool); 4] = [
    (
        "an unordered window",
        "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l, \
         nth_value(id, 1000) OVER () AS n FROM SRC",
        true,
    ),
    ("a plain read", "SELECT id, k FROM SRC", false),
    (
        "a filtered unordered window",
        "SELECT id, first_value(id) OVER () AS f FROM SRC WHERE k <> 3",
        true,
    ),
    (
        "a grouped count",
        "SELECT k, count(*) AS c FROM SRC GROUP BY k ORDER BY k",
        true,
    ),
];

#[derive(Debug)]
struct PlannedView {
    body: LogicalPlan,
}

#[async_trait]
impl TableProvider for PlannedView {
    fn schema(&self) -> SchemaRef {
        Arc::new(self.body.schema().as_arrow().clone())
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        ViewTable::new(self.body.clone(), None)
            .scan(state, projection, filters, limit)
            .await
            .map(crate::seal_planned)
    }
}

struct Sources {
    session: ReparkSession,
    files: TempDir,
}

async fn sources() -> Sources {
    let session = ReparkSession::builder()
        .target_partitions(1)
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let files = tempfile::tempdir().unwrap_or_else(|error| panic!("files: {error}"));
    let root = files.path().join("ice");
    std::fs::create_dir_all(&root).unwrap_or_else(|error| panic!("ice: {error}"));
    session
        .register_memory_catalog("ice", root.to_str().unwrap_or_default())
        .await
        .unwrap_or_else(|error| panic!("ice: {error}"));
    created(&session, &root, "t").await;
    for file in 0..FILES {
        let low = file * ROWS + 1;
        let high = low + ROWS - 1;
        run(
            &session,
            &format!(
                "INSERT INTO ice.db.t SELECT value AS id, CAST(value % 7 AS INT) AS k \
                 FROM generate_series({low}, {high})"
            ),
        )
        .await;
    }
    session
        .context()
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .execution
        .target_partitions = 16;
    for (name, body) in [
        ("v1", "SELECT * FROM ice.db.t"),
        ("v2", "SELECT * FROM v1"),
        ("vf", "SELECT * FROM ice.db.t WHERE id > 0"),
    ] {
        viewed(session.context(), name, body).await;
    }
    Sources { session, files }
}

async fn viewed(context: &SessionContext, name: &str, body: &str) {
    let body = context
        .sql(body)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"))
        .logical_plan()
        .clone();
    context
        .register_table(name, Arc::new(PlannedView { body }))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
}

fn shape(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply(|node| {
        found.push(format!(
            "{} over {} partitions",
            node.name(),
            node.output_partitioning().partition_count()
        ));
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap_or_else(|error| panic!("walk: {error}"));
    found
}

async fn answer(
    context: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    ordered: bool,
) -> Vec<String> {
    let mut found = in_order(context, plan).await;
    if !ordered {
        found.sort_unstable();
    }
    found
}

async fn in_order(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
    let batches = collect(plan, context.task_ctx())
        .await
        .unwrap_or_else(|error| panic!("collect: {error}"));
    let mut found = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let values: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| {
                    array_value_to_string(column, row).unwrap_or_else(|error| panic!("{error}"))
                })
                .collect();
            found.push(values.join("|"));
        }
    }
    found
}

#[tokio::test]
async fn a_view_over_an_iceberg_table_hands_its_reader_the_scan_the_direct_read_plans() {
    let sources = sources().await;
    let context = sources.session.context();
    let scan = planned(context, "SELECT id FROM ice.db.t").await;
    assert!(
        shape(&scan).contains(&format!("IcebergTableScan over {FILES} partitions")),
        "the table is read as {FILES} partitions: {:?}",
        shape(&scan)
    );
    for (name, sql, ordered) in READS {
        let direct = planned(context, &sql.replace("SRC", "ice.db.t")).await;
        let rows = answer(context, direct, ordered).await;
        assert!(!rows.is_empty(), "{name}: the direct read has rows");
        for (road, view, filter) in [
            ("a view", "v1", ""),
            ("a view of a view", "v2", ""),
            ("a filtered view", "vf", "id > 0"),
        ] {
            let source = if filter.is_empty() {
                "ice.db.t".to_string()
            } else {
                format!("(SELECT * FROM ice.db.t WHERE {filter}) d")
            };
            let direct = planned(context, &sql.replace("SRC", &source)).await;
            let read = planned(context, &sql.replace("SRC", view)).await;
            assert_eq!(
                shape(&read),
                shape(&direct),
                "{name} through {road} plans what the direct read plans"
            );
            assert_eq!(
                answer(context, read, ordered).await,
                answer(context, direct, ordered).await,
                "{name} through {road} answers the direct read's rows in its order"
            );
        }
    }
}

const BODIES: [(&str, &str); 13] = [
    ("a plain read", "SELECT id, k FROM SRC"),
    ("a filter", "SELECT id, k FROM SRC WHERE k <> 3"),
    (
        "an equi join",
        "SELECT a.id AS ai, b.k AS bi FROM SRC a JOIN OTHER b ON a.id = b.id",
    ),
    (
        "a left equi join",
        "SELECT a.id AS ai, b.k AS bi FROM SRC a LEFT JOIN OTHER b ON a.id = b.id + 32",
    ),
    (
        "a full equi join",
        "SELECT a.id AS ai, b.id AS bi FROM SRC a FULL JOIN OTHER b ON a.id = b.id + 32",
    ),
    (
        "a left non-equi join",
        "SELECT a.id AS ai, b.id AS bi FROM SRC a LEFT JOIN OTHER b ON a.id < b.id - 30",
    ),
    (
        "a semi join",
        "SELECT a.id AS ai, a.k AS bi FROM SRC a WHERE a.id IN (SELECT b.id FROM OTHER b WHERE b.k > 2)",
    ),
    (
        "an aggregate",
        "SELECT k, count(*) AS c FROM SRC GROUP BY k",
    ),
    (
        "an ordered window",
        "SELECT id, sum(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s \
         FROM SRC",
    ),
    (
        "an unordered window",
        "SELECT id, first_value(id) OVER () AS f FROM SRC",
    ),
    ("a sort", "SELECT id, k FROM SRC ORDER BY id"),
    ("a limit", "SELECT id, k FROM SRC ORDER BY id LIMIT 20"),
    (
        "a union",
        "SELECT id, k FROM SRC UNION ALL SELECT id, k FROM OTHER",
    ),
];

async fn handed(
    context: &SessionContext,
    name: &str,
    limit: Option<usize>,
) -> Arc<dyn ExecutionPlan> {
    let provider = context
        .table_provider(name)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    provider
        .scan(&context.state(), None, &[], limit)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[tokio::test]
async fn a_view_of_a_view_over_an_iceberg_table_hands_over_the_plan_a_view_hands_its_reader() {
    let sources = sources().await;
    let context = sources.session.context();
    let mut changed = Vec::new();
    for (index, (name, body)) in BODIES.iter().enumerate() {
        let body = body.replace("SRC", "ice.db.t").replace("OTHER", "ice.db.t");
        let first = format!("level{index}");
        viewed(context, &first, &body).await;
        let mut previous = first;
        for level in 2..=3 {
            let next = format!("{previous}x");
            viewed(context, &next, &format!("SELECT * FROM {previous}")).await;
            let once = text(&handed(context, &previous, None).await);
            let again = text(&handed(context, &next, None).await);
            if once != again {
                changed.push(format!(
                    "{name}: level {level} hands over\n{again}\nwhere level {} hands over\n{once}",
                    level - 1
                ));
            }
            previous = next;
        }
    }
    assert!(changed.is_empty(), "{}", changed.join("\n"));
}

const PREDICATE: &str = "id@0 % 3 = 0";

#[derive(Clone, Copy)]
enum Again {
    CopiesThePredicate,
    SealsTheWrapper,
}

const LEVELLED: [(&str, &str, bool, Again); 2] = [
    (
        "a Parquet read with a pushed predicate",
        "SELECT id, k FROM p4",
        false,
        Again::CopiesThePredicate,
    ),
    (
        "an Iceberg limit",
        "SELECT id, k FROM ice.db.t ORDER BY id LIMIT 20",
        true,
        Again::SealsTheWrapper,
    ),
];

fn opened(plan: &Arc<dyn ExecutionPlan>, depth: usize, into: &mut String) {
    let line = displayable(plan.as_ref()).one_line().to_string();
    into.push_str(&"  ".repeat(depth));
    into.push_str(line.trim_end());
    into.push('\n');
    for child in plan
        .children()
        .into_iter()
        .chain(crate::sealed_inner(plan.as_ref()))
    {
        opened(child, depth + 1, into);
    }
}

fn shown(plan: &Arc<dyn ExecutionPlan>) -> String {
    let mut text = String::new();
    opened(plan, 0, &mut text);
    text
}

fn sealed(text: &str) -> String {
    let root = text.lines().next().unwrap_or_default();
    let mut expected = format!("SealedPlanExec: {root}\n");
    for line in text.lines() {
        expected.push_str("  ");
        expected.push_str(line);
        expected.push('\n');
    }
    expected
}

fn copies(text: &str) -> usize {
    text.lines()
        .filter(|line| line.contains("DataSourceExec"))
        .map(|line| line.matches(PREDICATE).count())
        .sum()
}

fn planned_again(again: Again, level: usize, previous: &str) -> String {
    match again {
        Again::CopiesThePredicate => previous.replacen(
            &format!("predicate={PREDICATE}"),
            &format!("predicate={PREDICATE} AND {PREDICATE}"),
            1,
        ),
        Again::SealsTheWrapper if level == 2 => sealed(previous),
        Again::SealsTheWrapper => previous.to_string(),
    }
}

#[tokio::test]
async fn a_view_of_a_view_copies_a_predicate_or_seals_the_reader_s_wrapper_and_moves_no_answer() {
    let sources = sources().await;
    let context = sources.session.context();
    written(context, sources.files.path(), "p4", FILES, ROWS).await;
    for (index, (name, body, ordered, again)) in LEVELLED.into_iter().enumerate() {
        let reading = |source: &str| format!("SELECT id, k FROM {source} WHERE id % 3 = 0");
        let direct = planned(context, &reading(&format!("({body}) d"))).await;
        let rows = answer(context, direct, ordered).await;
        assert!(!rows.is_empty(), "{name}: the direct read has rows");
        let mut source = format!("read{index}");
        viewed(context, &source, body).await;
        let mut previous = String::new();
        for level in 1..=3 {
            if level > 1 {
                let next = format!("{source}x");
                viewed(context, &next, &format!("SELECT * FROM {source}")).await;
                source = next;
            }
            let plan = planned(context, &reading(&source)).await;
            let text = shown(&plan);
            match again {
                Again::CopiesThePredicate => assert_eq!(
                    copies(&text),
                    level + 1,
                    "{name}: level {level} reads the predicate once more than the level before:\n{text}"
                ),
                Again::SealsTheWrapper if level == 1 => assert!(
                    text.starts_with("CooperativeExec\n  SealedPlanExec: "),
                    "{name}: level 1 wraps the seal:\n{text}"
                ),
                Again::SealsTheWrapper => {}
            }
            if level > 1 {
                assert_eq!(
                    text,
                    planned_again(again, level, &previous),
                    "{name}: level {level} plans what level {} plans, changed in its one known way",
                    level - 1
                );
            }
            assert_eq!(
                answer(context, plan, ordered).await,
                rows,
                "{name}: level {level} answers the direct read's rows"
            );
            previous = text;
        }
    }
}
