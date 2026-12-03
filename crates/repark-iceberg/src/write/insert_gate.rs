//! WI-2 ANSI store-assignment gate for plain `INSERT` plans.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ExprSchema;
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::source_as_provider;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::{
    Aggregate, Distinct, Expr, ExprSchemable, JoinType, LogicalPlan, Operator, TableScan,
    TableType, Window, WriteOp,
};
use datafusion::optimizer::AnalyzerRule;

use super::negated_null_store::ViewPlanResolver;
use super::store_assign::{normalize_for_assignment, refuse_unless_write_store_assignable};

const TEXT_FUNCTIONS: &str = "btrim concat concat_ws initcap left lower lpad ltrim regexp_replace \
    repeat replace right rpad rtrim substr substring translate upper";

const EVERY_ARGUMENT_BRANCHES: &str = "coalesce nvl ifnull";

const TEST_THEN_BRANCHES: &str = "if nvl2";

const EXTREMA: &str = "min max";

const VALUE_WINDOWS: &str = "first_value last_value nth_value min max";

const SHIFT_WINDOWS: &str = "lag lead";

const MAX_TEXT_ORIGIN_DEPTH: usize = 256;

/// The rule.
#[derive(Debug, Default, Clone, Copy)]
pub struct InsertStoreAssignment;

impl AnalyzerRule for InsertStoreAssignment {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.apply_with_subqueries(&mut |node: &LogicalPlan| {
            refuse_unassignable_insert(node)?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(plan)
    }

    #[allow(clippy::unnecessary_literal_bound)] // `AnalyzerRule::name` ties the lifetime to &self
    fn name(&self) -> &str {
        "repark_insert_store_assignment"
    }
}

/// The path label the refusal opens with — the statement the caller actually wrote.
const fn insert_label(op: InsertOp) -> &'static str {
    match op {
        InsertOp::Append => "INSERT INTO",
        InsertOp::Overwrite => "INSERT OVERWRITE",
        InsertOp::Replace => "REPLACE INTO",
    }
}

/// Check one plan node.
/// # Errors
/// Returns `Plan` from `refuse_unless_write_store_assignable` when INSERT is not assignable.
fn refuse_unassignable_insert(plan: &LogicalPlan) -> Result<()> {
    let LogicalPlan::Dml(dml) = plan else {
        return Ok(());
    };
    let WriteOp::Insert(insert_op) = dml.op else {
        return Ok(());
    };
    // `insert_to_plan` always stacks its conform projection on top of the planned source.
    let LogicalPlan::Projection(projection) = dml.input.as_ref() else {
        return Ok(());
    };
    let label = insert_label(insert_op);
    let source_schema = projection.input.schema();
    for expr in &projection.expr {
        // The target column name is the alias `insert_to_plan` attached (`target_field.name()`).
        let (target_column, inner) = match expr {
            Expr::Alias(alias) => (alias.name.clone(), alias.expr.as_ref()),
            other => (other.schema_name().to_string(), other),
        };
        let Expr::Cast(cast) = inner else {
            continue;
        };
        // ONLY a cast over a bare source COLUMN is provably synthesized (module docs).
        let Expr::Column(column) = cast.expr.as_ref() else {
            continue;
        };
        let Ok(source_type) = source_schema.data_type(column) else {
            continue;
        };
        refuse_unless_write_store_assignable(
            label,
            &target_column,
            source_type,
            cast.field.data_type(),
        )?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub struct InsertTextStore {
    views: ViewPlanResolver,
}

impl InsertTextStore {
    #[must_use]
    pub const fn new(views: ViewPlanResolver) -> Self {
        Self { views }
    }
}

impl AnalyzerRule for InsertTextStore {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.apply_with_subqueries(&mut |node: &LogicalPlan| {
            refuse_text_into_float(node, self.views)?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(plan)
    }

    fn name(&self) -> &'static str {
        "repark_insert_text_store"
    }
}

#[allow(clippy::missing_errors_doc)]
pub fn insert_text_store_before(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
    anchor: &str,
    views: ViewPlanResolver,
) -> Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let Some(position) = rules.iter().position(|rule| rule.name() == anchor) else {
        return Err(DataFusionError::Plan(format!(
            "the INSERT text store gate requires the {anchor} analyzer rule"
        )));
    };
    rules.insert(position, Arc::new(InsertTextStore::new(views)));
    Ok(rules)
}

fn refuse_text_into_float(plan: &LogicalPlan, views: ViewPlanResolver) -> Result<()> {
    let LogicalPlan::Dml(dml) = plan else {
        return Ok(());
    };
    let WriteOp::Insert(insert_op) = dml.op else {
        return Ok(());
    };
    let LogicalPlan::Projection(projection) = dml.input.as_ref() else {
        return Ok(());
    };
    let source = projection.input.as_ref();
    for expr in &projection.expr {
        let Expr::Alias(alias) = expr else {
            continue;
        };
        let Expr::Cast(cast) = alias.expr.as_ref() else {
            continue;
        };
        let target = cast.field.data_type();
        if !matches!(
            normalize_for_assignment(target),
            DataType::Float32 | DataType::Float64
        ) {
            continue;
        }
        let Expr::Column(column) = cast.expr.as_ref() else {
            continue;
        };
        let Ok(index) = source.schema().index_of_column(column) else {
            continue;
        };
        let Some(field) = source.schema().fields().get(index) else {
            continue;
        };
        if TextWalk::new(views).origin(source, index) {
            refuse_unless_write_store_assignable(
                insert_label(insert_op),
                &alias.name,
                field.data_type(),
                target,
            )?;
        }
    }
    Ok(())
}

#[must_use]
pub fn text_origin(plan: &LogicalPlan, index: usize, views: ViewPlanResolver) -> bool {
    TextWalk::new(views).origin(plan, index)
}

fn is_text(data_type: &DataType) -> bool {
    matches!(
        normalize_for_assignment(data_type),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn listed(names: &str, name: &str) -> bool {
    names.split_whitespace().any(|listed| listed == name)
}

fn is_text_value(value: &ScalarValue) -> bool {
    matches!(
        value,
        ScalarValue::Utf8(_) | ScalarValue::LargeUtf8(_) | ScalarValue::Utf8View(_)
    )
}

#[derive(Clone, Copy)]
struct TextWalk {
    views: ViewPlanResolver,
    in_union: bool,
    aliased: bool,
    depth: usize,
}

impl TextWalk {
    const fn new(views: ViewPlanResolver) -> Self {
        Self {
            views,
            in_union: false,
            aliased: false,
            depth: 0,
        }
    }

    fn origin(self, plan: &LogicalPlan, index: usize) -> bool {
        let typed_text = plan
            .schema()
            .fields()
            .get(index)
            .is_some_and(|field| is_text(field.data_type()));
        if !typed_text || self.depth > MAX_TEXT_ORIGIN_DEPTH {
            return false;
        }
        let walk = Self {
            depth: self.depth + 1,
            ..self
        };
        match plan {
            LogicalPlan::Projection(projection) => projection
                .expr
                .get(index)
                .is_some_and(|expr| walk.expr(expr, &projection.input)),
            LogicalPlan::Aggregate(aggregate) => walk.aggregate(aggregate, index),
            LogicalPlan::SubqueryAlias(alias) => Self {
                aliased: true,
                ..walk
            }
            .origin(&alias.input, index),
            LogicalPlan::Filter(filter) => walk.origin(&filter.input, index),
            LogicalPlan::Sort(sort) => walk.origin(&sort.input, index),
            LogicalPlan::Limit(limit) => walk.origin(&limit.input, index),
            LogicalPlan::Window(window) => walk.window(window, index),
            LogicalPlan::Distinct(Distinct::All(input)) => walk.origin(input, index),
            LogicalPlan::Union(union) => union.inputs.iter().all(|input| {
                Self {
                    in_union: true,
                    ..walk
                }
                .origin(input, index)
            }),
            LogicalPlan::Values(values) => values.values.iter().all(|row| {
                row.get(index)
                    .is_some_and(|cell| is_text_cell(cell) || walk.expr(cell, plan))
            }),
            LogicalPlan::Join(join) => match join.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                    match index.checked_sub(join.left.schema().fields().len()) {
                        None => walk.origin(&join.left, index),
                        Some(right) => walk.origin(&join.right, right),
                    }
                }
                JoinType::LeftSemi | JoinType::LeftAnti => walk.origin(&join.left, index),
                JoinType::RightSemi | JoinType::RightAnti => walk.origin(&join.right, index),
                JoinType::LeftMark | JoinType::RightMark => false,
            },
            LogicalPlan::TableScan(scan) => walk.scan(scan, index),
            _ => false,
        }
    }

    fn expr(self, expr: &Expr, input: &LogicalPlan) -> bool {
        match expr {
            Expr::Alias(alias) => self.expr(&alias.expr, input),
            Expr::Column(column) => input
                .schema()
                .index_of_column(column)
                .is_ok_and(|position| self.origin(input, position)),
            Expr::Literal(value, _) => is_text_value(value),
            Expr::Cast(cast) => !self.in_union && is_text(cast.field.data_type()),
            Expr::BinaryExpr(binary) => binary.op == Operator::StringConcat,
            Expr::ScalarFunction(function) => {
                let name = function.name();
                if listed(EVERY_ARGUMENT_BRANCHES, name) {
                    self.branches(&function.args, input)
                } else if listed(TEST_THEN_BRANCHES, name) {
                    self.branches(function.args.iter().skip(1), input)
                } else {
                    listed(TEXT_FUNCTIONS, name)
                }
            }
            Expr::Case(case) => self.branches(
                case.when_then_expr
                    .iter()
                    .map(|(_, then)| then.as_ref())
                    .chain(case.else_expr.as_deref()),
                input,
            ),
            Expr::AggregateFunction(aggregate) => {
                listed(EXTREMA, aggregate.func.name())
                    && self.branches(aggregate.params.args.first(), input)
            }
            Expr::WindowFunction(window) => self.window_value(window, input),
            Expr::ScalarSubquery(subquery) => self.origin(&subquery.subquery, 0),
            _ => false,
        }
    }

    fn branches<'a>(
        self,
        branches: impl IntoIterator<Item = &'a Expr>,
        input: &LogicalPlan,
    ) -> bool {
        let walk = Self {
            depth: self.depth + 1,
            ..self
        };
        if walk.depth > MAX_TEXT_ORIGIN_DEPTH {
            return false;
        }
        let mut text = false;
        for branch in branches {
            if matches!(branch, Expr::Literal(ScalarValue::Null, _)) {
                continue;
            }
            if walk.aliased && matches!(branch, Expr::Cast(_)) {
                return false;
            }
            let typed_text = branch
                .get_type(input.schema())
                .is_ok_and(|data_type| is_text(&data_type));
            if !typed_text || !walk.expr(branch, input) {
                return false;
            }
            text = true;
        }
        text
    }

    fn aggregate(self, aggregate: &Aggregate, index: usize) -> bool {
        let Ok(grouped) = aggregate.group_expr_len() else {
            return false;
        };
        let expr = match index.checked_sub(grouped) {
            None => aggregate.group_expr.get(index),
            Some(position) => aggregate.aggr_expr.get(position),
        };
        expr.is_some_and(|expr| self.expr(expr, &aggregate.input))
    }

    fn window(self, window: &Window, index: usize) -> bool {
        match index.checked_sub(window.input.schema().fields().len()) {
            None => self.origin(&window.input, index),
            Some(position) => window
                .window_expr
                .get(position)
                .is_some_and(|expr| self.expr(expr, &window.input)),
        }
    }

    fn window_value(self, window: &WindowFunction, input: &LogicalPlan) -> bool {
        let name = window.fun.name();
        let args = &window.params.args;
        if listed(VALUE_WINDOWS, name) {
            self.branches(args.first(), input)
        } else if listed(SHIFT_WINDOWS, name) {
            self.branches(args.first().into_iter().chain(args.get(2)), input)
        } else {
            false
        }
    }

    fn scan(self, scan: &TableScan, index: usize) -> bool {
        let source_index = match &scan.projection {
            Some(projection) => projection.get(index).copied(),
            None => Some(index),
        };
        let Some(source_index) = source_index else {
            return false;
        };
        let view = Self {
            aliased: true,
            ..self
        };
        if let Some(definition) = scan.source.get_logical_plan() {
            return view.origin(&definition, source_index);
        }
        let Ok(provider) = source_as_provider(&scan.source) else {
            return false;
        };
        if let Some(definition) = (self.views)(provider.as_ref()) {
            return view.origin(&definition, source_index);
        }
        provider.table_type() == TableType::Base
    }
}

fn is_text_cell(cell: &Expr) -> bool {
    match cell {
        Expr::Literal(value, _) => matches!(value, ScalarValue::Null) || is_text_value(value),
        Expr::Cast(cast) => matches!(cast.expr.as_ref(), Expr::Literal(ScalarValue::Null, _)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::{InsertStoreAssignment, insert_text_store_before};

    /// A context with the rule installed and two empty tables: `t` and `s`.
    fn ctx(target: DataType, source: DataType) -> SessionContext {
        let ctx = SessionContext::new();
        ctx.add_analyzer_rule(Arc::new(InsertStoreAssignment));
        for (name, value_type) in [("t", target), ("s", source)] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int32, true),
                Field::new("v", value_type, true),
            ]));
            let table = MemTable::try_new(Arc::clone(&schema), vec![vec![]]).unwrap();
            ctx.register_table(name, Arc::new(table)).unwrap();
        }
        ctx
    }

    /// Plan AND execute.
    async fn run(ctx: &SessionContext, sql: &str) -> Result<(), String> {
        match ctx.sql(sql).await {
            Err(error) => Err(error.to_string()),
            Ok(frame) => frame.collect().await.map(|_| ()).map_err(|e| e.to_string()),
        }
    }

    /// The WI-2 headline: the plain `INSERT INTO … SELECT` door that WI-1 could not reach.
    #[tokio::test]
    async fn insert_into_select_refuses_a_non_store_assignable_source_column() {
        let ctx = ctx(DataType::Int32, DataType::Date32);
        let message = run(&ctx, "INSERT INTO t SELECT k, v FROM s")
            .await
            .expect_err("date -> int must refuse");
        assert!(
            message.contains("INSERT INTO cannot store-assign column `v`"),
            "{message}"
        );
        assert!(message.contains("not ANSI-store-assignable"), "{message}");
        assert!(message.contains("Date32"), "{message}");
        assert!(message.contains("Int32"), "{message}");
        assert!(
            message.contains("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
            "{message}"
        );
    }

    /// The other measured store-assignment refusals reach the same node.
    #[tokio::test]
    async fn the_rest_of_the_matrix_refuses_on_the_plain_insert_door() {
        for (target, source) in [
            (DataType::Int32, DataType::Boolean),
            (
                DataType::Int64,
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None),
            ),
            (DataType::Int64, DataType::Utf8),
        ] {
            let ctx = ctx(target.clone(), source.clone());
            let message = run(&ctx, "INSERT INTO t SELECT k, v FROM s")
                .await
                .expect_err(&format!("{source:?} -> {target:?} must refuse"));
            assert!(
                message.contains("not ANSI-store-assignable"),
                "{source:?} -> {target:?}: {message}"
            );
        }
    }

    /// An explicit user `CAST` is stated intent, not a synthesized conform cast.
    #[tokio::test]
    async fn an_explicit_user_cast_in_the_select_is_not_gated() {
        let ctx = ctx(DataType::Int32, DataType::Boolean);
        run(&ctx, "INSERT INTO t SELECT k, CAST(v AS INT) FROM s")
            .await
            .expect("an explicit CAST is the user's intent and must pass");
    }

    /// Positive controls: the gate must not narrow a legal write.
    #[tokio::test]
    async fn store_assignable_pairs_still_insert() {
        for (target, source) in [
            (DataType::Int64, DataType::Int32),   // widening
            (DataType::Int32, DataType::Int64),   // narrowing (runtime overflow, not analysis)
            (DataType::Utf8, DataType::Date32),   // atomic -> string
            (DataType::Date32, DataType::Date32), // identity
        ] {
            let ctx = ctx(target.clone(), source.clone());
            run(&ctx, "INSERT INTO t SELECT k, v FROM s")
                .await
                .unwrap_or_else(|error| panic!("{source:?} -> {target:?} must pass: {error}"));
        }
    }

    /// A literal `VALUES` row is conformed inside `Values`, where both casts are byte-identical.
    #[tokio::test]
    async fn a_literal_values_row_is_the_named_residual_and_is_not_gated() {
        let ctx = ctx(DataType::Int32, DataType::Boolean);
        run(&ctx, "INSERT INTO t VALUES (1, true)")
            .await
            .expect("documented residual: Cast(Literal, ...) is not judged");
    }

    /// Nothing else in the plan tree is touched — a SELECT with the same pair still answers.
    #[tokio::test]
    async fn a_plain_select_is_invisible_to_the_rule() {
        let ctx = ctx(DataType::Int32, DataType::Date32);
        run(&ctx, "SELECT CAST(v AS INT) FROM s")
            .await
            .expect("the rule only reads Dml(Insert) nodes");
    }

    fn no_views(
        _provider: &dyn datafusion::catalog::TableProvider,
    ) -> Option<datafusion::logical_expr::LogicalPlan> {
        None
    }

    fn text_ctx(target: DataType) -> SessionContext {
        let rules = insert_text_store_before(
            datafusion::optimizer::Analyzer::new().rules,
            "type_coercion",
            no_views,
        )
        .unwrap();
        let state = datafusion::execution::SessionStateBuilder::new()
            .with_default_features()
            .with_analyzer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        let tables = [
            ("t", vec![("k", DataType::Int32), ("v", target)]),
            (
                "s",
                vec![
                    ("k", DataType::Int32),
                    ("v", DataType::Utf8),
                    ("d", DataType::Float64),
                ],
            ),
        ];
        for (name, columns) in tables {
            let fields: Vec<Field> = columns
                .into_iter()
                .map(|(column, value_type)| Field::new(column, value_type, true))
                .collect();
            let schema = Arc::new(Schema::new(fields));
            let table = MemTable::try_new(Arc::clone(&schema), vec![vec![]]).unwrap();
            ctx.register_table(name, Arc::new(table)).unwrap();
        }
        ctx
    }

    #[tokio::test]
    async fn a_text_source_into_float_or_double_refuses_as_spark_does() {
        for target in [DataType::Float64, DataType::Float32] {
            let ctx = text_ctx(target.clone());
            for sql in [
                "INSERT INTO t SELECT k, v FROM s",
                "INSERT INTO t SELECT k, x FROM (SELECT k, v AS x FROM s) q",
                "INSERT INTO t SELECT k, concat(v, '') FROM s",
                "INSERT INTO t SELECT k, upper(v) FROM s",
                "INSERT INTO t SELECT k, CAST(k AS STRING) AS c FROM s",
                "INSERT INTO t SELECT a.k, b.v FROM s a JOIN s b ON a.k = b.k",
                "INSERT INTO t SELECT 1 AS k, '2.5' AS v",
                "INSERT INTO t (v, k) SELECT v, k FROM s",
                "INSERT INTO t SELECT k, v FROM s UNION ALL SELECT k, v FROM s",
                "INSERT INTO t SELECT k, v FROM s GROUP BY k, v",
            ] {
                let message = run(&ctx, sql)
                    .await
                    .expect_err(&format!("{sql} into {target:?} must refuse"));
                assert!(
                    message.contains("INSERT INTO cannot store-assign column `v`"),
                    "{sql}: {message}"
                );
                assert!(
                    message.contains("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
                    "{sql}: {message}"
                );
                assert!(message.contains(&format!("{target}")), "{sql}: {message}");
            }
        }
    }

    #[tokio::test]
    async fn a_source_spark_types_other_than_text_still_stores() {
        for target in [DataType::Float64, DataType::Float32] {
            let ctx = text_ctx(target.clone());
            for sql in [
                "INSERT INTO t SELECT k, CAST(v AS DOUBLE) FROM s",
                "INSERT INTO t SELECT k, CAST(v AS FLOAT) FROM s",
                "INSERT INTO t SELECT k, d FROM s",
                "INSERT INTO t SELECT k, CASE WHEN k > 0 THEN v ELSE d END FROM s",
                "INSERT INTO t SELECT k, coalesce(v, d) FROM s",
                "INSERT INTO t SELECT k, v FROM s UNION ALL SELECT k, d FROM s",
                "INSERT INTO t VALUES (1, 2.5)",
            ] {
                run(&ctx, sql)
                    .await
                    .unwrap_or_else(|error| panic!("{sql} into {target:?} must store: {error}"));
            }
        }
    }

    #[tokio::test]
    async fn an_all_text_branching_source_refuses_through_any_nesting() {
        for target in [DataType::Float64, DataType::Float32] {
            let ctx = text_ctx(target.clone());
            for sql in [
                "INSERT INTO t SELECT k, CASE WHEN k > 2 THEN v ELSE '1.5' END FROM s",
                "INSERT INTO t SELECT k, CASE k WHEN 1 THEN v END FROM s",
                "INSERT INTO t SELECT k, CASE WHEN k > 2 THEN NULL ELSE v END FROM s",
                "INSERT INTO t SELECT k, coalesce(NULL, v, CAST(k AS STRING)) FROM s",
                "INSERT INTO t SELECT k, nvl(v, v || '') FROM s",
                "INSERT INTO t SELECT k, ifnull(v, CAST(NULL AS STRING)) FROM s",
                "INSERT INTO t SELECT k, nvl2(d, v, '0') FROM s",
                "INSERT INTO t SELECT k, max(v) FROM s GROUP BY k",
                "INSERT INTO t SELECT 1, min(v) FROM s",
                "INSERT INTO t SELECT k, max(v) FROM s GROUP BY k HAVING count(*) > 0",
                "INSERT INTO t SELECT k, first_value(v) OVER (PARTITION BY k ORDER BY d) FROM s",
                "INSERT INTO t SELECT k, last_value(v) OVER (ORDER BY d) FROM s",
                "INSERT INTO t SELECT k, lag(v) OVER (ORDER BY k) FROM s",
                "INSERT INTO t SELECT k, lead(v, 1, '0') OVER (ORDER BY k) FROM s",
                "INSERT INTO t SELECT k, max(v) OVER (PARTITION BY k) FROM s",
                "INSERT INTO t SELECT k, (SELECT max(v) FROM s) FROM s",
                "INSERT INTO t SELECT k, (SELECT v FROM s LIMIT 1) FROM s",
                "INSERT INTO t SELECT k, coalesce(CASE WHEN k > 2 THEN nvl(v, '') END, v) FROM s",
                "INSERT INTO t SELECT k, max(coalesce(v, '0')) FROM s GROUP BY k",
                "INSERT INTO t SELECT k, coalesce(max(v), '0') FROM s GROUP BY k",
                "INSERT INTO t SELECT k, max(CASE WHEN k > 2 THEN v END) OVER (PARTITION BY k) FROM s",
                "INSERT INTO t WITH q AS (SELECT k, coalesce(v, '0') AS c FROM s) SELECT k, c FROM q",
                "INSERT INTO t SELECT DISTINCT k, coalesce(v, '0') FROM s",
                "INSERT INTO t SELECT a.k, coalesce(a.v, b.v) FROM s a JOIN s b ON a.k = b.k",
                "INSERT INTO t SELECT a.k, q.c FROM s a JOIN (SELECT k, max(v) AS c FROM s GROUP BY k) q ON a.k = q.k",
                "INSERT INTO t SELECT k, coalesce(v, '0') FROM s UNION ALL SELECT k, v FROM s",
            ] {
                let message = run(&ctx, sql)
                    .await
                    .expect_err(&format!("{sql} into {target:?} must refuse"));
                assert!(
                    message.contains("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
                    "{sql}: {message}"
                );
                assert!(message.contains(&format!("{target}")), "{sql}: {message}");
            }
        }
    }

    #[tokio::test]
    async fn a_branch_that_is_a_number_or_every_branch_null_still_stores() {
        for target in [DataType::Float64, DataType::Float32] {
            let ctx = text_ctx(target.clone());
            for sql in [
                "INSERT INTO t SELECT k, CASE WHEN k > 2 THEN v ELSE 1.5 END FROM s",
                "INSERT INTO t SELECT k, CASE WHEN k > 2 THEN NULL END FROM s",
                "INSERT INTO t SELECT k, coalesce(v, CAST(NULL AS DOUBLE)) FROM s",
                "INSERT INTO t SELECT k, nvl(v, k) FROM s",
                "INSERT INTO t SELECT k, nvl2(v, v, d) FROM s",
                "INSERT INTO t SELECT k, max(d) FROM s GROUP BY k",
                "INSERT INTO t SELECT k, first_value(d) OVER (ORDER BY k) FROM s",
                "INSERT INTO t SELECT k, (SELECT max(d) FROM s) FROM s",
                "INSERT INTO t SELECT k, max(coalesce(v, d)) FROM s GROUP BY k",
                "INSERT INTO t SELECT k, CAST(coalesce(v, '0') AS DOUBLE) FROM s",
            ] {
                run(&ctx, sql)
                    .await
                    .unwrap_or_else(|error| panic!("{sql} into {target:?} must store: {error}"));
            }
        }
    }

    async fn register_analyzed(ctx: &SessionContext, name: &str, sql: &str) {
        let (state, plan) = ctx.sql(sql).await.unwrap().into_parts();
        let analyzed = state
            .analyzer()
            .execute_and_check(plan, state.config_options(), |_, _| {})
            .unwrap();
        let frame = datafusion::dataframe::DataFrame::new(state, analyzed);
        ctx.register_table(name, frame.into_view()).unwrap();
    }

    #[tokio::test]
    async fn an_analyzed_frame_keeps_a_coerced_number_branch_and_its_text_literals() {
        for target in [DataType::Float64, DataType::Float32] {
            let ctx = text_ctx(target.clone());
            for (name, sql) in [
                (
                    "f1",
                    "SELECT k, CASE WHEN k > 2 THEN k ELSE v END AS c FROM s",
                ),
                ("f2", "SELECT k, coalesce(v, d) AS c FROM s"),
                ("f3", "SELECT k, coalesce(v, '0') AS c FROM s"),
            ] {
                register_analyzed(&ctx, name, sql).await;
            }
            for name in ["f1", "f2"] {
                run(&ctx, &format!("INSERT INTO t SELECT k, c FROM {name}"))
                    .await
                    .unwrap_or_else(|error| panic!("{name} into {target:?} must store: {error}"));
            }
            let message = run(&ctx, "INSERT INTO t SELECT k, c FROM f3")
                .await
                .expect_err("an analyzed all-text frame still refuses");
            assert!(
                message.contains("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
                "{message}"
            );
        }
    }

    #[tokio::test]
    async fn text_into_other_targets_is_left_to_the_store_assignment_gate() {
        for target in [DataType::Utf8, DataType::Int64, DataType::Date32] {
            let ctx = text_ctx(target.clone());
            let message = run(&ctx, "INSERT INTO t SELECT k, v FROM s").await;
            assert!(
                message
                    .as_ref()
                    .err()
                    .is_none_or(|text| !text.contains("repark_insert_text_store")),
                "{target:?}: {message:?}"
            );
        }
    }

    #[test]
    fn the_text_store_gate_seats_before_its_anchor_or_refuses_without_it() {
        let rules: Vec<Arc<dyn datafusion::optimizer::AnalyzerRule + Send + Sync>> =
            vec![Arc::new(InsertStoreAssignment)];
        let seated =
            insert_text_store_before(rules.clone(), "repark_insert_store_assignment", no_views)
                .unwrap();
        let names: Vec<&str> = seated.iter().map(|rule| rule.name()).collect();
        assert_eq!(
            names,
            ["repark_insert_text_store", "repark_insert_store_assignment"]
        );
        let error = insert_text_store_before(rules, "spark_timestamp_unit_widen", no_views)
            .expect_err("a missing anchor refuses")
            .to_string();
        assert!(error.contains("spark_timestamp_unit_widen"), "{error}");
    }
}
