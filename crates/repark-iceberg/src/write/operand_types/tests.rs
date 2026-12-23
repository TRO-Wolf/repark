use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{Cast, Expr, LogicalPlan, LogicalPlanBuilder, Projection, lit};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;

use super::{OPERAND_RULE, retyped_outputs, settled_fields};

#[derive(Debug)]
struct Widen {
    fails: bool,
}

impl AnalyzerRule for Widen {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        if self.fails {
            return Err(DataFusionError::Plan("refused".to_string()));
        }
        let LogicalPlan::Projection(projection) = plan else {
            return Ok(plan);
        };
        let exprs = projection
            .expr
            .into_iter()
            .enumerate()
            .map(|(position, expr)| {
                if position == 1 {
                    let (qualifier, field) = projection.schema.qualified_field(position);
                    Expr::Cast(Cast::new(Box::new(expr.unalias()), DataType::Float64))
                        .alias_qualified(qualifier.cloned(), field.name())
                } else {
                    expr
                }
            })
            .collect();
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            projection.input,
        )?))
    }

    fn name(&self) -> &str {
        OPERAND_RULE
    }
}

fn session(rule: Option<Widen>) -> SessionContext {
    let mut builder = SessionStateBuilder::new().with_default_features();
    if let Some(rule) = rule {
        builder = builder.with_analyzer_rule(Arc::new(rule));
    }
    SessionContext::new_with_state(builder.build())
}

fn probe() -> LogicalPlan {
    LogicalPlanBuilder::empty(true)
        .project(vec![
            lit(1_i32).alias("n"),
            lit(1.5_f32).alias("f"),
            lit("x").alias("s"),
        ])
        .unwrap()
        .build()
        .unwrap()
}

#[test]
fn only_the_outputs_the_operand_rule_retypes_are_reported() {
    let ctx = session(Some(Widen { fails: false }));
    assert_eq!(
        retyped_outputs(&ctx, &probe()),
        vec![None, Some(DataType::Float64), None]
    );
    let settled = settled_fields(&ctx, &probe());
    let types: Vec<_> = settled
        .iter()
        .map(|field| field.data_type().clone())
        .collect();
    assert_eq!(
        types,
        vec![DataType::Int32, DataType::Float64, DataType::Utf8]
    );
    let names: Vec<_> = settled.iter().map(|field| field.name().clone()).collect();
    assert_eq!(names, vec!["n", "f", "s"]);
}

#[test]
fn a_session_without_the_rule_or_a_failing_rule_keeps_the_probe_types() {
    for ctx in [session(None), session(Some(Widen { fails: true }))] {
        assert_eq!(retyped_outputs(&ctx, &probe()), vec![None, None, None]);
        assert_eq!(
            settled_fields(&ctx, &probe()),
            probe().schema().fields().clone()
        );
    }
}
