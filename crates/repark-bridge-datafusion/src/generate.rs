use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::catalog::TableFunctionArgs;
use datafusion::common::Column;
use datafusion::datasource::provider_as_source;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Expr as Built, LogicalPlan, LogicalPlanBuilder, TableSource};
use repark_plan_logical::{Generate, Shown};

use crate::exprs::function_name;
use crate::rules::generator_rules;
use crate::translate::{Step, Stop, Translator};

impl Translator<'_> {
    pub(crate) fn generate_node(
        &mut self,
        node: &Generate,
        input: LogicalPlan,
        shown: &[Shown<'_>],
        depth: usize,
    ) -> Step<LogicalPlan> {
        let id = node.call.signature.id();
        if let Some(table) = self.functions.table(id).cloned() {
            if node.outer {
                return Err(Stop::not(format!("Generate outer {}", id.name())));
            }
            let arguments = self.arguments(&node.call.arguments, depth)?;
            let provider = table
                .create_table_provider_with_args(TableFunctionArgs::new(&arguments, self.state))?;
            return self.table_rows(node, &input, &provider_as_source(provider), id.name());
        }
        let handle = if node.outer {
            self.functions
                .outer(id)
                .cloned()
                .ok_or_else(|| Stop::not(format!("Generate outer {}", id.name())))?
        } else {
            self.functions
                .generator(id)
                .ok_or_else(|| Stop::not(function_name(id)))?
        };
        let arguments = self.arguments(&node.call.arguments, depth)?;
        let mut seen = BTreeSet::new();
        let kept: Vec<Built> = shown
            .iter()
            .filter(|column| seen.insert(column.id))
            .map(|column| self.naming.column(column.id))
            .collect();
        let width = kept.len();
        let mut items = kept;
        let call = Built::ScalarFunction(ScalarFunction::new_udf(handle, arguments));
        items.push(match node.columns.as_slice() {
            [single] => call.alias(self.naming.id(single.id)),
            _ => call,
        });
        let placed = LogicalPlanBuilder::from(input).project(items)?.build()?;
        let mut rewritten = placed.clone();
        for rule in generator_rules(self.state) {
            rewritten = rule.analyze(rewritten, self.state.config_options())?;
        }
        if rewritten == placed {
            return Err(Stop::not(format!(
                "Generate {} without a rewrite",
                id.name()
            )));
        }
        self.generated(node, rewritten, width, id.name())
    }

    fn generated(
        &self,
        node: &Generate,
        plan: LogicalPlan,
        width: usize,
        name: &str,
    ) -> Step<LogicalPlan> {
        let schema = Arc::clone(plan.schema());
        if schema.fields().len() != width + node.columns.len() {
            return Err(Stop::not(format!("Generate {name} of a different width")));
        }
        let items: Vec<Built> = schema
            .iter()
            .enumerate()
            .map(|(at, (qualifier, field))| {
                let column = Built::Column(Column::new(qualifier.cloned(), field.name()));
                match at.checked_sub(width).and_then(|at| node.columns.get(at)) {
                    Some(made) => column.alias(self.naming.id(made.id)),
                    None => column,
                }
            })
            .collect();
        Ok(LogicalPlanBuilder::from(plan).project(items)?.build()?)
    }

    fn table_rows(
        &mut self,
        node: &Generate,
        input: &LogicalPlan,
        source: &Arc<dyn TableSource>,
        name: &str,
    ) -> Step<LogicalPlan> {
        if !one_empty_row(input) {
            return Err(Stop::not(format!("Generate {name} over rows")));
        }
        let fields = source.schema();
        if fields.fields().len() != node.columns.len() {
            return Err(Stop::not(format!("Generate {name} of a different width")));
        }
        let relation = self.naming.relation(self.relations.len());
        self.relations.push(name.to_string());
        let items: Vec<Built> = fields
            .fields()
            .iter()
            .zip(&node.columns)
            .map(|(field, column)| {
                Built::Column(Column::new(Some(relation.clone()), field.name()))
                    .alias(self.naming.id(column.id))
            })
            .collect();
        Ok(
            LogicalPlanBuilder::scan(relation, Arc::clone(source), None)?
                .project(items)?
                .build()?,
        )
    }
}

fn one_empty_row(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::EmptyRelation(empty)
            if empty.produce_one_row && empty.schema.fields().is_empty()
    )
}

#[cfg(test)]
mod tests;
