use std::sync::Arc;

use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::optimizer::Analyzer;
use datafusion::optimizer::analyzer::AnalyzerRule;

pub const REMOVED_ANALYZER_RULES: [&str; 2] = ["type_coercion", "spark_integral_literal"];

pub const GENERATOR_RULES: [&str; 3] =
    ["generator_alias_mark", "generator_rewrite", "stack_rewrite"];

#[must_use]
pub fn kept_analyzer_rules(state: &SessionState) -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    state
        .analyzer()
        .rules
        .iter()
        .filter(|rule| !REMOVED_ANALYZER_RULES.contains(&rule.name()))
        .cloned()
        .collect()
}

#[must_use]
pub fn generator_rules(state: &SessionState) -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    kept_analyzer_rules(state)
        .into_iter()
        .filter(|rule| GENERATOR_RULES.contains(&rule.name()))
        .collect()
}

#[must_use]
pub fn analyzer(state: &SessionState) -> Analyzer {
    Analyzer {
        function_rewrites: state.analyzer().function_rewrites.clone(),
        rules: kept_analyzer_rules(state),
    }
}

#[must_use]
pub fn planning_state(state: &SessionState) -> SessionState {
    let mut builder = SessionStateBuilder::new_from_existing(state.clone());
    *builder.analyzer() = Some(analyzer(state));
    builder.build()
}
