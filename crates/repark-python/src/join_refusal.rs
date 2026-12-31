use pyo3::prelude::*;

const NONDET_CONDITION: &str = "INVALID_NON_DETERMINISTIC_EXPRESSIONS";
const NONDET_PREFIX: &str = "[INVALID_NON_DETERMINISTIC_EXPRESSIONS] The operator expects a \
     deterministic expression, but the actual expression is \"";
const NONDET_SUFFIX: &str = "\". SQLSTATE: 42K0E";
const NOT_BOOLEAN_CONDITION: &str = "JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE";
const NOT_BOOLEAN_PREFIX: &str = "[JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE] The join condition \"";
const NOT_BOOLEAN_MIDDLE: &str = "\" has the invalid type \"";
const NOT_BOOLEAN_SUFFIX: &str = "\", expected \"BOOLEAN\". SQLSTATE: 42K0E";
const FILTER_PREFIX: &str = "] The FILTER expression \"";
const FILTER_CONDITIONS: [(&str, &str); 2] = [
    (
        "INVALID_AGGREGATE_FILTER.NOT_BOOLEAN",
        "\" in an aggregate function is invalid. Expected a FILTER expression of the BOOLEAN \
         type. SQLSTATE: 42903",
    ),
    (
        "INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC",
        "\" in an aggregate function is invalid. Expected a deterministic FILTER expression. \
         SQLSTATE: 42903",
    ),
];
const WINDOW_FILTER_CONDITION: &str = "_LEGACY_ERROR_TEMP_1030";
const WINDOW_FILTER_MESSAGE: &str =
    "Window aggregate function with filter predicate is not supported yet.";

#[allow(clippy::needless_pass_by_value)]
#[must_use]
pub(crate) fn analysis_py_err(message: String) -> PyErr {
    if let Some((condition, params)) = refusal_params(&message) {
        let raised = crate::AnalysisException::new_err(message);
        return Python::attach(|py| {
            let value = raised.value(py);
            let pairs: Vec<(&str, &str)> = params
                .iter()
                .map(|(key, held)| (*key, held.as_str()))
                .collect();
            let dict = crate::exceptions::masked_message_params(py, &pairs);
            if let Err(failure) = value.setattr("_spark_error_class", condition) {
                tracing::warn!(error = %failure, "join refusal condition setattr failed");
            }
            if let Err(failure) = value.setattr("_spark_message_parameters", dict) {
                tracing::warn!(error = %failure, "join refusal params setattr failed");
            }
            raised
        });
    }
    crate::AnalysisException::new_err(message)
}

fn refusal_params(message: &str) -> Option<(&'static str, Vec<(&'static str, String)>)> {
    if message == WINDOW_FILTER_MESSAGE {
        return Some((WINDOW_FILTER_CONDITION, Vec::new()));
    }
    if let Some(rest) = message.strip_prefix(NONDET_PREFIX)
        && let Some(expr) = rest.strip_suffix(NONDET_SUFFIX)
    {
        return Some((NONDET_CONDITION, vec![("sqlExprs", format!("\"{expr}\""))]));
    }
    for (condition, suffix) in FILTER_CONDITIONS {
        if let Some(rest) = message
            .strip_prefix('[')
            .and_then(|rest| rest.strip_prefix(condition))
            .and_then(|rest| rest.strip_prefix(FILTER_PREFIX))
            && let Some(expr) = rest.strip_suffix(suffix)
        {
            return Some((condition, vec![("filterExpr", format!("\"{expr}\""))]));
        }
    }
    if let Some(rest) = message.strip_prefix(NOT_BOOLEAN_PREFIX)
        && let Some(middle) = rest.strip_suffix(NOT_BOOLEAN_SUFFIX)
        && let Some((condition, data_type)) = middle.rsplit_once(NOT_BOOLEAN_MIDDLE)
    {
        return Some((
            NOT_BOOLEAN_CONDITION,
            vec![
                ("joinCondition", format!("\"{condition}\"")),
                ("conditionType", format!("\"{data_type}\"")),
            ],
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::refusal_params;

    #[test]
    fn an_aggregate_filter_refusal_carries_sparks_filter_expression_parameter() {
        for (condition, tail, written) in [
            (
                "INVALID_AGGREGATE_FILTER.NOT_BOOLEAN",
                "Expected a FILTER expression of the BOOLEAN type.",
                "CAST(v AS STRING)",
            ),
            (
                "INVALID_AGGREGATE_FILTER.NOT_BOOLEAN",
                "Expected a FILTER expression of the BOOLEAN type.",
                "DATE '2024-01-01'",
            ),
            (
                "INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC",
                "Expected a deterministic FILTER expression.",
                "(rand(1) > 0.5)",
            ),
        ] {
            let message = format!(
                "[{condition}] The FILTER expression \"{written}\" in an aggregate function is \
                 invalid. {tail} SQLSTATE: 42903"
            );
            assert_eq!(
                refusal_params(&message),
                Some((condition, vec![("filterExpr", format!("\"{written}\""))])),
                "{message}"
            );
        }
        for foreign in [
            "[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN] The FILTER expression \"v\" in an aggregate \
             function is invalid. Expected a FILTER expression of the BOOLEAN type.",
            "[INVALID_AGGREGATE_FILTER.CONTAINS_AGGREGATE] The FILTER expression \"v\" in an \
             aggregate function is invalid. Expected a FILTER expression of the BOOLEAN type. \
             SQLSTATE: 42903",
            "sum(...) FILTER (WHERE t.v) is refused: the FILTER predicate is Int64, and an \
             aggregate FILTER takes a BOOLEAN predicate",
        ] {
            assert_eq!(refusal_params(foreign), None, "{foreign}");
        }
    }
}
