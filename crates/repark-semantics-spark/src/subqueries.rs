use repark_analyzer::{SubqueryForm, SubqueryPlace, SubqueryRefusal, SubqueryRules, Unsupported};
use repark_error::{Condition, Error};
use repark_function_api::quoted_type;
use repark_types::DataType;

use crate::names::Cited;
use crate::relations::{not_yet, spark_error};

pub type Placement = (SubqueryForm, SubqueryPlace, Option<&'static str>);

pub struct InTypes {
    pub mismatch: &'static str,
    pub ordering: &'static str,
    pub function: &'static str,
    pub collation: &'static str,
}

pub struct SubqueryTable {
    pub placements: Cited<&'static [Placement]>,
    pub columns: Cited<&'static str>,
    pub arity: Cited<&'static str>,
    pub types: Cited<InTypes>,
    pub correlated: Cited<&'static [Placement]>,
}

const IN_EXISTS: &str = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY";
const IN_VALUES: &str = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SCALAR_SUBQUERY_IN_VALUES";
const SPARK_FAILS: &str = "INTERNAL_ERROR";
const CORRELATED_SCALAR: &str =
    "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY";

pub static SPARK_SUBQUERIES: SubqueryTable = SubqueryTable {
    placements: Cited {
        rule: &[
            (SubqueryForm::Scalar, SubqueryPlace::Select, None),
            (SubqueryForm::Scalar, SubqueryPlace::Where, None),
            (SubqueryForm::Scalar, SubqueryPlace::Having, None),
            (SubqueryForm::Scalar, SubqueryPlace::Join, None),
            (SubqueryForm::Scalar, SubqueryPlace::Grouping, None),
            (SubqueryForm::Scalar, SubqueryPlace::Aggregate, None),
            (SubqueryForm::Scalar, SubqueryPlace::Order, None),
            (SubqueryForm::Scalar, SubqueryPlace::Window, None),
            (SubqueryForm::Scalar, SubqueryPlace::Values, Some(IN_VALUES)),
            (SubqueryForm::In, SubqueryPlace::Select, None),
            (SubqueryForm::In, SubqueryPlace::Where, None),
            (SubqueryForm::In, SubqueryPlace::Having, None),
            (SubqueryForm::In, SubqueryPlace::Join, None),
            (SubqueryForm::In, SubqueryPlace::Grouping, None),
            (SubqueryForm::In, SubqueryPlace::Aggregate, None),
            (SubqueryForm::In, SubqueryPlace::Order, Some(IN_EXISTS)),
            (SubqueryForm::In, SubqueryPlace::Window, None),
            (SubqueryForm::In, SubqueryPlace::Values, Some(SPARK_FAILS)),
            (SubqueryForm::Exists, SubqueryPlace::Select, None),
            (SubqueryForm::Exists, SubqueryPlace::Where, None),
            (SubqueryForm::Exists, SubqueryPlace::Having, None),
            (SubqueryForm::Exists, SubqueryPlace::Join, None),
            (SubqueryForm::Exists, SubqueryPlace::Grouping, None),
            (SubqueryForm::Exists, SubqueryPlace::Aggregate, None),
            (SubqueryForm::Exists, SubqueryPlace::Order, Some(IN_EXISTS)),
            (SubqueryForm::Exists, SubqueryPlace::Window, None),
            (
                SubqueryForm::Exists,
                SubqueryPlace::Values,
                Some(SPARK_FAILS),
            ),
        ],
        cells: &[
            "sq.s1.placed336",
            "sq.s1.placed338",
            "sq.s1.placed350",
            "sq.s1.placed364",
            "sq.s1.placed368",
        ],
    },
    columns: Cited {
        rule: "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
        cells: &["sq.s1.scalar10"],
    },
    arity: Cited {
        rule: "DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH",
        cells: &["sq.s1.in12"],
    },
    types: Cited {
        rule: InTypes {
            mismatch: "DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH",
            ordering: "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
            function: "`insubquery`",
            collation: "INDETERMINATE_COLLATION_IN_EXPRESSION",
        },
        cells: &["sq.s1.in16", "sq.f3.maps12", "sq.s1.pairs1242"],
    },
    correlated: Cited {
        rule: &[
            (SubqueryForm::Scalar, SubqueryPlace::Select, None),
            (SubqueryForm::Scalar, SubqueryPlace::Where, None),
            (
                SubqueryForm::Scalar,
                SubqueryPlace::Join,
                Some(CORRELATED_SCALAR),
            ),
            (SubqueryForm::In, SubqueryPlace::Select, None),
            (SubqueryForm::In, SubqueryPlace::Where, None),
            (SubqueryForm::In, SubqueryPlace::Join, None),
            (SubqueryForm::Exists, SubqueryPlace::Select, None),
            (SubqueryForm::Exists, SubqueryPlace::Where, None),
            (SubqueryForm::Exists, SubqueryPlace::Join, None),
        ],
        cells: &[
            "cr.s1.kinds659",
            "cr.s1.predicates191",
            "cr.s1.places112",
            "cr.s1.kinds754",
            "cr.s1.predicates239",
            "cr.s1.places75",
            "cr.s1.predicates59",
            "cr.s1.kinds564",
            "cr.s1.places24",
        ],
    },
};

impl SubqueryTable {
    fn placement(&self, form: SubqueryForm, place: SubqueryPlace) -> Option<&Placement> {
        self.placements
            .rule
            .iter()
            .find(|(f, p, _)| *f == form && *p == place)
    }

    fn mismatch(
        &self,
        expr: &str,
        causes: &[Error],
        values: &[(String, DataType)],
        columns: &[(String, DataType)],
    ) -> Error {
        let rule = &self.types.rule;
        let failed_with = |condition: Condition| {
            causes
                .iter()
                .filter(move |cause| cause.condition() == condition)
        };
        if failed_with(Condition::IndeterminateCollationInExpression)
            .next()
            .is_some()
        {
            return spark_error(rule.collation, &[("expr", quoted(expr))]);
        }
        let unordered: Vec<&str> = failed_with(Condition::DatatypeMismatchInvalidOrderingType)
            .filter_map(|cause| cause.parameter("dataType"))
            .collect();
        if unordered.len() == causes.len() {
            let ([data_type], [_]) = (unordered.as_slice(), values) else {
                return not_yet(&Unsupported::Expression(
                    "the unordered type of an IN subquery of more than one column",
                ));
            };
            return spark_error(
                rule.ordering,
                &[
                    ("sqlExpr", quoted(expr)),
                    ("functionName", rule.function.to_string()),
                    ("dataType", (*data_type).to_string()),
                ],
            );
        }
        let mismatched: Vec<String> = values
            .iter()
            .zip(columns)
            .filter(|((_, left), (_, right))| left != right)
            .map(|((left, left_type), (right, right_type))| {
                format!(
                    "({left}:{}, {right}:{})",
                    left_type.catalog_string(),
                    right_type.catalog_string()
                )
            })
            .collect();
        spark_error(
            rule.mismatch,
            &[
                ("sqlExpr", quoted(expr)),
                ("mismatchedColumns", mismatched.join(", ")),
                ("leftType", typed(values)),
                ("rightType", typed(columns)),
            ],
        )
    }
}

fn quoted(text: &str) -> String {
    format!("\"{text}\"")
}

fn listed(texts: &[String]) -> String {
    let quoted: Vec<String> = texts.iter().map(|text| quoted(text)).collect();
    quoted.join(", ")
}

fn typed(sides: &[(String, DataType)]) -> String {
    let types: Vec<String> = sides
        .iter()
        .map(|(_, data_type)| quoted_type(&data_type.sql()))
        .collect();
    types.join(", ")
}

impl SubqueryRules for SubqueryTable {
    fn allowed(&self, form: SubqueryForm, place: SubqueryPlace) -> bool {
        self.placement(form, place)
            .is_some_and(|(_, _, refused)| refused.is_none())
    }

    fn correlated(&self, form: SubqueryForm, place: SubqueryPlace) -> bool {
        self.correlated
            .rule
            .iter()
            .any(|(f, p, refused)| *f == form && *p == place && refused.is_none())
    }

    fn refuse(&self, refusal: &SubqueryRefusal<'_>) -> Error {
        match refusal {
            SubqueryRefusal::Columns { count } => {
                spark_error(self.columns.rule, &[("number", count.to_string())])
            }
            SubqueryRefusal::Arity {
                expr,
                values,
                columns,
            } => spark_error(
                self.arity.rule,
                &[
                    ("sqlExpr", quoted(expr)),
                    ("leftLength", values.len().to_string()),
                    ("leftColumns", listed(values)),
                    ("rightLength", columns.len().to_string()),
                    ("rightColumns", listed(columns)),
                ],
            ),
            SubqueryRefusal::Types {
                expr,
                causes,
                values,
                columns,
            } => self.mismatch(expr, causes, values, columns),
            SubqueryRefusal::Placed { form, place } => {
                let name = self
                    .placement(*form, *place)
                    .and_then(|(_, _, refused)| *refused)
                    .unwrap_or(IN_EXISTS);
                if name == SPARK_FAILS {
                    return not_yet(&Unsupported::Expression(
                        "an IN or EXISTS subquery in an inline table, where Spark fails",
                    ));
                }
                spark_error(name, &[])
            }
            SubqueryRefusal::Correlated { form, place } => {
                let name = self
                    .correlated
                    .rule
                    .iter()
                    .find(|(f, p, _)| f == form && p == place)
                    .and_then(|(_, _, refused)| *refused)
                    .unwrap_or(CORRELATED_SCALAR);
                spark_error(name, &[])
            }
        }
    }
}
