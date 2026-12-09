use repark_analyzer::{SubqueryForm, SubqueryPlace, SubqueryRefusal, SubqueryRules, Unsupported};
use repark_error::Error;

use crate::names::Cited;
use crate::relations::{not_yet, spark_error};

pub type Placement = (SubqueryForm, SubqueryPlace, Option<&'static str>);

pub struct SubqueryTable {
    pub placements: Cited<&'static [Placement]>,
    pub columns: Cited<&'static str>,
    pub arity: Cited<&'static str>,
    pub types: Cited<&'static str>,
}

const IN_EXISTS: &str = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY";
const IN_VALUES: &str = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SCALAR_SUBQUERY_IN_VALUES";
const SPARK_FAILS: &str = "INTERNAL_ERROR";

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
        rule: "DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH",
        cells: &["sq.s1.in16"],
    },
};

impl SubqueryTable {
    fn placement(&self, form: SubqueryForm, place: SubqueryPlace) -> Option<&Placement> {
        self.placements
            .rule
            .iter()
            .find(|(f, p, _)| *f == form && *p == place)
    }
}

impl SubqueryRules for SubqueryTable {
    fn allowed(&self, form: SubqueryForm, place: SubqueryPlace) -> bool {
        self.placement(form, place)
            .is_some_and(|(_, _, refused)| refused.is_none())
    }

    fn refuse(&self, refusal: &SubqueryRefusal<'_>) -> Error {
        match refusal {
            SubqueryRefusal::Columns { count } => {
                spark_error(self.columns.rule, &[("number", count.to_string())])
            }
            SubqueryRefusal::Arity { values, columns } => spark_error(
                self.arity.rule,
                &[
                    ("leftLength", values.to_string()),
                    ("rightLength", columns.to_string()),
                ],
            ),
            SubqueryRefusal::Types { left, right } => spark_error(
                self.types.rule,
                &[("leftType", left.sql()), ("rightType", right.sql())],
            ),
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
        }
    }
}
