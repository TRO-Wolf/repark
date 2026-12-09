use repark_analyzer::{
    BoundText, Edge, FixedFrame, FrameUnit, WindowName, WindowPlace, WindowRefusal, WindowRules,
};
use repark_error::Error;
use repark_types::{DataType, Scalar};

use crate::names::Cited;
use crate::relations::spark_error;

pub struct WindowTable {
    pub ordered: Cited<(FrameUnit, Edge, Edge)>,
    pub unordered: Cited<(FrameUnit, Edge, Edge)>,
    pub fixed: Cited<&'static [(&'static str, FixedFrame)]>,
    pub takes_order: Cited<&'static [&'static str]>,
    pub misplaced: Cited<&'static [(WindowPlace, &'static str)]>,
    pub frame_checks: Cited<&'static [&'static str]>,
    pub range_kept: Cited<&'static [&'static str]>,
    pub rows_type: Cited<&'static str>,
}

const ROWS_TO_ROW: FixedFrame =
    FixedFrame::Edges(FrameUnit::Rows, Edge::UnboundedPreceding, Edge::CurrentRow);

pub static SPARK_WINDOWS: WindowTable = WindowTable {
    ordered: Cited {
        rule: (FrameUnit::Range, Edge::UnboundedPreceding, Edge::CurrentRow),
        cells: &["a3e.s1.functions22", "a3e.s1.functions28"],
    },
    unordered: Cited {
        rule: (
            FrameUnit::Rows,
            Edge::UnboundedPreceding,
            Edge::UnboundedFollowing,
        ),
        cells: &["a3e.s1.calls299", "a3e.s1.specs39"],
    },
    fixed: Cited {
        rule: &[
            ("row_number", ROWS_TO_ROW),
            ("rank", ROWS_TO_ROW),
            ("dense_rank", ROWS_TO_ROW),
            ("percent_rank", ROWS_TO_ROW),
            ("ntile", ROWS_TO_ROW),
            (
                "cume_dist",
                FixedFrame::Edges(FrameUnit::Range, Edge::UnboundedPreceding, Edge::CurrentRow),
            ),
            ("lag", FixedFrame::Offset(-1)),
            ("lead", FixedFrame::Offset(1)),
        ],
        cells: &[
            "a3e.s1.functions0",
            "a3e.s1.functions8",
            "a3e.s1.functions10",
            "a3e.s1.functions12",
            "a3e.s1.functions16",
        ],
    },
    takes_order: Cited {
        rule: &["rank", "dense_rank", "percent_rank"],
        cells: &[
            "a3e.s1.functions3",
            "a3e.s1.functions5",
            "a3e.s1.functions7",
            "a3e.k15",
            "a3e.k40",
            "a3e.k48",
        ],
    },
    misplaced: Cited {
        rule: &[
            (WindowPlace::Where, "_LEGACY_ERROR_TEMP_1034"),
            (WindowPlace::Having, "_LEGACY_ERROR_TEMP_1034"),
            (WindowPlace::Aggregate, "_LEGACY_ERROR_TEMP_1031"),
            (WindowPlace::Grouping, "UNSUPPORTED_EXPR_FOR_OPERATOR"),
            (WindowPlace::Join, "UNSUPPORTED_EXPR_FOR_OPERATOR"),
            (WindowPlace::Order, "UNSUPPORTED_EXPR_FOR_OPERATOR"),
            (WindowPlace::Window, "_LEGACY_ERROR_TEMP_1031"),
        ],
        cells: &[],
    },
    frame_checks: Cited {
        rule: &[
            "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_INVALID_BOUND",
            "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON",
            "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE",
            "DATATYPE_MISMATCH.RANGE_FRAME_WITHOUT_ORDER",
            "DATATYPE_MISMATCH.RANGE_FRAME_MULTI_ORDER",
            "DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE",
        ],
        cells: &[],
    },
    range_kept: Cited {
        rule: &["DATE", "TIMESTAMP"],
        cells: &["a3e.s1.bounds56", "a3e.s1.bounds74"],
    },
    rows_type: Cited {
        rule: "INT",
        cells: &[],
    },
};

fn edge_text(edge: Edge) -> &'static str {
    match edge {
        Edge::UnboundedPreceding => "UNBOUNDED PRECEDING",
        Edge::CurrentRow => "CURRENT ROW",
        Edge::UnboundedFollowing => "UNBOUNDED FOLLOWING",
    }
}

fn bound_text(bound: &BoundText) -> String {
    match bound {
        BoundText::Edge(edge) => edge_text(*edge).to_string(),
        BoundText::Preceding(value) => format!("{value} PRECEDING"),
        BoundText::Following(value) => format!("{value} FOLLOWING"),
    }
}

fn is_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_) | DataType::CalendarInterval
    )
}

fn is_numeric(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
    )
}

impl WindowRules for WindowTable {
    fn default_frame(&self, ordered: bool) -> (FrameUnit, Edge, Edge) {
        if ordered {
            self.ordered.rule
        } else {
            self.unordered.rule
        }
    }

    fn fixed(&self, function: &str) -> Option<FixedFrame> {
        self.fixed
            .rule
            .iter()
            .find(|(name, _)| *name == function)
            .map(|(_, frame)| *frame)
    }

    fn takes_order(&self, function: &str) -> bool {
        self.takes_order.rule.contains(&function)
    }

    fn padded(&self, function: &str, count: usize) -> Vec<Scalar> {
        if !matches!(self.fixed(function), Some(FixedFrame::Offset(_))) {
            return Vec::new();
        }
        [
            Scalar::Null(DataType::Null),
            Scalar::Integer(1),
            Scalar::Null(DataType::Null),
        ]
        .into_iter()
        .skip(count)
        .collect()
    }

    fn refuse(&self, refusal: &WindowRefusal) -> Error {
        let checks = self.frame_checks.rule;
        match refusal {
            WindowRefusal::Misplaced(place) => {
                let name = self
                    .misplaced
                    .rule
                    .iter()
                    .find(|(found, _)| found == place)
                    .map_or("UNSUPPORTED_EXPR_FOR_OPERATOR", |(_, name)| *name);
                let clause = match place {
                    WindowPlace::Where => "WHERE",
                    WindowPlace::Having => "HAVING",
                    WindowPlace::Grouping
                    | WindowPlace::Join
                    | WindowPlace::Order
                    | WindowPlace::Aggregate
                    | WindowPlace::Window => "",
                };
                if clause.is_empty() {
                    spark_error(name, &[])
                } else {
                    spark_error(name, &[("clauseName", clause.to_string())])
                }
            }
            WindowRefusal::NotWindowFunction(sql) => {
                spark_error("UNSUPPORTED_EXPR_FOR_WINDOW", &[("sqlExpr", sql.clone())])
            }
            WindowRefusal::NotOrdered(wf) => {
                spark_error("_LEGACY_ERROR_TEMP_1037", &[("wf", wf.clone())])
            }
            WindowRefusal::FrameMismatch(wf) => {
                spark_error("_LEGACY_ERROR_TEMP_1036", &[("wf", wf.clone())])
            }
            WindowRefusal::OffsetFrame(name) => {
                spark_error("_LEGACY_ERROR_TEMP_1035", &[("prettyName", name.clone())])
            }
            WindowRefusal::Distinct(sql) => spark_error(
                "DISTINCT_WINDOW_FUNCTION_UNSUPPORTED",
                &[("windowExpr", sql.clone())],
            ),
            WindowRefusal::Filter => spark_error("_LEGACY_ERROR_TEMP_1030", &[]),
            WindowRefusal::InvalidBound(sql) => spark_error(checks[0], &[("sqlExpr", sql.clone())]),
            WindowRefusal::WrongComparison(sql) => {
                spark_error(checks[1], &[("sqlExpr", sql.clone())])
            }
            WindowRefusal::UnacceptedType(sql) => {
                spark_error(checks[2], &[("sqlExpr", sql.clone())])
            }
            WindowRefusal::RangeWithoutOrder(sql) => {
                spark_error(checks[3], &[("sqlExpr", sql.clone())])
            }
            WindowRefusal::RangeMultiOrder(sql) => {
                spark_error(checks[4], &[("sqlExpr", sql.clone())])
            }
            WindowRefusal::RangeInvalidType(sql) => {
                spark_error(checks[5], &[("sqlExpr", sql.clone())])
            }
            WindowRefusal::Unorderable(sql) => {
                spark_error("EXPRESSION_TYPE_IS_NOT_ORDERABLE", &[("expr", sql.clone())])
            }
            WindowRefusal::LateralAlias => {
                spark_error("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW", &[])
            }
            WindowRefusal::Missing(name) => spark_error(
                "MISSING_WINDOW_SPECIFICATION",
                &[("windowName", name.clone())],
            ),
            WindowRefusal::Qualify => spark_error(
                "PARSE_SYNTAX_ERROR",
                &[("error", "'QUALIFY'".to_string()), ("hint", String::new())],
            ),
        }
    }

    fn range_cast(&self, key: &DataType) -> bool {
        !self.range_kept.rule.contains(&key.sql().as_str())
    }

    fn range_pair(&self, key: &DataType, bound: &DataType) -> bool {
        match (key, bound) {
            (
                DataType::Date,
                DataType::Integer | DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_),
            ) => true,
            (DataType::Timestamp | DataType::TimestampNtz, found) => is_interval(found),
            (key, bound) => key.equals_ignore_field_ids(bound),
        }
    }

    fn accepts(&self, unit: FrameUnit, bound: &DataType) -> bool {
        match unit {
            FrameUnit::Rows => bound.sql() == self.rows_type.rule,
            FrameUnit::Range => is_numeric(bound) || is_interval(bound),
        }
    }

    fn name(&self, name: &WindowName<'_>) -> String {
        let mut parts: Vec<String> = Vec::new();
        if !name.partition.is_empty() {
            parts.push(format!("PARTITION BY {}", name.partition.join(", ")));
        }
        if !name.order.is_empty() {
            let keys: Vec<String> = name
                .order
                .iter()
                .map(|(key, ascending, nulls_first)| {
                    format!(
                        "{key} {} {}",
                        if *ascending { "ASC" } else { "DESC" },
                        if *nulls_first {
                            "NULLS FIRST"
                        } else {
                            "NULLS LAST"
                        }
                    )
                })
                .collect();
            parts.push(format!("ORDER BY {}", keys.join(", ")));
        }
        let unit = match name.unit {
            FrameUnit::Rows => "ROWS",
            FrameUnit::Range => "RANGE",
        };
        parts.push(format!(
            "{unit} BETWEEN {} AND {}",
            bound_text(&name.bounds[0]),
            bound_text(&name.bounds[1])
        ));
        format!("{} OVER ({})", name.function, parts.join(" "))
    }
}
