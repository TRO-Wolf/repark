use repark_analyzer::{
    BoundText, Edge, FixedFrame, FrameCheck, FrameFault, FrameUnit, WindowArgument, WindowName,
    WindowPlace, WindowRefusal, WindowRules,
};
use repark_error::Error;
use repark_function_api::DOC_ROOT;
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
    pub range_types: Cited<&'static str>,
    pub negated_offset: Cited<&'static [(&'static str, usize)]>,
    pub null_flag: Cited<&'static [(&'static str, usize)]>,
    pub flag_suffix: Cited<&'static [(&'static str, &'static str)]>,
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
    range_types: Cited {
        rule: "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\")",
        cells: &[],
    },
    negated_offset: Cited {
        rule: &[("lag", 1)],
        cells: &[],
    },
    null_flag: Cited {
        rule: &[
            ("nth_value", 2),
            ("first", 1),
            ("last", 1),
            ("any_value", 1),
        ],
        cells: &[
            "a3e.s1.clauses1833",
            "a3e.s1.clauses1857",
            "a3e.s1.clauses1864",
            "a3e.s1.clauses1871",
            "a3e.s1.clauses1886",
        ],
    },
    flag_suffix: Cited {
        rule: &[("nth_value", " ignore nulls")],
        cells: &[
            "a3e.s1.clauses1883",
            "a3e.s1.clauses1884",
            "a3e.s1.clauses1885",
        ],
    },
};

fn unsupported_syntax(name: &str, syntax: &str) -> Error {
    spark_error(
        "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
        &[
            ("prettyName", format!("`{name}`")),
            ("syntax", syntax.to_string()),
        ],
    )
}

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

    fn null_flag(&self, function: &str) -> Option<usize> {
        self.null_flag
            .rule
            .iter()
            .find(|(name, _)| *name == function)
            .map(|(_, at)| *at)
    }

    fn flag_suffix(&self, function: &str) -> Option<&'static str> {
        self.flag_suffix
            .rule
            .iter()
            .find(|(name, _)| *name == function)
            .map(|(_, suffix)| *suffix)
    }

    fn refuse(&self, refusal: &WindowRefusal) -> Error {
        match refusal {
            WindowRefusal::Misplaced(place, sql) => {
                let name = self
                    .misplaced
                    .rule
                    .iter()
                    .find(|(found, _)| found == place)
                    .map_or("UNSUPPORTED_EXPR_FOR_OPERATOR", |(_, name)| *name);
                match place {
                    WindowPlace::Where => spark_error(name, &[("clauseName", "WHERE".to_string())]),
                    WindowPlace::Having => {
                        spark_error(name, &[("clauseName", "HAVING".to_string())])
                    }
                    WindowPlace::Grouping | WindowPlace::Join | WindowPlace::Order => {
                        spark_error(name, &[("invalidExprSqls", quoted(sql))])
                    }
                    WindowPlace::Aggregate | WindowPlace::Window => spark_error(name, &[]),
                }
            }
            WindowRefusal::NotWindowFunction(sql) => {
                spark_error("UNSUPPORTED_EXPR_FOR_WINDOW", &[("sqlExpr", sql.clone())])
            }
            WindowRefusal::NotOrdered(function, arguments) => {
                let printed: Vec<String> = arguments
                    .iter()
                    .enumerate()
                    .map(|(at, argument)| self.argument_tree(function, at, argument))
                    .collect();
                let wf = format!("{function}({})", printed.join(", "));
                spark_error("_LEGACY_ERROR_TEMP_1037", &[("wf", wf)])
            }
            WindowRefusal::FrameMismatch(required, unit, bounds) => spark_error(
                "_LEGACY_ERROR_TEMP_1036",
                &[
                    ("wf", frame_tree(*unit, bounds)),
                    ("required", required_tree(*required)),
                ],
            ),
            WindowRefusal::OffsetFrame(name) => {
                spark_error("_LEGACY_ERROR_TEMP_1035", &[("prettyName", name.clone())])
            }
            WindowRefusal::Distinct(sql) => spark_error(
                "DISTINCT_WINDOW_FUNCTION_UNSUPPORTED",
                &[("windowExpr", sql.clone())],
            ),
            WindowRefusal::Filter => spark_error("_LEGACY_ERROR_TEMP_1030", &[]),
            WindowRefusal::DistinctClause(name) => unsupported_syntax(name, "DISTINCT"),
            WindowRefusal::FilterClause(name) => unsupported_syntax(name, "FILTER CLAUSE"),
            WindowRefusal::NullsClause(name) => unsupported_syntax(name, "IGNORE NULLS"),
            WindowRefusal::Frame(fault) => self.frame_fault(fault),
            WindowRefusal::Unorderable(sql, data_type) => spark_error(
                "EXPRESSION_TYPE_IS_NOT_ORDERABLE",
                &[
                    ("expr", sql.clone()),
                    ("exprType", quoted(&data_type.sql())),
                ],
            ),
            WindowRefusal::LateralAlias => {
                spark_error("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW", &[])
            }
            WindowRefusal::Missing(name) => spark_error(
                "MISSING_WINDOW_SPECIFICATION",
                &[
                    ("windowName", name.clone()),
                    ("docroot", DOC_ROOT.to_string()),
                ],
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
        let spec = spec_text(name.partition, name.order, name.unit, &name.bounds);
        format!("{} OVER ({spec})", name.function)
    }
}

fn spec_text(
    partition: &[String],
    order: &[(String, bool, bool)],
    unit: FrameUnit,
    bounds: &[BoundText; 2],
) -> String {
    let mut parts: Vec<String> = Vec::new();
    if !partition.is_empty() {
        parts.push(format!("PARTITION BY {}", partition.join(", ")));
    }
    if !order.is_empty() {
        parts.push(format!("ORDER BY {}", order_keys(order).join(", ")));
    }
    parts.push(frame_text(unit, bounds));
    parts.join(" ")
}

fn order_keys(order: &[(String, bool, bool)]) -> Vec<String> {
    order
        .iter()
        .map(|(key, ascending, nulls_first)| {
            let direction = if *ascending { "ASC" } else { "DESC" };
            let nulls = if *nulls_first {
                "NULLS FIRST"
            } else {
                "NULLS LAST"
            };
            format!("{key} {direction} {nulls}")
        })
        .collect()
}

fn frame_text(unit: FrameUnit, bounds: &[BoundText; 2]) -> String {
    format!(
        "{} BETWEEN {} AND {}",
        unit_text(unit),
        bound_text(&bounds[0]),
        bound_text(&bounds[1])
    )
}

fn unit_text(unit: FrameUnit) -> &'static str {
    match unit {
        FrameUnit::Rows => "ROWS",
        FrameUnit::Range => "RANGE",
    }
}

fn quoted(text: &str) -> String {
    format!("\"{text}\"")
}

fn bound_value(bound: &BoundText) -> String {
    match bound {
        BoundText::Edge(edge) => edge_text(*edge).to_string(),
        BoundText::Preceding(value) => format!("(- {value})"),
        BoundText::Following(value) => value.clone(),
    }
}

fn edge_tree(edge: Edge) -> &'static str {
    match edge {
        Edge::UnboundedPreceding => "unboundedpreceding$()",
        Edge::CurrentRow => "currentrow$()",
        Edge::UnboundedFollowing => "unboundedfollowing$()",
    }
}

fn unit_tree(unit: FrameUnit) -> &'static str {
    match unit {
        FrameUnit::Rows => "RowFrame",
        FrameUnit::Range => "RangeFrame",
    }
}

fn frame_tree(unit: FrameUnit, bounds: &[BoundText; 2]) -> String {
    let tree = |bound: &BoundText| match bound {
        BoundText::Edge(edge) => edge_tree(*edge).to_string(),
        BoundText::Preceding(value) => format!("-{value}"),
        BoundText::Following(value) => value.clone(),
    };
    format!(
        "specifiedwindowframe({}, {}, {})",
        unit_tree(unit),
        tree(&bounds[0]),
        tree(&bounds[1])
    )
}

fn required_tree(required: FixedFrame) -> String {
    match required {
        FixedFrame::Edges(unit, start, end) => format!(
            "specifiedwindowframe({}, {}, {})",
            unit_tree(unit),
            edge_tree(start),
            edge_tree(end)
        ),
        FixedFrame::Offset(offset) => offset.to_string(),
    }
}

impl WindowTable {
    fn argument_tree(&self, function: &str, at: usize, argument: &WindowArgument) -> String {
        let text = match argument {
            WindowArgument::Column(name) | WindowArgument::Other(name) => name.clone(),
            WindowArgument::Literal(Scalar::Null(_)) => "null".to_string(),
            WindowArgument::Literal(Scalar::Integer(value)) => value.to_string(),
            WindowArgument::Literal(Scalar::Long(value)) => value.to_string(),
            WindowArgument::Literal(Scalar::Boolean(value)) => value.to_string(),
            WindowArgument::Literal(_) => String::new(),
        };
        let negated = self
            .negated_offset
            .rule
            .iter()
            .any(|(name, position)| *name == function && *position == at);
        if negated { format!("-{text}") } else { text }
    }

    fn frame_fault(&self, fault: &FrameFault) -> Error {
        let checks = self.frame_checks.rule;
        let frame = quoted(&frame_text(fault.unit, &fault.bounds));
        let spec = quoted(&format!(
            "({})",
            spec_text(&fault.partition, &fault.order, fault.unit, &fault.bounds)
        ));
        let type_of = |at: usize| {
            fault
                .types
                .get(at)
                .and_then(Option::as_ref)
                .map(|found| quoted(&found.sql()))
                .unwrap_or_default()
        };
        match fault.check {
            FrameCheck::InvalidBound => spark_error(
                checks[0],
                &[
                    ("sqlExpr", frame),
                    ("lower", quoted(&bound_value(&fault.bounds[0]))),
                    ("upper", quoted(&bound_value(&fault.bounds[1]))),
                ],
            ),
            FrameCheck::WrongComparison => spark_error(
                checks[1],
                &[
                    ("sqlExpr", frame),
                    ("comparison", "less than or equal".to_string()),
                ],
            ),
            FrameCheck::UnacceptedType(at) => {
                let expected = match fault.unit {
                    FrameUnit::Rows => quoted(self.rows_type.rule),
                    FrameUnit::Range => self.range_types.rule.to_string(),
                };
                spark_error(
                    checks[2],
                    &[
                        ("sqlExpr", frame),
                        (
                            "location",
                            if at == 0 { "lower" } else { "upper" }.to_string(),
                        ),
                        ("exprType", type_of(at)),
                        ("expectedType", expected),
                    ],
                )
            }
            FrameCheck::RangeWithoutOrder => spark_error(checks[3], &[("sqlExpr", spec)]),
            FrameCheck::RangeMultiOrder => spark_error(
                checks[4],
                &[
                    ("sqlExpr", spec),
                    ("orderSpec", order_keys(&fault.order).join(",")),
                ],
            ),
            FrameCheck::RangeInvalidType => {
                let key = fault
                    .key
                    .as_ref()
                    .map(|key| quoted(&key.sql()))
                    .unwrap_or_default();
                let bound = fault
                    .types
                    .iter()
                    .flatten()
                    .next()
                    .map(|found| quoted(&found.sql()))
                    .unwrap_or_default();
                spark_error(
                    checks[5],
                    &[
                        ("sqlExpr", spec),
                        ("orderSpecType", key),
                        ("valueBoundaryType", bound),
                    ],
                )
            }
        }
    }
}
