use repark_analyzer::{CastForm, FieldName, OrderStyle, OutputNames, Shape, Subqueried};
use repark_error::stack::{Depth, descend};
use repark_function_api::{FunctionId, Origin};
use repark_types::{DecimalValue, Scalar};

use crate::operators::{Style, style_of};

pub struct SparkOutputNames;

pub const OUTPUT_CELLS: &[(&str, &str)] = &[
    ("alias", "n.ci.0019"),
    ("column as written", "b.ci.0002"),
    ("path, last written part", "b.ci.0004"),
    ("map value by a dotted name", "n.ci.0014"),
    ("element", "b.ci.0008"),
    ("struct field by key", "n.ci.0016"),
    ("nested path in an element", "n.ci.0018"),
    ("star", "b.ci.0121"),
    ("integer literal", "n.ci.0029"),
    ("decimal literal", "n.ci.0031"),
    ("string literal", "n.ci.0034"),
    ("null literal", "n.ci.0036"),
    ("boolean literal", "n.ci.0037"),
    ("date literal", "n.ci.0038"),
    ("binary literal", "n.ci.0040"),
    ("interval literal", "n.ci.0041"),
];

const PLAIN_EXPONENT: i64 = -6;

fn decimal(value: DecimalValue) -> Option<String> {
    let scale = usize::from(value.data_type().scale());
    let unscaled = value.unscaled();
    let digits = unscaled.unsigned_abs().to_string();
    let adjusted = i64::try_from(digits.len()).ok()? - 1 - i64::try_from(scale).ok()?;
    let sign = if unscaled < 0 { "-" } else { "" };
    if adjusted < PLAIN_EXPONENT {
        let mut chars = digits.chars();
        let first = chars.next()?;
        let rest = chars.as_str();
        return Some(if rest.is_empty() {
            format!("{sign}{first}E{adjusted}")
        } else {
            format!("{sign}{first}.{rest}E{adjusted}")
        });
    }
    if scale == 0 {
        return Some(format!("{sign}{digits}"));
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    Some(format!("{sign}{whole}.{fraction}"))
}

fn written_number(sql: &str, type_name: &str) -> Option<String> {
    sql.strip_prefix("CAST('")?
        .strip_suffix(&format!("' AS {type_name})"))
        .map(str::to_string)
}

fn literal(value: &Scalar) -> Option<String> {
    match value {
        Scalar::Null(_) => Some("NULL".to_string()),
        Scalar::String(text, collation) if *collation == repark_types::Collation::utf8_binary() => {
            Some(text.clone())
        }
        Scalar::Boolean(flag) => Some(flag.to_string()),
        Scalar::Byte(number) => Some(number.to_string()),
        Scalar::Short(number) => Some(number.to_string()),
        Scalar::Integer(number) => Some(number.to_string()),
        Scalar::Long(number) => Some(number.to_string()),
        Scalar::Decimal(number) => decimal(*number),
        Scalar::String(..)
        | Scalar::Date(_)
        | Scalar::Binary(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_) => Some(value.sql()),
        Scalar::Double(_) => {
            let sql = value.sql();
            written_number(&sql, "DOUBLE").or_else(|| {
                Some(
                    sql.strip_suffix('D')
                        .map_or_else(|| sql.clone(), str::to_string),
                )
            })
        }
        Scalar::Float(_) => written_number(&value.sql(), "FLOAT"),
        Scalar::Char(_)
        | Scalar::CalendarInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => None,
    }
}

fn fill(template: &str, arguments: &[String]) -> String {
    let mut out = String::with_capacity(template.len());
    for (at, part) in template.split('\u{1}').enumerate() {
        if at % 2 == 1 {
            let found = part
                .parse::<usize>()
                .ok()
                .and_then(|index| arguments.get(index));
            out.push_str(found.map_or(part, String::as_str));
        } else {
            out.push_str(part);
        }
    }
    out
}

fn joined(arguments: &[Shape], sql: bool, depth: Depth) -> Option<String> {
    let parts: Option<Vec<String>> = arguments
        .iter()
        .map(|shape| printed(shape, sql, depth))
        .collect();
    Some(parts?.join(", "))
}

fn call(function: &str, arguments: &[Shape], sql: bool, depth: Depth) -> Option<String> {
    let at = |index: usize| {
        arguments
            .get(index)
            .and_then(|shape| printed(shape, sql, depth))
    };
    Some(match (style_of(function), arguments) {
        (Style::Infix(symbol), [_, _]) => format!("({} {symbol} {})", at(0)?, at(1)?),
        (Style::Prefix(symbol), [_]) => format!("({symbol} {})", at(0)?),
        (Style::Bare(symbol), [_]) => format!("{symbol}{}", at(0)?),
        (Style::Postfix(words), [_]) => format!("({} {words})", at(0)?),
        (Style::Like(word), [_, _]) => format!("{} {word} {}", at(0)?, at(1)?),
        (Style::In, [_, rest @ ..]) => format!("({} IN ({}))", at(0)?, joined(rest, sql, depth)?),
        (
            Style::Infix(_)
            | Style::Prefix(_)
            | Style::Bare(_)
            | Style::Postfix(_)
            | Style::Like(_)
            | Style::In
            | Style::Function,
            _,
        ) => format!("{function}({})", joined(arguments, sql, depth)?),
    })
}

pub const CAST_FUNCTIONS: &[&str] = &[
    "boolean",
    "tinyint",
    "smallint",
    "int",
    "bigint",
    "float",
    "double",
    "decimal",
    "string",
    "binary",
    "date",
    "timestamp",
];

const VARIABLE: &str = "namedlambdavariable()";

fn written_cast(function: &FunctionId) -> bool {
    matches!(function.origin(), Origin::Builtin) && CAST_FUNCTIONS.contains(&function.name())
}

fn is_extract(function: &FunctionId) -> bool {
    matches!(function.origin(), Origin::Builtin) && function.name() == "extract"
}

fn spelled_only(function: &FunctionId, arguments: &[Shape]) -> bool {
    matches!(function.origin(), Origin::Builtin)
        && match function.name() {
            "current_time" => arguments.is_empty(),
            "try_to_time" => true,
            _ => false,
        }
}

fn named(shape: &Shape) -> bool {
    matches!(
        shape,
        Shape::Column(_) | Shape::Path(_) | Shape::Alias(_) | Shape::Outer(_)
    )
}

fn printed_within_group(
    aggregate: &Shape,
    order: &[repark_analyzer::ShapedOrder],
    style: OrderStyle,
    sql: bool,
    depth: Depth,
) -> Option<String> {
    let mut keys = Vec::with_capacity(order.len());
    for item in order {
        let value = printed(&item.value, sql, depth)?;
        let formatted = match style {
            OrderStyle::Full => {
                let direction = if item.ascending { "ASC" } else { "DESC" };
                let nulls = if item.nulls_first {
                    "NULLS FIRST"
                } else {
                    "NULLS LAST"
                };
                format!("{value} {direction} {nulls}")
            }
            OrderStyle::Direction => {
                if item.ascending {
                    value
                } else {
                    format!("{value} DESC")
                }
            }
            OrderStyle::Inverted => {
                if item.ascending {
                    format!("{value} DESC")
                } else {
                    value
                }
            }
        };
        keys.push(formatted);
    }
    Some(format!(
        "{} WITHIN GROUP (ORDER BY {})",
        printed(aggregate, sql, depth)?,
        keys.join(", ")
    ))
}

fn printed_filtered(
    aggregate: &Shape,
    condition: &Shape,
    sql: bool,
    depth: Depth,
) -> Option<String> {
    Some(format!(
        "{} FILTER (WHERE {})",
        printed(aggregate, sql, depth)?,
        printed(condition, sql, depth)?
    ))
}

fn printed_case(
    branches: &[(Shape, Shape)],
    otherwise: Option<&Shape>,
    sql: bool,
    depth: Depth,
) -> Option<String> {
    let mut out = String::from("CASE");
    for (condition, value) in branches {
        out.push_str(" WHEN ");
        out.push_str(&printed(condition, sql, depth)?);
        out.push_str(" THEN ");
        out.push_str(&printed(value, sql, depth)?);
    }
    if let Some(value) = otherwise {
        out.push_str(" ELSE ");
        out.push_str(&printed(value, sql, depth)?);
    }
    out.push_str(" END");
    Some(out)
}

fn printed(shape: &Shape, sql: bool, depth: Depth) -> Option<String> {
    descend(depth, |next| printed_at(shape, sql, next))
}

fn printed_at(shape: &Shape, sql: bool, depth: Depth) -> Option<String> {
    match shape {
        Shape::Alias(name) | Shape::Column(name) | Shape::Expanded(name) => Some(name.clone()),
        Shape::Path(parts) => Some(parts.join(".")),
        Shape::Outer(path) => Some(format!("outer({})", path.join("."))),
        Shape::Field { input, key } => Some(format!("{}.{key}", printed(input, sql, depth)?)),
        Shape::Element { input, key } => Some(format!(
            "{}[{}]",
            printed(input, sql, depth)?,
            printed(key, sql, depth)?
        )),
        Shape::Literal(value) if sql => Some(value.sql()),
        Shape::Literal(value) => literal(value),
        Shape::Call {
            spelled: Some(template),
            arguments,
            ..
        } => {
            let texts: Option<Vec<String>> = arguments
                .iter()
                .map(|shape| printed(shape, sql, depth))
                .collect();
            Some(fill(template, &texts?))
        }
        Shape::Call {
            function,
            arguments,
            spelled: None,
        } => match arguments.as_slice() {
            _ if spelled_only(function, arguments) => None,
            [input] if written_cast(function) => printed(input, sql, depth),
            [unit, input] if is_extract(function) => Some(format!(
                "extract({} FROM {})",
                printed(unit, sql, depth)?,
                printed(input, sql, depth)?
            )),
            _ => call(function.name(), arguments, sql, depth),
        },
        Shape::Filtered {
            aggregate,
            condition,
        } => printed_filtered(aggregate, condition, sql, depth),
        Shape::WithinGroup {
            aggregate,
            order,
            style,
            ..
        } => printed_within_group(aggregate, order, *style, sql, depth),
        Shape::Cast {
            input,
            target,
            form,
        } => {
            let word = match form {
                CastForm::Try => "TRY_CAST",
                CastForm::Cast => "CAST",
            };
            if matches!(
                target,
                repark_types::DataType::Array { .. }
                    | repark_types::DataType::Map { .. }
                    | repark_types::DataType::Struct(_)
            ) {
                return printed(input, sql, depth);
            }
            Some(format!(
                "{word}({} AS {})",
                printed(input, sql, depth)?,
                target.sql()
            ))
        }
        Shape::Case {
            branches,
            otherwise,
        } => printed_case(branches, otherwise.as_deref(), sql, depth),
        Shape::Collate { input, collation } => Some(format!(
            "collate({}, {collation})",
            printed(input, sql, depth)?
        )),
        Shape::Variable => Some(VARIABLE.to_string()),
        Shape::Lambda { body, arity } => {
            let mut parts = vec![printed(body, sql, depth)?];
            parts.extend(std::iter::repeat_n(VARIABLE.to_string(), *arity));
            Some(format!("lambdafunction({})", parts.join(", ")))
        }
        Shape::Subquery(Subqueried::Scalar(outer)) => {
            Some(format!("scalarsubquery({})", outer.join(", ")))
        }
        Shape::Subquery(Subqueried::Exists(outer)) => Some(format!("exists({})", outer.join(", "))),
        Shape::Subquery(Subqueried::In(values, outer)) => {
            let value = match values.as_slice() {
                [single] => printed(single, sql, depth)?,
                _ => format!("named_struct({})", named_values(values, sql, depth)?),
            };
            Some(format!("({value} IN (listquery({})))", outer.join(", ")))
        }
    }
}

fn named_values(values: &[Shape], sql: bool, depth: Depth) -> Option<String> {
    let mut parts = Vec::with_capacity(values.len());
    for value in values {
        let text = printed(value, sql, depth)?;
        let key = if let Shape::Column(name) | Shape::Alias(name) = value {
            name.clone()
        } else if let Shape::Path(path) = value {
            path.last().cloned().unwrap_or_default()
        } else {
            text.clone()
        };
        parts.push(format!("'{key}', {text}"));
    }
    Some(parts.join(", "))
}

impl OutputNames for SparkOutputNames {
    fn name(&self, shape: &Shape) -> Option<String> {
        match shape {
            Shape::Alias(name) | Shape::Column(name) | Shape::Expanded(name) => Some(name.clone()),
            Shape::Path(parts) | Shape::Outer(parts) => parts.last().cloned(),
            Shape::Cast { input, .. } if named(input) => self.name(input),
            Shape::Field { .. }
            | Shape::Element { .. }
            | Shape::Literal(_)
            | Shape::Call { .. }
            | Shape::Filtered { .. }
            | Shape::WithinGroup { .. }
            | Shape::Cast { .. }
            | Shape::Case { .. }
            | Shape::Collate { .. }
            | Shape::Subquery(_)
            | Shape::Lambda { .. }
            | Shape::Variable => printed(shape, false, Depth::START),
        }
    }

    fn sql(&self, shape: &Shape) -> Option<String> {
        printed(shape, false, Depth::START)
    }

    fn field(&self, argument: &repark_plan_spec::Expr, place: usize, zipped: bool) -> FieldName {
        crate::fields::field(argument, place, zipped)
    }

    fn spoken(&self, written: &str, count: usize) -> Option<String> {
        SYNONYMS
            .iter()
            .find(|row| row.written.eq_ignore_ascii_case(written))
            .and_then(|row| row.template(count))
    }
}

pub enum SynonymForm {
    Listed,
    From,
    Euler,
    Scaled,
}

pub struct Synonym {
    pub written: &'static str,
    pub word: &'static str,
    pub form: SynonymForm,
    pub cells: &'static [&'static str],
}

impl Synonym {
    #[must_use]
    pub fn template(&self, count: usize) -> Option<String> {
        let slots: Vec<String> = (0..count).map(|at| format!("\u{1}{at}\u{1}")).collect();
        match (&self.form, slots.as_slice()) {
            (SynonymForm::Listed, _) => Some(format!("{}({})", self.word, slots.join(", "))),
            (SynonymForm::From, [unit, input]) => {
                Some(format!("{}({unit} FROM {input})", self.word))
            }
            (SynonymForm::Euler, [input]) => Some(format!("{}(E(), {input})", self.word)),
            (SynonymForm::Scaled, [input, scale]) => {
                Some(format!("{}({input}, {scale})", self.word))
            }
            (SynonymForm::From | SynonymForm::Euler | SynonymForm::Scaled, _) => None,
        }
    }
}

const fn listed(written: &'static str, cells: &'static [&'static str]) -> Synonym {
    Synonym {
        written,
        word: written,
        form: SynonymForm::Listed,
        cells,
    }
}

pub const SYNONYMS: &[Synonym] = &[
    listed("bit_get", &["nm.N042", "nm.N043", "nm.N044", "nm.N045"]),
    listed("cardinality", &["nm.N046", "nm.N047", "nm.N048"]),
    Synonym {
        written: "ceil",
        word: "ceil",
        form: SynonymForm::Scaled,
        cells: &[
            "nm.N547", "nm.N548", "nm.N549", "nm.N550", "nm.N551", "nm.N552", "nm.N553", "nm.N554",
            "nm.N563", "nm.N565", "nm.N567", "nm.N571",
        ],
    },
    listed("ceiling", &["nm.N057", "nm.N058", "nm.N059", "nm.N060"]),
    listed("char", &["nm.N061", "nm.N062", "nm.N063", "nm.N064"]),
    listed("character_length", &["nm.N065", "nm.N066", "nm.N067"]),
    listed("char_length", &["nm.N068", "nm.N069", "nm.N070"]),
    listed("date_diff", &["nm.N094", "nm.N095", "nm.N096", "nm.N097"]),
    Synonym {
        written: "datepart",
        word: "datepart",
        form: SynonymForm::From,
        cells: &["nm.N098", "nm.N099", "nm.N100", "nm.N101"],
    },
    listed("day", &["nm.N102", "nm.N103", "nm.N104"]),
    Synonym {
        written: "floor",
        word: "floor",
        form: SynonymForm::Scaled,
        cells: &[
            "nm.N555", "nm.N556", "nm.N557", "nm.N558", "nm.N559", "nm.N560", "nm.N561", "nm.N562",
            "nm.N564", "nm.N566", "nm.N568", "nm.N570",
        ],
    },
    listed("ifnull", &["nm.N145", "nm.N146", "nm.N147", "nm.N148"]),
    listed("lcase", &["nm.N153", "nm.N154", "nm.N155"]),
    listed("len", &["nm.N156", "nm.N157", "nm.N158"]),
    Synonym {
        written: "log",
        word: "LOG",
        form: SynonymForm::Euler,
        cells: &[
            "nm.N162", "nm.N163", "nm.N164", "nm.N530", "nm.N531", "nm.N532", "nm.N533",
        ],
    },
    listed("negative", &["nm.N182", "nm.N183", "nm.N184", "nm.N185"]),
    listed("position", &["nm.N204"]),
    listed("pow", &["nm.N209", "nm.N210", "nm.N211", "nm.N212"]),
    listed("printf", &["nm.N217", "nm.N218", "nm.N219", "nm.N220"]),
    Synonym {
        written: "regexp",
        word: "REGEXP",
        form: SynonymForm::Listed,
        cells: &["nm.N231", "nm.N232", "nm.N233"],
    },
    listed("sha", &["nm.N244", "nm.N245", "nm.N246"]),
    listed("sign", &["nm.N247", "nm.N248", "nm.N249", "nm.N250"]),
    listed("substr", &["nm.N278", "nm.N279", "nm.N280"]),
    listed("ucase", &["nm.N290", "nm.N291", "nm.N292"]),
];

pub struct Spelling {
    pub function: &'static str,
    pub arity: usize,
    pub template: &'static str,
    pub cells: &'static [&'static str],
}

pub const SPELLINGS: &[Spelling] = &[
    Spelling {
        function: "current_time",
        arity: 0,
        template: "current_time(6)",
        cells: &["fn.current_time.0:0"],
    },
    Spelling {
        function: "try_to_time",
        arity: 1,
        template: "try_to_time(to_time(\u{1}0\u{1}))",
        cells: &["time.try_to_time.0:4"],
    },
    Spelling {
        function: "try_to_time",
        arity: 2,
        template: "try_to_time(to_time(\u{1}0\u{1}, \u{1}1\u{1}))",
        cells: &["time.try_to_time.1:4"],
    },
    Spelling {
        function: "if",
        arity: 3,
        template: "(IF(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1}))",
        cells: &["common.if:0,0"],
    },
    Spelling {
        function: "from_json",
        arity: 2,
        template: "from_json(\u{1}0\u{1})",
        cells: &["fn.from_json.0:0"],
    },
    Spelling {
        function: "from_json",
        arity: 3,
        template: "from_json(\u{1}0\u{1})",
        cells: &["fn.from_json.0:0"],
    },
    Spelling {
        function: "from_csv",
        arity: 2,
        template: "from_csv(\u{1}0\u{1})",
        cells: &["fn.from_csv.0:0"],
    },
    Spelling {
        function: "from_csv",
        arity: 3,
        template: "from_csv(\u{1}0\u{1})",
        cells: &["fn.from_csv.0:0"],
    },
    Spelling {
        function: "from_xml",
        arity: 2,
        template: "from_xml(\u{1}0\u{1})",
        cells: &["fn.from_xml.0:0"],
    },
    Spelling {
        function: "from_xml",
        arity: 3,
        template: "from_xml(\u{1}0\u{1})",
        cells: &["fn.from_xml.0:0"],
    },
    Spelling {
        function: "try_make_timestamp",
        arity: 7,
        template: "try_make_timestamp(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1}, \u{1}3\u{1}, \u{1}4\u{1}, \u{1}5\u{1})",
        cells: &["fn.try_make_timestamp.7.0:0"],
    },
    Spelling {
        function: "make_timestamp_ltz",
        arity: 2,
        template: "make_timestamp(\u{1}0\u{1}, \u{1}1\u{1})",
        cells: &["c1.f1009:0"],
    },
    Spelling {
        function: "make_timestamp_ltz",
        arity: 3,
        template: "make_timestamp(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1})",
        cells: &["c1.f440:0"],
    },
    Spelling {
        function: "try_make_timestamp_ltz",
        arity: 2,
        template: "make_timestamp(\u{1}0\u{1}, \u{1}1\u{1})",
        cells: &["c1.f1323:0"],
    },
    Spelling {
        function: "try_make_timestamp_ltz",
        arity: 3,
        template: "make_timestamp(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1})",
        cells: &["c1.f551:0"],
    },
    Spelling {
        function: "try_make_timestamp_ntz",
        arity: 2,
        template: "try_make_timestamp_ntz(make_timestamp_ntz(\u{1}0\u{1}, \u{1}1\u{1}))",
        cells: &["c1.f1330:0"],
    },
    Spelling {
        function: "array_sort",
        arity: 1,
        template: "array_sort(\u{1}0\u{1}, lambdafunction((IF(((namedlambdavariable() IS NULL) AND (namedlambdavariable() IS NULL)), 0, (IF((namedlambdavariable() IS NULL), 1, (IF((namedlambdavariable() IS NULL), -1, (IF((namedlambdavariable() < namedlambdavariable()), -1, (IF((namedlambdavariable() > namedlambdavariable()), 1, 0)))))))))), namedlambdavariable(), namedlambdavariable()))",
        cells: &["fn.array_sort.1.0:38"],
    },
    Spelling {
        function: "aggregate",
        arity: 3,
        template: "aggregate(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1}, lambdafunction(namedlambdavariable(), namedlambdavariable()))",
        cells: &["fn.aggregate.x:38"],
    },
    Spelling {
        function: "reduce",
        arity: 3,
        template: "reduce(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1}, lambdafunction(namedlambdavariable(), namedlambdavariable()))",
        cells: &["fn.reduce.x:38"],
    },
    Spelling {
        function: "approx_top_k_combine",
        arity: 1,
        template: "approx_top_k_combine(\u{1}0\u{1}, -1)",
        cells: &["sk2.approx_top_k_combine.s:18"],
    },
];
