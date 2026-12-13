use std::fmt::Write as _;

use repark_error::{Error, QueryContext};
use repark_plan_spec::{
    CallScope, CastMode, Expr, ExprKind, FrameBound, FrameKind, GroupingKind, LikeKind, Name,
    NestedView, NullOrder, NullTreatment, Origin, Parameter, Quantifier, SortDirection, SortItem,
    UnaryOp, WindowSpec, WrittenField, WrittenType,
};
use repark_types::{DataType, Metadata, MetadataValue, Scalar};

#[derive(Default)]
pub struct Shape {
    pub text: String,
    pub spans: Vec<String>,
}

pub fn quote(value: &str) -> String {
    let mut out = String::from("\"");
    for character in value.chars() {
        match character {
            '"' | '\\' => {
                out.push('\\');
                out.push(character);
            }
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn json_string(value: &str) -> String {
    let mut out = String::from("\"");
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            other if u32::from(other) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(other));
            }
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn metadata_json(metadata: &Metadata) -> String {
    let fields: Vec<String> = metadata
        .iter()
        .map(|(key, value)| {
            let shown = match value {
                MetadataValue::String(text) => json_string(text),
                MetadataValue::Long(number) => number.to_string(),
                MetadataValue::Boolean(flag) => flag.to_string(),
                MetadataValue::Null => "null".to_string(),
                MetadataValue::Double(number) => number.to_string(),
                MetadataValue::Metadata(inner) => metadata_json(inner),
                MetadataValue::Array(_) => "[]".to_string(),
            };
            format!("{}:{shown}", json_string(key))
        })
        .collect();
    format!("{{{}}}", fields.join(","))
}

pub fn data_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Struct(fields) => {
            let shown: Vec<String> = fields
                .iter()
                .map(|field| {
                    let mut text = format!(
                        "{}:{}",
                        quote(field.name()),
                        self::data_type(field.data_type())
                    );
                    if !field.nullable() {
                        text.push_str(" not null");
                    }
                    if !field.metadata().is_empty() {
                        let _ = write!(text, " meta={}", quote(&metadata_json(field.metadata())));
                    }
                    text
                })
                .collect();
            format!("struct<{}>", shown.join(","))
        }
        DataType::Array {
            element,
            contains_null,
        } => format!(
            "array<{}{}>",
            self::data_type(element),
            if *contains_null { "" } else { " not null" }
        ),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => format!(
            "map<{},{}{}>",
            self::data_type(key),
            self::data_type(value),
            if *value_contains_null {
                ""
            } else {
                " not null"
            }
        ),
        other => other.catalog_string(),
    }
}

fn written_fields(fields: &[WrittenField]) -> String {
    let shown: Vec<String> = fields
        .iter()
        .map(|field| {
            let mut text = format!("{}:{}", quote(&field.name), written(&field.data_type));
            if !field.nullable {
                text.push_str(" not null");
            }
            if !field.metadata.is_empty() {
                let _ = write!(text, " meta={}", quote(&metadata_json(&field.metadata)));
            }
            text
        })
        .collect();
    format!("struct<{}>", shown.join(","))
}

pub fn written(written: &WrittenType) -> String {
    match written {
        WrittenType::Spark(data_type) => self::data_type(data_type),
        WrittenType::Extension(extension) => extension.word().to_string(),
        WrittenType::Nested(nested) => match nested.view() {
            NestedView::Array {
                element,
                contains_null,
            } => format!(
                "array<{}{}>",
                self::written(element),
                if contains_null { "" } else { " not null" }
            ),
            NestedView::Map {
                key,
                value,
                value_contains_null,
            } => format!(
                "map<{},{}{}>",
                self::written(key),
                self::written(value),
                if value_contains_null { "" } else { " not null" }
            ),
            NestedView::Struct(fields) => written_fields(fields),
        },
    }
}

pub fn schema(fields: &[WrittenField]) -> String {
    written_fields(fields)
}

fn parts(names: &[String]) -> String {
    let shown: Vec<String> = names.iter().map(|name| quote(name)).collect();
    format!("({})", shown.join(" "))
}

pub fn multipart(names: &[String]) -> String {
    parts(names)
}

impl Shape {
    pub(crate) fn span(&mut self, origin: &Origin) {
        match origin.span() {
            Some(span) => self.spans.push(format!("{}:{}", span.start, span.stop)),
            None => self.spans.push("?:?".to_string()),
        }
    }

    pub(crate) fn open_loose(&mut self, kind: &str) {
        self.text.push('(');
        self.text.push_str(kind);
        self.spans.push("*".to_string());
    }

    pub(crate) fn open(&mut self, kind: &str, origin: &Origin) {
        self.text.push('(');
        self.text.push_str(kind);
        self.span(origin);
    }

    pub(crate) fn push(&mut self, text: &str) {
        self.text.push_str(text);
    }

    pub(crate) fn kids(&mut self, exprs: &[Expr]) {
        for expr in exprs {
            self.push(" ");
            self.expr(expr);
        }
    }

    pub(crate) fn sort(&mut self, item: &SortItem) {
        self.open("sort", &item.origin);
        let descending = matches!(item.direction, Some(SortDirection::Descending));
        self.push(if descending { " desc" } else { " asc" });
        let nulls_first = match &item.nulls {
            Some(NullOrder::NullsFirst) => true,
            Some(NullOrder::NullsLast) => false,
            None => !descending,
        };
        self.push(if nulls_first {
            " nulls_first "
        } else {
            " nulls_last "
        });
        self.expr(&item.value);
        self.push(")");
    }

    pub(crate) fn bound(&mut self, bound: &FrameBound) {
        match bound {
            FrameBound::UnboundedPreceding => self.push("unbounded_preceding"),
            FrameBound::UnboundedFollowing => self.push("unbounded_following"),
            FrameBound::CurrentRow => self.push("current_row"),
            FrameBound::Value { offset } => self.expr(offset),
        }
    }

    pub(crate) fn window(&mut self, spec: &WindowSpec) {
        match spec {
            WindowSpec::Named { name } => self.push(&format!("(ref {})", quote(name))),
            WindowSpec::Inline {
                partition_by,
                order_by,
                frame,
            } => {
                self.push("(spec (partition");
                self.kids(partition_by);
                self.push(") (order");
                for item in order_by {
                    self.push(" ");
                    self.sort(item);
                }
                self.push(")");
                if let Some(frame) = frame {
                    let kind = match frame.kind {
                        FrameKind::Rows => "rows",
                        FrameKind::Range => "range",
                    };
                    self.push(&format!(" (frame {kind} "));
                    self.bound(&frame.lower);
                    self.push(" ");
                    self.bound(&frame.upper);
                    self.push(")");
                }
                self.push(")");
            }
        }
    }

    pub(crate) fn name(&mut self, name: &Name) {
        match name {
            Name::Parts(names) => self.push(&parts(names)),
            Name::Computed(expr) => {
                self.push("(ident ");
                self.expr(expr);
                self.push(")");
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per expression kind of the shape table"
    )]
    pub fn expr(&mut self, expr: &Expr) {
        let origin = &expr.origin;
        match &expr.kind {
            ExprKind::Column { name, .. } => {
                self.open("col", origin);
                self.push(" ");
                self.name(name);
                self.push(")");
            }
            ExprKind::Regex { pattern, table, .. } => {
                self.open("regex", origin);
                let table = table.as_deref().map_or("-".to_string(), quote);
                self.push(&format!(" {} {table})", quote(pattern)));
            }
            ExprKind::Star {
                qualifier,
                except,
                replace,
                ..
            } => {
                self.open("star", origin);
                self.push(" ");
                self.push(&parts(qualifier));
                if !except.is_empty() || !replace.is_empty() {
                    self.push(" (except");
                    for names in except {
                        self.push(" ");
                        self.push(&parts(names));
                    }
                    self.push(")");
                }
                if !replace.is_empty() {
                    self.push(" (replace");
                    self.kids(replace);
                    self.push(")");
                }
                self.push(")");
            }
            ExprKind::PipeExpression {
                value,
                aggregate,
                clause,
            } => {
                self.open("pipeexpr", origin);
                self.push(if *aggregate { " agg " } else { " noagg " });
                self.push(&quote(clause));
                self.push(" ");
                self.expr(value);
                self.push(")");
            }
            ExprKind::PipeOrdinal { ordinal } => {
                self.open("pipeordinal", origin);
                self.push(&format!(" {ordinal})"));
            }
            ExprKind::Literal { value } => {
                if matches!(value, Scalar::Boolean(_)) {
                    self.open_loose("lit");
                } else {
                    self.open("lit", origin);
                }
                let shown = match value {
                    Scalar::Timestamp(micros) => format!("#{micros}"),
                    other => other.sql(),
                };
                self.push(&format!(
                    " {} {})",
                    quote(&data_type(&value.data_type())),
                    quote(&shown)
                ));
            }
            ExprKind::Parameter { marker } => {
                self.open("param", origin);
                match marker {
                    Parameter::Named { name } => {
                        self.push(&format!(" {})", quote(&format!(":{name}"))));
                    }
                    Parameter::Positional { index } => self.push(&format!(" ?{index})")),
                }
            }
            ExprKind::Unary { op, operand } => {
                let kind = match op {
                    UnaryOp::Negate => "neg",
                    UnaryOp::Plus => "pos",
                    UnaryOp::Not => "not",
                    UnaryOp::BitwiseNot => "bitnot",
                    UnaryOp::IsNull => "isnull",
                    UnaryOp::IsNotNull => "isnotnull",
                    UnaryOp::IsUnknown => "isunknown",
                    UnaryOp::IsNotUnknown => "isnotunknown",
                    UnaryOp::IsTrue => "istrue",
                    UnaryOp::IsNotTrue => "isnottrue",
                    UnaryOp::IsFalse => "isfalse",
                    UnaryOp::IsNotFalse => "isnotfalse",
                };
                self.open(kind, origin);
                self.push(" ");
                self.expr(operand);
                self.push(")");
            }
            ExprKind::Binary { op, left, right } => {
                let kind = match op {
                    repark_plan_spec::BinaryOp::Add => "add",
                    repark_plan_spec::BinaryOp::Subtract => "sub",
                    repark_plan_spec::BinaryOp::Multiply => "mul",
                    repark_plan_spec::BinaryOp::Divide => "div",
                    repark_plan_spec::BinaryOp::IntegralDivide => "idiv",
                    repark_plan_spec::BinaryOp::Remainder => "rem",
                    repark_plan_spec::BinaryOp::BitwiseAnd => "band",
                    repark_plan_spec::BinaryOp::BitwiseOr => "bor",
                    repark_plan_spec::BinaryOp::BitwiseXor => "bxor",
                    repark_plan_spec::BinaryOp::ShiftLeft => "shl",
                    repark_plan_spec::BinaryOp::ShiftRight => "shr",
                    repark_plan_spec::BinaryOp::ShiftRightUnsigned => "shru",
                    repark_plan_spec::BinaryOp::Eq => "eq",
                    repark_plan_spec::BinaryOp::NullSafeEq => "nseq",
                    repark_plan_spec::BinaryOp::Lt => "lt",
                    repark_plan_spec::BinaryOp::LtEq => "le",
                    repark_plan_spec::BinaryOp::Gt => "gt",
                    repark_plan_spec::BinaryOp::GtEq => "ge",
                    repark_plan_spec::BinaryOp::And => "and",
                    repark_plan_spec::BinaryOp::Or => "or",
                };
                self.open(kind, origin);
                self.push(" ");
                self.expr(left);
                self.push(" ");
                self.expr(right);
                self.push(")");
            }
            ExprKind::InList { value, list } => {
                self.open("in", origin);
                self.push(" ");
                self.expr(value);
                self.kids(list);
                self.push(")");
            }
            ExprKind::InSubquery { values, query } => {
                self.open("insub", origin);
                self.push(" (values");
                self.kids(values);
                self.push(") ");
                self.relation(query);
                self.push(")");
            }
            ExprKind::Exists { query } => {
                self.open("exists", origin);
                self.push(" ");
                self.relation(query);
                self.push(")");
            }
            ExprKind::ScalarSubquery { query } => {
                self.open("scalar", origin);
                self.push(" ");
                self.relation(query);
                self.push(")");
            }
            ExprKind::GroupingSet { kind, sets, given } => {
                self.open("grouping", origin);
                self.push(match kind {
                    GroupingKind::Sets => " sets",
                    GroupingKind::Rollup => " rollup",
                    GroupingKind::Cube => " cube",
                });
                if !given.is_empty() {
                    self.push(" (given");
                    self.kids(given);
                    self.push(")");
                }
                for set in sets {
                    self.push(" (set");
                    self.kids(set);
                    self.push(")");
                }
                self.push(")");
            }
            ExprKind::TableArgument {
                query,
                partition_by,
                order_by,
                single_partition,
            } => {
                self.open("tablearg", origin);
                self.push(" ");
                self.relation(query);
                self.push(" (partition");
                self.kids(partition_by);
                self.push(") (order");
                for item in order_by {
                    self.push(" ");
                    self.sort(item);
                }
                self.push(")");
                if *single_partition {
                    self.push(" single");
                }
                self.push(")");
            }
            ExprKind::Like {
                kind,
                value,
                pattern,
                escape,
            } => {
                let name = match kind {
                    LikeKind::Like => "like",
                    LikeKind::ILike => "ilike",
                    LikeKind::RLike => "rlike",
                };
                self.open(name, origin);
                self.push(" ");
                self.expr(value);
                self.push(" ");
                self.expr(pattern);
                if *kind != LikeKind::RLike {
                    self.push(&format!(" {}", quote(&escape.unwrap_or('\\').to_string())));
                }
                self.push(")");
            }
            ExprKind::LikeMulti {
                kind,
                quantifier,
                negated,
                value,
                patterns,
            } => {
                self.open("likemulti", origin);
                let ilike = *kind == LikeKind::ILike;
                let quantifier = match quantifier {
                    Quantifier::Any => "any",
                    Quantifier::All => "all",
                };
                self.push(&format!(
                    " {} {quantifier} {} ",
                    if ilike { "ilike" } else { "like" },
                    if *negated { "neg" } else { "pos" }
                ));
                self.expr(value);
                for pattern in patterns {
                    let shown = match &pattern.kind {
                        ExprKind::Literal {
                            value: Scalar::String(text, _),
                        } => quote(&if ilike {
                            text.to_lowercase()
                        } else {
                            text.clone()
                        }),
                        _ => "?".to_string(),
                    };
                    self.push(&format!(" {shown}"));
                }
                self.push(")");
            }
            ExprKind::Cast { value, to, mode } => {
                self.open("cast", origin);
                let mode = match mode {
                    CastMode::Try => "try",
                    CastMode::Default | CastMode::Ansi | CastMode::Legacy => "default",
                };
                self.push(&format!(" {} {mode} ", quote(&written(to))));
                self.expr(value);
                self.push(")");
            }
            ExprKind::Call {
                name,
                args,
                distinct,
                filter,
                nulls,
                within_group,
                scope,
            } => {
                self.open("call", origin);
                let scope = match scope {
                    CallScope::Builtin | CallScope::Internal => "builtin",
                    CallScope::Any => "any",
                };
                self.push(&format!(" {scope} "));
                self.name(name);
                if *distinct {
                    self.push(" :distinct");
                }
                if *nulls == NullTreatment::Ignore {
                    self.push(" :ignore");
                }
                if let Some(filter) = filter {
                    self.push(" (filter ");
                    self.expr(filter);
                    self.push(")");
                }
                if !within_group.is_empty() {
                    self.push(" (within");
                    for item in within_group {
                        self.push(" ");
                        self.sort(item);
                    }
                    self.push(")");
                }
                let unit = scope == "builtin"
                    && matches!(name.parts(), Some([only]) if only == "timestampadd" || only == "timestampdiff");
                if unit && let Some((first, rest)) = args.split_first() {
                    if let ExprKind::Literal {
                        value: Scalar::String(text, _),
                    } = &first.kind
                    {
                        self.push(&format!(" (unit {})", quote(text)));
                    }
                    self.kids(rest);
                } else {
                    self.kids(args);
                }
                self.push(")");
            }
            ExprKind::NamedArgument { name, value } => {
                self.open("namedarg", origin);
                self.push(&format!(" {} ", quote(name)));
                self.expr(value);
                self.push(")");
            }
            ExprKind::Alias { value, names, .. } => {
                self.open("alias", origin);
                self.push(&format!(" {} ", parts(names)));
                self.expr(value);
                self.push(")");
            }
            ExprKind::Case {
                branches,
                otherwise,
            } => {
                self.open("case", origin);
                for branch in branches {
                    self.push(" (when ");
                    self.expr(&branch.condition);
                    self.push(" ");
                    self.expr(&branch.result);
                    self.push(")");
                }
                if let Some(otherwise) = otherwise {
                    self.push(" (else ");
                    self.expr(otherwise);
                    self.push(")");
                }
                self.push(")");
            }
            ExprKind::Lambda { params, body } => {
                self.open("lambda", origin);
                self.push(&format!(" {} ", parts(params)));
                self.expr(body);
                self.push(")");
            }
            ExprKind::LambdaVariable { name } => {
                self.open("lvar", origin);
                self.push(&format!(" {})", parts(name)));
            }
            ExprKind::Window { function, spec } => {
                self.open("window", origin);
                self.push(" ");
                self.expr(function);
                self.push(" ");
                self.window(spec);
                self.push(")");
            }
            ExprKind::Extract { value, key } => {
                self.open("extract", origin);
                self.push(" ");
                self.expr(value);
                self.push(" ");
                self.expr(key);
                self.push(")");
            }
            ExprKind::Collate { value, collation } => {
                self.open("collate", origin);
                self.push(&format!(" {} ", parts(collation)));
                self.expr(value);
                self.push(")");
            }
            ExprKind::SemiStructured { value, path } => {
                self.open("semi", origin);
                self.push(&format!(" {} ", quote(path)));
                self.expr(value);
                self.push(")");
            }
            other => {
                self.open(
                    &format!("?{other:?}").chars().take(30).collect::<String>(),
                    origin,
                );
                self.push(")");
            }
        }
    }
}

pub fn of_expr(expr: &Expr) -> Shape {
    let mut shape = Shape::default();
    shape.expr(expr);
    shape
}

pub struct Failure {
    pub condition: String,
    pub parameters: String,
    pub position: String,
    pub context: String,
    pub message: String,
    pub fragment: String,
    pub object: String,
}

pub fn failure(error: &Error) -> Failure {
    let mut parameters: Vec<(String, String)> = error
        .parameters()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    parameters.sort();
    let shown: Vec<String> = parameters
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    let (position, context, fragment, object) = match error.context() {
        Some(QueryContext::Position(position)) => (
            format!("{}:{}", position.line, position.column),
            "-:-".to_string(),
            "-".to_string(),
            "-".to_string(),
        ),
        Some(QueryContext::Fragment(fragment)) => (
            format!("{}:{}", fragment.span.line, fragment.span.column),
            format!("{}:{}", fragment.span.start, fragment.span.stop),
            fragment.fragment(),
            fragment.object.as_ref().map_or_else(
                || "\u{1}".to_string(),
                |object| format!("{}\u{1}{}", object.kind, object.name),
            ),
        ),
        Some(QueryContext::Command(_)) | None => (
            "-:-".to_string(),
            "-:-".to_string(),
            "-".to_string(),
            "-".to_string(),
        ),
    };
    Failure {
        condition: error.condition().name().to_string(),
        parameters: shown.join("\u{1}"),
        position,
        context,
        message: error.to_string(),
        fragment,
        object,
    }
}
