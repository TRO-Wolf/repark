use std::fmt::Write as _;

use repark_error::Condition;
use repark_parser_spark::{
    OUTSIDE_GRAMMAR, ParseOptions, StringLiterals, parse_data_type, parse_expression,
    parse_function_identifier, parse_multipart_identifier, parse_statement, parse_table_identifier,
    parse_table_schema,
};

use repark_types::{Scalar, ZoneName};

use super::shape::{self, quote};
use super::zones;

pub struct Row {
    pub id: String,
    pub setting: String,
    pub entry: String,
    pub text: String,
    pub spark: Result<(String, String), Refusal>,
    pub window: Option<(i64, i64)>,
}

pub struct Refusal {
    pub condition: String,
    pub parameters: String,
    pub position: String,
    pub context: String,
    pub whole: Option<Whole>,
}

pub struct Whole {
    pub message: String,
    pub fragment: String,
    pub object: String,
}

#[derive(Debug)]
pub enum Outcome {
    Same {
        nodes: usize,
        spans_equal: usize,
        spans_total: usize,
        first_span_difference: Option<String>,
    },
    BothRefuse {
        parameters: bool,
        position: bool,
        message: bool,
        origin: bool,
        difference: String,
    },
    ShapeDiffers {
        spark: String,
        ours: String,
    },
    ConditionDiffers {
        spark: String,
        ours: String,
    },
    OursAccepts {
        spark: String,
        ours: String,
    },
    OursRefuses {
        ours: String,
    },
    Extension,
    OutsideGrammar,
    OutsideUnit(&'static str),
    Clock,
}

impl Outcome {
    pub fn detail(&self) -> String {
        match self {
            Outcome::ShapeDiffers { spark, ours }
            | Outcome::ConditionDiffers { spark, ours }
            | Outcome::OursAccepts { spark, ours } => format!("spark {spark} | ours {ours}"),
            Outcome::OursRefuses { ours } => format!("ours {ours}"),
            Outcome::BothRefuse { difference, .. } => difference.replace('\u{1}', ";"),
            Outcome::Same { .. }
            | Outcome::Extension
            | Outcome::OutsideGrammar
            | Outcome::OutsideUnit(_)
            | Outcome::Clock => String::new(),
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Outcome::Same { .. } => "same",
            Outcome::BothRefuse {
                parameters: true,
                position: true,
                message: true,
                ..
            } => "both-refuse-exact",
            Outcome::BothRefuse { position: true, .. } => "both-refuse-message",
            Outcome::BothRefuse { .. } => "both-refuse-condition",
            Outcome::ShapeDiffers { .. } => "shape-differs",
            Outcome::ConditionDiffers { .. } => "condition-differs",
            Outcome::OursAccepts { .. } => "ours-accepts",
            Outcome::OursRefuses { .. } => "ours-refuses",
            Outcome::Extension => "extension-type",
            Outcome::OutsideGrammar => "outside-grammar",
            Outcome::OutsideUnit(what) => what,
            Outcome::Clock => "clock-or-zone",
        }
    }
}

impl Row {
    pub fn from_fields(fields: &[String]) -> Row {
        let get = |index: usize| fields.get(index).cloned().unwrap_or_default();
        let spark = if get(4) == "ok" {
            Ok((get(5), get(6)))
        } else {
            Err(Refusal {
                condition: get(5),
                parameters: get(6),
                position: get(7),
                context: get(8),
                whole: (fields.len() > 13).then(|| Whole {
                    message: get(10),
                    fragment: get(11),
                    object: get(12),
                }),
            })
        };
        Row {
            id: get(0),
            setting: get(1),
            entry: get(2),
            text: get(3),
            spark,
            window: None,
        }
    }
}

pub fn options_for(setting: &str) -> Option<ParseOptions> {
    let mut options = ParseOptions {
        zone_rules: Some(zones::supplied()),
        ..ParseOptions::default()
    };
    if let Some(rest) = setting.strip_prefix("tz=") {
        let rest = rest.split('#').next()?;
        let (zone, ntz) = match rest.strip_suffix(";ntz") {
            Some(zone) => (zone, true),
            None => (rest, false),
        };
        options.session_zone = ZoneName::read(zone)?;
        options.timestamp_ntz = ntz;
        return Some(options);
    }
    match setting {
        "ansi" | "noansi" | "paramconst" | "eager" | "stablealias" | "keeppart" | "nullpart"
        | "notreserve" | "schemacoll" | "viewbinding" | "noscripting" | "hivedefault" => {}
        "nodefaultcol" => options.default_columns = false,
        "objcoll" => options.object_level_collations = false,
        "blocktemp" => options.block_temporary_table_provider = true,
        "casesens" => options.case_sensitive = true,
        "noordinal" => options.group_by_ordinal = false,
        "reserved" => options.words.reserved_keywords = true,
        "dq" => options.words.double_quoted_identifiers = true,
        "escaped" => options.words.string_literals = StringLiterals::AsWritten,
        "consecutive" => options.words.string_literals = StringLiterals::LegacyConsecutive,
        "expdec" => options.exponent_as_decimal = true,
        "bang" => options.bang_as_not = true,
        "between" => options.between_as_comparisons = true,
        "interval" => options.calendar_intervals = true,
        "regex" => options.quoted_regex_columns = true,
        "ntz" => options.timestamp_ntz = true,
        "identclause" => options.identifier_clause_only = true,
        "charvarchar" => options.preserve_char_varchar = true,
        "charasstring" => options.char_varchar_as_string = true,
        "trimcoll" => options.trim_collations = false,
        "namedargs" => options.named_arguments = false,
        "zone" => options.session_zone = ZoneName::Region("America/Los_Angeles".to_string()),
        "setops" => options.legacy_set_operations = true,
        "relprec" => options.ansi_relation_precedence = true,
        "havingwhere" => options.having_as_where = true,
        "nopipe" => options.pipe_syntax = false,
        "daytime" => options.legacy_day_time = true,
        _ => return None,
    }
    Some(options)
}

fn ordinals(shape: &str) -> String {
    let mut positions: Vec<usize> = Vec::new();
    let pieces: Vec<&str> = shape.split("(param ?").collect();
    for piece in pieces.iter().skip(1) {
        let digits: String = piece.chars().take_while(char::is_ascii_digit).collect();
        positions.push(digits.parse().unwrap_or(0));
    }
    let mut sorted = positions.clone();
    sorted.sort_unstable();
    let mut out = pieces
        .first()
        .map(|first| (*first).to_string())
        .unwrap_or_default();
    for (piece, position) in pieces.iter().skip(1).zip(positions) {
        let ordinal = sorted
            .iter()
            .position(|seen| *seen == position)
            .unwrap_or(0);
        let digits = piece.chars().take_while(char::is_ascii_digit).count();
        let _ = write!(
            out,
            "(param ?{ordinal}{}",
            piece.get(digits..).unwrap_or_default()
        );
    }
    out
}

fn ours(row: &Row, options: &ParseOptions) -> Result<(String, Vec<String>), repark_error::Error> {
    let text = row.text.as_str();
    match row.entry.as_str() {
        "expr" => parse_expression(text, options).map(|expr| {
            let shape = shape::of_expr(&expr);
            let back = repark_plan_spec::Expr::from_text(&expr.to_text().expect("a stored text"));
            if back.as_ref() != Ok(&expr) {
                return (format!("ROUND-TRIP {}", shape.text), shape.spans);
            }
            (shape.text, shape.spans)
        }),
        "plan" => parse_statement(text, options).map(|statement| {
            super::plan::partition_text(text, &row.setting);
            let shape = super::plan::of_statement(&statement);
            let back = repark_plan_spec::Statement::from_text(
                &statement.to_text().expect("a stored text"),
            );
            if back.as_ref() != Ok(&statement) {
                return (format!("ROUND-TRIP {}", shape.text), shape.spans);
            }
            (shape.text, shape.spans)
        }),
        "type" => {
            parse_data_type(text, options).map(|written| (shape::written(&written), Vec::new()))
        }
        "schema" => {
            parse_table_schema(text, options).map(|fields| (shape::schema(&fields), Vec::new()))
        }
        "multipart" => parse_multipart_identifier(text, options)
            .map(|parts| (shape::multipart(&parts), Vec::new())),
        "table" | "function" => {
            let parsed = if row.entry == "table" {
                parse_table_identifier(text, options)
            } else {
                parse_function_identifier(text, options)
            };
            parsed.map(|parts| {
                let kind = if row.entry == "table" {
                    "tableid"
                } else {
                    "funcid"
                };
                let shown = match parts.as_slice() {
                    [db, name] => format!("({kind} {} {})", quote(db), quote(name)),
                    [name] => format!("({kind} - {})", quote(name)),
                    _ => String::new(),
                };
                (shown, Vec::new())
            })
        }
        _ => Err(repark_error::Error::internal("unknown entry")),
    }
}

fn outside(error: &repark_error::Error) -> Option<Outcome> {
    if error.condition() != Condition::InternalError {
        return None;
    }
    let message = error.message();
    if message.contains(OUTSIDE_GRAMMAR) {
        return Some(Outcome::OutsideGrammar);
    }
    for (needle, label) in [
        ("Hive storage clause", "hive-storage"),
        ("script transform", "transform"),
        ("pipe operator", "pipe"),
        ("streaming relation", "stream"),
    ] {
        if message.contains(needle) {
            return Some(Outcome::OutsideUnit(label));
        }
    }
    None
}

fn wild(span: &str) -> bool {
    span == "*" || span == "?:?"
}

fn seeds(spark: &str, ours: &str) -> String {
    if !ours.contains("seed=*") {
        return spark.to_string();
    }
    let mut out = String::new();
    let mut rest = spark;
    while let Some(at) = rest.find("seed=") {
        out.push_str(&rest[..at + 5]);
        let tail = &rest[at + 5..];
        let digits = tail
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == '-')
            .count();
        out.push('*');
        rest = &tail[digits..];
    }
    out.push_str(rest);
    out
}

fn ntz_micros(text: &str) -> Option<i64> {
    let options = ParseOptions::default();
    let expr =
        repark_parser_spark::parse_expression(&format!("TIMESTAMP_NTZ '{text}'"), &options).ok()?;
    if let repark_plan_spec::ExprKind::Literal {
        value: Scalar::TimestampNtz(micros),
    } = &expr.kind
    {
        Some(*micros)
    } else {
        None
    }
}

fn instants(shape: &str) -> (String, Vec<i64>) {
    let mut skeleton = String::new();
    let mut values = Vec::new();
    let mut rest = shape;
    while let Some(character) = rest.chars().next() {
        if let Some(after) = rest.strip_prefix('#') {
            let length = after
                .char_indices()
                .take_while(|(at, c)| c.is_ascii_digit() || (*at == 0 && *c == '-'))
                .count();
            if let Ok(value) = after[..length].parse::<i64>() {
                values.push(value);
                skeleton.push('#');
                rest = &after[length..];
                continue;
            }
        }
        if let Some(after) = rest.strip_prefix("TIMESTAMP_NTZ '")
            && let Some(end) = after.find('\'')
            && let Some(value) = ntz_micros(&after[..end])
        {
            values.push(value);
            skeleton.push_str("TIMESTAMP_NTZ ?");
            rest = &after[end + 1..];
            continue;
        }
        skeleton.push(character);
        rest = &rest[character.len_utf8()..];
    }
    (skeleton, values)
}

fn within(spark: &str, ours: &str, slack: i64) -> bool {
    let (spark_skeleton, spark_values) = instants(spark);
    let (our_skeleton, our_values) = instants(ours);
    spark_skeleton == our_skeleton
        && spark_values.len() == our_values.len()
        && spark_values
            .iter()
            .zip(&our_values)
            .all(|(spark, ours)| (spark - ours).abs() <= slack)
}

fn clocked(row: &Row, options: &ParseOptions) -> (ParseOptions, i64) {
    let mut timed = options.clone();
    let slack = match row.window {
        Some((before, after)) => {
            timed.statement_start = Some(before);
            after - before
        }
        None => 0,
    };
    (timed, slack)
}

fn setting_by_design(row: &Row, spark: &str, shape: &str) -> Option<Outcome> {
    let binding_only = spark != shape
        && spark.contains("#SchemaBinding$")
        && spark.replace(
            "#SchemaBinding$:\"BINDING\"",
            "#SchemaCompensation$:\"COMPENSATION\"",
        ) == shape;
    if row.setting == "viewbinding" && binding_only {
        return Some(Outcome::OutsideUnit("view-default-binding"));
    }
    let eager = spark.contains("(?LocalRelation") || spark.contains("(LocalRelation");
    if row.setting == "eager" && eager {
        return Some(Outcome::OutsideUnit("eager-values"));
    }
    None
}

fn java_refusal(condition: &str, ours: &str, error: &repark_error::Error) -> Option<Outcome> {
    if condition == "JAVA:java.lang.NumberFormatException"
        && error.message().contains("REPARK_TYPE_INTEGER_OUT_OF_RANGE")
    {
        return Some(Outcome::BothRefuse {
            parameters: true,
            position: true,
            message: true,
            origin: true,
            difference: String::new(),
        });
    }
    if condition == "JAVA:java.lang.AssertionError"
        && ours == "INTERNAL_ERROR"
        && error.message().contains("assertion failed")
    {
        return Some(Outcome::BothRefuse {
            parameters: false,
            position: false,
            message: false,
            origin: false,
            difference: "an assertion Spark lets escape".to_string(),
        });
    }
    None
}

pub fn compare(row: &Row, options: &ParseOptions) -> Outcome {
    if row.entry == "plan" && row.text.contains("${") {
        return Outcome::OutsideUnit("variable-substitution");
    }
    let (timed, slack) = clocked(row, options);
    let options = &timed;
    let result = ours(row, options);
    if let Err(error) = &result
        && let Some(outcome) = outside(error)
    {
        return outcome;
    }
    match (&row.spark, result) {
        (Ok((spark, spans)), Ok((shape, our_spans))) => {
            let spark = seeds(&ordinals(spark), &shape);
            if let Some(outcome) = setting_by_design(row, &spark, &shape) {
                return outcome;
            }
            if spark != shape && !(row.window.is_some() && within(&spark, &shape, slack)) {
                return Outcome::ShapeDiffers { spark, ours: shape };
            }
            let theirs: Vec<&str> = spans.split(' ').filter(|span| !span.is_empty()).collect();
            let equal = theirs
                .iter()
                .zip(&our_spans)
                .filter(|(spark, ours)| *spark == ours || *ours == "*" || wild(spark))
                .count();
            let first_span_difference = theirs
                .iter()
                .zip(&our_spans)
                .position(|(spark, ours)| spark != ours && *ours != "*" && !wild(spark))
                .map(|index| {
                    format!(
                        "node {index}: spark {} ours {}",
                        theirs[index], our_spans[index]
                    )
                });
            Outcome::Same {
                nodes: our_spans.len().max(1),
                spans_equal: equal,
                spans_total: theirs.len(),
                first_span_difference,
            }
        }
        (Err(refusal), Err(error)) => refused(refusal, &error),
        (Err(Refusal { condition, .. }), Ok((shape, _))) => {
            if condition == "UNSUPPORTED_DATATYPE"
                && shape.contains("timestamp_")
                && shape.contains("_ns")
            {
                return Outcome::Extension;
            }
            Outcome::OursAccepts {
                spark: condition.clone(),
                ours: shape,
            }
        }
        (Ok(_), Err(error)) => {
            if error.condition() == Condition::ReparkDatetimeInputMissing {
                return Outcome::Clock;
            }
            Outcome::OursRefuses {
                ours: error.message(),
            }
        }
    }
}

fn refused(spark: &Refusal, error: &repark_error::Error) -> Outcome {
    let ours = shape::failure(error);
    if let Some(outcome) = java_refusal(&spark.condition, &ours.condition, error) {
        return outcome;
    }
    if spark.condition != ours.condition {
        return Outcome::ConditionDiffers {
            spark: spark.condition.clone(),
            ours: format!("{} {}", ours.condition, error.message()),
        };
    }
    let hidden = spark.position.ends_with(":-");
    let position = if spark.context == "-:-" {
        if hidden {
            ours.position == "-:-"
        } else {
            spark.position == ours.position && ours.context == "-:-"
        }
    } else {
        spark.context == ours.context
            && spark
                .whole
                .as_ref()
                .is_none_or(|whole| whole.fragment == ours.fragment && whole.object == ours.object)
    };
    let message = spark
        .whole
        .as_ref()
        .is_none_or(|whole| whole.message == ours.message);
    Outcome::BothRefuse {
        parameters: spark.parameters == ours.parameters,
        position,
        message,
        origin: hidden || spark.position == ours.position,
        difference: format!(
            "{} spark [{}] {} {} ours [{}] {} {}{}",
            spark.condition,
            spark.parameters,
            spark.position,
            spark.context,
            ours.parameters,
            ours.position,
            ours.context,
            spark.whole.as_ref().map_or_else(String::new, |whole| {
                if whole.message == ours.message {
                    String::new()
                } else {
                    format!(" message spark {:?} ours {:?}", whole.message, ours.message)
                }
            })
        ),
    }
}
