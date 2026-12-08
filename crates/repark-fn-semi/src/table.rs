use repark_function_api::{
    Bound, DataRule, Expect, Failure, Fill, Nullable, Refusal, ResultType, RuleInput, Site,
};
use repark_types::DataType;

use crate::build::{Entry, at, counts, data, each, entry, function, one};

const EXPECTS: Site = Site::Rule("spark.expects_input_types");

fn strings(name: &'static str, result: DataType, nullable: Nullable) -> Entry {
    entry(
        name,
        one(&["json"]),
        data(
            at(EXPECTS, vec![Expect::String]),
            ResultType::Fixed(result),
            nullable,
        ),
    )
}

fn url(name: &'static str, rule: repark_function_api::ResolveFn) -> Entry {
    entry(
        name,
        counts(&["url", "partToExtract", "key"], 2),
        function(name, rule, None),
    )
}

fn url_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    DataRule {
        arguments: at(EXPECTS, vec![Expect::String; input.arguments.len().min(3)]),
        result: ResultType::Fixed(DataType::string()),
        nullable: Nullable::Always,
    }
    .resolve(input)
}

fn try_url_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    url_rule(input).map_err(|mut refusal| {
        let slots: Vec<String> = (0..input.arguments.len())
            .map(|at| format!("\u{1}{at}\u{1}"))
            .collect();
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"parse_url({})\"", slots.join(", ")));
            }
        }
        refusal
    })
}

pub(crate) fn entries() -> Vec<Entry> {
    vec![
        url("parse_url", url_rule).fails(Failure::WITH_ANSI),
        url("try_parse_url", try_url_rule),
        strings(
            "json_object_keys",
            DataType::array(DataType::string(), true),
            Nullable::Always,
        ),
        strings("json_array_length", DataType::Integer, Nullable::Always),
        entry(
            "url_decode",
            one(&["str"]),
            data(
                each(vec![Expect::String]),
                ResultType::Fixed(DataType::string()),
                Nullable::Always,
            ),
        ),
        entry(
            "try_url_decode",
            one(&["str"]),
            function("try_url_decode", try_url_decode_rule, None),
        ),
        entry(
            "url_encode",
            one(&["str"]),
            data(
                each(vec![Expect::String]),
                ResultType::Fixed(DataType::string()),
                Nullable::Always,
            ),
        ),
    ]
}

fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        repark_error::Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

fn serialized(
    input: &RuleInput<'_>,
    accepts: fn(&DataType) -> bool,
    null: DataType,
) -> Result<Bound, Refusal> {
    let [argument] = input.arguments else {
        return Err(not_yet("a serializer with options, which has no cells yet"));
    };
    if !accepts(&argument.data_type) {
        return Err(not_yet(
            "a serializer over a type it refuses, whose condition repark-error lacks",
        ));
    }
    let conversion = if matches!(argument.data_type, DataType::Null) {
        repark_function_api::Conversion::Cast(repark_function_api::Converted::null_literal(null))
    } else {
        repark_function_api::Conversion::Keep
    };
    Ok(Bound {
        conversions: vec![conversion],
        output: repark_function_api::Output::Value {
            data_type: DataType::string(),
            nullable: true,
        },
    })
}

fn json_shaped(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Variant
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
    )
}

fn xml_shaped(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null | DataType::Variant | DataType::Struct(_)
    )
}

fn to_xml_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(argument) = input.arguments.first() else {
        return Err(not_yet("to_xml without an argument"));
    };
    if input.arguments.len() == 1 && !xml_shaped(&argument.data_type) {
        return Err(repark_function_api::unexpected_input(
            0,
            &Expect::Struct,
            &argument.data_type,
            vec![repark_function_api::Conversion::Keep],
        ));
    }
    serialized(input, xml_shaped, DataType::Struct(Vec::new()))
}

fn csv_shaped(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Null | DataType::Struct(_))
}

fn to_json_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    serialized(input, json_shaped, DataType::array(DataType::Null, true))
}

fn to_csv_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    serialized(input, csv_shaped, DataType::Struct(Vec::new()))
}

pub(crate) fn serializers() -> Vec<Entry> {
    vec![
        entry(
            "to_json",
            counts(&["expr", "options"], 1),
            function("to_json", to_json_rule, None),
        ),
        entry(
            "to_xml",
            counts(&["expr", "options"], 1),
            function("to_xml", to_xml_rule, None),
        ),
        entry(
            "to_csv",
            counts(&["expr", "options"], 1),
            function("to_csv", to_csv_rule, None),
        ),
    ]
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reads {
    Json,
    Xml,
    Csv,
}

fn parsed(input: &RuleInput<'_>, reads: Reads) -> Result<Bound, Refusal> {
    if input.arguments.len() > 2 {
        return Err(not_yet("a parser with options, which has no cells yet"));
    }
    let Some(schema) = input.arguments.get(1) else {
        return Err(not_yet("a parser without a schema"));
    };
    let Some(repark_types::Scalar::String(text, _)) =
        schema.value.as_ref().filter(|_| schema.foldable)
    else {
        return Err(not_yet(
            "a schema that is not a string literal, refused with INVALID_SCHEMA.NON_STRING_LITERAL, a condition repark-error lacks",
        ));
    };
    let Some(read) = crate::ddl::schema(text) else {
        return Err(not_yet(
            "a schema the family's type reader does not read, which Spark parses or refuses with a parser error",
        ));
    };
    let accepted = match reads {
        Reads::Json => matches!(
            read,
            DataType::Struct(_) | DataType::Array { .. } | DataType::Map { .. }
        ),
        Reads::Xml | Reads::Csv => matches!(read, DataType::Struct(_)),
    };
    if !accepted {
        return Err(not_yet(
            "a schema whose type the parser refuses, with a condition repark-error lacks",
        ));
    }
    let nullable = match reads {
        Reads::Json | Reads::Xml => Nullable::Always,
        Reads::Csv => Nullable::Arguments,
    };
    let shown = match reads {
        Reads::Json if matches!(read, DataType::Map { .. }) => "\"entries\"".to_string(),
        Reads::Json => "\"from_json(\u{1}0\u{1})\"".to_string(),
        Reads::Xml => "\"from_xml(\u{1}0\u{1})\"".to_string(),
        Reads::Csv => "\"from_csv(\u{1}0\u{1})\"".to_string(),
    };
    DataRule {
        arguments: at(EXPECTS, vec![Expect::String, Expect::Any]),
        result: ResultType::Fixed(read),
        nullable,
    }
    .resolve(input)
    .map_err(|mut refusal| {
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(shown.clone());
            }
        }
        refusal
    })
}

fn from_json_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Reads::Json)
}

fn from_xml_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Reads::Xml)
}

fn from_csv_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Reads::Csv)
}

pub(crate) fn parsers() -> Vec<Entry> {
    vec![
        entry(
            "from_json",
            counts(&["jsonStr", "schema", "options"], 2),
            function("from_json", from_json_rule, None),
        ),
        entry(
            "from_xml",
            counts(&["xmlStr", "schema", "options"], 2),
            function("from_xml", from_xml_rule, None),
        ),
        entry(
            "from_csv",
            counts(&["csvStr", "schema", "options"], 2),
            function("from_csv", from_csv_rule, None),
        ),
    ]
}

fn try_url_decode_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    DataRule {
        arguments: each(vec![Expect::String]),
        result: ResultType::Fixed(DataType::string()),
        nullable: Nullable::Always,
    }
    .resolve(input)
    .map_err(|mut refusal| {
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text("\"url_decode(\u{1}0\u{1})\"".to_string());
            }
        }
        refusal
    })
}

fn json_tuple_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let refused = || {
        not_yet(
            "json_tuple over a value that is not a string, refused with NON_STRING_TYPE, a condition repark-error lacks",
        )
    };
    let Some((json, fields)) = input.arguments.split_first() else {
        return Err(refused());
    };
    let DataType::String(collation) = json.data_type else {
        return Err(refused());
    };
    if fields.is_empty()
        || fields
            .iter()
            .any(|f| !matches!(f.data_type, DataType::String(_)))
    {
        return Err(refused());
    }
    let columns = (0..fields.len())
        .map(|at| repark_function_api::Column {
            name: format!("c{at}"),
            data_type: DataType::String(collation),
            nullable: true,
        })
        .collect();
    Ok(Bound {
        conversions: vec![repark_function_api::Conversion::Keep; input.arguments.len()],
        output: repark_function_api::Output::Columns(columns),
    })
}

pub(crate) fn generators() -> Vec<Entry> {
    vec![
        entry(
            "json_tuple",
            crate::build::repeated(2),
            function("json_tuple", json_tuple_rule, None),
        )
        .kind(repark_function_api::Kind::Generator(
            repark_function_api::GeneratorShape {
                outer: false,
                place: repark_function_api::Place::Both,
            },
        )),
    ]
}

fn schema_of(input: &RuleInput<'_>, name: &str) -> Result<Bound, Refusal> {
    let [text] = input.arguments else {
        return Err(not_yet(
            "a schema inference with options, which has no cells yet",
        ));
    };
    if !text.foldable {
        return Err(Refusal::new(
            repark_error::Condition::DatatypeMismatchNonFoldableInput,
            vec![
                ("inputName", Fill::Text(format!("`{name}`"))),
                (
                    "inputType",
                    Fill::Text(repark_function_api::quoted_type(&text.data_type.sql())),
                ),
                ("inputExpr", Fill::Argument(0)),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    if !matches!(text.data_type, DataType::String(_)) {
        return Err(not_yet(
            "a schema inference over a literal that is not a string, which has no cells yet",
        ));
    }
    Ok(Bound {
        conversions: vec![repark_function_api::Conversion::Keep],
        output: repark_function_api::Output::Value {
            data_type: DataType::string(),
            nullable: false,
        },
    })
}

fn schema_of_json_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    schema_of(input, "json")
}

fn schema_of_csv_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    schema_of(input, "csv")
}

fn schema_of_xml_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    schema_of(input, "xml")
}

pub(crate) fn inferred() -> Vec<Entry> {
    vec![
        entry(
            "schema_of_json",
            counts(&["json", "options"], 1),
            function("schema_of_json", schema_of_json_rule, None),
        ),
        entry(
            "schema_of_csv",
            counts(&["csv", "options"], 1),
            function("schema_of_csv", schema_of_csv_rule, None),
        ),
        entry(
            "schema_of_xml",
            counts(&["xml", "options"], 1),
            function("schema_of_xml", schema_of_xml_rule, None),
        ),
    ]
}
