use repark_error::text::{print_value, read_value};
use repark_types::{DataType, Field, Scalar, StructValue};

use super::lines::{Block, Cursor, pair};
use super::refusal::SparkError;
use super::typing::{Typing, parse_typing};
use super::{Entry, Kind, Request};
use crate::failure::KitError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Provenance {
    spark: String,
    iceberg: Option<String>,
    recorder: String,
    recorded: String,
    settings: Vec<(String, String)>,
    catalog: Option<String>,
}

impl Provenance {
    #[must_use]
    pub fn spark(&self) -> &str {
        &self.spark
    }

    #[must_use]
    pub fn iceberg(&self) -> Option<&str> {
        self.iceberg.as_deref()
    }

    #[must_use]
    pub fn recorder(&self) -> &str {
        &self.recorder
    }

    #[must_use]
    pub fn recorded(&self) -> &str {
        &self.recorded
    }

    #[must_use]
    pub fn settings(&self) -> &[(String, String)] {
        &self.settings
    }

    #[must_use]
    pub fn setting(&self, key: &str) -> Option<&str> {
        self.settings
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    }

    #[must_use]
    pub fn catalog(&self) -> Option<&str> {
        self.catalog.as_deref()
    }
}

#[derive(Clone, Debug)]
pub struct Column {
    field: Field,
    printed: [String; 3],
}

impl Column {
    #[must_use]
    pub fn field(&self) -> &Field {
        &self.field
    }

    #[must_use]
    pub fn name(&self) -> &str {
        self.field.name()
    }

    #[must_use]
    pub fn data_type(&self) -> &DataType {
        self.field.data_type()
    }

    #[must_use]
    pub fn nullable(&self) -> bool {
        self.field.nullable()
    }

    #[must_use]
    pub fn simple_string(&self) -> &str {
        &self.printed[0]
    }

    #[must_use]
    pub fn catalog_string(&self) -> &str {
        &self.printed[1]
    }

    #[must_use]
    pub fn sql(&self) -> &str {
        &self.printed[2]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Kept,
    Sorted,
}

#[derive(Clone, Debug)]
pub struct Row {
    values: Vec<Scalar>,
    literal: String,
}

impl Row {
    #[must_use]
    pub fn values(&self) -> &[Scalar] {
        &self.values
    }

    #[must_use]
    pub fn literal(&self) -> &str {
        &self.literal
    }

    pub fn as_struct(&self, columns: &[Column]) -> Result<Scalar, KitError> {
        let fields = columns.iter().map(|column| column.field.clone()).collect();
        StructValue::new(fields, self.values.clone())
            .map(Scalar::Struct)
            .map_err(|e| {
                KitError::new(format!(
                    "a row that does not fit its columns: {}",
                    e.message()
                ))
            })
    }
}

#[derive(Clone, Debug)]
pub struct Rows {
    columns: Vec<Column>,
    order: Order,
    entries: Vec<Row>,
}

fn same_row(left: &[Scalar], right: &[Scalar]) -> bool {
    left.len() == right.len() && left.iter().zip(right).all(|(a, b)| a.is_identical(b))
}

fn shown(values: &[Scalar]) -> String {
    values
        .iter()
        .map(|value| {
            print_value(value).map_or_else(|e| e.message(), |text| text.trim_end().to_string())
        })
        .collect::<Vec<_>>()
        .join(" ")
}

impl Rows {
    #[must_use]
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    #[must_use]
    pub fn order(&self) -> Order {
        self.order
    }

    #[must_use]
    pub fn rows(&self) -> &[Row] {
        &self.entries
    }

    pub fn matches(&self, actual: &[Vec<Scalar>]) -> Result<(), KitError> {
        if actual.len() != self.entries.len() {
            return Err(KitError::new(format!(
                "Spark returned {} rows, the engine {}",
                self.entries.len(),
                actual.len()
            )));
        }
        match self.order {
            Order::Kept => {
                for (index, (expected, found)) in self.entries.iter().zip(actual).enumerate() {
                    if !same_row(&expected.values, found) {
                        return Err(KitError::new(format!(
                            "row {index}: Spark [{}], the engine [{}]",
                            shown(&expected.values),
                            shown(found)
                        )));
                    }
                }
            }
            Order::Sorted => {
                let mut unused: Vec<&Vec<Scalar>> = actual.iter().collect();
                for expected in &self.entries {
                    let Some(at) = unused
                        .iter()
                        .position(|found| same_row(&expected.values, found))
                    else {
                        return Err(KitError::new(format!(
                            "Spark's row [{}] is not among the engine's rows",
                            shown(&expected.values)
                        )));
                    };
                    unused.swap_remove(at);
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct PrintedType {
    data_type: DataType,
    printed: [String; 4],
}

impl PrintedType {
    #[must_use]
    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    #[must_use]
    pub fn simple_string(&self) -> &str {
        &self.printed[0]
    }

    #[must_use]
    pub fn catalog_string(&self) -> &str {
        &self.printed[1]
    }

    #[must_use]
    pub fn sql(&self) -> &str {
        &self.printed[2]
    }

    #[must_use]
    pub fn type_name(&self) -> &str {
        &self.printed[3]
    }
}

#[derive(Clone, Debug)]
pub struct PrintedLiteral {
    value: Scalar,
    literal: String,
    printed: PrintedType,
}

impl PrintedLiteral {
    #[must_use]
    pub fn value(&self) -> &Scalar {
        &self.value
    }

    #[must_use]
    pub fn literal(&self) -> &str {
        &self.literal
    }

    #[must_use]
    pub fn printed_type(&self) -> &PrintedType {
        &self.printed
    }
}

#[derive(Clone, Debug)]
enum Body {
    Tree(Vec<String>),
    Columns(Vec<Column>),
    Rows(Rows),
    Type(PrintedType),
    Literal(PrintedLiteral),
    Facts(Vec<(String, String)>),
    Binding(Binding),
    Typing(Typing),
    Nothing,
}

#[derive(Clone, Debug)]
pub struct Binding {
    columns: Vec<Column>,
    bound: Vec<String>,
    filters: Vec<String>,
}

impl Binding {
    #[must_use]
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    #[must_use]
    pub fn bound(&self) -> &[String] {
        &self.bound
    }

    #[must_use]
    pub fn filters(&self) -> &[String] {
        &self.filters
    }
}

#[derive(Clone, Debug)]
enum Outcome {
    Answered,
    Refused(Box<SparkError>),
    Unrecorded(String),
}

#[derive(Clone, Debug)]
pub struct Answer {
    id: String,
    request_digest: String,
    provenance: Provenance,
    request: Request,
    outcome: Outcome,
    body: Body,
}

fn stored<T: repark_error::text::Text>(
    cursor: &Cursor<'_>,
    what: &str,
    text: &str,
) -> Result<T, KitError> {
    read_value::<T>(text)
        .map_err(|e| cursor.error(format!("a bad {what} {text:?}: {}", e.message())))
}

fn parse_columns(cursor: &mut Cursor<'_>) -> Result<Vec<Column>, KitError> {
    let mut columns = Vec::new();
    while let Some(field) = cursor.maybe("column", 1)? {
        let field: Field = stored(cursor, "column", &field.concat())?;
        let printed: [String; 3] = cursor
            .one("printed", 3)?
            .to_vec()
            .try_into()
            .map_err(|_| cursor.error("printed takes three fields"))?;
        columns.push(Column { field, printed });
    }
    Ok(columns)
}

fn parse_rows(cursor: &mut Cursor<'_>) -> Result<Rows, KitError> {
    let columns = parse_columns(cursor)?;
    let order = match cursor.text("order")?.as_str() {
        "kept" => Order::Kept,
        "sorted" => Order::Sorted,
        other => return Err(cursor.error(format!("unknown order {other:?}"))),
    };
    let mut rows = Vec::new();
    while let Some(fields) = cursor.maybe("row", columns.len())? {
        let values = fields
            .iter()
            .map(|text| stored::<Scalar>(cursor, "value", text))
            .collect::<Result<Vec<_>, _>>()?;
        let literal = cursor.text("literal")?;
        rows.push(Row { values, literal });
    }
    Ok(Rows {
        columns,
        order,
        entries: rows,
    })
}

fn parse_printed(cursor: &mut Cursor<'_>, data_type: DataType) -> Result<PrintedType, KitError> {
    let printed: [String; 4] = cursor
        .one("printed", 4)?
        .to_vec()
        .try_into()
        .map_err(|_| cursor.error("printed takes four fields"))?;
    Ok(PrintedType { data_type, printed })
}

fn parse_body(cursor: &mut Cursor<'_>, request: &Request, refused: bool) -> Result<Body, KitError> {
    match (request.kind(), refused) {
        (Kind::Table, _) | (Kind::Rows, false) => parse_rows(cursor).map(Body::Rows),
        (
            Kind::Verdict
            | Kind::Columns
            | Kind::Rows
            | Kind::Printed
            | Kind::Facts
            | Kind::Binding
            | Kind::Typing,
            true,
        ) => Ok(Body::Nothing),
        (Kind::Typing, false) => parse_typing(cursor).map(Body::Typing),
        (Kind::Binding, false) => {
            let columns = parse_columns(cursor)?;
            let bound = cursor
                .many("bound", 1)?
                .into_iter()
                .map(<[String]>::concat)
                .collect();
            let filters = cursor
                .many("where", 1)?
                .into_iter()
                .map(<[String]>::concat)
                .collect();
            Ok(Body::Binding(Binding {
                columns,
                bound,
                filters,
            }))
        }
        (Kind::Verdict, false) => {
            let tree: Vec<String> = cursor
                .many("tree", 1)?
                .into_iter()
                .map(<[String]>::concat)
                .collect();
            Ok(Body::Tree(tree))
        }
        (Kind::Columns, false) => parse_columns(cursor).map(Body::Columns),
        (Kind::Printed, false) if request.entry() == Some(Entry::Type) => {
            let text = cursor.text("type")?;
            let data_type = stored(cursor, "type", &text)?;
            parse_printed(cursor, data_type).map(Body::Type)
        }
        (Kind::Printed, false) => {
            let text = cursor.text("value")?;
            let value: Scalar = stored(cursor, "value", &text)?;
            let literal = cursor.text("literal")?;
            let printed = parse_printed(cursor, value.data_type())?;
            Ok(Body::Literal(PrintedLiteral {
                value,
                literal,
                printed,
            }))
        }
        (Kind::Facts, false) => Ok(Body::Facts(
            cursor.many("fact", 2)?.into_iter().map(pair).collect(),
        )),
    }
}

fn parse_provenance(cursor: &mut Cursor<'_>) -> Result<Provenance, KitError> {
    let spark = cursor.text("spark")?;
    let iceberg = cursor.maybe_text("iceberg")?;
    let tool = cursor.text("recorder")?;
    let recorded = cursor.text("recorded")?;
    let settings = cursor.many("setting", 2)?.into_iter().map(pair).collect();
    let catalog = cursor.maybe("catalog", 3)?.map(|parts| parts.join(" "));
    if catalog.is_some() != iceberg.is_some() {
        return Err(
            cursor.error("an answer names the Iceberg runtime exactly when it used the catalog")
        );
    }
    Ok(Provenance {
        spark,
        iceberg,
        recorder: tool,
        recorded,
        settings,
        catalog,
    })
}

impl Answer {
    pub(super) fn parse(block: &Block) -> Result<Self, KitError> {
        let mut cursor = Cursor::new(&block.id, &block.lines);
        let request_digest = cursor.text("request")?;
        let provenance = parse_provenance(&mut cursor)?;
        let request = Request::parse_facts(&mut cursor, &block.id)?.parse_tail(&mut cursor)?;
        let outcome = match cursor.text("outcome")?.as_str() {
            "answered" => Outcome::Answered,
            "refused" => Outcome::Refused(Box::new(SparkError::parse(&mut cursor)?)),
            "unrecorded" => Outcome::Unrecorded(cursor.text("reason")?),
            other => return Err(cursor.error(format!("unknown outcome {other:?}"))),
        };
        let body = match &outcome {
            Outcome::Unrecorded(_) => Body::Nothing,
            Outcome::Answered => parse_body(&mut cursor, &request, false)?,
            Outcome::Refused(_) => parse_body(&mut cursor, &request, true)?,
        };
        cursor.one("digest", 1)?;
        cursor.finish()?;
        Ok(Self {
            id: block.id.clone(),
            request_digest,
            provenance,
            request,
            outcome,
            body,
        })
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[must_use]
    pub fn request(&self) -> &Request {
        &self.request
    }

    pub(super) fn request_digest(&self) -> &str {
        &self.request_digest
    }

    #[must_use]
    pub fn provenance(&self) -> &Provenance {
        &self.provenance
    }

    fn fail(&self, wanted: &str) -> KitError {
        match &self.outcome {
            Outcome::Unrecorded(reason) => {
                KitError::in_cell(&self.id, format!("not recorded: {reason}"))
            }
            Outcome::Refused(error) => KitError::in_cell(
                &self.id,
                format!(
                    "Spark refused it ({}), so it has no {wanted}",
                    error.condition_name().unwrap_or("no condition")
                ),
            ),
            Outcome::Answered => KitError::in_cell(
                &self.id,
                format!("a {} cell has no {wanted}", self.request.kind().word()),
            ),
        }
    }

    #[must_use]
    pub fn is_refused(&self) -> bool {
        matches!(self.outcome, Outcome::Refused(_))
    }

    pub fn error(&self) -> Result<&SparkError, KitError> {
        match &self.outcome {
            Outcome::Refused(error) => Ok(error),
            Outcome::Answered | Outcome::Unrecorded(_) => Err(self.fail("error")),
        }
    }

    pub fn tree(&self) -> Result<&[String], KitError> {
        if let (Outcome::Answered, Body::Tree(tree)) = (&self.outcome, &self.body) {
            return Ok(tree);
        }
        Err(self.fail("tree"))
    }

    pub fn columns(&self) -> Result<&[Column], KitError> {
        if let (Outcome::Answered, Body::Columns(columns)) = (&self.outcome, &self.body) {
            return Ok(columns);
        }
        if let (Outcome::Answered, Body::Binding(binding)) = (&self.outcome, &self.body) {
            return Ok(&binding.columns);
        }
        self.rows()
            .map(Rows::columns)
            .map_err(|_| self.fail("columns"))
    }

    pub fn rows(&self) -> Result<&Rows, KitError> {
        if let (Outcome::Answered | Outcome::Refused(_), Body::Rows(rows)) =
            (&self.outcome, &self.body)
        {
            return Ok(rows);
        }
        Err(self.fail("rows"))
    }

    pub fn printed_type(&self) -> Result<&PrintedType, KitError> {
        if let (Outcome::Answered, Body::Type(printed)) = (&self.outcome, &self.body) {
            return Ok(printed);
        }
        Err(self.fail("printed type"))
    }

    pub fn printed_literal(&self) -> Result<&PrintedLiteral, KitError> {
        if let (Outcome::Answered, Body::Literal(printed)) = (&self.outcome, &self.body) {
            return Ok(printed);
        }
        Err(self.fail("printed literal"))
    }

    pub fn binding(&self) -> Result<&Binding, KitError> {
        if let (Outcome::Answered, Body::Binding(binding)) = (&self.outcome, &self.body) {
            return Ok(binding);
        }
        Err(self.fail("binding"))
    }

    pub fn typing(&self) -> Result<&Typing, KitError> {
        if let (Outcome::Answered, Body::Typing(typing)) = (&self.outcome, &self.body) {
            return Ok(typing);
        }
        Err(self.fail("typing"))
    }

    pub fn facts(&self) -> Result<&[(String, String)], KitError> {
        if let (Outcome::Answered, Body::Facts(facts)) = (&self.outcome, &self.body) {
            return Ok(facts);
        }
        Err(self.fail("facts"))
    }
}
