use repark_function_api::{
    Column as OutputColumn, FunctionId, Mode, Origin, Output, ResolvedSignature, Setting,
};
use repark_plan_logical::{
    AggregateCall, CastKind, CatalogRef, Column, ColumnId, Expr, Ids, Plan, Scan, Shown, Statement,
    TableRef,
};
use repark_types::{DataType, Field, FieldId, Scalar, Schema};

pub fn int() -> DataType {
    DataType::Integer
}

pub fn long() -> DataType {
    DataType::Long
}

pub fn text() -> DataType {
    DataType::string()
}

pub fn boolean() -> DataType {
    DataType::Boolean
}

pub fn double() -> DataType {
    DataType::Double
}

pub fn ansi() -> Mode {
    Mode::new(vec![Setting::Ansi(true)]).unwrap()
}

pub fn row_id_type() -> DataType {
    DataType::Struct(vec![
        Field::new("_file", text(), false),
        Field::new("_pos", long(), false),
    ])
}

pub fn function(
    name: &str,
    arguments: &[DataType],
    output: DataType,
    nullable: bool,
) -> ResolvedSignature {
    let mode = if ["+", "*", "&", "negative", "avg", "sum"].contains(&name) {
        ansi()
    } else {
        Mode::default()
    };
    ResolvedSignature::new(
        FunctionId::builtin(name).unwrap(),
        arguments.to_vec(),
        Output::Value {
            data_type: output,
            nullable,
        },
        mode,
        name == "+" || name == "*",
    )
    .unwrap()
}

pub fn generator(
    origin: Origin,
    name: &str,
    arguments: &[DataType],
    columns: &[(&str, DataType, bool)],
) -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::new(origin, name).unwrap(),
        arguments.to_vec(),
        Output::Columns(
            columns
                .iter()
                .map(|(name, data_type, nullable)| OutputColumn {
                    name: (*name).to_string(),
                    data_type: data_type.clone(),
                    nullable: *nullable,
                })
                .collect(),
        ),
        Mode::default(),
        false,
    )
    .unwrap()
}

pub fn call(name: &str, arguments: Vec<Expr>, output: DataType, nullable: bool) -> Expr {
    let types: Vec<DataType> = arguments.iter().map(Expr::data_type).collect();
    Expr::call(function(name, &types, output, nullable), arguments)
}

pub fn compare(name: &str, left: Expr, right: Expr) -> Expr {
    let nullable = left.nullable() || right.nullable();
    call(name, vec![left, right], boolean(), nullable)
}

pub fn and(left: Expr, right: Expr) -> Expr {
    let nullable = left.nullable() || right.nullable();
    call("and", vec![left, right], boolean(), nullable)
}

pub fn not(value: Expr) -> Expr {
    let nullable = value.nullable();
    call("not", vec![value], boolean(), nullable)
}

pub fn aggregate(
    name: &str,
    arguments: Vec<Expr>,
    output: DataType,
    nullable: bool,
) -> AggregateCall {
    let types: Vec<DataType> = arguments.iter().map(Expr::data_type).collect();
    AggregateCall {
        signature: function(name, &types, output, nullable),
        arguments,
        distinct: false,
        filter: None,
        order: Vec::new(),
    }
}

pub fn lit_int(value: i32) -> Expr {
    Expr::Literal(Scalar::Integer(value))
}

pub fn lit_text(value: &str) -> Expr {
    Expr::Literal(Scalar::string(value))
}

pub fn implicit(value: Expr, data_type: DataType) -> Expr {
    let nullable = value.nullable();
    value.cast(data_type, nullable, CastKind::Implicit, ansi())
}

fn schema(fields: &[(&str, DataType, bool)], ids: bool) -> Schema {
    Schema::new(
        fields
            .iter()
            .enumerate()
            .map(|(index, (name, data_type, nullable))| {
                let field = Field::new(*name, data_type.clone(), *nullable);
                if ids {
                    field.with_id(FieldId::new(i32::try_from(index).unwrap() + 1))
                } else {
                    field
                }
            })
            .collect(),
    )
}

pub fn session(name: &str, fields: &[(&str, DataType)]) -> TableRef {
    let not_null: Vec<(&str, DataType, bool)> =
        fields.iter().map(|(n, t)| (*n, t.clone(), false)).collect();
    TableRef::new(CatalogRef::Session, &[name], schema(&not_null, false))
}

pub fn iceberg(parts: &[&str], fields: &[(&str, DataType)]) -> TableRef {
    let nullable: Vec<(&str, DataType, bool)> =
        fields.iter().map(|(n, t)| (*n, t.clone(), true)).collect();
    let (catalog, name) = parts.split_first().unwrap();
    TableRef::new(
        CatalogRef::Named((*catalog).to_string()),
        name,
        schema(&nullable, true),
    )
}

pub fn scan(ids: &mut Ids, table: TableRef, fields: &[u32]) -> Scan {
    Scan::of(ids, table, fields, None)
}

pub fn target(ids: &mut Ids, table: TableRef) -> Scan {
    let all: Vec<u32> = (0..u32::try_from(table.schema.fields().len()).unwrap()).collect();
    Scan::of(ids, table, &all, Some(row_id_type()))
}

pub fn col(scan: &Scan, index: usize) -> &Column {
    scan.column(index).unwrap()
}

pub fn seen(plan: &Plan, id: ColumnId) -> Expr {
    plan.reference(id).unwrap()
}

pub fn shown_in(plan: &Plan, id: ColumnId) -> Shown<'_> {
    *plan.shows().iter().find(|s| s.id == id).unwrap()
}

pub fn outputs(plan: &Plan, names: &[&str]) -> Vec<(ColumnId, String)> {
    plan.shows()
        .iter()
        .zip(names)
        .map(|(s, name)| (s.id, (*name).to_string()))
        .collect()
}

pub fn query(plan: Plan, names: &[&str]) -> Statement {
    let pairs = outputs(&plan, names);
    let borrowed: Vec<(ColumnId, &str)> = pairs
        .iter()
        .map(|(id, name)| (*id, name.as_str()))
        .collect();
    Statement::query(plan, &borrowed)
}
