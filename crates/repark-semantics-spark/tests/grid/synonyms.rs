use repark_analyzer::{Inputs, analyze};
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_plan_logical::Statement;
use repark_plan_spec::{Expr, Origin, Relation};
use repark_semantics_spark::{SYNONYMS, Spark};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{
    Collation, DataType, DayTimeField, DayTimeRange, DecimalType, Field, Schema, YearMonthField,
    YearMonthRange,
};

use crate::support::{World, bind, every_function, field, fixture, is_not_yet, loaded, snapshot};

const MEASURED: [&str; 24] = [
    "bit_get",
    "cardinality",
    "ceil",
    "ceiling",
    "char",
    "character_length",
    "char_length",
    "date_diff",
    "datepart",
    "day",
    "floor",
    "ifnull",
    "lcase",
    "len",
    "log",
    "negative",
    "position",
    "pow",
    "printf",
    "regexp",
    "sha",
    "sign",
    "substr",
    "ucase",
];

const GRAMMAR: [&str; 8] = [
    "nm.N507", "nm.N511", "nm.N512", "nm.N525", "nm.N526", "nm.N527", "nm.N528", "nm.N529",
];

const DEFAULTED: [&str; 4] = ["nm.N201", "nm.N202", "nm.N203", "nm.N281"];

const SPARK: &str = "spark";

struct Cell {
    id: String,
    text: String,
    names: String,
    types: String,
    wanted: String,
    group: String,
    world: String,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("names.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, _, names, types, wanted, group, world] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            Cell {
                id: id.to_string(),
                text: text.replace("\\n", "\n"),
                names: names.to_string(),
                types: types.to_string(),
                wanted: wanted.to_string(),
                group: group.to_string(),
                world: world.to_string(),
            }
        })
        .collect()
}

fn texts(names: &[&str]) -> Vec<Field> {
    names
        .iter()
        .map(|name| field(name, DataType::string()))
        .collect()
}

fn relation(world: &str) -> (&'static str, Vec<Field>) {
    match world {
        "t1.collated" => {
            let lcase = DataType::String(Collation::from_name("UTF8_LCASE").unwrap());
            let mut fields = texts(&["s", "utf8_binary"]);
            fields.push(field("utf8_lcase", lcase));
            ("t1", fields)
        }
        "t1.stamps" => {
            let map = DataType::map(DataType::Long, DataType::Double, true);
            let fields = vec![field("col1", DataType::Timestamp), field("col2", map)];
            ("t1", fields)
        }
        "t.view" => {
            let months = YearMonthRange::new(YearMonthField::Year, YearMonthField::Month).unwrap();
            let seconds = DayTimeRange::new(DayTimeField::Day, DayTimeField::Second).unwrap();
            let fields = vec![
                field("c", DataType::string()),
                field("ntz", DataType::TimestampNtz),
                field("i", DataType::YearMonthInterval(months)),
                field("j", DataType::DayTimeInterval(seconds)),
            ];
            ("t", fields)
        }
        "inserttest" => {
            let mut fields = vec![
                field("col1", DataType::Integer),
                field("col2", DataType::Integer),
            ];
            fields.push(field("col3", DataType::string()));
            ("inserttest", fields)
        }
        "toasttest" => ("toasttest", texts(&["f1"])),
        "test_agg" => {
            let fields = vec![field("k", DataType::Integer), field("v", DataType::Boolean)];
            ("test_agg", fields)
        }
        "testData" => ("testData", texts(&["a", "b"])),
        "test_ignore_null" => {
            let mut fields = texts(&["content"]);
            fields.push(field("id", DataType::Integer));
            fields.push(field("v", DataType::string()));
            ("test_ignore_null", fields)
        }
        _ => ("t", probed()),
    }
}

fn probed() -> Vec<Field> {
    vec![
        field("id", DataType::Integer),
        field("k", DataType::Integer),
        field("v", DataType::Long),
        field("s", DataType::string()),
        field("d", DataType::Decimal(DecimalType::new(10, 2).unwrap())),
        field("f", DataType::Double),
        field("a", DataType::array(DataType::Integer, true)),
        field("dt", DataType::Date),
        field("b", DataType::Boolean),
    ]
}

fn world(tag: &str) -> World {
    let (name, fields) = relation(tag);
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let mut described = TableDescription::new(
        RelationName::named("ice", &["ns"], name),
        &format!("uuid-{name}"),
        Schema::new(fields),
    );
    described.metadata = Schema::new(iceberg_metadata());
    catalog.table(described, 0).unwrap();
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

fn shown(statement: &Statement) -> (String, String) {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| column.column.data_type.simple_string())
        .collect();
    (names.join("|"), types.join("|"))
}

fn outcome(cell: &Cell, lookup: &MemoryFunctions) -> String {
    match bind(&world(&cell.world), &cell.text, false, lookup) {
        Ok(statement) => {
            let (names, types) = shown(&statement);
            if names == cell.names && types == cell.types {
                SPARK.to_string()
            } else {
                format!("names {names} types {types}")
            }
        }
        Err(error) if is_not_yet(&error) => {
            error.parameter("construct").unwrap_or_default().to_string()
        }
        Err(error) => format!("ERROR {}", error.condition().name()),
    }
}

fn judged() -> Vec<(Cell, String)> {
    let lookup = every_function();
    cells()
        .into_iter()
        .map(|cell| {
            let mine = outcome(&cell, &lookup);
            eprintln!("{}\t{mine}", cell.id);
            (cell, mine)
        })
        .collect()
}

fn wrong(all: &[(Cell, String)], keep: impl Fn(&Cell) -> bool) -> (usize, Vec<String>) {
    let chosen: Vec<&(Cell, String)> = all.iter().filter(|(cell, _)| keep(cell)).collect();
    let wrong = chosen
        .iter()
        .filter(|(cell, mine)| *mine != cell.wanted)
        .map(|(cell, mine)| format!("{} {}: {mine} where {}", cell.id, cell.text, cell.wanted))
        .collect();
    (chosen.len(), wrong)
}

fn written(cell: &Cell) -> Option<&str> {
    cell.group.split('.').nth(1)
}

fn of_a_synonym(cell: &Cell) -> bool {
    written(cell).is_some_and(|name| MEASURED.contains(&name))
}

fn placed(cell: &Cell, places: &[&str]) -> bool {
    cell.group.starts_with("ctx.")
        && places
            .iter()
            .any(|place| cell.group.rsplit('.').next() == Some(place))
}

#[test]
fn every_names_cell_binds_with_sparks_names_and_types_or_falls_back_by_name() {
    let all = judged();
    let (count, wrong) = wrong(&all, |_| true);
    assert!(wrong.is_empty(), "{wrong:#?}");
    let bound = all.iter().filter(|(_, mine)| mine == SPARK).count();
    assert_eq!((count, bound), (570, 566));
}

#[test]
fn every_measured_synonym_has_one_row_and_its_cells_carry_sparks_names() {
    let rows: Vec<&str> = SYNONYMS.iter().map(|row| row.written).collect();
    assert_eq!(rows, MEASURED);
    let all = judged();
    for row in SYNONYMS {
        let (count, wrong) = wrong(&all, |cell| row.cells.contains(&cell.id.as_str()));
        assert_eq!(count, row.cells.len(), "{}", row.written);
        assert!(wrong.is_empty(), "{wrong:#?}");
        let named = all
            .iter()
            .filter(|(cell, mine)| row.cells.contains(&cell.id.as_str()) && mine == SPARK)
            .count();
        assert_eq!(named, row.cells.len(), "{}", row.written);
    }
}

#[test]
fn the_written_letter_case_of_a_synonym_never_survives() {
    let all = judged();
    let (count, wrong) = wrong(&all, |cell| {
        of_a_synonym(cell) && matches!(cell.group.rsplit('.').next(), Some("upper" | "mixed"))
    });
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(count, 52);
}

#[test]
fn two_spellings_of_one_function_in_one_statement_keep_their_own_names() {
    let all = judged();
    let (count, wrong) = wrong(&all, |cell| cell.group.starts_with("pair."));
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(count, 13);
    assert!(
        all.iter()
            .filter(|(cell, _)| cell.group.starts_with("pair."))
            .all(|(_, mine)| mine == SPARK)
    );
}

#[test]
fn ceil_and_floor_with_a_scale_are_named_in_lower_case_and_with_one_argument_are_unchanged() {
    let all = judged();
    for word in ["ceil", "floor"] {
        let row = SYNONYMS.iter().find(|row| row.written == word).unwrap();
        assert_eq!((row.template(1), row.template(3)), (None, None));
        let spoken = format!("{word}(");
        assert!(
            all.iter()
                .filter(|(cell, _)| row.cells.contains(&cell.id.as_str()))
                .all(|(cell, mine)| mine == SPARK && cell.names.contains(&spoken))
        );
    }
    let (count, wrong) = wrong(&all, |cell| {
        ["scale.", "call.ceil.", "call.floor."]
            .iter()
            .any(|start| cell.group.starts_with(start))
    });
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(count, 33);
}

#[test]
fn the_spelling_names_a_synonym_under_an_expression_an_aggregate_a_cast_or_a_derived_table() {
    let all = judged();
    let places = ["expr", "agg", "cast", "derived", "nested", "grouped"];
    let (count, wrong) = wrong(&all, |cell| placed(cell, &places));
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(count, 49);
}

#[test]
fn an_as_alias_wins_over_the_spelling() {
    let all = judged();
    let (count, wrong) = wrong(&all, |cell| placed(cell, &["alias"]));
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(count, 11);
}

#[test]
fn a_group_by_key_written_the_other_way_does_not_name_the_item() {
    let all = judged();
    let keys = ["keyother", "keywritten", "upperkey"];
    let (count, wrong) = wrong(&all, |cell| placed(cell, &keys));
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(count, 24);
}

#[test]
fn the_one_argument_log_is_named_as_spark_names_it_and_the_two_argument_one_is_unchanged() {
    let all = judged();
    let row = SYNONYMS.iter().find(|row| row.written == "log").unwrap();
    let (count, missed) = wrong(&all, |cell| row.cells.contains(&cell.id.as_str()));
    assert_eq!(count, 7);
    assert!(missed.is_empty(), "{missed:#?}");
    assert!(
        all.iter()
            .filter(|(cell, _)| row.cells.contains(&cell.id.as_str()))
            .all(|(cell, mine)| mine == SPARK && cell.names.starts_with("LOG(E(), "))
    );
    assert_eq!(row.template(2), None);
    let (count, wrong) = wrong(&all, |cell| cell.group == "call.log.form2");
    assert_eq!(count, 1);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn the_default_argument_cells_still_fall_back() {
    let all = judged();
    let (count, wrong) = wrong(&all, |cell| DEFAULTED.contains(&cell.id.as_str()));
    assert_eq!(count, 4);
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(
        all.iter()
            .filter(|(cell, _)| DEFAULTED.contains(&cell.id.as_str()))
            .all(|(_, mine)| mine == "a call with default arguments")
    );
}

fn builtin_name(name: &str) -> String {
    let at = Origin::text(0, 0, 1, 0);
    let arguments = vec![
        Expr::column(at.clone(), &["s"]),
        Expr::int(at.clone(), 1),
        Expr::int(at.clone(), 2),
    ];
    let item = Expr::builtin(at.clone(), name, arguments);
    let from = Relation::table(at.clone(), &["t"]);
    let query = Relation::project(at.clone(), from, vec![item]);
    let statement = repark_plan_spec::Statement::query(at, query);
    let world = world("-");
    let loaded = loaded(&world, &world.context, &statement);
    let settings = snapshot(false);
    let lookup = every_function();
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &world.context,
        views: &loaded.views,
        functions: &lookup,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: None,
    };
    shown(&analyze(&statement, &inputs).unwrap()).0
}

#[test]
fn a_grammar_form_keeps_its_own_name() {
    let all = judged();
    let (count, wrong) = wrong(&all, |cell| GRAMMAR.contains(&cell.id.as_str()));
    assert_eq!(count, 8);
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(builtin_name("substr"), "substring(s, 1, 2)");
}
