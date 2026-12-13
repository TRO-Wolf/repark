mod generate;

use repark_connector_api::{Relation, TableDescription};
use repark_error::text::{print_value, read_value};
use repark_plan_logical::{Ids, Plan, ScanSource, Statement, validate};

use generate::Generator;

const COUNT: usize = 2_500;

fn relations() -> (Vec<Relation>, Generator) {
    let mut generator = Generator::new(0x5eed_f5b0);
    let relations = (0..COUNT).map(|index| generator.relation(index)).collect();
    (relations, generator)
}

fn check_scan(table: &TableDescription) -> Result<usize, String> {
    let mut ids = Ids::new();
    let scan = table.scan_all(&mut ids).map_err(|e| e.message())?;
    if scan.table != table.table_ref() || scan.table.name != table.name.identifier.parts() {
        return Err("the scan's table is not the description's".to_string());
    }
    for read in &scan.columns {
        let (found, described) = match read.source {
            ScanSource::Field(at) => (scan.table.field(at), table.schema.fields().get(at as usize)),
            ScanSource::Metadata(at) => (
                scan.table.metadata_field(at),
                table.metadata.fields().get(at as usize),
            ),
            ScanSource::RowId => {
                if Some(&read.column.data_type) != table.row_id_type().as_ref()
                    || read.column.nullable
                {
                    return Err("the row identifier column differs".to_string());
                }
                continue;
            }
        };
        let (Some(found), Some(described)) = (found, described) else {
            return Err(format!("{:?} reads nothing", read.source));
        };
        if !read.column.data_type.equals_exact(described.data_type())
            || read.column.nullable != described.nullable()
            || found.id() != described.id()
            || !found.equals_exact(described)
        {
            return Err(format!("{:?} differs from the description", read.source));
        }
    }
    let output: Vec<_> = scan
        .columns
        .iter()
        .filter(|read| !matches!(read.source, ScanSource::RowId))
        .map(|read| (read.column.id, "c"))
        .collect();
    let count = scan.columns.len();
    validate(&Statement::query(Plan::Scan(scan), &output)).map_err(|e| e.message())?;
    Ok(count)
}

#[test]
fn every_generated_description_becomes_a_valid_scan_with_its_field_ids() {
    let (relations, generator) = relations();
    let mut tables = 0;
    let mut columns = 0;
    let mut with_row_id = 0;
    for (index, relation) in relations.iter().enumerate() {
        relation
            .check()
            .unwrap_or_else(|e| panic!("{index}: {}", e.message()));
        if let Relation::Table(table) = relation {
            tables += 1;
            with_row_id += usize::from(table.row_id.is_some());
            columns += check_scan(table).unwrap_or_else(|problem| panic!("{index}: {problem}"));
        }
    }
    assert!(tables >= 2_000, "{tables}");
    assert!(with_row_id >= 900, "{with_row_id}");
    assert!(columns > 10_000, "{columns}");
    for pick in 0..23 {
        assert!(
            generator.seen.contains(&format!("type leaf {pick}")),
            "leaf {pick}"
        );
    }
    for kind in ["array", "map", "struct"] {
        assert!(generator.seen.contains(&format!("type {kind}")), "{kind}");
    }
    let seen_count = |prefix: &str| {
        generator
            .seen
            .iter()
            .filter(|s| s.starts_with(prefix))
            .count()
    };
    assert_eq!(seen_count("capability "), 16);
    assert_eq!(seen_count("transform "), 8);
    assert_eq!(seen_count("selector "), 6);
    assert_eq!(seen_count("view "), 3);
}

#[test]
fn every_generated_description_prints_and_reads_back_equal() {
    let (relations, _) = relations();
    for (index, relation) in relations.iter().enumerate() {
        let text = print_value(relation).expect("a stored text");
        let back: Relation =
            read_value(&text).unwrap_or_else(|e| panic!("{index}: {}\n{text}", e.message()));
        assert_eq!(&back, relation, "{index}");
        assert_eq!(print_value(&back).expect("a stored text"), text, "{index}");
    }
}

#[test]
fn a_damaged_description_text_is_refused() {
    let (relations, _) = relations();
    let mut refused = 0;
    for (index, relation) in relations.iter().enumerate().step_by(7) {
        let text = print_value(relation).expect("a stored text");
        let cut = text
            .char_indices()
            .map(|(at, _)| at)
            .nth(index % text.chars().count().saturating_sub(2).max(1))
            .unwrap_or(0);
        let label = text
            .char_indices()
            .find(|(at, c)| *c == ':' && text[..*at].ends_with(char::is_whitespace))
            .map(|(at, _)| {
                let end = text[at..]
                    .find(char::is_whitespace)
                    .map_or(text.len(), |e| at + e);
                format!("{}{}", &text[..at], &text[end..])
            });
        let mut damaged = vec![text[..cut].to_string(), text.replacen('(', "[", 1)];
        damaged.extend(label);
        for bad in damaged {
            assert!(read_value::<Relation>(&bad).is_err(), "{index}: {bad}");
            refused += 1;
        }
    }
    assert!(refused > 1_000, "{refused}");
}
