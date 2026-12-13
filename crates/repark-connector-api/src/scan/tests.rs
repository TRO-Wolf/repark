use repark_error::Condition;
use repark_plan_logical::{CatalogRef, Ids, Plan, ScanSource, Selector, Statement, validate};
use repark_types::{DataType, FieldId};

use crate::describe::Version;
use crate::describe::tests::iceberg_table;
use crate::scan::{ROW_ID_LABEL, Read};

#[test]
fn the_table_reference_carries_the_version_read() {
    let mut table = iceberg_table();
    table.version = Version {
        selector: Selector::Tag("tg".to_string()),
        snapshot: Some(1),
    };
    let reference = table.table_ref();
    assert_eq!(reference.catalog, CatalogRef::Named("ice".to_string()));
    assert_eq!(reference.name, vec!["ns".to_string(), "t".to_string()]);
    assert_eq!(reference.selector, Selector::Tag("tg".to_string()));
    assert_eq!(reference.snapshot, Some(1));
    assert_eq!(reference.schema, table.schema);
    assert_eq!(reference.metadata, table.metadata);
}

#[test]
fn a_scan_keeps_field_ids_and_passes_the_validator() {
    let table = iceberg_table();
    let mut ids = Ids::new();
    let scan = table
        .scan(&mut ids, &[Read::Field(2), Read::Metadata(1), Read::RowId])
        .unwrap();
    assert_eq!(scan.columns.len(), 3);
    let field = scan.table.field(2).unwrap();
    assert_eq!(field.id(), Some(FieldId::new(3)));
    assert!(
        scan.columns[0]
            .column
            .data_type
            .equals_exact(field.data_type())
    );
    assert_eq!(scan.columns[1].source, ScanSource::Metadata(1));
    assert_eq!(scan.columns[2].source, ScanSource::RowId);
    assert_eq!(scan.columns[2].column.label, ROW_ID_LABEL);
    let DataType::Struct(parts) = &scan.columns[2].column.data_type else {
        panic!("the row identifier is a struct");
    };
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].id(), Some(FieldId::new(2_147_483_646)));
    let columns: Vec<_> = scan
        .columns
        .iter()
        .take(2)
        .map(|read| (read.column.id, "c"))
        .collect();
    validate(&Statement::query(Plan::Scan(scan), &columns)).unwrap();
}

#[test]
fn a_scan_of_a_column_the_table_lacks_is_refused() {
    let table = iceberg_table();
    let mut ids = Ids::new();
    for read in [Read::Field(3), Read::Metadata(5)] {
        let error = table.scan(&mut ids, &[read]).unwrap_err();
        assert_eq!(error.condition(), Condition::InternalError);
    }
    let mut plain = iceberg_table();
    plain.row_id = None;
    plain.capabilities = crate::capability::Capabilities::default();
    assert!(plain.scan(&mut ids, &[Read::RowId]).is_err());
    let all = plain.scan_all(&mut ids).unwrap();
    assert_eq!(all.columns.len(), 3 + 5);
}
