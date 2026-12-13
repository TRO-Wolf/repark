use repark_connector_api::{
    Capability, Context, Reference, Relation, RelationLookup, RowMode, TableDescription,
    Temporaries, TimeTravel, ViewKind,
};
use repark_error::Condition;
use repark_plan_logical::{Ids, Plan, ScanSource, Selector, Statement, validate};

use super::fixture::{S1, S2, T1, T2};

#[derive(Clone, Copy, Debug)]
pub struct At {
    pub catalog: &'static str,
    pub namespace: &'static [&'static str],
    pub case_sensitive: bool,
    pub temporaries: bool,
}

#[derive(Clone, Debug)]
pub enum Lookup {
    Relation(Vec<&'static str>, Option<TimeTravel>),
    Namespace(Vec<&'static str>),
}

#[derive(Clone, Debug)]
pub enum Expected {
    Table {
        name: &'static str,
        selector: Selector,
        snapshot: Option<i64>,
        field_ids: Vec<Option<i32>>,
        capabilities: Option<Vec<Capability>>,
    },
    View {
        name: &'static str,
        kind: ViewKind,
    },
    Namespace,
    Refused {
        condition: Condition,
        message: String,
    },
}

#[derive(Clone, Debug)]
pub struct Case {
    pub name: &'static str,
    pub cell: &'static str,
    pub at: At,
    pub lookup: Lookup,
    pub expected: Expected,
}

const NOT_FOUND_HEAD: &str = "[TABLE_OR_VIEW_NOT_FOUND] The table or view ";
const NOT_FOUND_TAIL: &str = " cannot be found. Verify the spelling and correctness of the schema and catalog.\nIf you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.\nTo tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01";
const SCHEMA_HEAD: &str = "[SCHEMA_NOT_FOUND] The schema ";
const SCHEMA_TAIL: &str = " cannot be found. Verify the spelling and correctness of the schema and catalog.\nIf you did not qualify the name with a catalog, verify the current_schema() output, or qualify the name with the correct catalog.\nTo tolerate the error on drop use DROP SCHEMA IF EXISTS. SQLSTATE: 42704";
const SINGLE_PART_HEAD: &str =
    "[REQUIRES_SINGLE_PART_NAMESPACE] spark_catalog requires a single-part namespace, but got ";
const TRAVEL_HEAD: &str =
    "[UNSUPPORTED_FEATURE.TIME_TRAVEL] The feature is not supported: Time travel on the relation: ";

const SESSION: At = At {
    catalog: "spark_catalog",
    namespace: &["default"],
    case_sensitive: false,
    temporaries: true,
};
const BARE: At = At {
    temporaries: false,
    ..SESSION
};
const SENSITIVE: At = At {
    case_sensitive: true,
    ..SESSION
};
const ICE: At = At {
    catalog: "ice",
    namespace: &["ns"],
    case_sensitive: false,
    temporaries: true,
};
const ICE_BARE: At = At {
    temporaries: false,
    ..ICE
};

fn not_found(name: &str) -> Expected {
    Expected::Refused {
        condition: Condition::TableOrViewNotFound,
        message: format!("{NOT_FOUND_HEAD}{name}{NOT_FOUND_TAIL}"),
    }
}

fn schema_not_found(name: &str) -> Expected {
    Expected::Refused {
        condition: Condition::SchemaNotFound,
        message: format!("{SCHEMA_HEAD}{name}{SCHEMA_TAIL}"),
    }
}

fn single_part(namespace: &str) -> Expected {
    Expected::Refused {
        condition: Condition::RequiresSinglePartNamespace,
        message: format!("{SINGLE_PART_HEAD}{namespace}. SQLSTATE: 42K05"),
    }
}

fn no_travel(relation: &str) -> Expected {
    Expected::Refused {
        condition: Condition::UnsupportedFeatureTimeTravel,
        message: format!("{TRAVEL_HEAD}{relation}. SQLSTATE: 0A000"),
    }
}

fn session_table(name: &'static str) -> Expected {
    Expected::Table {
        name,
        selector: Selector::Current,
        snapshot: None,
        field_ids: vec![None],
        capabilities: Some(vec![Capability::Read, Capability::Append]),
    }
}

fn ice_t(selector: Selector, snapshot: i64) -> Expected {
    let mut field_ids = vec![Some(1), Some(2), Some(3)];
    if snapshot == S2 {
        field_ids.push(Some(6));
    }
    Expected::Table {
        name: "`ice`.`ns`.`t`",
        selector,
        snapshot: Some(snapshot),
        field_ids,
        capabilities: None,
    }
}

fn ice_branch(name: &str, snapshot: i64) -> Expected {
    let mut expected = ice_t(Selector::Branch(name.to_string()), snapshot);
    if let Expected::Table { field_ids, .. } = &mut expected {
        *field_ids = vec![Some(1), Some(2), Some(3), Some(6)];
    }
    expected
}

fn iceberg_capabilities(
    name: &'static str,
    delete: RowMode,
    others: RowMode,
    lineage: bool,
) -> Expected {
    let mut capabilities = vec![
        Capability::Read,
        Capability::Append,
        Capability::OverwriteByFilter,
        Capability::OverwriteDynamic,
        Capability::TimeTravel,
        Capability::Branches,
        Capability::Tags,
        Capability::SchemaEvolution,
    ];
    if lineage {
        capabilities.push(Capability::RowLineage);
    }
    capabilities.extend([
        Capability::Delete(delete),
        Capability::Update(others),
        Capability::Merge(others),
    ]);
    Expected::Table {
        name,
        selector: Selector::Current,
        snapshot: None,
        field_ids: Vec::new(),
        capabilities: Some(capabilities),
    }
}

fn view(name: &'static str, kind: ViewKind) -> Expected {
    Expected::View { name, kind }
}

fn case(
    name: &'static str,
    cell: &'static str,
    at: At,
    parts: &[&'static str],
    expected: Expected,
) -> Case {
    Case {
        name,
        cell,
        at,
        lookup: Lookup::Relation(parts.to_vec(), None),
        expected,
    }
}

fn travel(
    name: &'static str,
    cell: &'static str,
    at: At,
    parts: &[&'static str],
    by: TimeTravel,
    expected: Expected,
) -> Case {
    Case {
        name,
        cell,
        at,
        lookup: Lookup::Relation(parts.to_vec(), Some(by)),
        expected,
    }
}

fn namespace(
    name: &'static str,
    cell: &'static str,
    parts: &[&'static str],
    expected: Expected,
) -> Case {
    Case {
        name,
        cell,
        at: SESSION,
        lookup: Lookup::Namespace(parts.to_vec()),
        expected,
    }
}

fn version(text: &str) -> TimeTravel {
    TimeTravel::Version(text.to_string())
}

#[must_use]
#[expect(clippy::too_many_lines, reason = "one entry per case of the suite")]
pub fn cases() -> Vec<Case> {
    let cow = RowMode::CopyOnWrite;
    let mor = RowMode::MergeOnRead;
    let s1 = S1.to_string();
    vec![
        case(
            "a table by one name part",
            "r1/one_part_session",
            BARE,
            &["t"],
            session_table("`spark_catalog`.`default`.`t`"),
        ),
        case(
            "a table by two name parts",
            "r1/two_part_session",
            SESSION,
            &["sdb", "t"],
            session_table("`spark_catalog`.`sdb`.`t`"),
        ),
        case(
            "a table by three name parts",
            "r1/three_part_session",
            SESSION,
            &["spark_catalog", "sdb", "t"],
            session_table("`spark_catalog`.`sdb`.`t`"),
        ),
        case(
            "an Iceberg table by three name parts",
            "r1/three_part_iceberg",
            SESSION,
            &["ice", "ns", "t"],
            ice_t(Selector::Current, S2),
        ),
        case(
            "one part in the current Iceberg namespace",
            "r1/one_part_current_iceberg",
            ICE_BARE,
            &["t"],
            ice_t(Selector::Current, S2),
        ),
        case(
            "two parts in the current Iceberg catalog",
            "r1/two_part_current_iceberg",
            ICE,
            &["other", "t"],
            Expected::Table {
                name: "`ice`.`other`.`t`",
                selector: Selector::Current,
                snapshot: None,
                field_ids: vec![Some(1)],
                capabilities: None,
            },
        ),
        case(
            "three parts from the Iceberg catalog",
            "r1/three_part_session_from_iceberg",
            ICE,
            &["spark_catalog", "sdb", "t"],
            session_table("`spark_catalog`.`sdb`.`t`"),
        ),
        case(
            "two parts look in the current catalog only",
            "r1/two_part_session_namespace_from_iceberg",
            ICE,
            &["sdb", "t"],
            not_found("`sdb`.`t`"),
        ),
        case(
            "a catalog and a table with no namespace",
            "r2/catalog_and_table_two_part",
            SESSION,
            &["ice", "t"],
            not_found("`ice`.`t`"),
        ),
        case(
            "a temporary view shadows a table",
            "r1/temp_shadows_one_part",
            SESSION,
            &["t"],
            view("`t`", ViewKind::Temporary),
        ),
        case(
            "a temporary view does not shadow two parts",
            "r1/temp_does_not_shadow_two_part",
            SESSION,
            &["default", "t"],
            session_table("`spark_catalog`.`default`.`t`"),
        ),
        case(
            "a temporary view does not shadow three parts",
            "r1/temp_does_not_shadow_three_part",
            SESSION,
            &["spark_catalog", "default", "t"],
            session_table("`spark_catalog`.`default`.`t`"),
        ),
        case(
            "a temporary view shadows in any current catalog",
            "r1/temp_shadows_one_part_in_iceberg",
            ICE,
            &["t"],
            view("`t`", ViewKind::Temporary),
        ),
        case(
            "a global temporary view",
            "r1/global_temp_view",
            SESSION,
            &["global_temp", "gv"],
            view("`global_temp`.`gv`", ViewKind::GlobalTemporary),
        ),
        case(
            "a global temporary view needs its database",
            "r1/global_temp_view_one_part",
            SESSION,
            &["gv"],
            not_found("`gv`"),
        ),
        case(
            "a permanent view",
            "r1/permanent_view_reads_table",
            BARE,
            &["pv"],
            view("`spark_catalog`.`default`.`pv`", ViewKind::Permanent),
        ),
        case(
            "case-insensitive table and namespace",
            "r2/case_insensitive_table",
            SESSION,
            &["DEFAULT", "T"],
            session_table("`spark_catalog`.`default`.`t`"),
        ),
        case(
            "case-insensitive session catalog",
            "r2/case_insensitive_session_catalog",
            SESSION,
            &["SPARK_CATALOG", "sdb", "t"],
            session_table("`spark_catalog`.`sdb`.`t`"),
        ),
        case(
            "an Iceberg catalog name is exact",
            "r2/case_insensitive_iceberg_catalog",
            SESSION,
            &["ICE", "ns", "t"],
            single_part("`ICE`.`ns`"),
        ),
        case(
            "an Iceberg namespace is exact",
            "r2/case_insensitive_iceberg_namespace",
            SESSION,
            &["ice", "NS", "t"],
            not_found("`ice`.`NS`.`t`"),
        ),
        case(
            "an Iceberg table name is exact",
            "r2/case_insensitive_iceberg_table",
            SESSION,
            &["ice", "ns", "T"],
            not_found("`ice`.`ns`.`T`"),
        ),
        case(
            "case-insensitive temporary view",
            "r2/case_insensitive_temp_view",
            SESSION,
            &["TV"],
            view("`tv`", ViewKind::Temporary),
        ),
        case(
            "case-insensitive temporary view shadows",
            "r2/case_insensitive_temp_view_shadows",
            SESSION,
            &["T"],
            view("`t`", ViewKind::Temporary),
        ),
        case(
            "case-sensitive table",
            "r2/case_sensitive_table",
            SENSITIVE,
            &["DEFAULT", "T"],
            not_found("`DEFAULT`.`T`"),
        ),
        case(
            "case-sensitive namespace",
            "r2/case_sensitive_namespace",
            SENSITIVE,
            &["SDB", "t"],
            not_found("`SDB`.`t`"),
        ),
        case(
            "case-sensitive session catalog name still folds",
            "r2/case_sensitive_session_catalog",
            SENSITIVE,
            &["SPARK_CATALOG", "sdb", "t"],
            session_table("`spark_catalog`.`sdb`.`t`"),
        ),
        case(
            "case-sensitive temporary view",
            "r2/case_sensitive_temp_view",
            SENSITIVE,
            &["TV"],
            not_found("`TV`"),
        ),
        case(
            "case-sensitive temporary view does not shadow",
            "r2/case_sensitive_temp_view_shadows",
            SENSITIVE,
            &["T"],
            not_found("`T`"),
        ),
        case(
            "case-sensitive global temporary database folds",
            "r2/case_sensitive_global_temp_db",
            SENSITIVE,
            &["GLOBAL_TEMP", "gv"],
            view("`global_temp`.`gv`", ViewKind::GlobalTemporary),
        ),
        case(
            "case-sensitive exact temporary view",
            "r1/case_sensitive_temp_view_exact",
            SENSITIVE,
            &["tv"],
            view("`tv`", ViewKind::Temporary),
        ),
        case(
            "a missing table by one part",
            "r1/missing_table_one_part",
            SESSION,
            &["nope_t"],
            not_found("`nope_t`"),
        ),
        case(
            "a missing table by two parts",
            "r1/missing_table_two_part",
            SESSION,
            &["default", "nope_t"],
            not_found("`default`.`nope_t`"),
        ),
        case(
            "a missing namespace by two parts",
            "r1/missing_namespace_two_part",
            SESSION,
            &["nope_db", "t"],
            not_found("`nope_db`.`t`"),
        ),
        case(
            "a missing namespace by three parts",
            "r1/missing_namespace_three_part",
            SESSION,
            &["spark_catalog", "nope_db", "t"],
            not_found("`spark_catalog`.`nope_db`.`t`"),
        ),
        case(
            "a missing Iceberg table",
            "r1/missing_table_iceberg",
            SESSION,
            &["ice", "ns", "nope_t"],
            not_found("`ice`.`ns`.`nope_t`"),
        ),
        case(
            "a missing Iceberg namespace",
            "r1/missing_namespace_iceberg",
            SESSION,
            &["ice", "nope_ns", "t"],
            not_found("`ice`.`nope_ns`.`t`"),
        ),
        case(
            "a missing catalog from the session catalog",
            "r1/missing_catalog_three_part",
            SESSION,
            &["nope_cat", "ns", "t"],
            single_part("`nope_cat`.`ns`"),
        ),
        case(
            "a missing catalog from an Iceberg catalog",
            "r2/missing_catalog_from_iceberg",
            ICE,
            &["nope_cat", "ns", "t"],
            not_found("`nope_cat`.`ns`.`t`"),
        ),
        case(
            "four parts in the session catalog",
            "r1/four_part_session",
            SESSION,
            &["spark_catalog", "sdb", "t", "x"],
            single_part("`sdb`.`t`"),
        ),
        namespace(
            "a namespace",
            "r1/current_after_use_ice_ns",
            &["ice", "ns"],
            Expected::Namespace,
        ),
        namespace(
            "a missing namespace is a missing schema",
            "r1/use_missing_namespace",
            &["nope_db"],
            schema_not_found("`spark_catalog`.`nope_db`"),
        ),
        namespace(
            "a missing Iceberg namespace is a missing schema",
            "r2/use_missing_iceberg_namespace",
            &["ice", "nope_ns"],
            schema_not_found("`ice`.`nope_ns`"),
        ),
        travel(
            "time travel by snapshot",
            "r1/time_travel_snapshot",
            SESSION,
            &["ice", "ns", "t"],
            version(&s1),
            ice_t(Selector::Snapshot(S1), S1),
        ),
        travel(
            "time travel by timestamp",
            "r2/time_travel_timestamp",
            SESSION,
            &["ice", "ns", "t"],
            TimeTravel::Timestamp(T1 + 1),
            ice_t(Selector::Timestamp(T1 + 1), S1),
        ),
        travel(
            "time travel to the newest snapshot by timestamp",
            "r2/time_travel_timestamp",
            SESSION,
            &["ice", "ns", "t"],
            TimeTravel::Timestamp(T2),
            ice_t(Selector::Timestamp(T2), S2),
        ),
        travel(
            "time travel by branch",
            "r1/time_travel_branch_version",
            SESSION,
            &["ice", "ns", "t"],
            version("b"),
            ice_branch("b", S1),
        ),
        travel(
            "time travel by tag",
            "r1/time_travel_tag_version",
            SESSION,
            &["ice", "ns", "t"],
            version("tg"),
            ice_t(Selector::Tag("tg".to_string()), S1),
        ),
        travel(
            "time travel to main",
            "r1/time_travel_main_version",
            SESSION,
            &["ice", "ns", "t"],
            version("main"),
            ice_t(Selector::Branch("main".to_string()), S2),
        ),
        travel(
            "time travel by one part",
            "r1/time_travel_one_part_from_current",
            ICE_BARE,
            &["t"],
            version(&s1),
            ice_t(Selector::Snapshot(S1), S1),
        ),
        case(
            "a branch by name part",
            "r1/branch_name_part",
            SESSION,
            &["ice", "ns", "t", "branch_b"],
            ice_branch("b", S1),
        ),
        case(
            "a tag by name part",
            "r1/tag_name_part",
            SESSION,
            &["ice", "ns", "t", "tag_tg"],
            ice_t(Selector::Tag("tg".to_string()), S1),
        ),
        case(
            "a branch part is not looked up from the current namespace",
            "r1/branch_two_part_from_current",
            ICE,
            &["t", "branch_b"],
            not_found("`t`.`branch_b`"),
        ),
        travel(
            "no time travel on a temporary view",
            "r1/time_travel_temp_view",
            SESSION,
            &["tv"],
            version("1"),
            no_travel("`tv`"),
        ),
        travel(
            "no time travel on a global temporary view",
            "r1/time_travel_global_temp_view",
            SESSION,
            &["global_temp", "gv"],
            version("1"),
            no_travel("`global_temp`.`gv`"),
        ),
        travel(
            "no time travel on a permanent view",
            "r1/time_travel_permanent_view",
            BARE,
            &["pv"],
            version("1"),
            no_travel("`spark_catalog`.`default`.`pv`"),
        ),
        travel(
            "no time travel on a table that does not declare it",
            "r1/time_travel_session_parquet",
            SESSION,
            &["default", "t"],
            version("1"),
            no_travel("`spark_catalog`.`default`.`t`"),
        ),
        case(
            "capabilities of a version 2 copy-on-write table",
            "r1/extra.iceberg.t",
            SESSION,
            &["ice", "ns", "t"],
            iceberg_capabilities("`ice`.`ns`.`t`", cow, cow, false),
        ),
        case(
            "capabilities of a version 2 merge-on-read table",
            "r1/extra.iceberg.mor",
            SESSION,
            &["ice", "ns", "mor"],
            iceberg_capabilities("`ice`.`ns`.`mor`", mor, mor, false),
        ),
        case(
            "capabilities of a version 2 table in mixed modes",
            "r1/extra.iceberg.mixed",
            SESSION,
            &["ice", "ns", "mixed"],
            iceberg_capabilities("`ice`.`ns`.`mixed`", mor, cow, false),
        ),
        case(
            "capabilities of a version 3 table",
            "r1/extra.iceberg.t3",
            SESSION,
            &["ice", "ns", "t3"],
            iceberg_capabilities("`ice`.`ns`.`t3`", cow, cow, true),
        ),
    ]
}

impl At {
    #[must_use]
    pub fn context(&self) -> Context {
        let temporaries = if self.temporaries {
            Temporaries::All
        } else {
            Temporaries::Only(Vec::new())
        };
        Context::spark(&["ice"])
            .using(self.catalog, self.namespace)
            .with_case_sensitive(self.case_sensitive)
            .with_temporaries(temporaries)
    }
}

const ALL: [Capability; 16] = [
    Capability::Read,
    Capability::Append,
    Capability::OverwriteByFilter,
    Capability::OverwriteDynamic,
    Capability::Truncate,
    Capability::TimeTravel,
    Capability::Branches,
    Capability::Tags,
    Capability::SchemaEvolution,
    Capability::RowLineage,
    Capability::Delete(RowMode::CopyOnWrite),
    Capability::Delete(RowMode::MergeOnRead),
    Capability::Update(RowMode::CopyOnWrite),
    Capability::Update(RowMode::MergeOnRead),
    Capability::Merge(RowMode::CopyOnWrite),
    Capability::Merge(RowMode::MergeOnRead),
];

fn check_capabilities(table: &TableDescription, wanted: &[Capability]) -> Result<(), String> {
    for capability in ALL {
        if table.supports(capability) != wanted.contains(&capability) {
            return Err(format!(
                "reports {capability:?} as {}",
                table.supports(capability)
            ));
        }
    }
    Ok(())
}

fn check_scan(table: &TableDescription, field_ids: &[Option<i32>]) -> Result<(), String> {
    let mut ids = Ids::new();
    let scan = table.scan_all(&mut ids).map_err(|e| e.message())?;
    if scan.table.selector != table.version.selector
        || scan.table.snapshot != table.version.snapshot
    {
        return Err(format!(
            "the scan reads {:?} {:?}, the description {:?}",
            scan.table.selector, scan.table.snapshot, table.version
        ));
    }
    let mut seen = Vec::new();
    for read in &scan.columns {
        let ScanSource::Field(ordinal) = read.source else {
            continue;
        };
        let field = scan
            .table
            .field(ordinal)
            .ok_or("a scan column reads no field")?;
        let described = usize::try_from(ordinal)
            .ok()
            .and_then(|at| table.schema.fields().get(at))
            .ok_or("a scan column reads no described field")?;
        if !read.column.data_type.equals_exact(described.data_type())
            || read.column.nullable != described.nullable()
            || field.id() != described.id()
        {
            return Err(format!(
                "the scan column {ordinal} differs from the description"
            ));
        }
        seen.push(field.id().map(repark_types::FieldId::get));
    }
    if !field_ids.is_empty() && seen != field_ids {
        return Err(format!(
            "the scan holds field ids {seen:?}, expected {field_ids:?}"
        ));
    }
    let output: Vec<_> = scan
        .columns
        .iter()
        .filter(|read| !matches!(read.source, ScanSource::RowId))
        .map(|read| (read.column.id, "c"))
        .collect();
    validate(&Statement::query(Plan::Scan(scan), &output)).map_err(|e| e.message())
}

fn check_found(relation: &Relation, expected: &Expected) -> Result<(), String> {
    match (expected, relation) {
        (
            Expected::Table {
                name,
                selector,
                snapshot,
                field_ids,
                capabilities,
            },
            Relation::Table(table),
        ) => {
            if table.name.quoted() != *name {
                return Err(format!("found {}, expected {name}", table.name.quoted()));
            }
            if table.version.selector != *selector
                || (snapshot.is_some() && table.version.snapshot != *snapshot)
            {
                return Err(format!(
                    "read {:?}, expected {selector:?} at {snapshot:?}",
                    table.version
                ));
            }
            if let Some(wanted) = capabilities {
                check_capabilities(table, wanted)?;
            }
            check_scan(table, field_ids)
        }
        (Expected::View { name, kind }, Relation::View(view)) => {
            if view.name.quoted() != *name || view.kind != *kind {
                return Err(format!(
                    "found the {:?} view {}",
                    view.kind,
                    view.name.quoted()
                ));
            }
            Ok(())
        }
        (
            Expected::Table { .. }
            | Expected::View { .. }
            | Expected::Namespace
            | Expected::Refused { .. },
            Relation::Table(_) | Relation::View(_),
        ) => Err(format!("found {}", relation.name().quoted())),
    }
}

fn check(lookup: &dyn RelationLookup, case: &Case) -> Result<(), String> {
    let context = case.at.context();
    let outcome = match &case.lookup {
        Lookup::Relation(parts, by) => lookup
            .resolve(&context, &Reference::new(parts, by.clone()))
            .map(Some),
        Lookup::Namespace(parts) => {
            let parts: Vec<String> = parts.iter().map(|part| (*part).to_string()).collect();
            lookup.namespace(&context, &parts).map(|_| None)
        }
    };
    match (&case.expected, outcome) {
        (Expected::Refused { condition, message }, Err(error)) => {
            if error.condition() != *condition || error.message() != *message {
                return Err(format!(
                    "refused with {}, expected {message}",
                    error.message()
                ));
            }
            Ok(())
        }
        (Expected::Refused { message, .. }, Ok(found)) => Err(format!(
            "found {:?}, expected {message}",
            found.map(|relation| relation.name().quoted())
        )),
        (Expected::Namespace, Ok(None)) => Ok(()),
        (
            Expected::Table { .. } | Expected::View { .. } | Expected::Namespace,
            Ok(Some(relation)),
        ) => check_found(&relation, &case.expected),
        (Expected::Table { .. } | Expected::View { .. }, Ok(None)) => {
            Err("found a namespace".to_string())
        }
        (Expected::Table { .. } | Expected::View { .. } | Expected::Namespace, Err(error)) => {
            Err(format!("refused with {}", error.message()))
        }
    }
}

pub fn run_suite(lookup: &dyn RelationLookup) -> Vec<String> {
    cases()
        .iter()
        .filter_map(|case| {
            check(lookup, case)
                .err()
                .map(|problem| format!("{}: {problem}", case.name))
        })
        .collect()
}
