use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Int32Array, RecordBatch, StructArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, TimeUnit};
use datafusion::datasource::MemTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    FormatVersion, NestedField, PrimitiveType, Schema, StructType, Transform, Type,
    UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use tempfile::TempDir;

use super::{
    StageRequest, StageSite, clear_stage_record, conform_stage, install_stage_record,
    last_stage_sites, stores_in_session_zone, table_targets, zone_partial,
};
use crate::write::concurrency::WriteConcurrency;
use crate::write::conform::STORE_FLOAT_DECIMAL_NAME;
use crate::write::merge::session_staging::write_new_data_files_from_stream_with;
use crate::write::struct_pairing::StructPairing;
use crate::write::write_options::WriterStagingOverrides;

fn instant() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("+00:00")))
}

fn wall() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn structure(fields: Vec<(&str, DataType)>) -> DataType {
    DataType::Struct(Fields::from(
        fields
            .into_iter()
            .map(|(name, data_type)| Field::new(name, data_type, true))
            .collect::<Vec<_>>(),
    ))
}

fn list(element: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("element", element, true)))
}

#[test]
fn the_partial_type_converts_only_wall_date_and_instant_leaves() {
    let target = structure(vec![
        ("a", instant()),
        ("b", DataType::Int64),
        ("c", wall()),
    ]);
    let source = structure(vec![
        ("a", DataType::Date32),
        ("b", DataType::Int32),
        ("c", instant()),
    ]);
    assert_eq!(
        zone_partial(&source, &target),
        Some(structure(vec![
            ("a", instant()),
            ("b", DataType::Int32),
            ("c", wall())
        ]))
    );
    let wall_source = structure(vec![("a", wall()), ("b", DataType::Int64), ("c", wall())]);
    assert_eq!(
        zone_partial(&wall_source, &target),
        Some(structure(vec![
            ("a", instant()),
            ("b", DataType::Int64),
            ("c", wall())
        ]))
    );
}

#[test]
fn a_text_leaf_never_enters_the_seam() {
    assert_eq!(zone_partial(&list(DataType::Utf8), &list(instant())), None);
    assert_eq!(zone_partial(&list(DataType::Utf8), &list(wall())), None);
    let mixed = structure(vec![("a", DataType::Utf8), ("b", DataType::Date32)]);
    let target = structure(vec![("a", instant()), ("b", instant())]);
    assert_eq!(
        zone_partial(&mixed, &target),
        Some(structure(vec![("a", DataType::Utf8), ("b", instant())]))
    );
}

#[test]
fn an_already_stored_or_top_level_value_has_no_partial_type() {
    assert_eq!(zone_partial(&list(instant()), &list(instant())), None);
    assert_eq!(zone_partial(&list(wall()), &list(wall())), None);
    assert_eq!(zone_partial(&wall(), &instant()), Some(instant()));
    let short = structure(vec![("a", wall())]);
    let long = structure(vec![("a", instant()), ("b", instant())]);
    assert_eq!(zone_partial(&short, &long), None);
}

#[test]
fn a_map_value_converts_and_its_key_keeps_its_field() {
    let entries = |value: DataType| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", value, true),
                ])),
                false,
            )),
            false,
        )
    };
    assert_eq!(
        zone_partial(&entries(DataType::Date32), &entries(instant())),
        Some(entries(instant()))
    );
    assert_eq!(
        zone_partial(&entries(DataType::Utf8), &entries(instant())),
        None
    );
}

#[test]
fn table_targets_resolve_listed_names_and_refuse_an_unknown_column() {
    let arrow = ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("Ts", instant(), true),
        Field::new("p", DataType::Utf8, true),
    ]);
    let all = table_targets(&arrow, &[], &["P".to_string()]).expect("targets");
    assert_eq!(
        all,
        vec![
            ("id".to_string(), DataType::Int32),
            ("Ts".to_string(), instant())
        ]
    );
    let listed = table_targets(&arrow, &["ts".to_string()], &[]).expect("targets");
    assert_eq!(listed, vec![("Ts".to_string(), instant())]);
    let refusal = table_targets(&arrow, &["missing".to_string()], &[])
        .expect_err("an unknown column refuses");
    assert!(
        refusal
            .to_string()
            .contains("the write names column `missing`"),
        "{refusal}"
    );
}

#[tokio::test]
async fn a_nested_zone_pair_without_the_seam_refuses_and_records_nothing() {
    let ctx = SessionContext::new();
    install_stage_record(&ctx);
    let frame = ctx
        .sql("SELECT named_struct('a', DATE '2026-01-02') AS v")
        .await
        .expect("frame");
    let targets = vec![("v".to_string(), structure(vec![("a", instant())]))];
    let request = StageRequest {
        site: StageSite::InsertByName,
        targets: &targets,
        by_name: true,
        fold: true,
        gate_op: None,
        pairing: StructPairing::by_name(false),
        table: "``",
    };
    let refusal = conform_stage(&ctx, frame.logical_plan().clone(), &request)
        .expect_err("a missing seam refuses");
    assert!(
        refusal
            .to_string()
            .contains("the store kernel `__repark_zone_seam__` is not registered"),
        "{refusal}"
    );
    assert!(
        refusal
            .to_string()
            .contains("instead of storing the value as UTC")
    );
    assert!(last_stage_sites(&ctx).is_empty());
}

#[tokio::test]
async fn the_stage_record_holds_each_site_once_until_cleared() {
    let ctx = SessionContext::new();
    let frame = ctx.sql("SELECT 1 AS id").await.expect("frame");
    let targets = vec![("id".to_string(), DataType::Int64)];
    let request = StageRequest {
        site: StageSite::MicroBatchAppend,
        targets: &targets,
        by_name: true,
        fold: true,
        gate_op: None,
        pairing: StructPairing::by_name(false),
        table: "``",
    };
    conform_stage(&ctx, frame.logical_plan().clone(), &request).expect("unrecorded stage");
    assert!(last_stage_sites(&ctx).is_empty());
    install_stage_record(&ctx);
    for _ in 0..2 {
        conform_stage(&ctx, frame.logical_plan().clone(), &request).expect("stage");
    }
    assert_eq!(last_stage_sites(&ctx), vec![StageSite::MicroBatchAppend]);
    clear_stage_record(&ctx);
    assert!(last_stage_sites(&ctx).is_empty());
}

async fn staging_table(
    warehouse: &TempDir,
    name: &str,
    partitioned: bool,
    version: FormatVersion,
) -> Table {
    let path = warehouse
        .path()
        .to_str()
        .expect("utf-8 warehouse")
        .to_string();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "mem",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path)]),
        )
        .await
        .expect("memory catalog");
    let namespace = NamespaceIdent::new("ns".into());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let pair = StructType::new(vec![
        NestedField::optional(4, "a", Type::Primitive(PrimitiveType::Int)).into(),
        NestedField::optional(5, "b", Type::Primitive(PrimitiveType::Int)).into(),
    ]);
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "part", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "st", Type::Struct(pair)).into(),
        ])
        .build()
        .expect("schema");
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .format_version(version);
    let creation = if partitioned {
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(2, "part", Transform::Identity)
            .expect("identity partition field")
            .build();
        creation.partition_spec(spec).build()
    } else {
        creation.build()
    };
    catalog
        .create_table(&namespace, creation)
        .await
        .expect("create table");
    catalog
        .load_table(&TableIdent::new(namespace, name.into()))
        .await
        .expect("load")
}

fn swapped_batch() -> RecordBatch {
    let fields = Fields::from(vec![
        Field::new("b", DataType::Int32, true),
        Field::new("a", DataType::Int32, true),
    ]);
    let st = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        ],
        None,
    );
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("part", DataType::Int32, false),
        Field::new("st", DataType::Struct(fields), true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(Int32Array::from(vec![0])) as ArrayRef,
            Arc::new(st) as ArrayRef,
        ],
    )
    .expect("batch")
}

#[tokio::test]
async fn the_staging_sink_pairs_on_every_branch() {
    for (name, partitioned, version) in [
        ("flat", false, FormatVersion::V2),
        ("parted", true, FormatVersion::V2),
        ("lineage", true, FormatVersion::V3),
    ] {
        let warehouse = TempDir::new().expect("warehouse");
        let table = staging_table(&warehouse, name, partitioned, version).await;
        let write_schema = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema())
                .expect("arrow schema"),
        );
        let stream = futures::stream::iter(vec![Ok(swapped_batch())]);
        let refusal = write_new_data_files_from_stream_with(
            &table,
            &write_schema,
            stream,
            WriteConcurrency::default(),
            &WriterStagingOverrides::none(),
        )
        .await
        .expect_err("an unpaired struct refuses on every branch");
        assert!(
            refusal
                .to_string()
                .contains("[INCOMPATIBLE_DATA_FOR_TABLE."),
            "{name}: {refusal}"
        );
    }
}

#[tokio::test]
async fn every_stage_site_stores_a_float_leaf_by_the_jdk_17_kernel() {
    let ctx = SessionContext::new();
    let targets = vec![
        ("d".to_string(), DataType::Decimal128(10, 2)),
        ("f".to_string(), DataType::Decimal128(38, 18)),
    ];
    for site in [
        StageSite::InsertByName,
        StageSite::InsertOverwrite,
        StageSite::PartitionOverwrite,
        StageSite::MergeInsert,
        StageSite::MergeUpdate,
        StageSite::PredicateUpdate,
        StageSite::MicroBatchAppend,
    ] {
        for sql in [
            "SELECT CAST(1.255 AS DOUBLE) AS d, CAST(1.255 AS FLOAT) AS f",
            "SELECT CAST(CAST(1.255 AS DOUBLE) AS DECIMAL(10,2)) AS d, \
             CAST(CAST(1.255 AS FLOAT) AS DECIMAL(38,18)) AS f",
        ] {
            stores_a_float_leaf_by_the_kernel(&ctx, &targets, site, sql).await;
        }
    }
}

async fn stores_a_float_leaf_by_the_kernel(
    ctx: &SessionContext,
    targets: &[(String, DataType)],
    site: StageSite,
    sql: &str,
) {
    let frame = ctx.sql(sql).await.expect("frame");
    let request = StageRequest {
        site,
        targets,
        by_name: true,
        fold: false,
        gate_op: None,
        pairing: StructPairing::by_name(false),
        table: "``",
    };
    let plan = conform_stage(ctx, frame.logical_plan().clone(), &request).expect("stage");
    let types: Vec<DataType> = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect();
    assert_eq!(
        types,
        vec![DataType::Decimal128(10, 2), DataType::Decimal128(38, 18)],
        "{site:?}"
    );
    let shown = plan.display_indent().to_string();
    assert_eq!(
        shown.matches(STORE_FLOAT_DECIMAL_NAME).count(),
        2,
        "{site:?} {sql}: {shown}"
    );
    assert!(!shown.contains("AS Decimal128("), "{site:?}: {shown}");
    let batches = datafusion::prelude::DataFrame::new(ctx.state(), plan)
        .collect()
        .await
        .expect("stores");
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .expect("renders")
        .to_string();
    assert!(shown.contains("| 1.26 "), "{site:?}: {shown}");
    assert!(
        shown.contains("| 1.254999995231628400 "),
        "{site:?}: {shown}"
    );
}

const EVERY_SITE: [StageSite; 7] = [
    StageSite::InsertByName,
    StageSite::InsertOverwrite,
    StageSite::PartitionOverwrite,
    StageSite::MergeInsert,
    StageSite::MergeUpdate,
    StageSite::PredicateUpdate,
    StageSite::MicroBatchAppend,
];

const NEW_YORK_LATE: i64 = 1_718_508_600_000_000;

#[test]
fn only_a_timestamp_bound_for_a_date_or_text_leaf_stores_in_the_session_zone() {
    let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let texts = [
        DataType::Date32,
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
    ];
    for source in [instant(), utc, wall(), nanos] {
        for target in &texts {
            assert!(stores_in_session_zone(&source, target), "{source} {target}");
        }
        for target in [
            DataType::Int64,
            DataType::Date64,
            instant(),
            wall(),
            list(DataType::Utf8),
        ] {
            assert!(
                !stores_in_session_zone(&source, &target),
                "{source} {target}"
            );
        }
    }
    for source in [
        DataType::Date32,
        DataType::Int64,
        DataType::Utf8,
        list(instant()),
    ] {
        for target in &texts {
            assert!(
                !stores_in_session_zone(&source, target),
                "{source} {target}"
            );
        }
    }
}

fn zoned_scan(ctx: &SessionContext) {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("ts", instant(), true),
        Field::new("w", wall(), true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(vec![NEW_YORK_LATE]).with_timezone("+00:00"))
                as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(vec![NEW_YORK_LATE])) as ArrayRef,
        ],
    )
    .expect("batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("scan table");
    ctx.register_table("src", Arc::new(table))
        .expect("register");
}

fn text_targets() -> Vec<(String, DataType)> {
    vec![
        ("id".to_string(), DataType::Int32),
        ("d".to_string(), DataType::Date32),
        ("s".to_string(), DataType::Utf8),
        ("n".to_string(), DataType::Utf8),
        ("k".to_string(), DataType::Utf8),
    ]
}

fn stage_at(
    ctx: &SessionContext,
    plan: LogicalPlan,
    targets: &[(String, DataType)],
    site: StageSite,
) -> LogicalPlan {
    let request = StageRequest {
        site,
        targets,
        by_name: true,
        fold: false,
        gate_op: None,
        pairing: StructPairing::by_name(false),
        table: "``",
    };
    conform_stage(ctx, plan, &request).expect("stage")
}

fn planned_types(plan: &LogicalPlan) -> Vec<DataType> {
    plan.schema()
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect()
}

#[tokio::test]
async fn a_timestamp_leaf_bound_for_a_date_or_text_column_stages_a_cast_at_every_site() {
    let ctx = SessionContext::new();
    zoned_scan(&ctx);
    let targets = text_targets();
    for site in EVERY_SITE {
        let frame = ctx
            .sql("SELECT id, ts AS d, ts AS s, w AS n, CAST(ts AS DATE) AS k FROM src")
            .await
            .expect("frame");
        let plan = stage_at(&ctx, frame.logical_plan().clone(), &targets, site);
        assert_eq!(
            planned_types(&plan),
            vec![
                DataType::Int32,
                DataType::Date32,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Date32
            ],
            "{site:?}"
        );
        let shown = plan.display_indent().to_string();
        for cast in [
            "CAST(d AS Date32) AS d",
            "CAST(s AS Utf8) AS s",
            "CAST(n AS Utf8) AS n",
        ] {
            assert!(shown.contains(cast), "{site:?} {cast}: {shown}");
        }
        assert!(!shown.contains("AS Date32) AS Utf8)"), "{site:?}: {shown}");
        let batches = ctx
            .execute_logical_plan(plan)
            .await
            .expect("frame")
            .collect()
            .await
            .expect("stores");
        let instant_source: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![NEW_YORK_LATE]).with_timezone("+00:00"));
        let wall_source: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![NEW_YORK_LATE]));
        let expected = [
            cast(&instant_source, &DataType::Date32).expect("date"),
            cast(&instant_source, &DataType::Utf8).expect("text"),
            cast(&wall_source, &DataType::Utf8).expect("wall text"),
        ];
        for (position, want) in expected.iter().enumerate() {
            assert_eq!(
                batches[0].column(position + 1).as_ref(),
                want.as_ref(),
                "{site:?} {position}"
            );
        }
    }
}

async fn analyzed_plan(ctx: &SessionContext, sql: &str) -> LogicalPlan {
    let state = ctx.state();
    let plan = state.create_logical_plan(sql).await.expect("plan");
    state
        .analyzer()
        .execute_and_check(plan, state.config_options(), |_, _| {})
        .expect("analyzed")
}

#[tokio::test]
async fn a_scalar_arrow_cast_of_a_timestamp_into_a_date_or_text_column_becomes_a_cast() {
    let ctx = SessionContext::new();
    zoned_scan(&ctx);
    let targets = text_targets();
    for site in [StageSite::MergeUpdate, StageSite::PredicateUpdate] {
        let plan = analyzed_plan(
            &ctx,
            "SELECT id, CASE WHEN id = 1 THEN arrow_cast((ts), 'Date32') END AS d, \
             arrow_cast((ts), 'Utf8') AS s, arrow_cast((w), 'Utf8') AS n, \
             arrow_cast((CAST(ts AS DATE)), 'Utf8') AS k FROM src",
        )
        .await;
        let plan = stage_at(&ctx, plan, &targets, site);
        let shown = plan.display_indent().to_string();
        for cast in [
            "THEN CAST(src.ts AS Date32) END AS d",
            "CAST(src.ts AS Utf8) AS s",
            "CAST(src.w AS Utf8) AS n",
        ] {
            assert!(shown.contains(cast), "{site:?} {cast}: {shown}");
        }
        assert_eq!(shown.matches("arrow_cast(").count(), 1, "{site:?}: {shown}");
        assert!(
            shown.contains("arrow_cast(CAST(src.ts AS Date32)"),
            "{site:?}: {shown}"
        );
    }
}

fn map_of(key: DataType, value: DataType) -> DataType {
    keyed_map(key, false, value)
}

fn keyed_map(key: DataType, nullable_key: bool, value: DataType) -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("keys", key, nullable_key),
                Field::new("values", value, true),
            ])),
            false,
        )),
        false,
    )
}

#[test]
fn a_nested_timestamp_bound_for_a_date_or_a_string_enters_the_seam() {
    let target = structure(vec![("d", DataType::Date32), ("x", DataType::Utf8)]);
    for source in [instant(), wall()] {
        let fields = structure(vec![("d", instant()), ("x", source.clone())]);
        assert_eq!(zone_partial(&fields, &target), Some(target.clone()));
    }
    assert_eq!(
        zone_partial(&list(instant()), &list(DataType::Date32)),
        Some(list(DataType::Date32))
    );
    for text in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        assert_eq!(
            zone_partial(&list(instant()), &list(text.clone())),
            Some(list(text.clone()))
        );
        assert_eq!(
            zone_partial(&list(wall()), &list(text.clone())),
            Some(list(text))
        );
    }
    assert_eq!(
        zone_partial(
            &map_of(DataType::Utf8, instant()),
            &map_of(DataType::Utf8, DataType::Date32)
        ),
        Some(map_of(DataType::Utf8, DataType::Date32))
    );
    assert_eq!(
        zone_partial(
            &map_of(instant(), DataType::Int32),
            &map_of(DataType::Utf8, DataType::Int32)
        ),
        Some(keyed_map(DataType::Utf8, true, DataType::Int32))
    );
    let deep_source = structure(vec![
        ("i", structure(vec![("d", instant())])),
        ("l", list(structure(vec![("x", instant())]))),
    ]);
    let deep_target = structure(vec![
        ("i", structure(vec![("d", DataType::Date32)])),
        ("l", list(structure(vec![("x", DataType::Utf8)]))),
    ]);
    assert_eq!(
        zone_partial(&deep_source, &deep_target),
        Some(deep_target.clone())
    );
}

#[test]
fn a_wall_date_and_a_non_timestamp_leaf_stay_with_the_arrow_cast() {
    assert_eq!(zone_partial(&list(wall()), &list(DataType::Date32)), None);
    assert_eq!(
        zone_partial(&list(DataType::Date32), &list(DataType::Utf8)),
        None
    );
    assert_eq!(
        zone_partial(&list(DataType::Int64), &list(DataType::Utf8)),
        None
    );
    let nanos = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("+00:00")));
    assert_eq!(zone_partial(&list(nanos), &list(DataType::Utf8)), None);
}
