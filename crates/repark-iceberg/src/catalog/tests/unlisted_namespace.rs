use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::catalog::SchemaProvider;
use datafusion::datasource::MemTable;
use datafusion::error::Result;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::{Catalog, TableIdent};
use tempfile::TempDir;

use super::super::*;
use super::refusing_catalog::{
    DENIED, RefusingCatalog, Reply, STORAGE_DENIED, add_table, catalog_with, denial, endpoint,
    levels, service_error,
};

type Failure = Box<dyn Fn() -> iceberg::Error + Send + Sync>;

const ARN: &str = "arn:aws:s3tables:us-east-1:000000000000:bucket/shared";

async fn s3tables_at(url: String) -> Arc<dyn Catalog> {
    s3tables_catalog(&HashMap::from([
        ("table_bucket_arn".to_string(), ARN.to_string()),
        ("endpoint_url".to_string(), url),
        ("region_name".to_string(), "us-east-1".to_string()),
        ("aws_access_key_id".to_string(), "key".to_string()),
        ("aws_secret_access_key".to_string(), "secret".to_string()),
    ]))
    .await
    .expect("S3 Tables catalog")
}

fn two_namespaces(request: &str) -> Reply {
    if request.starts_with("GET /namespaces/") {
        let one = |name: &str| {
            format!(
                "{{\"namespace\":[\"{name}\"],\"createdAt\":\"2026-12-20T00:00:00Z\",\
                 \"createdBy\":\"0\",\"ownerAccountId\":\"0\"}}"
            )
        };
        return Reply::ok(&format!(
            "{{\"namespaces\":[{},{}]}}",
            one("own"),
            one("other")
        ));
    }
    if request.contains("namespace=other") {
        return Reply::error(403, "AccessDeniedException", &denial("ListTables"));
    }
    Reply::ok("{\"tables\":[]}")
}

#[tokio::test]
async fn a_session_starts_beside_a_namespace_whose_listing_is_refused() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["own", "other"]).await;
    refusing.refuse_listing("other");
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "ice", catalog)
        .await
        .expect("one refused listing must not fail the registration");
}

#[tokio::test]
async fn the_s3_tables_catalog_registers_when_the_service_refuses_one_listing() {
    let catalog = s3tables_at(endpoint(two_namespaces)).await;
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "s3t", catalog)
        .await
        .expect("one refused listing must not fail the registration");
}

async fn calls_of_a_session_start(namespaces: usize, refused: usize) -> String {
    let root = TempDir::new().expect("tempdir");
    let memory = memory_catalog(root.path().to_str().expect("utf8"))
        .await
        .expect("memory catalog");
    for index in 0..namespaces {
        memory
            .create_namespace(&levels(&format!("db_{index}")), HashMap::new())
            .await
            .expect("namespace");
    }
    let refusing = RefusingCatalog::over(memory);
    for index in 0..refused {
        refusing.refuse_listing(&format!("db_{index}"));
    }
    register_iceberg_catalog(&SessionContext::new(), "ice", refusing.clone())
        .await
        .expect("registration");
    format!("{:?}", refusing.take_calls())
}

#[tokio::test]
async fn a_session_start_lists_the_namespaces_and_no_tables() {
    for namespaces in [1, 50, 500] {
        let expected =
            format!("{{\"list_namespaces(child)\": {namespaces}, \"list_namespaces(root)\": 1}}");
        assert_eq!(calls_of_a_session_start(namespaces, 0).await, expected);
    }
}

async fn session_over(catalog: Arc<dyn Catalog>) -> SessionContext {
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "ice", catalog)
        .await
        .expect("registration");
    ctx
}

fn schema_of(ctx: &SessionContext, namespace: &str) -> Arc<dyn SchemaProvider> {
    ctx.catalog("ice")
        .expect("catalog")
        .schema(namespace)
        .expect("the namespace is registered")
}

async fn answer(ctx: &SessionContext, table: &str) -> Result<usize> {
    let rows = ctx.sql(&format!("SELECT id FROM {table}")).await?;
    let batches = rows.collect().await?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

fn counted(calls: &[(&'static str, usize)]) -> BTreeMap<&'static str, usize> {
    calls.iter().copied().collect()
}

#[tokio::test]
async fn a_refused_listing_costs_no_extra_call_at_session_start() {
    for (namespaces, refused) in [(1, 1), (50, 1), (50, 50), (500, 1)] {
        assert_eq!(
            calls_of_a_session_start(namespaces, refused).await,
            calls_of_a_session_start(namespaces, 0).await
        );
    }
}

#[tokio::test]
async fn a_table_resolves_by_name_with_one_load_and_no_listing() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["own", "other"]).await;
    refusing.refuse_listing("other");
    let ctx = session_over(catalog).await;
    refusing.take_calls();
    assert_eq!(answer(&ctx, "ice.other.t").await.expect("rows"), 0);
    assert_eq!(refusing.take_calls(), counted(&[("load_table", 1)]));
    ctx.sql("INSERT INTO ice.other.t VALUES (1), (2)")
        .await
        .expect("insert plans")
        .collect()
        .await
        .expect("insert commits");
    assert_eq!(answer(&ctx, "ice.other.t").await.expect("rows"), 2);
    let snapshots = ctx
        .table("ice.other.\"t$snapshots\"")
        .await
        .expect("a metadata table resolves by the name of its table");
    assert_eq!(snapshots.count().await.expect("count"), 1);
    assert!(
        !refusing.take_calls().contains_key("list_tables"),
        "no statement above needs a listing"
    );
}

#[tokio::test]
async fn a_name_that_does_not_exist_is_not_found_and_not_refused() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["other"]).await;
    refusing.refuse_listing("other");
    let ctx = session_over(catalog).await;
    let schema = schema_of(&ctx, "other");
    for name in ["absent", "absent$files", "t$unknown"] {
        assert!(!schema.table_exist(name), "{name}");
        assert!(schema.table(name).await.expect(name).is_none(), "{name}");
    }
    for name in ["t", "t$files"] {
        assert!(schema.table_exist(name), "{name}");
        assert!(schema.table(name).await.expect(name).is_some(), "{name}");
    }
    let listed = TempDir::new().expect("tempdir");
    let (_, plain) = catalog_with(&listed, &["other"]).await;
    let plain = session_over(plain).await;
    assert_eq!(
        answer(&ctx, "ice.other.absent")
            .await
            .expect_err("absent")
            .to_string(),
        answer(&plain, "ice.other.absent")
            .await
            .expect_err("absent")
            .to_string()
    );
}

#[tokio::test]
async fn a_refused_load_names_the_table_and_the_reason_once() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["other"]).await;
    refusing.refuse_listing("other");
    refusing.refuse_loads("other");
    let ctx = session_over(catalog).await;
    let schema = schema_of(&ctx, "other");
    let expected = format!(
        "External error: Unexpected => Cannot load table `other.t`: {DENIED}: {}",
        denial("GetTable")
    );
    for table in ["ice.other.t", "ice.other.\"t$files\""] {
        let error = answer(&ctx, table).await.expect_err("both are refused");
        assert_eq!(error.to_string(), expected, "{table}");
    }
    assert!(
        schema.table_exist("t"),
        "a refused lookup does not say that the table is absent"
    );
}

#[tokio::test]
async fn a_failed_load_of_an_existing_table_is_not_reported_as_absent() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["other"]).await;
    refusing.refuse_listing("other");
    let ctx = session_over(catalog).await;
    refusing.refuse_reads("other");
    let error = answer(&ctx, "ice.other.t").await.expect_err("refused");
    assert_eq!(
        error.to_string(),
        format!("External error: Unexpected => Cannot load table `other.t`: {STORAGE_DENIED}")
    );
}

#[tokio::test]
async fn a_refused_directory_holds_the_names_that_resolved() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["other"]).await;
    add_table(catalog.as_ref(), &root, "other", "unseen").await;
    refusing.refuse_listing("other");
    let ctx = session_over(Arc::clone(&catalog)).await;
    let schema = schema_of(&ctx, "other");
    assert!(schema.table_names().is_empty());
    for name in ["t$files", "absent"] {
        assert_eq!(
            schema.table(name).await.expect(name).is_some(),
            name != "absent"
        );
    }
    assert_eq!(schema.table_names(), ["t"]);
    catalog
        .drop_table(&TableIdent::new(levels("other"), "t".to_string()))
        .await
        .expect("dropped by another session");
    assert!(schema.table("t").await.expect("gone").is_none());
    assert!(schema.table_names().is_empty());
}

#[tokio::test]
async fn a_listing_names_the_namespace_and_the_reason_once_and_is_asked_again() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["own", "other"]).await;
    refusing.refuse_listing("other");
    let ctx = session_over(Arc::clone(&catalog)).await;
    let expected = format!(
        "External error: Unexpected => Cannot list the tables of namespace `other`: {DENIED}: {}",
        denial("ListTables")
    );
    for _ in 0..2 {
        let error = list_table_names(catalog.as_ref(), "other")
            .await
            .expect_err("refused");
        assert_eq!(error.to_string(), expected);
    }
    assert_eq!(
        list_table_names(catalog.as_ref(), "own")
            .await
            .expect("own"),
        ["t"]
    );
    let schema = schema_of(&ctx, "other");
    assert!(schema.table_names().is_empty());
    refusing.allow_all();
    assert_eq!(
        list_table_names(catalog.as_ref(), "other")
            .await
            .expect("granted"),
        ["t"]
    );
    refusing.take_calls();
    assert_eq!(schema.table_names(), ["t"]);
    assert_eq!(refusing.take_calls(), counted(&[("list_tables", 1)]));
    assert_eq!(schema.table_names(), ["t"]);
    assert!(schema.table_exist("t"));
    add_table(catalog.as_ref(), &root, "other", "later").await;
    refusing.take_calls();
    assert_eq!(
        schema.table_names(),
        ["t"],
        "a listing that succeeded is kept, as in every other namespace"
    );
    assert_eq!(refusing.take_calls(), counted(&[]));
    assert!(
        schema.table("later").await.expect("resolves").is_some(),
        "a table created after the listing is found by name"
    );
    assert_eq!(refusing.take_calls(), counted(&[("load_table", 1)]));
    assert_eq!(schema.table_names(), ["t", "later"]);
    assert_eq!(refusing.take_calls(), counted(&[]));
}

#[tokio::test]
async fn dropping_a_namespace_that_cannot_be_listed_is_refused_with_the_reason() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["other"]).await;
    refusing.refuse_listing("other");
    let error = refuse_non_empty_namespace_drop(catalog.as_ref(), &levels("other"), "other")
        .await
        .expect_err("a namespace that cannot be listed is not known to be empty");
    let text = error.to_string();
    assert!(
        text.contains("Cannot list the tables of namespace `other`: AccessDeniedException: "),
        "{text}"
    );
}

#[tokio::test]
async fn every_failure_of_a_listing_lets_the_session_start() {
    let failures: [fn() -> iceberg::Error; 4] = [
        || service_error("TooManyRequestsException", "Rate exceeded").with_retryable(true),
        || iceberg::Error::new(iceberg::ErrorKind::Unexpected, "TimeoutError(connect)"),
        || iceberg::Error::new(iceberg::ErrorKind::NamespaceNotFound, "dropped meanwhile"),
        || iceberg::Error::new(iceberg::ErrorKind::FeatureUnsupported, "no listing here"),
    ];
    for failure in failures {
        let root = TempDir::new().expect("tempdir");
        let (refusing, catalog) = catalog_with(&root, &["own", "other"]).await;
        refusing.fail_listing("other", failure);
        let ctx = session_over(catalog).await;
        assert_eq!(answer(&ctx, "ice.other.t").await.expect("by name"), 0);
        assert_eq!(answer(&ctx, "ice.own.t").await.expect("listed"), 0);
    }
}

#[tokio::test]
async fn nested_namespaces_fall_back_one_by_one() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["a", "a.b", "a.c"]).await;
    refusing.refuse_listing("a.b");
    let ctx = session_over(catalog).await;
    refusing.take_calls();
    for (name, calls) in [
        ("a", counted(&[("load_table", 1)])),
        ("a\u{1f}b", counted(&[("load_table", 1)])),
        ("a\u{1f}c", counted(&[("load_table", 1)])),
    ] {
        let schema = schema_of(&ctx, name);
        assert!(schema.table("t").await.expect(name).is_some(), "{name}");
        assert_eq!(refusing.take_calls(), calls, "{name}");
    }
    assert_eq!(refusing.take_calls(), counted(&[]));
    assert_eq!(schema_of(&ctx, "a\u{1f}c").table_names(), ["t"]);
    assert_eq!(refusing.take_calls(), counted(&[("list_tables", 1)]));
    assert_eq!(schema_of(&ctx, "a\u{1f}c").table_names(), ["t"]);
    assert_eq!(refusing.take_calls(), counted(&[]));
    assert_eq!(schema_of(&ctx, "a\u{1f}b").table_names(), ["t"]);
    assert_eq!(refusing.take_calls(), counted(&[("list_tables", 1)]));
}

#[tokio::test]
async fn a_refresh_falls_back_and_a_later_refresh_lists_again() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["own", "other"]).await;
    let ctx = session_over(Arc::clone(&catalog)).await;
    assert_eq!(schema_of(&ctx, "other").table_names(), ["t"]);
    refusing.refuse_listing("other");
    rebuild_catalog_provider(&ctx, Arc::clone(&catalog), "ice")
        .await
        .expect("a refresh survives a refused listing");
    assert!(schema_of(&ctx, "other").table_names().is_empty());
    assert_eq!(answer(&ctx, "ice.other.t").await.expect("by name"), 0);
    assert_eq!(schema_of(&ctx, "own").table_names(), ["t"]);
    let provider = ctx.catalog("ice").expect("catalog");
    let repark = provider
        .downcast_ref::<ReparkCatalogProvider>()
        .expect("RePark's provider");
    repark.refresh_all().await.expect("refresh_all survives");
    repark
        .refresh_namespace("other")
        .await
        .expect("refresh_namespace survives");
    refusing.allow_all();
    repark.refresh_all().await.expect("granted");
    assert_eq!(schema_of(&ctx, "other").table_names(), ["t"]);
}

#[tokio::test]
async fn the_name_refresh_after_a_write_does_not_fail_and_lists_when_it_may() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["other"]).await;
    refusing.refuse_listing("other");
    refusing.refuse_lookups("other");
    let ctx = session_over(Arc::clone(&catalog)).await;
    add_table(catalog.as_ref(), &root, "other", "new").await;
    invalidate_catalog_namespaces(&ctx, Arc::clone(&catalog), "ice", &["other"])
        .await
        .expect("neither refusal fails the refresh");
    invalidate_catalog_namespaces_after_commit(&ctx, Arc::clone(&catalog), "ice", &["other"])
        .await
        .expect("neither refusal fails the refresh");
    assert_eq!(answer(&ctx, "ice.other.new").await.expect("by name"), 0);
    refusing.allow_all();
    refusing.take_calls();
    invalidate_catalog_namespaces(&ctx, Arc::clone(&catalog), "ice", &["other"])
        .await
        .expect("granted");
    assert_eq!(
        refusing.take_calls(),
        counted(&[]),
        "the refresh after a write asks the catalog for nothing"
    );
    let mut names = schema_of(&ctx, "other").table_names();
    names.sort();
    assert_eq!(names, ["new", "t"]);
    assert_eq!(
        refusing.take_calls(),
        counted(&[("list_tables", 1)]),
        "the next listing asks once"
    );
    schema_of(&ctx, "other").table_names();
    assert_eq!(refusing.take_calls(), counted(&[]));
}

#[tokio::test]
async fn a_table_can_be_registered_and_removed_without_a_listing() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["other"]).await;
    refusing.refuse_listing("other");
    let ctx = session_over(catalog).await;
    let schema = schema_of(&ctx, "other");
    let empty = || {
        let batch = RecordBatch::new_empty(Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int32,
            true,
        )])));
        Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("table"))
    };
    let taken = schema
        .register_table("t".to_string(), empty())
        .expect_err("the name is taken");
    assert!(taken.to_string().contains("already exists"), "{taken}");
    schema
        .register_table("made".to_string(), empty())
        .expect("created");
    assert!(schema.table_exist("made"));
    assert!(schema.deregister_table("made").expect("dropped").is_some());
    assert!(schema.deregister_table("made").expect("absent").is_none());
    refusing.refuse_loads("other");
    let refused = schema
        .register_table("u".to_string(), empty())
        .expect_err("refused");
    assert!(
        refused
            .to_string()
            .contains("Cannot load table `other.u`: AccessDeniedException: "),
        "{refused}"
    );
}

#[tokio::test]
async fn a_catalog_that_refuses_its_namespaces_for_lack_of_permission_starts_with_a_notice() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["own"]).await;
    refusing.refuse_root();
    let _queue = super::NOTICE_QUEUE.lock().await;
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "refused_root", catalog)
        .await
        .expect("a refusal for lack of permission starts the session");
    let notices: Vec<String> = session_tables::take_notices()
        .into_iter()
        .filter(|text| text.contains("`refused_root`"))
        .collect();
    assert_eq!(
        notices,
        vec![format!(
            "The catalog `refused_root` refused the list of its namespaces, so this session \
             looks up each namespace by name when a statement names it and cannot list the \
             namespaces of this catalog: {DENIED}: {}",
            denial("ListNamespaces")
        )]
    );
    assert_eq!(
        answer(&ctx, "refused_root.own.t").await.expect("by name"),
        0
    );
}

#[tokio::test]
async fn a_catalog_whose_namespaces_fail_for_another_reason_still_fails_the_registration() {
    let dispatch = || {
        iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            "Operation failed for hitting aws sdk error: DispatchFailure(DispatchFailure { \
             source: ConnectorError { kind: Io, source: Connection refused } })",
        )
    };
    let failures: [(&str, Failure); 4] = [
        (
            "UnrecognizedClientException",
            Box::new(|| {
                service_error(
                    "UnrecognizedClientException",
                    "The security token included in the request is invalid.",
                )
            }),
        ),
        (
            "ThrottlingException",
            Box::new(|| service_error("ThrottlingException", "Rate exceeded")),
        ),
        (
            "InternalServerErrorException",
            Box::new(|| service_error("InternalServerErrorException", "internal error")),
        ),
        ("DispatchFailure", Box::new(dispatch)),
    ];
    for (expected, failure) in failures {
        let root = TempDir::new().expect("tempdir");
        let (refusing, catalog) = catalog_with(&root, &["own"]).await;
        refusing.fail_root(failure);
        let error = register_iceberg_catalog(&SessionContext::new(), "ice", catalog)
            .await
            .expect_err("only a refusal for lack of permission starts the session");
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[tokio::test]
async fn the_glue_and_s3_tables_clients_answer_with_the_code_and_message_once() {
    let config = session_tables::with_session_tables(SessionConfig::new());
    let ctx = SessionContext::new_with_config(config);
    let s3tables = s3tables_at(endpoint(two_namespaces)).await;
    let (s3tables, provider) =
        session_tables::session_catalog_provider(&ctx, "s3t", Arc::clone(&s3tables))
            .await
            .expect("S3 Tables registers");
    let listing = list_table_names(s3tables.as_ref(), "other")
        .await
        .expect_err("refused");
    assert_eq!(
        listing.to_string(),
        format!(
            "External error: Unexpected => Cannot list the tables of namespace `other`: \
             {DENIED}: {}",
            denial("ListTables")
        )
    );
    let schema = provider.schema("other").expect("registered");
    let load = schema.table("t").await.expect_err("refused");
    assert_eq!(
        load.to_string(),
        format!(
            "External error: Unexpected => Cannot load table `other.t`: {DENIED}: {}",
            denial("ListTables")
        )
    );
    let glue = glue_catalog(&HashMap::from([
        ("warehouse".to_string(), "s3://shared".to_string()),
        ("uri".to_string(), endpoint(two_databases)),
        ("region_name".to_string(), "us-east-1".to_string()),
        ("aws_access_key_id".to_string(), "key".to_string()),
        ("aws_secret_access_key".to_string(), "secret".to_string()),
    ]))
    .await
    .expect("Glue catalog");
    let (glue, provider) = session_tables::session_catalog_provider(&ctx, "glue", glue)
        .await
        .expect("Glue registers");
    let listing = list_table_names(glue.as_ref(), "other")
        .await
        .expect_err("refused");
    assert_eq!(
        listing.to_string(),
        "External error: Unexpected => Cannot list the tables of namespace `other`: \
         AccessDeniedException: no glue:GetTables"
    );
    let schema = provider.schema("other").expect("registered");
    assert!(schema.table("absent").await.expect("absent").is_none());
    let load = glue
        .load_table(&TableIdent::new(levels("other"), "t".to_string()))
        .await
        .expect_err("refused");
    assert_eq!(
        load.to_string(),
        "Unexpected => Cannot load table `other.t`: AccessDeniedException: no glue:GetTable"
    );
}

fn two_databases(request: &str) -> Reply {
    let target = |name: &str| {
        request
            .to_ascii_lowercase()
            .contains(&format!("awsglue.{name}\r"))
    };
    if target("getdatabases") {
        return Reply::ok("{\"DatabaseList\":[{\"Name\":\"own\"},{\"Name\":\"other\"}]}");
    }
    if request.contains("\"own\"") {
        return Reply::ok("{\"TableList\":[]}");
    }
    if request.contains("\"absent\"") {
        return Reply::error(400, "EntityNotFoundException", "no such table");
    }
    let action = if target("gettables") {
        "GetTables"
    } else {
        "GetTable"
    };
    Reply::error(400, DENIED, &format!("no glue:{action}"))
}

async fn later_namespace(root: &TempDir) -> (Arc<RefusingCatalog>, SessionContext) {
    let (refusing, catalog) = catalog_with(root, &["own"]).await;
    let ctx = session_over(catalog).await;
    refusing
        .create_namespace(&levels("later"), HashMap::new())
        .await
        .expect("namespace");
    add_table(refusing.as_ref(), root, "later", "t").await;
    refusing.take_calls();
    (refusing, ctx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_namespace_created_after_the_start_resolves_with_one_check() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, ctx) = later_namespace(&root).await;
    assert_eq!(answer(&ctx, "ice.later.t").await.expect("rows"), 0);
    assert_eq!(
        refusing.take_calls(),
        counted(&[("load_table", 1), ("namespace_exists", 1)])
    );
    assert_eq!(answer(&ctx, "ice.later.t").await.expect("rows"), 0);
    assert_eq!(refusing.take_calls(), counted(&[("load_table", 1)]));
    assert_eq!(answer(&ctx, "ice.own.t").await.expect("rows"), 0);
    assert_eq!(refusing.take_calls(), counted(&[("load_table", 1)]));
    let names = ctx.catalog("ice").expect("catalog").schema_names();
    assert_eq!(names.iter().filter(|name| *name == "later").count(), 1);
    let absent = answer(&ctx, "ice.absent.t").await.expect_err("absent");
    assert!(absent.to_string().contains("not found"), "{absent}");
    let calls = refusing.take_calls();
    assert!(!calls.contains_key("load_table"), "{calls:?}");
    assert!(calls.contains_key("namespace_exists"), "{calls:?}");
    assert!(
        ctx.catalog("ice")
            .expect("catalog")
            .schema("absent")
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn threads_of_one_session_resolve_a_later_namespace_to_one_schema() {
    let root = TempDir::new().expect("tempdir");
    let (_, ctx) = later_namespace(&root).await;
    let readers: Vec<_> = (0..8)
        .map(|_| {
            let ctx = ctx.clone();
            tokio::spawn(async move { answer(&ctx, "ice.later.t").await })
        })
        .collect();
    for reader in readers {
        assert_eq!(reader.await.expect("joined").expect("rows"), 0);
    }
    let catalog = ctx.catalog("ice").expect("catalog");
    let first = catalog.schema("later").expect("later");
    let again = catalog.schema("later").expect("later");
    assert!(Arc::ptr_eq(&first, &again));
}
