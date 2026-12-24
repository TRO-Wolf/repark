use super::super::*;
use super::catalog::sample_schema;

use iceberg::{NamespaceIdent, TableCreation};
use tempfile::TempDir;

/// Out-of-band create/drop on the same Catalog handle: live list sees create and drops phantoms.
#[tokio::test]
async fn live_list_sees_oob_create_and_drop_while_provider_snapshot_stale() {
    let wh = TempDir::new().unwrap();
    let warehouse = wh.path().to_str().unwrap();
    let catalog = memory_catalog(warehouse).await.unwrap();
    let sales = NamespaceIdent::new("sales".to_string());
    catalog
        .create_namespace(&sales, HashMap::new())
        .await
        .unwrap();
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "ice", catalog.clone())
        .await
        .unwrap();

    // Baseline: no tables.
    assert!(
        list_table_names(catalog.as_ref(), "sales")
            .await
            .unwrap()
            .is_empty()
    );
    let provider = ctx.catalog("ice").expect("registered");
    let schema = provider
        .schema("sales")
        .expect("sales namespace snapshotted");
    assert!(
        schema.table_names().is_empty(),
        "provider snapshot starts empty"
    );

    // Out-of-band create (direct Catalog API — no reregister).
    let creation = TableCreation::builder()
        .name("oob_created".to_string())
        .location(format!("{warehouse}/oob_created"))
        .schema(sample_schema())
        .properties(HashMap::new())
        .build();
    catalog.create_table(&sales, creation).await.unwrap();

    let live_after_create = list_table_names(catalog.as_ref(), "sales").await.unwrap();
    assert!(
        live_after_create.iter().any(|name| name == "oob_created"),
        "live list_table_names must see out-of-band create: {live_after_create:?}"
    );
    // Provider snapshot still empty — residual for free SQL until refresh.
    let schema_stale = provider.schema("sales").expect("sales");
    assert!(
        !schema_stale
            .table_names()
            .iter()
            .any(|name| name == "oob_created"),
        "DF provider snapshot must still be stale without rebuild (residual pin)"
    );

    // Explicit rebuild → provider catches up (the reregister / refresh path).
    register_iceberg_catalog(&ctx, "ice", catalog.clone())
        .await
        .unwrap();
    let provider_fresh = ctx.catalog("ice").expect("re-registered");
    let schema_fresh = provider_fresh.schema("sales").expect("sales");
    assert!(
        schema_fresh
            .table_names()
            .iter()
            .any(|name| name == "oob_created"),
        "after rebuild the DF provider must list the OOB table"
    );

    // Out-of-band drop.
    let ident = iceberg::TableIdent::new(sales.clone(), "oob_created".to_string());
    catalog.drop_table(&ident).await.unwrap();
    let live_after_drop = list_table_names(catalog.as_ref(), "sales").await.unwrap();
    assert!(
        !live_after_drop.iter().any(|name| name == "oob_created"),
        "live list must not phantom a dropped table: {live_after_drop:?}"
    );
    // Provider still has the phantom name until another rebuild — residual honesty pin.
    let schema_phantom = ctx
        .catalog("ice")
        .expect("still registered")
        .schema("sales")
        .expect("sales");
    assert!(
        schema_phantom
            .table_names()
            .iter()
            .any(|name| name == "oob_created"),
        "DF provider name directory still phantoms until rebuild (honest residual)"
    );

    // Rebuild after drop → phantom gone.
    register_iceberg_catalog(&ctx, "ice", catalog.clone())
        .await
        .unwrap();
    let schema_clean = ctx
        .catalog("ice")
        .expect("registered")
        .schema("sales")
        .expect("sales");
    assert!(
        !schema_clean
            .table_names()
            .iter()
            .any(|name| name == "oob_created"),
        "after rebuild drop must not phantom"
    );
}

/// Live namespace list sees out-of-band `create_namespace` without provider rebuild.
#[tokio::test]
async fn live_list_namespaces_sees_oob_namespace() {
    let wh = TempDir::new().unwrap();
    let catalog = memory_catalog(wh.path().to_str().unwrap()).await.unwrap();
    catalog
        .create_namespace(&NamespaceIdent::new("a".to_string()), HashMap::new())
        .await
        .unwrap();
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "ice", catalog.clone())
        .await
        .unwrap();

    catalog
        .create_namespace(&NamespaceIdent::new("oob_ns".to_string()), HashMap::new())
        .await
        .unwrap();
    let live = list_namespace_names(catalog.as_ref()).await.unwrap();
    assert!(
        live.iter().any(|name| name == "oob_ns"),
        "live list_namespace_names must see OOB namespace: {live:?}"
    );
    // Provider schema_names snapshot misses OOB namespace until rebuild.
    let provider = ctx.catalog("ice").expect("registered");
    assert!(
        !provider.schema_names().iter().any(|name| name == "oob_ns"),
        "DF provider schema_names stay stale without rebuild"
    );
}

/// PERF-07: product CREATE NAMESPACE shape — invalidate one ns adds it to DF.
#[tokio::test]
async fn invalidate_adds_new_namespace_to_df_provider() {
    let wh = TempDir::new().expect("tempdir");
    let catalog = memory_catalog(wh.path().to_str().expect("utf8"))
        .await
        .expect("memory catalog");
    catalog
        .create_namespace(&NamespaceIdent::new("a".to_string()), HashMap::new())
        .await
        .expect("create a");
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "ice", catalog.clone())
        .await
        .expect("register");

    catalog
        .create_namespace(&NamespaceIdent::new("new_ns".to_string()), HashMap::new())
        .await
        .expect("create new_ns");
    let provider = ctx.catalog("ice").expect("registered");
    assert!(
        !provider.schema_names().iter().any(|name| name == "new_ns"),
        "before invalidate DF must not see the new namespace"
    );

    invalidate_catalog_namespaces(&ctx, catalog.clone(), "ice", &["new_ns"])
        .await
        .expect("invalidate new_ns");
    assert!(
        provider.schema_names().iter().any(|name| name == "new_ns"),
        "after invalidate DF schema_names must include the new namespace"
    );
    assert!(
        provider.schema("new_ns").is_some(),
        "after invalidate schema(new_ns) must resolve"
    );
}

/// T6: OOB namespace drop — live list clean; DF phantoms until full rebuild.
#[tokio::test]
async fn oob_namespace_drop_phantoms_until_full_rebuild() {
    let wh = TempDir::new().expect("tempdir");
    let catalog = memory_catalog(wh.path().to_str().expect("utf8"))
        .await
        .expect("memory catalog");
    catalog
        .create_namespace(&NamespaceIdent::new("keep".to_string()), HashMap::new())
        .await
        .expect("keep");
    catalog
        .create_namespace(&NamespaceIdent::new("gone".to_string()), HashMap::new())
        .await
        .expect("gone");
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "ice", catalog.clone())
        .await
        .expect("register");

    catalog
        .drop_namespace(&NamespaceIdent::new("gone".to_string()))
        .await
        .expect("oob drop ns");
    let live = list_namespace_names(catalog.as_ref())
        .await
        .expect("live list");
    assert!(
        !live.iter().any(|name| name == "gone"),
        "live list must not phantom dropped namespace: {live:?}"
    );
    let provider = ctx.catalog("ice").expect("registered");
    assert!(
        provider.schema_names().iter().any(|name| name == "gone"),
        "DF provider must phantom OOB-dropped namespace until rebuild (residual honesty)"
    );

    rebuild_catalog_provider(&ctx, catalog.clone(), "ice")
        .await
        .expect("full rebuild");
    assert!(
        !provider.schema_names().iter().any(|name| name == "gone"),
        "after full rebuild DF must not phantom dropped namespace"
    );
    assert!(
        provider.schema("keep").is_some(),
        "sibling namespace must survive full rebuild"
    );
}
