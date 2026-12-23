use super::super::*;
use super::common::*;

async fn glue_like(wh: &TempDir) -> (SessionContext, CatalogRegistry, String) {
    let (ctx, mut catalogs, warehouse) = setup_strict_catalog(wh).await;
    let catalog = Arc::clone(catalogs.get("glue_like").unwrap());
    catalog
        .create_namespace(&NamespaceIdent::new("plain".to_string()), HashMap::new())
        .await
        .unwrap();
    catalogs.insert(
        "glue_like".to_string(),
        catalog,
        LocationPolicy::DatabaseUnderWarehouse {
            warehouse: format!("{warehouse}/"),
        },
    );
    (ctx, catalogs, warehouse)
}

async fn location(catalogs: &CatalogRegistry, namespace: &str, table: &str) -> String {
    let ident = TableIdent::new(
        NamespaceIdent::new(namespace.to_string()),
        table.to_string(),
    );
    let table = catalogs
        .get("glue_like")
        .unwrap()
        .load_table(&ident)
        .await
        .unwrap();
    table.metadata().location().to_string()
}

#[tokio::test]
async fn a_glue_database_without_a_location_holds_its_tables_under_the_warehouse() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs, warehouse) = glue_like(&wh).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE glue_like.plain.t (id INT) USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE glue_like.plain.c USING iceberg AS SELECT * FROM src",
    )
    .await;
    assert_eq!(
        location(&catalogs, "plain", "t").await,
        format!("{warehouse}/plain.db/t")
    );
    assert_eq!(
        location(&catalogs, "plain", "c").await,
        format!("{warehouse}/plain.db/c")
    );
    assert_eq!(
        rows(&ctx, &catalogs, "SELECT * FROM glue_like.plain.c").await,
        3
    );
}
