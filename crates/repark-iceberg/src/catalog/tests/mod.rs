mod cache_wiring;
mod catalog;
mod catalog_listing;
mod encryption_guard;
mod evolved_lineage_read;
mod footer_cache;
mod io_stats;
mod lineage_columns;
mod memory_props_span;
mod namespace_drop;
mod namespace_scoped;
mod neutral_errors;
mod refusing_catalog;
mod service_names;
mod statement_tables;
mod unlisted_namespace;
mod uuid_presentation;

static NOTICE_QUEUE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
