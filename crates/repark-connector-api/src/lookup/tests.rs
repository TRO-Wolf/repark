use std::collections::BTreeMap;

use crate::describe::TimeTravel;
use crate::describe::tests::temporary_view;
use crate::load::Request;
use crate::lookup::{Context, Reference, Temporaries, namespace_request, relation_request};
use crate::name::Identifier;

fn context() -> Context {
    Context::spark(&["ice"])
}

fn relation(context: &Context, parts: &[&str]) -> (String, Identifier) {
    match relation_request(context, &Reference::new(parts, None)).unwrap() {
        Request::Relation {
            catalog,
            identifier,
            ..
        } => (catalog, identifier),
        Request::Namespace { .. } => panic!("a namespace request"),
    }
}

#[test]
fn a_name_is_split_into_catalog_and_identifier_as_spark_splits_it() {
    let here = context();
    assert_eq!(
        relation(&here, &["t"]),
        (
            "spark_catalog".to_string(),
            Identifier::new(&["default"], "t")
        )
    );
    assert_eq!(
        relation(&here, &["sdb", "t"]),
        ("spark_catalog".to_string(), Identifier::new(&["sdb"], "t"))
    );
    assert_eq!(
        relation(&here, &["SPARK_CATALOG", "sdb", "t"]),
        ("spark_catalog".to_string(), Identifier::new(&["sdb"], "t"))
    );
    assert_eq!(
        relation(&here, &["ice", "t"]),
        ("ice".to_string(), Identifier::new(&[], "t"))
    );
    assert_eq!(
        relation(&here, &["ICE", "ns", "t"]),
        (
            "spark_catalog".to_string(),
            Identifier::new(&["ICE", "ns"], "t")
        )
    );
    assert_eq!(
        relation(&here, &["GLOBAL_TEMP", "gv"]),
        (
            "spark_catalog".to_string(),
            Identifier::new(&["GLOBAL_TEMP"], "gv")
        )
    );
    let iceberg = context().using("ice", &["ns"]);
    assert_eq!(
        relation(&iceberg, &["t"]),
        ("ice".to_string(), Identifier::new(&["ns"], "t"))
    );
    assert_eq!(
        relation(&iceberg, &["other", "t"]),
        ("ice".to_string(), Identifier::new(&["other"], "t"))
    );
    assert!(relation_request(&here, &Reference::new(&[], None)).is_err());
}

#[test]
fn a_request_carries_the_travel_and_the_case_setting() {
    let here = context().with_case_sensitive(true);
    let travel = Some(TimeTravel::Version("b".to_string()));
    let request = relation_request(&here, &Reference::new(&["ice", "ns", "t"], travel.clone()));
    assert_eq!(
        request.unwrap(),
        Request::Relation {
            catalog: "ice".to_string(),
            identifier: Identifier::new(&["ns"], "t"),
            travel,
            case_sensitive: true,
        }
    );
}

#[test]
fn a_namespace_is_split_as_spark_splits_it() {
    let here = context();
    let parts =
        |names: &[&str]| -> Vec<String> { names.iter().map(|n| (*n).to_string()).collect() };
    assert_eq!(
        namespace_request(&here, &parts(&["nope_db"])).unwrap(),
        Request::Namespace {
            catalog: "spark_catalog".to_string(),
            namespace: parts(&["nope_db"]),
            case_sensitive: false,
        }
    );
    assert_eq!(
        namespace_request(&here, &parts(&["ice", "ns"])).unwrap(),
        Request::Namespace {
            catalog: "ice".to_string(),
            namespace: parts(&["ns"]),
            case_sensitive: false,
        }
    );
    assert!(namespace_request(&here, &[]).is_err());
}

#[test]
fn a_view_body_is_resolved_where_the_view_was_made() {
    let mut view = temporary_view("v", "SELECT src FROM t");
    view.catalog = "ice".to_string();
    view.namespace = vec!["ns".to_string()];
    view.temporaries = vec![vec!["tv".to_string()]];
    view.settings = BTreeMap::from([("spark.sql.caseSensitive".to_string(), "true".to_string())]);
    let inside = context().inside(&view);
    assert_eq!(inside.catalog, "ice");
    assert_eq!(inside.namespace, vec!["ns".to_string()]);
    assert!(inside.case_sensitive);
    assert_eq!(
        inside.temporaries,
        Temporaries::Only(vec![vec!["tv".to_string()]])
    );
    assert_eq!(
        relation(&inside, &["t"]),
        ("ice".to_string(), Identifier::new(&["ns"], "t"))
    );
}
