use std::future::Future;
use std::task::{Poll, Waker};

use repark_error::{Condition, Error};
use repark_plan_logical::Selector;

use crate::describe::tests::{iceberg_table, temporary_view};
use crate::describe::{Relation, TimeTravel, Version};
use crate::load::{Answer, Catalog, Pending, Request};
use crate::loaded::Descriptions;
use crate::lookup::{Context, Reference, RelationLookup};

struct OneTable;

impl Catalog for OneTable {
    fn names(&self) -> Vec<String> {
        vec!["ice".to_string()]
    }

    fn load<'a>(&'a self, request: &'a Request) -> Pending<'a> {
        Box::pin(async move {
            match request {
                Request::Relation {
                    identifier, travel, ..
                } if identifier.parts() == ["ns", "t"] => {
                    let mut table = iceberg_table();
                    if let Some(TimeTravel::Version(version)) = travel {
                        let snapshot: i64 = version.parse().map_err(|_| Error::internal("no"))?;
                        table.version = Version {
                            selector: Selector::Snapshot(snapshot),
                            snapshot: Some(snapshot),
                        };
                    }
                    Ok(Answer::Found(Box::new(Relation::Table(table))))
                }
                Request::Namespace { namespace, .. } if namespace == &["ns"] => Ok(Answer::Exists),
                Request::Relation { .. } | Request::Namespace { .. } => Ok(Answer::Missing),
            }
        })
    }
}

fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut poll = std::task::Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut poll) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the in-memory catalog answers at once"),
    }
}

fn bind_one<L: RelationLookup>(
    lookup: &L,
    context: &Context,
    parts: &[&str],
) -> Result<String, Error> {
    let relation = lookup.resolve(context, &Reference::new(parts, None))?;
    Ok(relation.name().quoted())
}

#[test]
fn analysis_needs_only_the_loaded_set() {
    let context = Context::spark(&["ice"]);
    let references = vec![
        Reference::new(&["ice", "ns", "t"], None),
        Reference::new(&["ice", "ns", "t"], None),
        Reference::new(&["ice", "ns", "nope"], None),
        Reference::new(&["tv"], None),
    ];
    let mut loaded = Descriptions::new(vec![Relation::View(temporary_view(
        "tv",
        "SELECT 1 AS src",
    ))])
    .unwrap();
    let requests = loaded.requests(&context, &references).unwrap();
    assert_eq!(requests.len(), 2);
    ready(loaded.load(&OneTable, requests));
    assert!(loaded.requests(&context, &references).unwrap().is_empty());
    assert_eq!(
        bind_one(&loaded, &context, &["ice", "ns", "t"]).unwrap(),
        "`ice`.`ns`.`t`"
    );
    assert_eq!(bind_one(&loaded, &context, &["tv"]).unwrap(), "`tv`");
    assert_eq!(
        bind_one(&loaded, &context, &["ice", "ns", "nope"])
            .unwrap_err()
            .condition(),
        Condition::TableOrViewNotFound
    );
    let unloaded = bind_one(&loaded, &context, &["ice", "ns", "other"]).unwrap_err();
    assert_eq!(unloaded.condition(), Condition::InternalError);
    let copy = loaded.clone();
    assert_eq!(copy, loaded);
}

#[test]
fn the_first_answer_to_a_request_is_kept() {
    let context = Context::spark(&["ice"]);
    let reference = Reference::new(&["ice", "ns", "t"], None);
    let request = crate::lookup::relation_request(&context, &reference).unwrap();
    let mut loaded = Descriptions::default();
    loaded.add(
        request.clone(),
        Ok(Answer::Found(Box::new(Relation::Table(iceberg_table())))),
    );
    let mut newer = iceberg_table();
    newer.version = Version::current(Some(3));
    loaded.add(request, Ok(Answer::Found(Box::new(Relation::Table(newer)))));
    let found = loaded.resolve(&context, &reference).unwrap();
    assert_eq!(found.table().unwrap().version.snapshot, Some(2));
}

#[test]
fn a_wrong_or_broken_answer_is_kept_as_an_internal_error() {
    let context = Context::spark(&["ice"]);
    let reference = Reference::new(&["ice", "ns", "t"], None);
    let request = crate::lookup::relation_request(&context, &reference).unwrap();
    let mut loaded = Descriptions::default();
    let mut broken = iceberg_table();
    broken.row_id = None;
    loaded.add(
        request,
        Ok(Answer::Found(Box::new(Relation::Table(broken)))),
    );
    let error = loaded.resolve(&context, &reference).unwrap_err();
    assert_eq!(error.condition(), Condition::InternalError);
    let other = Reference::new(&["ice", "ns", "u"], None);
    let request = crate::lookup::relation_request(&context, &other).unwrap();
    loaded.add(request, Ok(Answer::Exists));
    let error = loaded.resolve(&context, &other).unwrap_err();
    assert!(error.message().contains("wrong kind of answer"));
}

#[test]
fn a_travelled_reference_gets_the_version_it_asked_for() {
    let context = Context::spark(&["ice"]);
    let reference = Reference::new(
        &["ice", "ns", "t"],
        Some(TimeTravel::Version("1".to_string())),
    );
    let mut loaded = Descriptions::default();
    let requests = loaded
        .requests(&context, std::slice::from_ref(&reference))
        .unwrap();
    ready(loaded.load(&OneTable, requests));
    let table = loaded.resolve(&context, &reference).unwrap();
    let table = table.table().unwrap();
    assert_eq!(table.version.selector, Selector::Snapshot(1));
    assert_eq!(table.version.snapshot, Some(1));
}

#[test]
fn the_lookup_is_plain_data() {
    fn plain<T: RelationLookup + Clone + PartialEq + Send + Sync + 'static>() {}
    plain::<Descriptions>();
    assert_eq!(OneTable.names(), vec!["ice".to_string()]);
}
