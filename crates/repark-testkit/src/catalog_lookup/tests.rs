use std::future::Future;
use std::task::{Poll, Waker};

use repark_connector_api::{
    Descriptions, Reference, RelationLookup, RelationName, Request, TimeTravel, Transform,
    namespace_request,
};
use repark_error::Condition;
use repark_error::text::unescape;
use repark_plan_logical::Selector;
use repark_types::{DataType, Field, FieldId, Schema};

use super::{Expected, Lookup, MemoryCatalog, Ref, S1, S2, cases, run_suite, suite_catalog};

const CELLS: &str = include_str!("../../tests/fixtures/catalog_lookup.tsv");

fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut poll = std::task::Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut poll) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the in-memory catalog answers at once"),
    }
}

fn loaded(catalog: &MemoryCatalog) -> Descriptions {
    let mut loaded = Descriptions::new(catalog.temporaries().to_vec()).unwrap();
    for case in cases() {
        let context = case.at.context();
        let requests: Vec<Request> = match &case.lookup {
            Lookup::Relation(parts, by) => loaded
                .requests(&context, &[Reference::new(parts, by.clone())])
                .unwrap(),
            Lookup::Namespace(parts) => {
                let parts: Vec<String> = parts.iter().map(|part| (*part).to_string()).collect();
                vec![namespace_request(&context, &parts).unwrap()]
            }
        };
        ready(loaded.load(catalog, requests));
    }
    loaded
}

#[test]
fn the_memory_catalog_passes_the_lookup_suite() {
    let catalog = suite_catalog().unwrap();
    let problems = run_suite(&catalog);
    assert!(problems.is_empty(), "{problems:#?}");
    assert_eq!(cases().len(), 60);
}

#[test]
fn a_loaded_set_alone_passes_the_lookup_suite() {
    let descriptions = {
        let catalog = suite_catalog().unwrap();
        loaded(&catalog)
    };
    let problems = run_suite(&descriptions);
    assert!(problems.is_empty(), "{problems:#?}");
}

fn cell(id: &str) -> Vec<String> {
    CELLS
        .lines()
        .find(|line| line.split('\t').next() == Some(id))
        .unwrap_or_else(|| panic!("no measured cell {id}"))
        .split('\t')
        .map(|field| unescape(field).unwrap())
        .collect()
}

#[test]
fn every_case_cites_what_spark_answered() {
    let header: Vec<&str> = CELLS.lines().next().unwrap().split('\t').collect();
    assert_eq!(
        header,
        [
            "id",
            "spark",
            "recorded_utc",
            "current",
            "case_sensitive",
            "statement",
            "outcome",
            "condition",
            "message",
            "rows"
        ]
    );
    for case in cases() {
        let row = cell(case.cell);
        assert_eq!(row[1], "4.1.2", "{}", case.name);
        match &case.expected {
            Expected::Refused { condition, message } => {
                assert_eq!(row[6], "error", "{}", case.name);
                assert_eq!(row[7], condition.name(), "{}", case.name);
                assert_eq!(&row[8], message, "{}", case.name);
                assert_eq!(row[4], case.at.case_sensitive.to_string(), "{}", case.name);
            }
            Expected::Table { .. } | Expected::View { .. } | Expected::Namespace => {
                assert!(row[6] == "rows" || row[6] == "described", "{}", case.name);
            }
        }
    }
}

#[test]
fn a_description_stays_what_it_was_after_the_table_changes() {
    let mut catalog = suite_catalog().unwrap();
    let context = super::At {
        catalog: "spark_catalog",
        namespace: &["default"],
        case_sensitive: false,
        temporaries: true,
    }
    .context();
    let reference = Reference::new(&["ice", "ns", "t"], None);
    let mut descriptions = Descriptions::new(Vec::new()).unwrap();
    let requests = descriptions
        .requests(&context, &[reference.clone(), reference.clone()])
        .unwrap();
    assert_eq!(requests.len(), 1);
    ready(descriptions.load(&catalog, requests));
    let before = descriptions.resolve(&context, &reference).unwrap();
    let name = RelationName::named("ice", &["ns"], "t");
    let mut fields = before.table().unwrap().schema.fields().to_vec();
    fields.push(Field::new("later", DataType::Long, true).with_id(FieldId::new(7)));
    catalog.commit(&name, Schema::new(fields), 3, 3).unwrap();
    let after = descriptions.resolve(&context, &reference).unwrap();
    assert_eq!(after, before);
    assert_eq!(after.table().unwrap().version.snapshot, Some(S2));
    assert!(
        descriptions
            .requests(&context, std::slice::from_ref(&reference))
            .unwrap()
            .is_empty()
    );
    let fresh = catalog.resolve(&context, &reference).unwrap();
    let fresh = fresh.table().unwrap();
    assert_eq!(fresh.version.snapshot, Some(3));
    assert_eq!(fresh.schema.fields().len(), 5);
    assert!(fresh.same_table(before.table().unwrap()));
}

#[test]
fn a_missing_version_is_refused_by_the_catalog() {
    let catalog = suite_catalog().unwrap();
    let context = cases()[0].at.context();
    for (parts, by) in [
        (
            vec!["ice", "ns", "t"],
            Some(TimeTravel::Version("nope".to_string())),
        ),
        (
            vec!["ice", "ns", "t"],
            Some(TimeTravel::Version("12345".to_string())),
        ),
        (vec!["ice", "ns", "t"], Some(TimeTravel::Timestamp(0))),
        (vec!["ice", "ns", "t", "branch_nope"], None),
        (vec!["ice", "ns", "t", "tag_nope"], None),
        (
            vec!["ice", "ns", "t", "branch_b"],
            Some(TimeTravel::Version("1".to_string())),
        ),
    ] {
        let error = catalog
            .resolve(&context, &Reference::new(&parts, by))
            .unwrap_err();
        assert_eq!(
            error.condition(),
            Condition::ReparkTableVersionNotFound,
            "{parts:?}"
        );
    }
    let snapshot = catalog
        .resolve(
            &context,
            &Reference::new(&["ice", "ns", "t", &format!("snapshot_id_{S2}")], None),
        )
        .unwrap();
    assert_eq!(
        snapshot.table().unwrap().version.selector,
        Selector::Snapshot(S2)
    );
}

#[test]
fn an_all_digit_version_is_a_snapshot_id_even_where_a_tag_has_that_name() {
    let mut catalog = suite_catalog().unwrap();
    let name = RelationName::named("ice", &["ns"], "t");
    catalog
        .reference(&name, Ref::Tag("4242".to_string()), S2)
        .unwrap();
    let context = cases()[0].at.context();
    let by = Some(TimeTravel::Version("4242".to_string()));
    let error = catalog
        .resolve(&context, &Reference::new(&["ice", "ns", "t"], by))
        .unwrap_err();
    assert_eq!(error.condition(), Condition::ReparkTableVersionNotFound);
    assert_eq!(error.parameter("version"), Some("4242"));
}

#[test]
fn a_timestamp_and_the_current_table_follow_the_main_history() {
    let mut catalog = suite_catalog().unwrap();
    let name = RelationName::named("ice", &["ns"], "t");
    catalog
        .commit_on_branch(&name, "ahead", 9, 1_765_134_120_000_000)
        .unwrap();
    let context = cases()[0].at.context();
    let read = |by: Option<TimeTravel>| {
        let found = catalog
            .resolve(&context, &Reference::new(&["ice", "ns", "t"], by))
            .unwrap();
        found.table().unwrap().version.clone()
    };
    assert_eq!(read(None).snapshot, Some(S2));
    let after = Some(TimeTravel::Timestamp(1_765_134_120_000_001));
    assert_eq!(read(after).snapshot, Some(S2));
    let branch = read(Some(TimeTravel::Version("ahead".to_string())));
    assert_eq!(branch.snapshot, Some(9));
    assert_eq!(branch.selector, Selector::Branch("ahead".to_string()));
    let id = Some(TimeTravel::Version("9".to_string()));
    assert_eq!(read(id).snapshot, Some(9));
}

#[test]
fn an_all_digit_version_is_a_snapshot_id_even_where_a_branch_has_that_name() {
    let mut catalog = suite_catalog().unwrap();
    let name = RelationName::named("ice", &["ns"], "t");
    catalog
        .reference(&name, Ref::Branch("5151".to_string()), S2)
        .unwrap();
    let context = cases()[0].at.context();
    let by = Some(TimeTravel::Version("5151".to_string()));
    let error = catalog
        .resolve(&context, &Reference::new(&["ice", "ns", "t"], by))
        .unwrap_err();
    assert_eq!(error.condition(), Condition::ReparkTableVersionNotFound);
    assert_eq!(error.parameter("version"), Some("5151"));
}

#[test]
fn a_version_with_a_plus_sign_is_a_name_and_never_a_snapshot_id() {
    let mut catalog = suite_catalog().unwrap();
    let name = RelationName::named("ice", &["ns"], "t");
    catalog
        .reference(&name, Ref::Tag("+77".to_string()), S1)
        .unwrap();
    let context = cases()[0].at.context();
    let read = |version: String| {
        let by = Some(TimeTravel::Version(version));
        catalog.resolve(&context, &Reference::new(&["ice", "ns", "t"], by))
    };
    let tag = read("+77".to_string()).unwrap();
    let tag = tag.table().unwrap();
    assert_eq!(tag.version.snapshot, Some(S1));
    assert_eq!(tag.version.selector, Selector::Tag("+77".to_string()));
    let error = read(format!("+{S2}")).unwrap_err();
    assert_eq!(error.condition(), Condition::ReparkTableVersionNotFound);
}

#[test]
fn partitioning_and_sort_order_arrive_as_declared() {
    let catalog = suite_catalog().unwrap();
    let context = cases()[0].at.context();
    let found = catalog
        .resolve(&context, &Reference::new(&["ice", "ns", "sorted"], None))
        .unwrap();
    let table = found.table().unwrap();
    let partitioning: Vec<(Vec<u32>, Transform, &str)> = table
        .partitioning
        .iter()
        .map(|field| (field.source.clone(), field.transform, field.name.as_str()))
        .collect();
    assert_eq!(
        partitioning,
        vec![
            (vec![2], Transform::Day, "d_day"),
            (vec![1], Transform::Truncate(2), "v_trunc")
        ]
    );
    let sort: Vec<(Vec<u32>, bool, bool)> = table
        .sort_order
        .iter()
        .map(|field| (field.source.clone(), field.ascending, field.nulls_first))
        .collect();
    assert_eq!(sort, vec![(vec![0], false, false), (vec![1], true, true)]);
    let sensitive = context.clone().with_case_sensitive(true);
    let upper = vec!["SDB".to_string()];
    assert!(catalog.namespace(&context, &upper).is_ok());
    assert_eq!(
        catalog
            .namespace(&sensitive, &upper)
            .unwrap_err()
            .condition(),
        Condition::SchemaNotFound
    );
}

#[test]
fn a_view_body_is_loaded_in_a_next_round_where_the_view_was_made() {
    let catalog = suite_catalog().unwrap();
    let mut loaded = Descriptions::new(catalog.temporaries().to_vec()).unwrap();
    for (session, measured) in [
        (
            cases()[1].at.context(),
            "r1/permanent_view_body_ignores_later_temp_view",
        ),
        (
            cases()[1].at.context().using("ice", &["ns"]),
            "r1/permanent_view_body_uses_creation_namespace",
        ),
    ] {
        assert_eq!(cell(measured)[9], "[[\"session.default.t\"]]");
        let view = Reference::new(&["spark_catalog", "default", "pv"], None);
        let first = loaded
            .requests(&session, std::slice::from_ref(&view))
            .unwrap();
        ready(loaded.load(&catalog, first));
        let found = loaded.resolve(&session, &view).unwrap();
        let inside = session.inside(found.view().unwrap());
        let body = Reference::new(&["t"], None);
        let second = loaded
            .requests(&inside, std::slice::from_ref(&body))
            .unwrap();
        ready(loaded.load(&catalog, second));
        let table = loaded.resolve(&inside, &body).unwrap();
        assert_eq!(table.name().quoted(), "`spark_catalog`.`default`.`t`");
        let shadowed = loaded.resolve(&session.clone().using("spark_catalog", &["default"]), &body);
        assert_eq!(shadowed.unwrap().name().quoted(), "`t`");
    }
}
