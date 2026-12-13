use super::{by_name, distance, similar};

fn parts(text: &str) -> Vec<String> {
    text.split('.').map(str::to_string).collect()
}

fn names(list: &[&str]) -> Vec<Vec<String>> {
    list.iter().map(|text| parts(text)).collect()
}

#[test]
fn distance_counts_single_unit_edits() {
    assert_eq!(distance("", ""), 0);
    assert_eq!(distance("abc", ""), 3);
    assert_eq!(distance("", "ab"), 2);
    assert_eq!(distance("kitten", "sitting"), 3);
    assert_eq!(distance("`col1`", "col"), 3);
    assert_eq!(distance("A", "a"), 1);
}

#[test]
fn a_mix_of_one_part_and_two_part_candidates_keeps_two_parts() {
    let candidates = vec![
        parts("c1"),
        vec!["v1".into(), "c2".into()],
        vec!["v2.c2".into()],
    ];
    assert_eq!(
        similar(&parts("b"), &candidates),
        ["`c1`", "`v2.c2`", "`v1`.`c2`"]
    );
}

#[test]
fn one_relation_proposes_bare_names_five_at_most_by_similarity() {
    let candidates = names(&[
        "ice.ns.w.col1",
        "ice.ns.w.col2",
        "ice.ns.w.col3",
        "ice.ns.w.col10",
        "ice.ns.w.abc",
        "ice.ns.w.colb",
        "ice.ns.w.col_a",
    ]);
    assert_eq!(
        similar(&parts("col"), &candidates),
        ["`col1`", "`col2`", "`col3`", "`colb`", "`col10`"]
    );
}

#[test]
fn ties_keep_the_order_of_names_then_relations() {
    let candidates = names(&["ice.ns.p.id", "ice.ns.p.a", "ice.ns.q.id", "ice.ns.q.a"]);
    assert_eq!(
        similar(&parts("zz"), &candidates),
        ["`p`.`a`", "`q`.`a`", "`p`.`id`", "`q`.`id`"]
    );
}

#[test]
fn qualifiers_that_differ_before_the_table_stay_whole() {
    let candidates = names(&["x.a", "ice.ns.q.b"]);
    assert_eq!(
        similar(&parts("zz"), &candidates),
        ["`x`.`a`", "`ice`.`ns`.`q`.`b`"]
    );
    let deep = names(&["ice.ns.w.ab", "ice.ns.w.abc"]);
    assert_eq!(
        similar(&parts("ice.ns.w.ab1"), &deep),
        ["`ice`.`ns`.`w`.`ab`", "`ice`.`ns`.`w`.`abc`"]
    );
}

#[test]
fn a_generated_subquery_name_is_not_printed() {
    let candidates = names(&["__auto_generated_subquery_name.k", "ice.ns.r.v"]);
    assert_eq!(
        similar(&parts("kk"), &candidates),
        ["`ice`.`ns`.`r`.`v`", "`k`"]
    );
}

#[test]
fn a_written_name_that_needs_quotes_is_measured_quoted() {
    let candidates = names(&["ice.ns.w.Name", "ice.ns.w.name_2"]);
    assert_eq!(
        similar(&["Name ".to_string()], &candidates),
        ["`Name`", "`name_2`"]
    );
    assert!(similar(&parts("x"), &[]).is_empty());
}

#[test]
fn merge_candidates_are_sorted_by_name_not_by_quoted_text() {
    let candidates: Vec<String> = ["id2", "id", "B", "id"].map(str::to_string).to_vec();
    assert_eq!(by_name(&candidates), "`B`, `id`, `id`, `id2`");
}
