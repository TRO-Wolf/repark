use super::fixture::{fixture, mismatches};
use super::grouping_answers::{IDS, SETS, s};
use super::windows::{Pinned, pinned};

const DEPARTURES: [Pinned; 2] = [
    Pinned {
        sql: concat!(
            "SELECT g, h, grouping(h) AS gh, grouping_id() AS gid, count(*) AS c FROM ",
            s!(),
            " GROUP BY g, h WITH ROLLUP"
        ),
        outcome: "bridged",
        spark: Ok(&[
            "NULL|2|0|0|1",
            "NULL|NULL|1|1|1",
            "NULL|NULL|1|3|5",
            "a|1|0|0|1",
            "a|2|0|0|1",
            "a|NULL|1|1|2",
            "b|1|0|0|2",
            "b|NULL|1|1|2",
        ]),
        today: Err("UNSUPPORTED_GROUPING_EXPRESSION"),
        bridged: Ok(&[
            "NULL|2|0|0|1",
            "NULL|NULL|1|1|1",
            "NULL|NULL|1|3|5",
            "a|1|0|0|1",
            "a|2|0|0|1",
            "a|NULL|1|1|2",
            "b|1|0|0|2",
            "b|NULL|1|1|2",
        ]),
    },
    Pinned {
        sql: concat!(
            "SELECT g, h, max(b) AS m, grouping_id() AS gid FROM ",
            s!(),
            " GROUP BY g, h GROUPING SETS ((g), (h))"
        ),
        outcome: "bridged",
        spark: Ok(&[
            "NULL|1|10|2",
            "NULL|2|20|2",
            "NULL|NULL|7|1",
            "a|NULL|20|1",
            "b|NULL|5|1",
        ]),
        today: Err("UNSUPPORTED_GROUPING_EXPRESSION"),
        bridged: Ok(&[
            "NULL|1|10|2",
            "NULL|2|20|2",
            "NULL|NULL|7|1",
            "a|NULL|20|1",
            "b|NULL|5|1",
        ]),
    },
];

const ORDER: [Pinned; 1] = [Pinned {
    sql: concat!(
        "SELECT g, h, max(b) AS m, grouping_id() AS gid FROM ",
        s!(),
        " GROUP BY g, h GROUPING SETS ((h), (g))"
    ),
    outcome: "not bridged Aggregate of grouping sets in another key order",
    spark: Ok(&[
        "NULL|1|10|2",
        "NULL|2|20|2",
        "NULL|NULL|7|1",
        "a|NULL|20|1",
        "b|NULL|5|1",
    ]),
    today: Err("UNSUPPORTED_GROUPING_EXPRESSION"),
    bridged: Err("not bridged Aggregate of grouping sets in another key order"),
}];

const COERCION: [Pinned; 2] = [
    Pinned {
        sql: "SELECT c1, sum(c2), grouping(c1) FROM (VALUES ('x', 10, 0), ('y', 20, 0)) AS t (c1, c2, c3) GROUP BY GROUPING SETS (c1)",
        outcome: "drift widened/analyze/translation",
        spark: Ok(&["x|10|0", "y|20|0"]),
        today: Ok(&["x|10|0", "y|20|0"]),
        bridged: Err("SUM not supported for Int32"),
    },
    Pinned {
        sql: "SELECT k1, k2, avg(v) FROM (VALUES (1,1,1),(2,2,2)) AS t(k1,k2,v) GROUP BY GROUPING SETS ((k1),(k1,k2),(k2,k1))",
        outcome: "drift widened/analyze/translation",
        spark: Ok(&[
            "1|1|1.0",
            "1|1|1.0",
            "1|NULL|1.0",
            "2|2|2.0",
            "2|2|2.0",
            "2|NULL|2.0",
        ]),
        today: Ok(&[
            "1|1|1.0",
            "1|1|1.0",
            "1|NULL|1.0",
            "2|2|2.0",
            "2|2|2.0",
            "2|NULL|2.0",
        ]),
        bridged: Err("AvgGroupsAccumulator for (Int32 --> Float64)"),
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grouping_sets_rollup_and_cube_keep_every_set_and_the_bound_id_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &SETS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grouping_reads_its_bit_of_the_bound_id_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &IDS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_set_list_todays_route_refuses_bridges_with_sparks_answers() {
    let fx = fixture().await;
    let found = pinned(&fx, &DEPARTURES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sets_whose_first_keys_are_not_in_key_order_stay_not_bridged() {
    let fx = fixture().await;
    let found = pinned(&fx, &ORDER).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_int_sum_or_avg_over_grouping_sets_fails_where_the_bridge_skips_type_coercion() {
    let fx = fixture().await;
    let found = pinned(&fx, &COERCION).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}
