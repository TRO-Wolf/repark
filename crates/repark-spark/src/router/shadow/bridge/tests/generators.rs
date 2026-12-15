use repark_bridge_datafusion::{GENERATOR_RULES, kept_analyzer_rules};

use super::fixture::{fixture, mismatches};
use super::generator_answers::{EXPLODES, OTHERS, RANGES, g};
use super::window_answers::w;
use super::windows::{Pinned, pinned};

const ALIASES: [Pinned; 4] = [
    Pinned {
        sql: concat!("SELECT i, posexplode_outer(a) AS (p, e) FROM ", g!()),
        outcome: "bridged",
        spark: Ok(&[
            "1|0|10",
            "1|1|20",
            "2|0|30",
            "2|1|NULL",
            "3|NULL|NULL",
            "4|NULL|NULL",
        ]),
        today: Err("multiple aliases is not supported"),
        bridged: Ok(&[
            "1|0|10",
            "1|1|20",
            "2|0|30",
            "2|1|NULL",
            "3|NULL|NULL",
            "4|NULL|NULL",
        ]),
    },
    Pinned {
        sql: concat!("SELECT i, explode_outer(m) AS (k, v) FROM ", g!()),
        outcome: "bridged",
        spark: Ok(&["1|x|1", "1|y|2", "2|z|NULL", "3|NULL|NULL", "4|NULL|NULL"]),
        today: Err("multiple aliases is not supported"),
        bridged: Ok(&["1|x|1", "1|y|2", "2|z|NULL", "3|NULL|NULL", "4|NULL|NULL"]),
    },
    Pinned {
        sql: "SELECT p FROM (SELECT posexplode(array(5, 6, 7)) AS (p, c)) x WHERE c > 5",
        outcome: "drift widened/analyze/translation",
        spark: Ok(&["1", "2"]),
        today: Err("multiple aliases is not supported"),
        bridged: Ok(&["1", "2"]),
    },
    Pinned {
        sql: "SELECT * FROM explode(array(1, NULL, 3))",
        outcome: "bridged",
        spark: Ok(&["1", "3", "NULL"]),
        today: Err("table function 'explode' not found"),
        bridged: Ok(&["1", "3", "NULL"]),
    },
];

const LATERALS: [Pinned; 7] = [
    Pinned {
        sql: concat!(
            "SELECT i, e, rank() OVER (ORDER BY i) AS r FROM ",
            w!(),
            " LATERAL VIEW explode(array(1, 2)) x AS e"
        ),
        outcome: "drift widened/analyze/translation",
        spark: Ok(&[
            "1|1|1", "1|2|1", "2|1|3", "2|2|3", "3|1|5", "3|2|5", "4|1|7", "4|2|7", "5|1|9",
            "5|2|9", "6|1|11", "6|2|11", "7|1|13", "7|2|13", "8|1|15", "8|2|15",
        ]),
        today: Err("LATERAL VIEWS"),
        bridged: Ok(&[
            "1|1|1", "1|2|1", "2|1|3", "2|2|3", "3|1|5", "3|2|5", "4|1|7", "4|2|7", "5|1|9",
            "5|2|9", "6|1|11", "6|2|11", "7|1|13", "7|2|13", "8|1|15", "8|2|15",
        ]),
    },
    Pinned {
        sql: concat!("SELECT i, e FROM ", g!(), " LATERAL VIEW explode(a) t AS e"),
        outcome: "bridged",
        spark: Ok(&["1|10", "1|20", "2|30", "2|NULL"]),
        today: Err("LATERAL VIEWS"),
        bridged: Ok(&["1|10", "1|20", "2|30", "2|NULL"]),
    },
    Pinned {
        sql: concat!(
            "SELECT i, e FROM ",
            g!(),
            " LATERAL VIEW OUTER explode(a) t AS e"
        ),
        outcome: "bridged",
        spark: Ok(&["1|10", "1|20", "2|30", "2|NULL", "3|NULL", "4|NULL"]),
        today: Err("LATERAL VIEWS"),
        bridged: Ok(&["1|10", "1|20", "2|30", "2|NULL", "3|NULL", "4|NULL"]),
    },
    Pinned {
        sql: concat!(
            "SELECT i, p, e FROM ",
            g!(),
            " LATERAL VIEW posexplode(a) t AS p, e"
        ),
        outcome: "bridged",
        spark: Ok(&["1|0|10", "1|1|20", "2|0|30", "2|1|NULL"]),
        today: Err("LATERAL VIEWS"),
        bridged: Ok(&["1|0|10", "1|1|20", "2|0|30", "2|1|NULL"]),
    },
    Pinned {
        sql: concat!(
            "SELECT i, k, v FROM ",
            g!(),
            " LATERAL VIEW OUTER explode(m) t AS k, v"
        ),
        outcome: "bridged",
        spark: Ok(&["1|x|1", "1|y|2", "2|z|NULL", "3|NULL|NULL", "4|NULL|NULL"]),
        today: Err("LATERAL VIEWS"),
        bridged: Ok(&["1|x|1", "1|y|2", "2|z|NULL", "3|NULL|NULL", "4|NULL|NULL"]),
    },
    Pinned {
        sql: concat!(
            "SELECT i, e, f FROM ",
            g!(),
            " LATERAL VIEW explode(a) t AS e LATERAL VIEW explode(array(e, e + 1)) u AS f"
        ),
        outcome: "bridged",
        spark: Ok(&[
            "1|10|10",
            "1|10|11",
            "1|20|20",
            "1|20|21",
            "2|30|30",
            "2|30|31",
            "2|NULL|NULL",
            "2|NULL|NULL",
        ]),
        today: Err("LATERAL VIEWS"),
        bridged: Ok(&[
            "1|10|10",
            "1|10|11",
            "1|20|20",
            "1|20|21",
            "2|30|30",
            "2|30|31",
            "2|NULL|NULL",
            "2|NULL|NULL",
        ]),
    },
    Pinned {
        sql: "SELECT k, p, e FROM l LATERAL VIEW OUTER posexplode(CASE WHEN k > 1 THEN array(k) END) t AS p, e",
        outcome: "bridged",
        spark: Ok(&["1|NULL|NULL", "2|0|2", "2|0|2", "3|0|3", "NULL|NULL|NULL"]),
        today: Err("LATERAL VIEWS"),
        bridged: Ok(&["1|NULL|NULL", "2|0|2", "2|0|2", "3|0|3", "NULL|NULL|NULL"]),
    },
];

const UNSTATED: [Pinned; 2] = [
    Pinned {
        sql: concat!(
            "SELECT i, x FROM ",
            g!(),
            " LATERAL VIEW OUTER json_tuple('{\"a\":1}', 'a') t AS x"
        ),
        outcome: "not bridged Generate outer json_tuple",
        spark: Ok(&["1|1", "2|1", "3|1", "4|1"]),
        today: Err("LATERAL VIEWS"),
        bridged: Err("not bridged Generate outer json_tuple"),
    },
    Pinned {
        sql: concat!(
            "SELECT i, explode(a) AS e FROM ",
            g!(),
            " WHERE i IN (SELECT k FROM l)"
        ),
        outcome: "not bridged Subquery",
        spark: Ok(&["1|10", "1|20", "2|30", "2|NULL"]),
        today: Ok(&["1|10", "1|20", "2|30", "2|NULL"]),
        bridged: Err("not bridged Subquery"),
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_reaches_todays_range_table_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &RANGES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explode_and_posexplode_reach_todays_generators_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &EXPLODES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_stack_and_json_tuple_reach_todays_generators_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &OTHERS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generator_in_a_form_todays_route_refuses_bridges_with_sparks_answers() {
    let fx = fixture().await;
    let found = pinned(&fx, &ALIASES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lateral_view_todays_route_refuses_bridges_with_sparks_answers() {
    let fx = fixture().await;
    let found = pinned(&fx, &LATERALS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generator_the_bridge_cannot_state_or_beside_a_later_kind_stays_not_bridged() {
    let fx = fixture().await;
    let found = pinned(&fx, &UNSTATED).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_generator_rule_the_bridge_runs_early_is_in_todays_analyzer() {
    let fx = fixture().await;
    let state = fx.session.context().state();
    let kept: Vec<String> = kept_analyzer_rules(&state)
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    for name in GENERATOR_RULES {
        assert!(kept.iter().any(|rule| rule == name), "{name}: {kept:?}");
    }
}
