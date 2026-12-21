use super::{DatabricksDialect, regroup};

#[test]
fn possible_equal_keys_are_stopped_before_a_plan_can_use_their_positions() {
    for (left, right) in [
        ("k + 1 + 2", "2 + 1 + k"),
        ("k * 1 * 2", "2 * 1 * k"),
        ("k & 1 & 2", "2 & 1 & k"),
        ("k | 1 | 2", "2 | 1 | k"),
        ("k ^ 1 ^ 2", "2 ^ 1 ^ k"),
        ("k > 0 AND v > 1 AND i > 2", "i > 2 AND v > 1 AND k > 0"),
        ("k > 0 OR v > 1 OR i > 2", "i > 2 OR v > 1 OR k > 0"),
        ("abs(k + v + 1)", "abs(1 + k + v)"),
        ("length(s)", "len(s)"),
        ("length(s)", "char_length(s)"),
        ("length(s)", "character_length(s)"),
        ("substr(s, 1)", "substring(s, 1, 2147483647)"),
        ("left(s, 1)", "substring(s, 1, 1)"),
        ("round(k)", "round(k, 0)"),
        ("date_add(d, k)", "dateadd(d, k)"),
    ] {
        for keys in [
            format!("GROUPING SETS (({left}), (v), ({right}))"),
            format!("ROLLUP ({left}, v, {right})"),
            format!("CUBE ({right}, v, {left})"),
        ] {
            let sql = format!("INSERT INTO t SELECT grouping_id() AS g FROM u GROUP BY {keys}");
            let Some(Err(error)) = regroup(&sql, &DatabricksDialect {}, true) else {
                panic!("missed collision: {sql}");
            };
            assert!(error.to_string().contains("GROUPING-SET-EQUAL-KEYS-1"));
        }
    }
}

#[test]
fn grouping_key_comparison_preserves_multiplicity_and_non_commutative_operations() {
    for (left, right) in [
        ("k + 1 + 2", "2 + 2 + k"),
        ("k - v - 1", "1 - v - k"),
        ("k + v * 2", "(k + v) * 2"),
        ("k ^ v ^ 1", "v ^ 2 ^ k"),
        ("round(k)", "round(k, 1)"),
        ("left(s, 1)", "substring(s, 2, 1)"),
        ("substr(s, 2)", "substring(s, 1, 2147483647)"),
        ("char_length(s)", "length(t)"),
        ("dateadd(d, k)", "date_add(d, v)"),
    ] {
        let sql = format!("SELECT grouping_id() AS g FROM u GROUP BY CUBE ({left}, {right})");
        assert!(
            regroup(&sql, &DatabricksDialect {}, true).is_none(),
            "{sql}"
        );
    }
}
