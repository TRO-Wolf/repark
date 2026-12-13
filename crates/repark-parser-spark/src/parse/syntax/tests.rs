use repark_error::{Condition, QueryContext};

use crate::options::ParseOptions;
use crate::parse::parse_statement;

fn refusal(text: &str) -> (String, String, String) {
    match parse_statement(text, &ParseOptions::default()) {
        Ok(_) => ("accepted".to_string(), String::new(), String::new()),
        Err(error) => {
            let position = match error.context() {
                Some(QueryContext::Position(position)) => {
                    format!("{}:{}", position.line, position.column)
                }
                Some(QueryContext::Fragment(fragment)) => format!(
                    "{}:{} {}:{}",
                    fragment.span.line,
                    fragment.span.column,
                    fragment.span.start,
                    fragment.span.stop
                ),
                Some(QueryContext::Command(_)) => "command".to_string(),
                None => "-".to_string(),
            };
            (
                error.condition().name().to_string(),
                format!(
                    "{}{}",
                    error.parameter("error").unwrap_or_default(),
                    error.parameter("hint").unwrap_or_default()
                ),
                position,
            )
        }
    }
}

fn syntax(shown: &str, position: &str) -> (String, String, String) {
    (
        "PARSE_SYNTAX_ERROR".to_string(),
        shown.to_string(),
        position.to_string(),
    )
}

fn printed(text: &str) -> String {
    parse_statement(text, &ParseOptions::default())
        .map_or_else(|error| error.to_string(), |_| String::new())
}

#[test]
fn a_token_after_a_semicolon_is_extra_input() {
    assert_eq!(
        refusal("SELECT 1; SELECT 2"),
        syntax("'SELECT': extra input 'SELECT'", "1:10")
    );
    assert_eq!(
        refusal("SELECT 1;; SELECT 2"),
        syntax("'SELECT': extra input 'SELECT'", "1:11")
    );
    assert_eq!(
        refusal("SELECT 1 ; x"),
        syntax("'x': extra input 'x'", "1:11")
    );
    assert_eq!(refusal("SELECT 1;").0, "accepted");
}

#[test]
fn a_last_token_before_the_end_or_a_semicolon_is_extra_input() {
    assert_eq!(
        refusal("SELECT 1 x y"),
        syntax("'y': extra input 'y'", "1:11")
    );
    assert_eq!(refusal("SELECT 1 x y z"), syntax("'y'", "1:11"));
}

#[test]
fn a_keyword_the_current_token_can_follow_is_missing() {
    assert_eq!(refusal("EXECUTE p").1, "'p': missing 'IMMEDIATE'");
    assert_eq!(
        refusal("DELETE ice.ns.t_d02_false"),
        syntax("'ice': missing 'FROM'", "1:7")
    );
    assert_eq!(refusal("SHOW ALL").1, "end of input: missing 'FUNCTIONS'");
    assert_eq!(
        refusal("SHOW TABLESX").1,
        "end of input: missing 'FUNCTIONS'"
    );
    assert_eq!(
        refusal("SELECT * FROM (SELECT 1"),
        syntax("end of input: missing ')'", "1:23")
    );
}

#[test]
fn a_token_of_two_spellings_is_missing_by_its_symbolic_name() {
    assert_eq!(
        refusal("UPDATE t SET a 1 WHERE b = 2"),
        syntax("'1': missing EQ", "1:15")
    );
    assert_eq!(
        refusal("UPDATE t SET a.b 'x'"),
        syntax("''x'': missing EQ", "1:17")
    );
    assert_eq!(
        refusal("UPDATE t SET a = 1, b 2"),
        syntax("'2': missing EQ", "1:22")
    );
    assert_eq!(refusal("UPDATE t SET a"), syntax("end of input", "1:14"));
    assert_eq!(refusal("UPDATE t SET a <= 1"), syntax("'<='", "1:15"));
    assert_eq!(refusal("UPDATE t SET a == 1").0, "accepted");
}

#[test]
fn between_before_what_no_alias_takes_is_the_predicate() {
    assert_eq!(
        refusal("SELECT a FROM t WHERE a BETWEEN 1 2"),
        syntax("'2': missing 'AND'", "1:34")
    );
    assert_eq!(
        refusal("SELECT a BETWEEN 1 FROM t"),
        syntax("'FROM': missing 'AND'", "1:19")
    );
    assert_eq!(
        refusal("SELECT a between b FROM t"),
        syntax("'FROM': missing 'AND'", "1:19")
    );
    assert_eq!(
        refusal("SELECT a FROM t WHERE a BETWEEN 'x' b"),
        syntax("'b': missing 'AND'", "1:36")
    );
    assert_eq!(
        refusal("SELECT a FROM t WHERE a BETWEEN 'x'"),
        syntax("end of input", "1:35")
    );
    assert_eq!(
        refusal("SELECT a FROM t WHERE a BETWEEN"),
        syntax("'BETWEEN': extra input 'BETWEEN'", "1:24")
    );
    assert_eq!(refusal("SELECT a between, b FROM t").0, "accepted");
    assert_eq!(refusal("SELECT a BETWEEN FROM t").0, "accepted");
}

#[test]
fn a_keyword_after_one_extra_token_is_extra_input() {
    assert_eq!(
        refusal("UPDATE t) SET v = 'u'"),
        syntax("')': extra input ')'", "1:8")
    );
    assert_eq!(
        refusal("ALTER TABLE sc.ns.unset_if UNSET TBLPROPERTIES EXISTS ('k')"),
        syntax("'EXISTS': extra input 'EXISTS'", "1:47")
    );
}

#[test]
fn a_list_closed_after_a_comma_is_extra_input() {
    assert_eq!(
        refusal("SELECT f(1, 2"),
        syntax("end of input: extra input end of input", "1:13")
    );
    assert_eq!(
        refusal("CALL f(a => 1, 'b' => 2)"),
        syntax("'=>': extra input '=>'", "1:19")
    );
}

#[test]
fn a_statement_alternative_is_named_at_the_first_token_none_accepts() {
    assert_eq!(
        refusal("ALTER TABLE t SET OWNER TO x"),
        syntax("'OWNER'", "1:18")
    );
    assert_eq!(refusal("ALTER TABLE t DROP v"), syntax("'v'", "1:19"));
    assert_eq!(refusal("ALTER TABLE t SET"), syntax("end of input", "1:17"));
    assert_eq!(refusal("DROP TEMPORARY VIEW v"), syntax("'VIEW'", "1:15"));
    assert_eq!(
        refusal("CREATE OR REPLACE TEMPORARY v AS SELECT 1"),
        syntax("'v'", "1:28")
    );
}

#[test]
fn a_name_whose_statement_is_fixed_ends_at_a_dot_that_cannot_go_on() {
    assert_eq!(refusal("DROP TABLE hd.ns.'t'"), syntax("'.'", "1:16"));
    assert_eq!(
        refusal("DELETE FROM hd.ns.'t' WHERE id = 1"),
        syntax("'.'", "1:17")
    );
    assert_eq!(refusal("SELECT * FROM hd.ns.'t'"), syntax("''t''", "1:20"));
}

#[test]
fn a_double_quoted_string_where_only_a_name_fits_is_named() {
    assert_eq!(
        refusal("SELECT \"t\".\"s\" FROM t"),
        syntax("'\"s\"'", "1:11")
    );
    assert_eq!(
        refusal("SELECT \"nosuchfn\"(1)"),
        syntax("'\"nosuchfn\"'", "1:7")
    );
}

#[test]
fn a_builder_error_points_at_its_enclosing_rule() {
    assert_eq!(
        refusal("SELECT 1 FROM t GROUP BY CUBE(a, ())").2,
        "1:16 16:35"
    );
    assert_eq!(refusal("SELECT 1 FROM t TIMESTAMP AS OF a").2, "1:16 16:32");
    assert_eq!(
        refusal("WITH c AS (SELECT 1), c AS (SELECT 2) SELECT * FROM c").2,
        "1:0 0:52"
    );
    assert_eq!(refusal("DECLARE v").2, "1:0 0:8");
}

#[test]
fn a_parse_error_with_no_position_prints_the_statement() {
    let text = "SELECT a FROM t GROUP BY WITH CUBE";
    let error = parse_statement(text, &ParseOptions::default()).expect_err("refused");
    assert_eq!(error.condition(), Condition::ParseSyntaxError);
    assert!(matches!(error.context(), Some(QueryContext::Command(_))));
    assert!(error.to_string().ends_with(&format!("== SQL ==\n{text}")));
    assert_eq!(refusal("SELECT 1 /* open").2, "command");
}

#[test]
fn positions_count_code_points_not_bytes_or_utf16_units() {
    assert_eq!(refusal("SELECT '\u{1F600}' AS e, DATE 'x'").2, "1:17 17:24");
    assert_eq!(
        refusal("SELECT '\u{10348}\u{10348}' AS e, f(1, 2").2,
        "1:24"
    );
    assert_eq!(refusal("SELECT '\u{e9}\u{e9}' AS e, f(1, 2").2, "1:24");
}

#[test]
fn a_tab_and_a_lone_carriage_return_are_one_column() {
    assert_eq!(refusal("\tSELECT DATE 'x'").2, "1:8 8:15");
    assert_eq!(refusal("\rSELECT DATE 'x'").2, "1:8 8:15");
    assert_eq!(refusal("\rSELECT f(1, 2").2, "1:14");
}

#[test]
fn a_line_feed_ends_a_line_with_or_without_a_carriage_return() {
    assert_eq!(refusal("\r\nSELECT DATE 'x'").2, "2:7 9:16");
    assert_eq!(refusal("\n\n\t SELECT DATE 'x'").2, "3:9 11:18");
    assert_eq!(refusal("SELECT 1 AS x\r\n FROM \t t WHERE ,").2, "2:17");
}

#[test]
fn comments_before_and_inside_the_fault_move_nothing_but_their_length() {
    assert_eq!(refusal("/* c */ SELECT DATE 'x'").2, "1:15 15:22");
    assert_eq!(refusal("-- c\nSELECT DATE 'x'").2, "2:7 12:19");
    assert_eq!(refusal("/* a\nb */\nSELECT DATE 'x'").2, "3:7 17:24");
    assert_eq!(
        refusal("SELECT 1 FROM t /* c */ )"),
        syntax("')': extra input ')'", "1:24")
    );
    assert_eq!(
        refusal("SELECT 1 FROM t -- c\n )"),
        syntax("')': extra input ')'", "2:1")
    );
}

#[test]
fn an_empty_text_and_a_comment_alone_are_refused_where_the_text_ends() {
    assert_eq!(
        refusal("   "),
        (
            "PARSE_EMPTY_STATEMENT".to_string(),
            String::new(),
            "1:3".to_string()
        )
    );
    assert_eq!(
        refusal("/* only a comment */"),
        syntax("end of input", "1:20")
    );
    assert_eq!(refusal("-- c\n"), syntax("end of input", "2:0"));
    assert_eq!(refusal(";"), syntax("';'", "1:0"));
}

#[test]
fn the_printed_block_marks_the_column_under_its_line() {
    assert_eq!(
        printed("SELECT 1 FROM t -- c\n )"),
        "\n[PARSE_SYNTAX_ERROR] Syntax error at or near ')': extra input ')'. SQLSTATE: 42601 (line 2, pos 1)\n\n== SQL ==\nSELECT 1 FROM t -- c\n )\n-^^^\n"
    );
    assert_eq!(
        printed(""),
        "\n[PARSE_EMPTY_STATEMENT] Syntax error, unexpected empty statement. SQLSTATE: 42617 (line 1, pos 0)\n\n== SQL ==\n\n^^^\n"
    );
}

#[test]
fn a_syntax_error_wins_over_a_builder_error_before_it() {
    assert_eq!(
        refusal("SELECT * FROM t GROUP BY CUBE(a, (b, c), ()) HAVING"),
        syntax("end of input", "1:51")
    );
    assert_eq!(
        refusal("CREATE TABLE t (a INT, a INT) USING parquet PARTITIONED BY (b"),
        syntax("end of input", "1:61")
    );
}

#[test]
fn a_word_that_cannot_be_a_name_is_named_without_a_hint() {
    assert_eq!(refusal("SELECT * FROM t ANTI"), syntax("'ANTI'", "1:16"));
    assert_eq!(
        refusal("SELECT * FROM t ON"),
        syntax("'ON': extra input 'ON'", "1:16")
    );
    assert_eq!(refusal("SELECT INTERVAL 1"), syntax("end of input", "1:17"));
    let mut reserved = ParseOptions::default();
    reserved.words.reserved_keywords = true;
    let error = parse_statement("SELECT * FROM t SELECT", &reserved).expect_err("refused");
    assert_eq!(error.parameter("error"), Some("'SELECT'"));
    assert_eq!(error.parameter("hint"), Some(""));
}
