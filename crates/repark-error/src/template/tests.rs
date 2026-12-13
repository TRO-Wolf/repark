use super::{Piece, pieces, render};

#[test]
fn a_parameter_is_a_name_of_letters_digits_underscores_and_hyphens_in_angle_brackets() {
    assert_eq!(
        pieces("a <x_1-b> c <Y>"),
        vec![
            Piece::Text("a "),
            Piece::Parameter("x_1-b"),
            Piece::Text(" c "),
            Piece::Parameter("Y"),
        ]
    );
}

#[test]
fn an_angle_bracket_that_opens_no_name_is_text() {
    assert_eq!(pieces("a < b > c"), vec![Piece::Text("a < b > c")]);
    assert_eq!(pieces("<>"), vec![Piece::Text("<>")]);
    assert_eq!(pieces("<a b>"), vec![Piece::Text("<a b>")]);
    assert_eq!(
        pieces("<<a>"),
        vec![Piece::Text("<"), Piece::Parameter("a")]
    );
    assert_eq!(pieces("x <a"), vec![Piece::Text("x <a")]);
    assert_eq!(
        pieces("é <ü> <a>é"),
        vec![
            Piece::Text("é <ü> "),
            Piece::Parameter("a"),
            Piece::Text("é")
        ]
    );
    assert!(pieces("").is_empty());
}

#[test]
fn render_writes_each_value_once_and_never_reads_a_value_as_a_template() {
    let text = render("<a> and <b>, <a>.", |name| match name {
        "a" => Some("<b>".to_string()),
        "b" => Some("${a}".to_string()),
        _ => None,
    });
    assert_eq!(text, "<b> and ${a}, <b>.");
}

#[test]
fn render_keeps_a_placeholder_whose_value_is_absent() {
    assert_eq!(render("x <gone> y", |_| None), "x <gone> y");
}
