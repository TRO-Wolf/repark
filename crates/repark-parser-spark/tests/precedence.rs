mod precedence {
    mod associations;
}

use repark_parser_spark::{ParseOptions, parse_expression};
use repark_plan_spec::{BinaryOp, Expr, ExprKind, LikeKind, Name, UnaryOp};

#[derive(Clone, Copy, PartialEq)]
enum Role {
    Value(u8),
    Logical(u8),
    Predicate { trailing_value: bool },
    Cast,
}

struct Operator {
    text: &'static str,
    name: &'static str,
    role: Role,
    operands: usize,
}

const OPERATORS: [Operator; 36] = [
    Operator {
        text: "{0} * {1}",
        name: "mul",
        role: Role::Value(7),
        operands: 2,
    },
    Operator {
        text: "{0} / {1}",
        name: "div",
        role: Role::Value(7),
        operands: 2,
    },
    Operator {
        text: "{0} % {1}",
        name: "rem",
        role: Role::Value(7),
        operands: 2,
    },
    Operator {
        text: "{0} DIV {1}",
        name: "idiv",
        role: Role::Value(7),
        operands: 2,
    },
    Operator {
        text: "{0} + {1}",
        name: "add",
        role: Role::Value(6),
        operands: 2,
    },
    Operator {
        text: "{0} - {1}",
        name: "sub",
        role: Role::Value(6),
        operands: 2,
    },
    Operator {
        text: "{0} || {1}",
        name: "concat",
        role: Role::Value(6),
        operands: 2,
    },
    Operator {
        text: "{0} << {1}",
        name: "shl",
        role: Role::Value(5),
        operands: 2,
    },
    Operator {
        text: "{0} >> {1}",
        name: "shr",
        role: Role::Value(5),
        operands: 2,
    },
    Operator {
        text: "{0} >>> {1}",
        name: "shru",
        role: Role::Value(5),
        operands: 2,
    },
    Operator {
        text: "{0} & {1}",
        name: "band",
        role: Role::Value(4),
        operands: 2,
    },
    Operator {
        text: "{0} ^ {1}",
        name: "bxor",
        role: Role::Value(3),
        operands: 2,
    },
    Operator {
        text: "{0} | {1}",
        name: "bor",
        role: Role::Value(2),
        operands: 2,
    },
    Operator {
        text: "{0} = {1}",
        name: "eq",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} == {1}",
        name: "eq",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} <> {1}",
        name: "ne",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} != {1}",
        name: "ne",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} < {1}",
        name: "lt",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} <= {1}",
        name: "le",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} > {1}",
        name: "gt",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} >= {1}",
        name: "ge",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} <=> {1}",
        name: "nseq",
        role: Role::Value(1),
        operands: 2,
    },
    Operator {
        text: "{0} AND {1}",
        name: "and",
        role: Role::Logical(2),
        operands: 2,
    },
    Operator {
        text: "{0} OR {1}",
        name: "or",
        role: Role::Logical(1),
        operands: 2,
    },
    Operator {
        text: "{0} BETWEEN {1} AND {2}",
        name: "between",
        role: Role::Predicate {
            trailing_value: true,
        },
        operands: 3,
    },
    Operator {
        text: "{0} NOT BETWEEN {1} AND {2}",
        name: "notbetween",
        role: Role::Predicate {
            trailing_value: true,
        },
        operands: 3,
    },
    Operator {
        text: "{0} IN ({1})",
        name: "in",
        role: Role::Predicate {
            trailing_value: false,
        },
        operands: 2,
    },
    Operator {
        text: "{0} NOT IN ({1})",
        name: "notin",
        role: Role::Predicate {
            trailing_value: false,
        },
        operands: 2,
    },
    Operator {
        text: "{0} LIKE {1}",
        name: "like",
        role: Role::Predicate {
            trailing_value: true,
        },
        operands: 2,
    },
    Operator {
        text: "{0} NOT LIKE {1}",
        name: "notlike",
        role: Role::Predicate {
            trailing_value: true,
        },
        operands: 2,
    },
    Operator {
        text: "{0} RLIKE {1}",
        name: "rlike",
        role: Role::Predicate {
            trailing_value: true,
        },
        operands: 2,
    },
    Operator {
        text: "{0} ILIKE {1}",
        name: "ilike",
        role: Role::Predicate {
            trailing_value: true,
        },
        operands: 2,
    },
    Operator {
        text: "{0} IS DISTINCT FROM {1}",
        name: "distinct",
        role: Role::Predicate {
            trailing_value: true,
        },
        operands: 2,
    },
    Operator {
        text: "{0} IS NULL",
        name: "isnull",
        role: Role::Predicate {
            trailing_value: false,
        },
        operands: 1,
    },
    Operator {
        text: "{0} IS NOT TRUE",
        name: "isnottrue",
        role: Role::Predicate {
            trailing_value: false,
        },
        operands: 1,
    },
    Operator {
        text: "{0}::int",
        name: "cast",
        role: Role::Cast,
        operands: 1,
    },
];

const PREFIXES: [(&str, &str, bool); 5] = [
    ("-{0}", "neg", false),
    ("+{0}", "pos", false),
    ("~{0}", "bitnot", false),
    ("NOT {0}", "not", true),
    ("!{0}", "not", true),
];

fn fill(template: &str, operands: &[String]) -> String {
    let mut text = template.to_string();
    for (index, operand) in operands.iter().enumerate() {
        text = text.replace(&format!("{{{index}}}"), operand);
    }
    text
}

fn letters(from: usize, count: usize) -> Vec<String> {
    (from..from + count)
        .map(|index| char::from(b'a' + u8::try_from(index).unwrap_or(0)).to_string())
        .collect()
}

fn node(name: &str, operands: &[String]) -> String {
    let negated = |inner: &str| format!("(not ({inner} {}))", operands.join(" "));
    match name {
        "ne" => negated("eq"),
        "notbetween" => negated("between"),
        "notin" => negated("in"),
        "notlike" => negated("like"),
        "distinct" => negated("nseq"),
        "isnottrue" => format!("(not (nseq {} true))", operands.join(" ")),
        _ => format!("({name} {})", operands.join(" ")),
    }
}

fn pair_expected(first: &Operator, second: &Operator) -> Option<String> {
    let used = letters(0, first.operands + second.operands - 1);
    let (head, tail) = used.split_at(first.operands);
    let tail: Vec<String> = tail.to_vec();
    let last = head.last().cloned().unwrap_or_default();
    let tight = |left: Role, right: Role| -> bool {
        match (left, right) {
            (Role::Value(a), Role::Value(b)) | (Role::Logical(a), Role::Logical(b)) => a >= b,
            (Role::Value(_) | Role::Predicate { .. } | Role::Cast, Role::Logical(_))
            | (Role::Value(_), Role::Predicate { .. })
            | (Role::Cast, _) => true,
            (Role::Logical(_), _)
            | (Role::Predicate { .. } | Role::Value(_), Role::Cast)
            | (Role::Predicate { .. }, Role::Value(_) | Role::Predicate { .. }) => false,
        }
    };
    if let Role::Predicate { trailing_value } = first.role
        && !matches!(second.role, Role::Logical(_))
    {
        if !trailing_value {
            return None;
        }
        if matches!(second.role, Role::Predicate { .. }) {
            return None;
        }
        let mut inner = vec![last];
        inner.extend(tail);
        let mut operands: Vec<String> = head[..head.len() - 1].to_vec();
        operands.push(node(second.name, &inner));
        return Some(node(first.name, &operands));
    }
    if tight(first.role, second.role) {
        let mut operands = vec![node(first.name, head)];
        operands.extend(tail);
        Some(node(second.name, &operands))
    } else {
        let mut inner = vec![last];
        inner.extend(tail);
        let mut operands: Vec<String> = head[..head.len() - 1].to_vec();
        operands.push(node(second.name, &inner));
        Some(node(first.name, &operands))
    }
}

fn prefix_expected(name: &str, boolean: bool, second: &Operator) -> String {
    let used = letters(0, second.operands);
    let first = node(name, &used[..1]);
    let inside = boolean && !matches!(second.role, Role::Logical(_) | Role::Cast);
    if inside {
        return node(name, &[node(second.name, &used)]);
    }
    if second.role == Role::Cast {
        return node(name, &[node(second.name, &used[..1])]);
    }
    let mut operands = vec![first];
    operands.extend(used[1..].iter().cloned());
    node(second.name, &operands)
}

fn compact(expr: &Expr) -> String {
    let kids = |children: &[&Expr]| {
        children
            .iter()
            .map(|child| compact(child))
            .collect::<Vec<_>>()
    };
    match &expr.kind {
        ExprKind::Column {
            name: Name::Parts(parts),
            ..
        } => parts.join("."),
        ExprKind::Unary { op, operand } => {
            let name = match op {
                UnaryOp::Not => "not",
                UnaryOp::Negate => "neg",
                UnaryOp::Plus => "pos",
                UnaryOp::BitwiseNot => "bitnot",
                UnaryOp::IsNull => "isnull",
                _ => "unary?",
            };
            node(name, &kids(&[operand]))
        }
        ExprKind::Literal { value } => value.sql().to_lowercase(),
        ExprKind::Binary { op, left, right } => {
            let name = match op {
                BinaryOp::Multiply => "mul",
                BinaryOp::Divide => "div",
                BinaryOp::Remainder => "rem",
                BinaryOp::IntegralDivide => "idiv",
                BinaryOp::Add => "add",
                BinaryOp::Subtract => "sub",
                BinaryOp::ShiftLeft => "shl",
                BinaryOp::ShiftRight => "shr",
                BinaryOp::ShiftRightUnsigned => "shru",
                BinaryOp::BitwiseAnd => "band",
                BinaryOp::BitwiseXor => "bxor",
                BinaryOp::BitwiseOr => "bor",
                BinaryOp::Eq => "eq",
                BinaryOp::NullSafeEq => "nseq",
                BinaryOp::Lt => "lt",
                BinaryOp::LtEq => "le",
                BinaryOp::Gt => "gt",
                BinaryOp::GtEq => "ge",
                BinaryOp::And => "and",
                BinaryOp::Or => "or",
            };
            node(name, &kids(&[left, right]))
        }
        ExprKind::Call {
            name: Name::Parts(parts),
            args,
            ..
        } => {
            let name = match parts.first().map(String::as_str) {
                Some("between") => "between",
                Some("concat") => "concat",
                _ => "call?",
            };
            node(name, &args.iter().map(compact).collect::<Vec<_>>())
        }
        ExprKind::InList { value, list } => {
            let mut all = vec![compact(value)];
            all.extend(list.iter().map(compact));
            node("in", &all)
        }
        ExprKind::Like {
            kind,
            value,
            pattern,
            ..
        } => {
            let name = match kind {
                LikeKind::Like => "like",
                LikeKind::ILike => "ilike",
                LikeKind::RLike => "rlike",
            };
            node(name, &kids(&[value, pattern]))
        }
        ExprKind::Cast { value, .. } => node("cast", &kids(&[value])),
        _ => "?".to_string(),
    }
}

fn parsed(text: &str) -> Option<String> {
    parse_expression(text, &ParseOptions::default())
        .ok()
        .map(|expr| compact(&expr))
}

#[test]
fn every_operator_pair_nests_as_the_table_says() {
    let mut checked = 0;
    let mut wrong = Vec::new();
    for first in &OPERATORS {
        for second in &OPERATORS {
            let head = letters(0, first.operands);
            let text = fill(first.text, &head);
            let tail = letters(first.operands, second.operands - 1);
            let mut all = vec![text];
            all.extend(tail);
            let text = fill(second.text, &all);
            let expected = pair_expected(first, second);
            let got = parsed(&text);
            if got != expected {
                wrong.push(format!("{text}: expected {expected:?}, got {got:?}"));
            }
            checked += 1;
        }
    }
    for (template, name, boolean) in PREFIXES {
        for second in &OPERATORS {
            let used = letters(0, second.operands);
            let mut all = vec![fill(template, &used[..1])];
            all.extend(used[1..].iter().cloned());
            let text = fill(second.text, &all);
            let expected = Some(prefix_expected(name, boolean, second));
            let got = parsed(&text);
            if got != expected {
                wrong.push(format!("{text}: expected {expected:?}, got {got:?}"));
            }
            checked += 1;
        }
    }
    assert_eq!(checked, 36 * 36 + 5 * 36);
    assert!(
        wrong.is_empty(),
        "{} of {checked} differ:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
