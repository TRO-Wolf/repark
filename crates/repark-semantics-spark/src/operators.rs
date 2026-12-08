use repark_analyzer::Operators;
use repark_plan_spec::{BinaryOp, UnaryOp};

pub struct SparkOperators;

impl Operators for SparkOperators {
    fn unary(&self, op: &UnaryOp) -> Option<&'static str> {
        match op {
            UnaryOp::Negate => Some("negative"),
            UnaryOp::Plus => Some("positive"),
            UnaryOp::Not => Some("not"),
            UnaryOp::BitwiseNot => Some("~"),
            UnaryOp::IsNull => Some("isnull"),
            UnaryOp::IsNotNull => Some("isnotnull"),
            UnaryOp::IsTrue
            | UnaryOp::IsNotTrue
            | UnaryOp::IsFalse
            | UnaryOp::IsNotFalse
            | UnaryOp::IsUnknown
            | UnaryOp::IsNotUnknown => None,
        }
    }

    fn binary(&self, op: &BinaryOp) -> Option<&'static str> {
        Some(match op {
            BinaryOp::Add => "+",
            BinaryOp::Subtract => "-",
            BinaryOp::Multiply => "*",
            BinaryOp::Divide => "/",
            BinaryOp::IntegralDivide => "div",
            BinaryOp::Remainder => "%",
            BinaryOp::BitwiseAnd => "&",
            BinaryOp::BitwiseOr => "|",
            BinaryOp::BitwiseXor => "^",
            BinaryOp::ShiftLeft => "<<",
            BinaryOp::ShiftRight => ">>",
            BinaryOp::ShiftRightUnsigned => ">>>",
            BinaryOp::Eq => "=",
            BinaryOp::NullSafeEq => "<=>",
            BinaryOp::Lt => "<",
            BinaryOp::LtEq => "<=",
            BinaryOp::Gt => ">",
            BinaryOp::GtEq => ">=",
            BinaryOp::And => "and",
            BinaryOp::Or => "or",
        })
    }

    fn in_list(&self) -> Option<&'static str> {
        Some("in")
    }
}
