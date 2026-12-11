use repark_function_api::FunctionId;
use repark_plan_logical::Expr;
use repark_types::{DataType, Scalar};

use crate::rules::{CastForm, Strength};

#[derive(Clone)]
pub enum Shape {
    Alias(String),
    Column(String),
    Path(Vec<String>),
    Outer(Vec<String>),
    Expanded(String),
    Field {
        input: Box<Shape>,
        key: String,
    },
    Element {
        input: Box<Shape>,
        key: Box<Shape>,
    },
    Literal(Scalar),
    Call {
        function: FunctionId,
        arguments: Vec<Shape>,
        spelled: Option<String>,
    },
    Cast {
        input: Box<Shape>,
        target: DataType,
        form: CastForm,
    },
    Case {
        branches: Vec<(Shape, Shape)>,
        otherwise: Option<Box<Shape>>,
    },
    Collate {
        input: Box<Shape>,
        collation: String,
    },
    Subquery(Subqueried),
    Lambda {
        body: Box<Shape>,
        arity: usize,
    },
    Variable,
}

#[derive(Clone)]
pub enum Subqueried {
    Scalar(Vec<String>),
    Exists(Vec<String>),
    In(Vec<Shape>, Vec<String>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShapeKind {
    Alias,
    Column,
    Path,
    Expanded,
    Field,
    Element,
    Literal,
    Call,
    Cast,
    Case,
    Collate,
    Subquery,
    Lambda,
    Variable,
}

fn holds_string(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(found) = pending.pop() {
        match found {
            DataType::String(_) | DataType::Char(_) | DataType::Varchar(_) => return true,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(key);
                pending.push(value);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    false
}

fn references_text(bound: &Expr) -> bool {
    let mut pending = vec![bound];
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Field(_)
            | Expr::Element(_)
                if holds_string(&expr.data_type()) =>
            {
                return true;
            }
            Expr::Cast(cast) if holds_string(&cast.input.data_type()) => pending.push(&cast.input),
            Expr::Call(call) => pending.extend(call.arguments.iter()),
            Expr::Case(case) => {
                pending.extend(case.branches.iter().map(|when| &when.value));
                pending.extend(case.otherwise.as_deref());
            }
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Field(_)
            | Expr::Element(_)
            | Expr::Cast(_)
            | Expr::Literal(_)
            | Expr::Lambda(_)
            | Expr::Subquery(_) => {}
        }
    }
    false
}

impl Shape {
    #[must_use]
    pub fn strength(&self, bound: &Expr) -> Strength {
        match self.written_strength() {
            Strength::Implicit if !references_text(bound) => Strength::Default,
            found @ (Strength::Default | Strength::Implicit | Strength::Explicit) => found,
        }
    }

    fn written_strength(&self) -> Strength {
        let mut strongest = Strength::Default;
        let mut pending = vec![self];
        while let Some(shape) = pending.pop() {
            let found = match shape {
                Shape::Collate { .. } => Strength::Explicit,
                Shape::Literal(_) | Shape::Cast { .. } | Shape::Subquery(_) => Strength::Default,
                Shape::Alias(_)
                | Shape::Column(_)
                | Shape::Path(_)
                | Shape::Outer(_)
                | Shape::Expanded(_)
                | Shape::Field { .. }
                | Shape::Element { .. }
                | Shape::Variable => Strength::Implicit,
                Shape::Lambda { body, .. } => {
                    pending.push(body);
                    Strength::Default
                }
                Shape::Call { arguments, .. } => {
                    pending.extend(arguments.iter());
                    Strength::Default
                }
                Shape::Case {
                    branches,
                    otherwise,
                } => {
                    pending.extend(branches.iter().map(|(_, value)| value));
                    pending.extend(otherwise.as_deref());
                    Strength::Default
                }
            };
            strongest = strongest.max(found);
        }
        strongest
    }

    #[must_use]
    pub fn kind(&self) -> ShapeKind {
        match self {
            Shape::Alias(_) => ShapeKind::Alias,
            Shape::Column(_) | Shape::Outer(_) => ShapeKind::Column,
            Shape::Path(_) => ShapeKind::Path,
            Shape::Expanded(_) => ShapeKind::Expanded,
            Shape::Field { .. } => ShapeKind::Field,
            Shape::Element { .. } => ShapeKind::Element,
            Shape::Literal(_) => ShapeKind::Literal,
            Shape::Call { .. } => ShapeKind::Call,
            Shape::Cast { .. } => ShapeKind::Cast,
            Shape::Case { .. } => ShapeKind::Case,
            Shape::Collate { .. } => ShapeKind::Collate,
            Shape::Subquery(_) => ShapeKind::Subquery,
            Shape::Lambda { .. } => ShapeKind::Lambda,
            Shape::Variable => ShapeKind::Variable,
        }
    }
}

impl ShapeKind {
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            ShapeKind::Alias => "an alias",
            ShapeKind::Column => "a column",
            ShapeKind::Path => "a field path",
            ShapeKind::Expanded => "a star",
            ShapeKind::Field => "a field by key",
            ShapeKind::Element => "an element",
            ShapeKind::Literal => "a literal",
            ShapeKind::Call => "a call",
            ShapeKind::Cast => "a cast",
            ShapeKind::Case => "a CASE",
            ShapeKind::Collate => "a COLLATE",
            ShapeKind::Subquery => "a subquery",
            ShapeKind::Lambda => "a lambda",
            ShapeKind::Variable => "a lambda variable",
        }
    }
}
