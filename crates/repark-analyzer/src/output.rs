use repark_function_api::FunctionId;
use repark_types::{DataType, Scalar};

use crate::rules::{CastForm, Strength};

#[derive(Clone)]
pub enum Shape {
    Alias(String),
    Column(String),
    Path(Vec<String>),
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
}

impl Shape {
    #[must_use]
    pub fn strength(&self) -> Strength {
        match self {
            Shape::Collate { .. } => Strength::Explicit,
            Shape::Literal(_) | Shape::Cast { .. } => Strength::Default,
            Shape::Alias(_)
            | Shape::Column(_)
            | Shape::Path(_)
            | Shape::Expanded(_)
            | Shape::Field { .. }
            | Shape::Element { .. } => Strength::Implicit,
            Shape::Call { arguments, .. } => arguments
                .iter()
                .map(Shape::strength)
                .max()
                .unwrap_or(Strength::Default),
            Shape::Case {
                branches,
                otherwise,
            } => branches
                .iter()
                .map(|(_, value)| value)
                .chain(otherwise.as_deref())
                .map(Shape::strength)
                .max()
                .unwrap_or(Strength::Default),
        }
    }

    #[must_use]
    pub fn kind(&self) -> ShapeKind {
        match self {
            Shape::Alias(_) => ShapeKind::Alias,
            Shape::Column(_) => ShapeKind::Column,
            Shape::Path(_) => ShapeKind::Path,
            Shape::Expanded(_) => ShapeKind::Expanded,
            Shape::Field { .. } => ShapeKind::Field,
            Shape::Element { .. } => ShapeKind::Element,
            Shape::Literal(_) => ShapeKind::Literal,
            Shape::Call { .. } => ShapeKind::Call,
            Shape::Cast { .. } => ShapeKind::Cast,
            Shape::Case { .. } => ShapeKind::Case,
            Shape::Collate { .. } => ShapeKind::Collate,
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
        }
    }
}
