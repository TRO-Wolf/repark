use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_types::{DataType, Scalar};

use crate::id::{Column, ColumnId};
use crate::plan::Plan;

pub struct Reference {
    pub id: ColumnId,
    pub data_type: DataType,
    pub nullable: bool,
}

pub struct OuterReference {
    pub id: ColumnId,
    pub depth: u32,
    pub data_type: DataType,
    pub nullable: bool,
}

pub struct Call {
    pub signature: ResolvedSignature,
    pub arguments: Vec<Expr>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastKind {
    Explicit,
    Try,
    Store,
    Implicit,
}

pub struct Cast {
    pub input: Box<Expr>,
    pub data_type: DataType,
    pub nullable: bool,
    pub kind: CastKind,
    pub mode: Mode,
}

pub struct When {
    pub condition: Expr,
    pub value: Expr,
}

pub struct Case {
    pub branches: Vec<When>,
    pub otherwise: Option<Box<Expr>>,
    pub data_type: DataType,
    pub nullable: bool,
}

pub struct FieldAccess {
    pub input: Box<Expr>,
    pub ordinal: u32,
    pub data_type: DataType,
    pub nullable: bool,
}

pub struct ElementAccess {
    pub input: Box<Expr>,
    pub key: Box<Expr>,
    pub mode: Mode,
    pub data_type: DataType,
    pub nullable: bool,
}

pub struct Lambda {
    pub parameters: Vec<Column>,
    pub body: Box<Expr>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quantifier {
    Any,
    All,
}

pub enum SubqueryKind {
    Scalar,
    Exists,
    In {
        values: Vec<Expr>,
    },
    Quantified {
        value: Box<Expr>,
        comparison: ResolvedSignature,
        quantifier: Quantifier,
    },
}

pub struct Subquery {
    pub kind: SubqueryKind,
    pub plan: Box<Plan>,
    pub correlation: Vec<ColumnId>,
    pub data_type: DataType,
    pub nullable: bool,
}

pub enum Expr {
    Column(Reference),
    Outer(OuterReference),
    Variable(Reference),
    Literal(Scalar),
    Call(Call),
    Cast(Cast),
    Case(Case),
    Field(FieldAccess),
    Element(ElementAccess),
    Lambda(Lambda),
    Subquery(Subquery),
}

pub struct SortKey {
    pub value: Expr,
    pub ascending: bool,
    pub nulls_first: bool,
}

pub struct AggregateCall {
    pub signature: ResolvedSignature,
    pub arguments: Vec<Expr>,
    pub distinct: bool,
    pub filter: Option<Expr>,
    pub order: Vec<SortKey>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameUnit {
    Rows,
    Range,
}

pub enum FrameBound {
    UnboundedPreceding,
    Preceding(Expr),
    CurrentRow,
    Following(Expr),
    UnboundedFollowing,
}

pub struct Frame {
    pub unit: FrameUnit,
    pub start: FrameBound,
    pub end: FrameBound,
}

pub enum WindowFunction {
    Aggregate(Box<AggregateCall>),
    Window(Call),
}

pub struct WindowCall {
    pub function: WindowFunction,
    pub partition: Vec<Expr>,
    pub order: Vec<SortKey>,
    pub frame: Frame,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExprKind {
    Column,
    Outer,
    Variable,
    Literal,
    Call,
    Cast,
    Case,
    Field,
    Element,
    Lambda,
    Subquery,
}

pub(crate) fn output_of(signature: &ResolvedSignature) -> Option<(&DataType, bool)> {
    match signature.output() {
        Output::Value {
            data_type,
            nullable,
        } => Some((data_type, *nullable)),
        Output::Columns(_) => None,
    }
}

impl Expr {
    #[must_use]
    pub fn kind(&self) -> ExprKind {
        match self {
            Expr::Column(_) => ExprKind::Column,
            Expr::Outer(_) => ExprKind::Outer,
            Expr::Variable(_) => ExprKind::Variable,
            Expr::Literal(_) => ExprKind::Literal,
            Expr::Call(_) => ExprKind::Call,
            Expr::Cast(_) => ExprKind::Cast,
            Expr::Case(_) => ExprKind::Case,
            Expr::Field(_) => ExprKind::Field,
            Expr::Element(_) => ExprKind::Element,
            Expr::Lambda(_) => ExprKind::Lambda,
            Expr::Subquery(_) => ExprKind::Subquery,
        }
    }

    #[must_use]
    pub fn data_type(&self) -> DataType {
        let mut current = self;
        loop {
            match current {
                Expr::Column(r) | Expr::Variable(r) => return r.data_type.clone(),
                Expr::Outer(r) => return r.data_type.clone(),
                Expr::Literal(value) => return value.data_type(),
                Expr::Call(call) => {
                    return output_of(&call.signature)
                        .map_or(DataType::Null, |(data_type, _)| data_type.clone());
                }
                Expr::Cast(cast) => return cast.data_type.clone(),
                Expr::Case(case) => return case.data_type.clone(),
                Expr::Field(access) => return access.data_type.clone(),
                Expr::Element(access) => return access.data_type.clone(),
                Expr::Lambda(lambda) => current = &lambda.body,
                Expr::Subquery(subquery) => return subquery.data_type.clone(),
            }
        }
    }

    #[must_use]
    pub fn nullable(&self) -> bool {
        let mut current = self;
        loop {
            match current {
                Expr::Column(r) | Expr::Variable(r) => return r.nullable,
                Expr::Outer(r) => return r.nullable,
                Expr::Literal(value) => return value.is_null(),
                Expr::Call(call) => {
                    return output_of(&call.signature).is_none_or(|(_, nullable)| nullable);
                }
                Expr::Cast(cast) => return cast.nullable,
                Expr::Case(case) => return case.nullable,
                Expr::Field(access) => return access.nullable,
                Expr::Element(access) => return access.nullable,
                Expr::Lambda(lambda) => current = &lambda.body,
                Expr::Subquery(subquery) => return subquery.nullable,
            }
        }
    }

    #[must_use]
    pub fn children(&self) -> Vec<&Expr> {
        match self {
            Expr::Column(_) | Expr::Outer(_) | Expr::Variable(_) | Expr::Literal(_) => Vec::new(),
            Expr::Call(call) => call.arguments.iter().collect(),
            Expr::Cast(cast) => vec![&cast.input],
            Expr::Case(case) => {
                let mut all = Vec::with_capacity(case.branches.len() * 2 + 1);
                for branch in &case.branches {
                    all.push(&branch.condition);
                    all.push(&branch.value);
                }
                if let Some(otherwise) = &case.otherwise {
                    all.push(otherwise);
                }
                all
            }
            Expr::Field(access) => vec![&access.input],
            Expr::Element(access) => vec![&access.input, &access.key],
            Expr::Lambda(lambda) => vec![&lambda.body],
            Expr::Subquery(subquery) => match &subquery.kind {
                SubqueryKind::Scalar | SubqueryKind::Exists => Vec::new(),
                SubqueryKind::In { values } => values.iter().collect(),
                SubqueryKind::Quantified { value, .. } => vec![value],
            },
        }
    }

    #[must_use]
    pub fn subquery_plan(&self) -> Option<&Plan> {
        match self {
            Expr::Subquery(subquery) => Some(&subquery.plan),
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Literal(_)
            | Expr::Call(_)
            | Expr::Cast(_)
            | Expr::Case(_)
            | Expr::Field(_)
            | Expr::Element(_)
            | Expr::Lambda(_) => None,
        }
    }

    #[must_use]
    pub fn function(&self) -> Option<&FunctionId> {
        match self {
            Expr::Call(call) => Some(call.signature.id()),
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Literal(_)
            | Expr::Cast(_)
            | Expr::Case(_)
            | Expr::Field(_)
            | Expr::Element(_)
            | Expr::Lambda(_)
            | Expr::Subquery(_) => None,
        }
    }
}

impl FrameBound {
    #[must_use]
    pub fn offset(&self) -> Option<&Expr> {
        match self {
            FrameBound::Preceding(value) | FrameBound::Following(value) => Some(value),
            FrameBound::UnboundedPreceding
            | FrameBound::CurrentRow
            | FrameBound::UnboundedFollowing => None,
        }
    }
}

impl AggregateCall {
    #[must_use]
    pub fn expressions(&self) -> Vec<&Expr> {
        let mut all: Vec<&Expr> = self.arguments.iter().collect();
        all.extend(self.filter.iter());
        all.extend(self.order.iter().map(|key| &key.value));
        all
    }
}

impl WindowCall {
    #[must_use]
    pub fn expressions(&self) -> Vec<&Expr> {
        let mut all = match &self.function {
            WindowFunction::Aggregate(call) => call.expressions(),
            WindowFunction::Window(call) => call.arguments.iter().collect(),
        };
        all.extend(self.partition.iter());
        all.extend(self.order.iter().map(|key| &key.value));
        all.extend(self.frame.start.offset());
        all.extend(self.frame.end.offset());
        all
    }

    #[must_use]
    pub fn signature(&self) -> &ResolvedSignature {
        match &self.function {
            WindowFunction::Aggregate(call) => &call.signature,
            WindowFunction::Window(call) => &call.signature,
        }
    }
}

repark_error::deep_leaf!(CastKind, Quantifier, FrameUnit, ExprKind);
repark_error::deep_struct!(Reference {
    id,
    data_type,
    nullable
});
repark_error::deep_struct!(OuterReference {
    id,
    depth,
    data_type,
    nullable
});
repark_error::deep_struct!(Call {
    signature,
    arguments
});
repark_error::deep_struct!(Cast {
    input,
    data_type,
    nullable,
    kind,
    mode
});
repark_error::deep_struct!(When { condition, value });
repark_error::deep_struct!(Case {
    branches,
    otherwise,
    data_type,
    nullable
});
repark_error::deep_struct!(FieldAccess {
    input,
    ordinal,
    data_type,
    nullable
});
repark_error::deep_struct!(ElementAccess {
    input,
    key,
    mode,
    data_type,
    nullable
});
repark_error::deep_struct!(Lambda { parameters, body });
repark_error::deep_enum!(SubqueryKind {
    Scalar,
    Exists,
    In { values },
    Quantified {
        value,
        comparison,
        quantifier
    },
});
repark_error::deep_struct!(Subquery {
    kind,
    plan,
    correlation,
    data_type,
    nullable
});
repark_error::deep_enum!(Expr {
    Column(reference),
    Outer(reference),
    Variable(reference),
    Literal(value),
    Call(call),
    Cast(cast),
    Case(case),
    Field(access),
    Element(access),
    Lambda(lambda),
    Subquery(subquery),
});
repark_error::deep_struct!(SortKey {
    value,
    ascending,
    nulls_first
});
repark_error::deep_struct!(AggregateCall {
    signature,
    arguments,
    distinct,
    filter,
    order
});
repark_error::deep_enum!(FrameBound {
    UnboundedPreceding,
    Preceding(value),
    CurrentRow,
    Following(value),
    UnboundedFollowing,
});
repark_error::deep_struct!(Frame { unit, start, end });
repark_error::deep_enum!(WindowFunction {
    Aggregate(call),
    Window(call)
});
repark_error::deep_struct!(WindowCall {
    function,
    partition,
    order,
    frame
});
