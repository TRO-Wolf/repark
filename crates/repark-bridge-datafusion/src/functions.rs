use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult};
use datafusion::logical_expr::{AggregateUDF, Expr, Operator, ScalarUDF, WindowUDF};
use repark_function_api::FunctionId;

const FIELD: &str = "get_field";

const ITEM: &str = "array_element";

const MAP: &str = "map";

const LIST: &str = "make_array";

const EXTRACT: &str = "extract";

const LOCATE: &str = "locate";

const SPELLED: [(&str, &str); 4] = [
    ("variance", "var_samp"),
    ("first", "first_value"),
    ("last", "last_value"),
    ("listagg", "string_agg"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shape {
    Binary(Operator),
    Not,
    Negative,
    Positive,
    IsNull,
    IsNotNull,
    In,
    Like { case_insensitive: bool },
}

const SHAPES: [(&str, Shape); 23] = [
    ("=", Shape::Binary(Operator::Eq)),
    ("<=>", Shape::Binary(Operator::IsNotDistinctFrom)),
    ("<", Shape::Binary(Operator::Lt)),
    ("<=", Shape::Binary(Operator::LtEq)),
    (">", Shape::Binary(Operator::Gt)),
    (">=", Shape::Binary(Operator::GtEq)),
    ("+", Shape::Binary(Operator::Plus)),
    ("-", Shape::Binary(Operator::Minus)),
    ("*", Shape::Binary(Operator::Multiply)),
    ("/", Shape::Binary(Operator::Divide)),
    ("%", Shape::Binary(Operator::Modulo)),
    ("and", Shape::Binary(Operator::And)),
    ("or", Shape::Binary(Operator::Or)),
    ("&", Shape::Binary(Operator::BitwiseAnd)),
    ("|", Shape::Binary(Operator::BitwiseOr)),
    ("^", Shape::Binary(Operator::BitwiseXor)),
    ("not", Shape::Not),
    ("negative", Shape::Negative),
    ("positive", Shape::Positive),
    ("isnull", Shape::IsNull),
    ("isnotnull", Shape::IsNotNull),
    ("in", Shape::In),
    (
        "like",
        Shape::Like {
            case_insensitive: false,
        },
    ),
];

const CASE_INSENSITIVE_LIKE: &str = "ilike";

#[derive(Clone, Debug)]
pub(crate) enum Handle {
    Shape(Shape),
    Scalar(Arc<ScalarUDF>),
    Pairs {
        map: Arc<ScalarUDF>,
        list: Arc<ScalarUDF>,
    },
    Reversed(Arc<ScalarUDF>),
}

#[derive(Debug, Default)]
pub struct Functions {
    scalar: HashMap<FunctionId, Handle>,
    aggregate: HashMap<FunctionId, Arc<AggregateUDF>>,
    window: HashMap<FunctionId, Arc<WindowUDF>>,
    field: Option<Arc<ScalarUDF>>,
    item: Option<Arc<ScalarUDF>>,
}

impl Functions {
    #[must_use]
    pub fn of(state: &SessionState) -> Functions {
        let mut scalar: HashMap<FunctionId, Handle> = state
            .scalar_functions()
            .iter()
            .filter_map(|(name, udf)| {
                FunctionId::builtin(name)
                    .ok()
                    .map(|id| (id, Handle::Scalar(Arc::clone(udf))))
            })
            .collect();
        let likes = [(
            CASE_INSENSITIVE_LIKE,
            Shape::Like {
                case_insensitive: true,
            },
        )];
        for (name, shape) in SHAPES.iter().chain(likes.iter()) {
            if let Ok(id) = FunctionId::builtin(name) {
                scalar.insert(id, Handle::Shape(*shape));
            }
        }
        let registered = state.scalar_functions();
        if let (Ok(id), Some(map), Some(list)) = (
            FunctionId::builtin(MAP),
            registered.get(MAP),
            registered.get(LIST),
        ) {
            scalar.insert(
                id,
                Handle::Pairs {
                    map: Arc::clone(map),
                    list: Arc::clone(list),
                },
            );
        }
        let planners = state.expr_planners();
        if let (Ok(id), Some(udf)) = (
            FunctionId::builtin(EXTRACT),
            planned(planners, |planner, arguments| {
                planner.plan_extract(arguments)
            }),
        ) {
            scalar.insert(id, Handle::Scalar(udf));
        }
        if let (Ok(id), Some(udf)) = (
            FunctionId::builtin(LOCATE),
            planned(planners, |planner, arguments| {
                planner.plan_position(arguments)
            }),
        ) {
            scalar.insert(id, Handle::Reversed(udf));
        }
        let mut aggregate = handles(state.aggregate_functions());
        for (name, spelled) in SPELLED {
            if let (Ok(id), Some(udaf)) = (
                FunctionId::builtin(name),
                state.aggregate_functions().get(spelled),
            ) {
                aggregate.insert(id, Arc::clone(udaf));
            }
        }
        Functions {
            scalar,
            aggregate,
            window: handles(state.window_functions()),
            field: registered.get(FIELD).cloned(),
            item: registered.get(ITEM).cloned(),
        }
    }

    pub(crate) fn scalar(&self, id: &FunctionId) -> Option<&Handle> {
        self.scalar.get(id)
    }

    pub(crate) fn aggregate(&self, id: &FunctionId) -> Option<&Arc<AggregateUDF>> {
        self.aggregate.get(id)
    }

    pub(crate) fn field(&self) -> Option<&Arc<ScalarUDF>> {
        self.field.as_ref()
    }

    pub(crate) fn item(&self) -> Option<&Arc<ScalarUDF>> {
        self.item.as_ref()
    }

    #[must_use]
    pub fn counts(&self) -> (usize, usize, usize) {
        (self.scalar.len(), self.aggregate.len(), self.window.len())
    }

    #[must_use]
    pub fn window(&self, id: &FunctionId) -> Option<&Arc<WindowUDF>> {
        self.window.get(id)
    }
}

type Plan = fn(&dyn ExprPlanner, Vec<Expr>) -> datafusion::common::Result<PlannerResult<Vec<Expr>>>;

fn planned(planners: &[Arc<dyn ExprPlanner>], plan: Plan) -> Option<Arc<ScalarUDF>> {
    let mut arguments = vec![
        Expr::Literal(ScalarValue::Utf8(None), None),
        Expr::Literal(ScalarValue::Utf8(None), None),
    ];
    for planner in planners {
        match plan(planner.as_ref(), arguments).ok()? {
            PlannerResult::Planned(Expr::ScalarFunction(call)) => return Some(call.func),
            PlannerResult::Planned(_) => return None,
            PlannerResult::Original(back) => arguments = back,
        }
    }
    None
}

fn handles<T>(registered: &HashMap<String, Arc<T>>) -> HashMap<FunctionId, Arc<T>> {
    registered
        .iter()
        .filter_map(|(name, handle)| {
            FunctionId::builtin(name)
                .ok()
                .map(|id| (id, Arc::clone(handle)))
        })
        .collect()
}
