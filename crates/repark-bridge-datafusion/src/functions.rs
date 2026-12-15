use std::collections::HashMap;
use std::sync::Arc;

use datafusion::catalog::TableFunction;
use datafusion::common::ScalarValue;
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult};
use datafusion::logical_expr::{
    AggregateUDF, Expr, Operator, ScalarUDF, WindowFunctionDefinition, WindowUDF,
};
use repark_function_api::FunctionId;

const FIELD: &str = "get_field";

const ITEM: &str = "array_element";

const MAP: &str = "map";

const LIST: &str = "make_array";

const EXTRACT: &str = "extract";

const LOCATE: &str = "locate";

const OUTER: [(&str, &str); 6] = [
    ("explode", "explode_outer"),
    ("explode_outer", "explode_outer"),
    ("posexplode", "posexplode_outer"),
    ("posexplode_outer", "posexplode_outer"),
    ("inline", "inline_outer"),
    ("inline_outer", "inline_outer"),
];

const WINDOWED: [&str; 3] = ["first_value", "last_value", "nth_value"];

const FLAGGED: [(&str, usize); 3] = [("first", 1), ("last", 1), ("nth_value", 2)];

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

#[derive(Clone, Debug)]
pub(crate) struct Windowed {
    pub(crate) definition: WindowFunctionDefinition,
    pub(crate) flag: Option<usize>,
}

#[derive(Debug, Default)]
pub struct Functions {
    scalar: HashMap<FunctionId, Handle>,
    aggregate: HashMap<FunctionId, Arc<AggregateUDF>>,
    window: HashMap<FunctionId, Arc<WindowUDF>>,
    windowed: HashMap<FunctionId, Windowed>,
    outer: HashMap<FunctionId, Arc<ScalarUDF>>,
    table: HashMap<FunctionId, Arc<TableFunction>>,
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
        let window = handles(state.window_functions());
        let windowed = windowed(state, &aggregate, &window);
        let outer = OUTER
            .iter()
            .filter_map(|(name, answered)| {
                let id = FunctionId::builtin(name).ok()?;
                registered.get(*answered).map(|udf| (id, Arc::clone(udf)))
            })
            .collect();
        Functions {
            scalar,
            aggregate,
            window,
            windowed,
            outer,
            table: handles(state.table_functions()),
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

    pub(crate) fn windowed(&self, id: &FunctionId) -> Option<&Windowed> {
        self.windowed.get(id)
    }

    pub(crate) fn generator(&self, id: &FunctionId) -> Option<Arc<ScalarUDF>> {
        match self.scalar.get(id)? {
            Handle::Scalar(udf) => Some(Arc::clone(udf)),
            Handle::Shape(_) | Handle::Pairs { .. } | Handle::Reversed(_) => None,
        }
    }

    pub(crate) fn outer(&self, id: &FunctionId) -> Option<&Arc<ScalarUDF>> {
        self.outer.get(id)
    }

    pub(crate) fn table(&self, id: &FunctionId) -> Option<&Arc<TableFunction>> {
        self.table.get(id)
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

fn windowed(
    state: &SessionState,
    aggregate: &HashMap<FunctionId, Arc<AggregateUDF>>,
    window: &HashMap<FunctionId, Arc<WindowUDF>>,
) -> HashMap<FunctionId, Windowed> {
    let mut definitions: HashMap<FunctionId, WindowFunctionDefinition> = window
        .iter()
        .map(|(id, udwf)| {
            (
                id.clone(),
                WindowFunctionDefinition::WindowUDF(Arc::clone(udwf)),
            )
        })
        .collect();
    for (id, udaf) in aggregate {
        let definition = if WINDOWED.contains(&udaf.name()) {
            match state.window_functions().get(udaf.name()) {
                Some(udwf) => WindowFunctionDefinition::WindowUDF(Arc::clone(udwf)),
                None => continue,
            }
        } else {
            WindowFunctionDefinition::AggregateUDF(Arc::clone(udaf))
        };
        definitions.insert(id.clone(), definition);
    }
    let flags: HashMap<FunctionId, usize> = FLAGGED
        .iter()
        .filter_map(|(name, at)| FunctionId::builtin(name).ok().map(|id| (id, *at)))
        .collect();
    definitions
        .into_iter()
        .map(|(id, definition)| {
            let flag = flags.get(&id).copied();
            (id, Windowed { definition, flag })
        })
        .collect()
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
