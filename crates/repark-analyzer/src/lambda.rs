use repark_error::Error;
use repark_function_api::{
    Argument, Conversion, Declaration, Kind, NamedRule, Output, ResolvedSignature, RuleInput,
    TypeRule, Variable, Written,
};
use repark_plan_logical::{Call, Expr as Bound, Lambda, Reference};
use repark_plan_spec::{Expr, ExprKind, Name, Origin, Visit, Walk};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::call::{argument, plain};
use crate::expr::Typed;
use crate::output::Shape;
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

const WRONG_ARGUMENT: Unsupported =
    Unsupported::CallForm("a higher-order function over an argument it does not take");
const PARAMETER_COUNT: Unsupported =
    Unsupported::CallForm("a lambda with a parameter count its function does not take");
const SAME_NAMES: Unsupported = Unsupported::CallForm("a lambda with two parameters of one name");
const FIELD: Unsupported = Unsupported::CallForm("a field of a lambda variable");
const UNRESOLVED: Unsupported = Unsupported::CallForm("an unresolved name inside a lambda");
const SUBQUERY: Unsupported =
    Unsupported::CallForm("a subquery inside a higher-order function call");
pub(crate) const GROUPED: Unsupported =
    Unsupported::CallForm("a lambda in a grouped query outside an aggregate's argument");
const NO_LAMBDA: Unsupported = Unsupported::CallForm("a higher-order function without a lambda");
const CONVERTED: Unsupported =
    Unsupported::CallForm("a higher-order function whose arguments need a conversion");

fn holds_subquery(expr: &Expr) -> bool {
    let mut found = false;
    expr.walk(&mut |visit| {
        if let Visit::Expr(inner) = visit {
            found = found
                || matches!(
                    inner.kind,
                    ExprKind::ScalarSubquery { .. }
                        | ExprKind::Exists { .. }
                        | ExprKind::InSubquery { .. }
                );
        }
    });
    found
}

pub(crate) fn holds_lambda(args: &[&Expr]) -> bool {
    args.iter()
        .any(|arg| matches!(arg.kind, ExprKind::Lambda { .. }))
}

impl Binder<'_> {
    pub(crate) fn lambda_outside_aggregate(&self, expr: &Expr) -> Option<Origin> {
        let mut lambdas: Vec<&Expr> = Vec::new();
        let mut inside: Vec<&Expr> = Vec::new();
        expr.walk(&mut |visit| {
            let Visit::Expr(found) = visit else {
                return;
            };
            if matches!(found.kind, ExprKind::Lambda { .. }) {
                lambdas.push(found);
            }
            if let ExprKind::Call { name, args, .. } = &found.kind
                && let Some([single]) = name.parts()
                && self.is_aggregate(single, args.len())
            {
                found.walk(&mut |inner| {
                    if let Visit::Expr(held) = inner
                        && matches!(held.kind, ExprKind::Lambda { .. })
                    {
                        inside.push(held);
                    }
                });
            }
        });
        lambdas
            .into_iter()
            .find(|lambda| !inside.iter().any(|held| std::ptr::eq(*held, *lambda)))
            .map(|lambda| lambda.origin.clone())
    }

    pub(crate) fn takes_lambdas(&self, name: &str, count: usize) -> bool {
        self.inputs
            .functions
            .resolve(name, &vec![Written::Positional; count])
            .is_ok_and(|resolved| {
                matches!(
                    resolved.declaration.rule(),
                    TypeRule::Function(NamedRule {
                        variables: Some(_),
                        ..
                    })
                ) && matches!(resolved.declaration.kind(), Kind::Scalar)
            })
    }

    fn not_scalar(&self, name: &str, count: usize) -> bool {
        crate::group::grouping::which(name).is_some()
            || self
                .inputs
                .functions
                .resolve(name, &vec![Written::Positional; count])
                .is_ok_and(|resolved| !matches!(resolved.declaration.kind(), Kind::Scalar))
    }

    fn inside(&self, body: &Expr) -> Option<&'static str> {
        let mut found = None;
        body.walk(&mut |visit| {
            let Visit::Expr(expr) = visit else {
                return;
            };
            if found.is_some() {
                return;
            }
            found = match &expr.kind {
                ExprKind::Window { .. } => Some("a window function inside a lambda"),
                ExprKind::ScalarSubquery { .. }
                | ExprKind::Exists { .. }
                | ExprKind::InSubquery { .. } => Some("a subquery inside a lambda"),
                ExprKind::Call { name, args, .. } => match name.parts() {
                    Some([single]) if self.not_scalar(single, args.len()) => {
                        Some("an aggregate, window or generator call inside a lambda")
                    }
                    Some(_) | None => None,
                },
                ExprKind::Column { .. }
                | ExprKind::Regex { .. }
                | ExprKind::Star { .. }
                | ExprKind::Literal { .. }
                | ExprKind::Parameter { .. }
                | ExprKind::Unary { .. }
                | ExprKind::Binary { .. }
                | ExprKind::InList { .. }
                | ExprKind::Like { .. }
                | ExprKind::LikeMulti { .. }
                | ExprKind::Cast { .. }
                | ExprKind::NamedArgument { .. }
                | ExprKind::Alias { .. }
                | ExprKind::Case { .. }
                | ExprKind::Lambda { .. }
                | ExprKind::LambdaVariable { .. }
                | ExprKind::Extract { .. }
                | ExprKind::UpdateField { .. }
                | ExprKind::GroupingSet { .. }
                | ExprKind::TableArgument { .. }
                | ExprKind::Collate { .. }
                | ExprKind::SemiStructured { .. }
                | ExprKind::InlineFunction { .. }
                | ExprKind::PipeExpression { .. }
                | ExprKind::PipeOrdinal { .. } => None,
            };
        });
        found
    }

    pub(crate) fn lambda_call(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        if !self.takes_lambdas(name, args.len()) {
            return Err(self.refuse(&Unsupported::Lambda, origin));
        }
        if !holds_lambda(args) {
            return Err(self.refuse(&NO_LAMBDA, origin));
        }
        let declaration = self.declared(origin, name, args.len())?;
        if args
            .iter()
            .any(|arg| !matches!(arg.kind, ExprKind::Lambda { .. }) && holds_subquery(arg))
        {
            return Err(self.refuse(&SUBQUERY, origin));
        }
        let mut given = Vec::with_capacity(args.len());
        let mut described = Vec::with_capacity(args.len());
        for arg in args {
            if let ExprKind::Lambda { params, .. } = &arg.kind {
                described.push(Argument::lambda(params.len(), DataType::Null, true));
                given.push(None);
            } else {
                let typed = self.expr(arg, stack)?;
                described.push(argument(&typed.expr));
                given.push(Some(typed));
            }
        }
        let mode = declaration.mode_for(&self.mode);
        for (index, arg) in args.iter().enumerate() {
            let ExprKind::Lambda { params, body } = &arg.kind else {
                continue;
            };
            let input = RuleInput {
                arguments: &described,
                mode: &mode,
                coercion: self.coercion(),
            };
            let Ok(variables) = declaration.rule().variables(&input, index) else {
                return Err(self.refuse(&WRONG_ARGUMENT, origin));
            };
            let typed = self.lambda(&arg.origin, params, body, &variables, stack)?;
            described[index] = argument(&typed.expr);
            given[index] = Some(typed);
        }
        self.lambda_typed(origin, declaration, given.into_iter().flatten().collect())
    }

    fn lambda(
        &mut self,
        origin: &Origin,
        params: &[String],
        body: &Expr,
        variables: &[Variable],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        if params.len() != variables.len() {
            return Err(self.refuse(&PARAMETER_COUNT, origin));
        }
        let identifiers = self.inputs.dialect.identifiers();
        for (at, param) in params.iter().enumerate() {
            if params[..at]
                .iter()
                .any(|seen| identifiers.same(seen, param, self.case_sensitive))
            {
                return Err(self.refuse(&SAME_NAMES, origin));
            }
        }
        if let Some(what) = self.inside(body) {
            return Err(self.refuse(&Unsupported::CallForm(what), origin));
        }
        let parameters: Vec<_> = params
            .iter()
            .zip(variables)
            .map(|(param, variable)| {
                self.ids
                    .column(param, variable.data_type.clone(), variable.nullable)
            })
            .collect();
        let before = self.lambdas.len();
        self.lambdas.extend(parameters.iter().cloned());
        let bound = self.expr(body, stack);
        self.lambdas.truncate(before);
        let bound = bound?;
        Ok(Typed {
            shape: Shape::Lambda {
                body: Box::new(bound.shape),
                arity: parameters.len(),
            },
            expr: Bound::Lambda(Lambda {
                parameters,
                body: Box::new(bound.expr),
            }),
        })
    }

    pub(crate) fn lambda_variable(
        &mut self,
        origin: &Origin,
        parts: &[String],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let identifiers = self.inputs.dialect.identifiers();
        let found = parts.first().and_then(|first| {
            self.lambdas
                .iter()
                .rev()
                .find(|variable| identifiers.same(&variable.label, first, self.case_sensitive))
        });
        match found {
            Some(variable) if parts.len() == 1 => Ok(Typed {
                expr: Bound::Variable(Reference {
                    id: variable.id,
                    data_type: variable.data_type.clone(),
                    nullable: variable.nullable,
                }),
                shape: Shape::Variable,
            }),
            Some(_) => Err(self.refuse(&FIELD, origin)),
            None => self
                .column(origin, &Name::Parts(parts.to_vec()), stack)
                .map_err(|error| {
                    if error.condition().name().starts_with("UNRESOLVED_COLUMN") {
                        self.refuse(&UNRESOLVED, origin)
                    } else {
                        error
                    }
                }),
        }
    }

    fn lambda_typed(
        &mut self,
        origin: &Origin,
        declaration: &Declaration,
        given: Vec<Typed>,
    ) -> Result<Typed, Error> {
        let mut arguments = Vec::with_capacity(given.len());
        let mut shapes = Vec::with_capacity(given.len());
        for typed in given {
            arguments.push(typed.expr);
            shapes.push(typed.shape);
        }
        let described: Vec<Argument> = arguments.iter().map(argument).collect();
        let mode = declaration.mode_for(&self.mode);
        let input = RuleInput {
            arguments: &described,
            mode: &mode,
            coercion: self.coercion(),
        };
        let texts: Vec<Option<String>> = shapes.iter().map(|shape| self.sql_of(shape)).collect();
        let types: Vec<DataType> = arguments
            .iter()
            .map(|argument| plain(&argument.data_type()))
            .collect();
        let shape = Shape::Call {
            function: declaration.id().clone(),
            arguments: shapes,
            spelled: self
                .types()
                .spelled(declaration.id(), &types, &self.cast_mode()),
        };
        let bound = match declaration.rule().resolve(&input) {
            Ok(bound) => bound,
            Err(refusal) => return Err(self.refused(declaration, &shape, texts, refusal, origin)),
        };
        if bound.conversions.len() != arguments.len()
            || bound
                .conversions
                .iter()
                .any(|conversion| !matches!(conversion, Conversion::Keep))
        {
            return Err(self.refuse(&CONVERTED, origin));
        }
        let can_fail = self
            .types()
            .fails(declaration.id(), &types, &self.cast_mode())
            .unwrap_or_else(|| declaration.properties().failure.for_mode(mode.ansi()));
        let output = match bound.output {
            Output::Value {
                data_type,
                nullable,
            } => Output::Value {
                data_type: plain(&data_type),
                nullable,
            },
            Output::Columns(columns) => Output::Columns(columns),
        };
        let signature =
            ResolvedSignature::new(declaration.id().clone(), types, output, mode, can_fail)
                .map_err(|error| self.place(error, origin))?;
        Ok(Typed {
            shape,
            expr: Bound::Call(Call {
                signature,
                arguments,
            }),
        })
    }
}
