use std::cell::Cell;

use repark_error::Error;
use repark_function_api::{
    Argument, Coercion, CommonKind, Converted, Expect, Kind, Mode, Site, Slot, Written,
};
use repark_plan_logical::{Call, Expr as Bound};
use repark_plan_spec::{CallScope, Expr, ExprKind, NullTreatment, Origin};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

#[derive(Default)]
struct Probe {
    asked: Cell<bool>,
}

impl Coercion for Probe {
    fn implicit(
        &self,
        _from: &DataType,
        _to: &Expect,
        _site: Site,
        _mode: &Mode,
    ) -> Option<Converted> {
        self.asked.set(true);
        None
    }

    fn common(&self, types: &[DataType], _kind: CommonKind, _mode: &Mode) -> Option<DataType> {
        match types.split_first() {
            Some((first, rest)) if rest.iter().all(|other| other == first) => Some(first.clone()),
            Some(_) | None => {
                self.asked.set(true);
                None
            }
        }
    }

    fn may_be_null(&self, _from: &DataType, _to: &DataType, _mode: &Mode) -> bool {
        self.asked.set(true);
        false
    }
}

fn argument(expr: &Bound) -> Argument {
    if let Bound::Literal(value) = expr {
        return Argument::constant(value.clone());
    }
    Argument::column(expr.data_type(), expr.nullable())
}

impl Binder<'_> {
    pub(crate) fn written_call(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        let ExprKind::Call {
            name,
            args,
            distinct,
            filter,
            nulls,
            within_group,
            scope,
        } = &expr.kind
        else {
            return Err(Error::internal("a call was expected"));
        };
        let form = if *distinct {
            Some("DISTINCT")
        } else if filter.is_some() {
            Some("FILTER")
        } else if !matches!(nulls, NullTreatment::Unspecified) {
            Some("IGNORE or RESPECT NULLS")
        } else if !within_group.is_empty() {
            Some("WITHIN GROUP")
        } else if matches!(scope, CallScope::Internal) {
            Some("an internal function")
        } else {
            None
        };
        if let Some(form) = form {
            return Err(self.refuse(&Unsupported::CallForm(form), &expr.origin));
        }
        let Some([single]) = name.parts() else {
            return Err(self.refuse(&Unsupported::CallForm("a qualified name"), &expr.origin));
        };
        let arguments: Vec<&Expr> = args.iter().collect();
        self.call(&expr.origin, single, &arguments, stack)
    }

    pub(crate) fn call(
        &mut self,
        origin: &Origin,
        name: &str,
        args: &[&Expr],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let functions = self.inputs.functions;
        let positional = vec![Written::Positional; args.len()];
        let Ok(resolved) = functions.resolve(name, &positional) else {
            return Err(self.refuse(&Unsupported::UnknownFunction(name.to_string()), origin));
        };
        if !matches!(resolved.declaration.kind(), Kind::Scalar) {
            return Err(self.refuse(&Unsupported::FunctionKind(name.to_string()), origin));
        }
        if resolved
            .slots
            .iter()
            .any(|slot| matches!(slot, Slot::Default(_)))
        {
            return Err(self.refuse(&Unsupported::CallForm("default arguments"), origin));
        }
        let mut bound = Vec::with_capacity(args.len());
        let mut shapes = Vec::with_capacity(args.len());
        let mut described = Vec::with_capacity(args.len());
        for arg in args {
            let typed = self.expr(arg, stack)?;
            described.push(argument(&typed.expr));
            shapes.push(typed.shape);
            bound.push(typed.expr);
        }
        let probe = Probe::default();
        let signature = resolved.declaration.bind(&described, &self.mode, &probe);
        if probe.asked.get() {
            return Err(self.refuse(
                &Unsupported::Conversion(format!("the function {name}")),
                origin,
            ));
        }
        let Ok(signature) = signature else {
            return Err(self.refuse(
                &Unsupported::CallForm("arguments the function refuses"),
                origin,
            ));
        };
        Ok(Typed {
            shape: Shape::Call {
                function: signature.id().clone(),
                arguments: shapes,
            },
            expr: Bound::Call(Call {
                signature,
                arguments: bound,
            }),
        })
    }
}
