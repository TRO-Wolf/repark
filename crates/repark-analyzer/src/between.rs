use repark_error::Error;
use repark_function_api::{Determinism, FunctionId};
use repark_plan_spec::{Expr, ExprKind, Origin, Visit, Walk};

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::rules::Between;
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

impl Binder<'_> {
    pub(crate) fn between(
        &mut self,
        origin: &Origin,
        form: Between,
        args: &[&Expr],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let [value, lower, upper] = args else {
            return Err(Error::internal("BETWEEN takes three arguments"));
        };
        if self.varies(value) {
            return Err(self.refuse(
                &Unsupported::Expression("BETWEEN over a value that changes from row to row"),
                origin,
            ));
        }
        let shared = Shape::Call {
            function: FunctionId::builtin(form.shared)?,
            arguments: Vec::new(),
            spelled: None,
        };
        let first = self.expr(value, stack)?;
        let low = self.expr(lower, stack)?;
        let high = self.expr(upper, stack)?;
        let again = self.expr(value, stack)?;
        let arguments = vec![first.shape, low.shape.clone(), high.shape.clone()];
        let at_least = self.declared(origin, form.lower, 2)?;
        let from_below = self.call_typed(
            origin,
            at_least,
            vec![
                Typed {
                    expr: first.expr,
                    shape: shared.clone(),
                },
                low,
            ],
            None,
        )?;
        let at_most = self.declared(origin, form.upper, 2)?;
        let from_above = self.call_typed(
            origin,
            at_most,
            vec![
                Typed {
                    expr: again.expr,
                    shape: shared,
                },
                high,
            ],
            None,
        )?;
        let both = self.declared(origin, form.both, 2)?;
        let joined = self.call_typed(origin, both, vec![from_below, from_above], None)?;
        Ok(Typed {
            expr: joined.expr,
            shape: Shape::Call {
                function: FunctionId::builtin(form.name)?,
                arguments,
                spelled: None,
            },
        })
    }

    fn varies(&self, value: &Expr) -> bool {
        let functions = self.inputs.functions;
        let mut varies = false;
        value.walk(&mut |visit| match visit {
            Visit::Expr(expr) => {
                if let ExprKind::Call { name, .. } = &expr.kind {
                    let per_row = match name.parts() {
                        Some([single]) => functions
                            .candidates(&single.to_lowercase())
                            .first()
                            .is_none_or(|declaration| {
                                matches!(declaration.properties().determinism, Determinism::PerRow)
                            }),
                        Some(_) | None => true,
                    };
                    varies |= per_row;
                }
            }
            Visit::Relation(_) => varies = true,
            Visit::Statement(_)
            | Visit::SortItem(_)
            | Visit::Assignment(_)
            | Visit::MergeClause(_)
            | Visit::ColumnDef(_)
            | Visit::Cte(_)
            | Visit::NamedWindow(_) => {}
        });
        varies
    }
}
