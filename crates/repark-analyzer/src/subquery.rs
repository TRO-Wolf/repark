use std::rc::Rc;

use repark_error::Error;
use repark_plan_logical::{
    AggregateDef, Expr as Bound, Plan, Project, ProjectItem, Reference, Subquery, SubqueryKind,
    WindowDef,
};
use repark_plan_spec::{Cte, Expr, ExprKind, Origin, Relation, WindowSpec};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::lookup::{Found, Lookup};
use crate::output::{Shape, Subqueried};
use crate::relation::Output;
use crate::rules::{Misplaced, SubqueryForm, SubqueryPlace, SubqueryRefusal, WindowPlace};
use crate::scope::ScopeStack;
use crate::sort::Fallback;
use crate::unsupported::Unsupported;

struct Enclosing {
    aliases: Vec<String>,
    fallbacks: Option<Vec<Fallback>>,
    collected: Option<Vec<AggregateDef>>,
    misplaced: Option<Misplaced>,
    group_aliases: Option<Vec<(String, Expr)>>,
    aggregate_input: Option<ScopeStack>,
    windows: Option<Vec<WindowDef>>,
    window_place: Option<WindowPlace>,
    named_windows: Vec<(String, WindowSpec)>,
}

impl Binder<'_> {
    pub(crate) fn subquery(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        let origin = &expr.origin;
        if let ExprKind::ScalarSubquery { query } = &expr.kind {
            return self.scalar(origin, query, stack);
        }
        if let ExprKind::InSubquery { values, query } = &expr.kind {
            self.placed(SubqueryForm::In, origin, stack)?;
            return self.in_subquery(origin, values, query, stack);
        }
        let ExprKind::Exists { query } = &expr.kind else {
            return Err(self.place(Error::internal("a subquery was expected"), origin));
        };
        self.placed(SubqueryForm::Exists, origin, stack)?;
        let output = self.inner(query, stack)?;
        Ok(Typed {
            expr: Bound::Subquery(Subquery {
                kind: SubqueryKind::Exists,
                plan: Box::new(output.plan),
                correlation: Vec::new(),
                data_type: DataType::Boolean,
                nullable: false,
            }),
            shape: Shape::Subquery(Subqueried::Exists),
        })
    }

    fn subquery_place(&self, stack: &ScopeStack) -> SubqueryPlace {
        if stack.is_empty() {
            return SubqueryPlace::Values;
        }
        match (self.misplaced.as_ref(), self.window_place.as_ref()) {
            (_, Some(WindowPlace::Window)) => SubqueryPlace::Window,
            (Some(Misplaced::Nested), _) => SubqueryPlace::Aggregate,
            (Some(Misplaced::Grouping), _) => SubqueryPlace::Grouping,
            (_, Some(WindowPlace::Having)) => SubqueryPlace::Having,
            (_, Some(WindowPlace::Join)) => SubqueryPlace::Join,
            (Some(Misplaced::Where), _) => SubqueryPlace::Where,
            (_, _) if self.fallbacks.is_some() => SubqueryPlace::Order,
            (_, _) => SubqueryPlace::Select,
        }
    }

    fn placed(&self, form: SubqueryForm, origin: &Origin, stack: &ScopeStack) -> Result<(), Error> {
        let rules = self.inputs.dialect.subqueries();
        let place = self.subquery_place(stack);
        if rules.allowed(form, place) {
            return Ok(());
        }
        Err(self.place(
            rules.refuse(&SubqueryRefusal::Placed { form, place }),
            origin,
        ))
    }

    fn scalar(
        &mut self,
        origin: &Origin,
        query: &Relation,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        self.placed(SubqueryForm::Scalar, origin, stack)?;
        let output = self.inner(query, stack)?;
        let [column] = output.columns.as_slice() else {
            let rules = self.inputs.dialect.subqueries();
            let refusal = SubqueryRefusal::Columns {
                count: output.columns.len(),
            };
            return Err(self.place(rules.refuse(&refusal), origin));
        };
        let data_type = column.data_type.clone();
        Ok(Typed {
            expr: Bound::Subquery(Subquery {
                kind: SubqueryKind::Scalar,
                plan: Box::new(output.plan),
                correlation: Vec::new(),
                data_type,
                nullable: true,
            }),
            shape: Shape::Subquery(Subqueried::Scalar),
        })
    }

    fn in_subquery(
        &mut self,
        origin: &Origin,
        values: &[Expr],
        query: &Relation,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let mut given = Vec::with_capacity(values.len());
        for value in values {
            given.push(self.expr(value, stack)?);
        }
        let output = self.inner(query, stack)?;
        if given.len() != output.columns.len() {
            let rules = self.inputs.dialect.subqueries();
            let refusal = SubqueryRefusal::Arity {
                values: given.len(),
                columns: output.columns.len(),
            };
            return Err(self.place(rules.refuse(&refusal), origin));
        }
        let resolved = given.iter().zip(&output.columns).all(|(value, column)| {
            let own = value.expr.data_type();
            own.equals_structurally(&column.data_type, true)
                && own.equals_ignore_compatible_nullability(&column.data_type)
        });
        let mut shapes = Vec::with_capacity(given.len());
        let mut converted = Vec::with_capacity(given.len());
        let mut items = Vec::with_capacity(given.len());
        for (value, column) in given.into_iter().zip(&output.columns) {
            let reference = Reference {
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
            };
            let inner = Typed {
                expr: Bound::Column(reference.clone()),
                shape: Shape::Column(column.name.clone()),
            };
            shapes.push(value.shape.clone());
            let kept = value.expr.clone();
            let (left, right) = self.compared(origin, value, inner)?;
            let same = |bound: &Bound, own: &DataType| resolved || bound.data_type() == *own;
            converted.push(if same(&left, &kept.data_type()) {
                kept
            } else {
                left
            });
            if same(&right, &column.data_type) {
                items.push(ProjectItem::Keep(reference));
            } else {
                let defined = self
                    .ids
                    .column(&column.name, right.data_type(), right.nullable());
                items.push(defined.define(right));
            }
        }
        let fits = converted.iter().zip(&items).all(|(value, item)| {
            let column = match item {
                ProjectItem::Keep(reference) => &reference.data_type,
                ProjectItem::Define(definition) => &definition.column.data_type,
            };
            value
                .data_type()
                .equals_ignore_compatible_nullability(column)
        });
        if !fits {
            return Err(self.refuse(
                &Unsupported::Conversion("an IN subquery whose field names differ".to_string()),
                origin,
            ));
        }
        let floor = converted.iter().any(Bound::nullable)
            || items.iter().any(|item| match item {
                ProjectItem::Keep(reference) => reference.nullable,
                ProjectItem::Define(definition) => definition.column.nullable,
            });
        let plan = if items
            .iter()
            .any(|item| matches!(item, ProjectItem::Define(_)))
        {
            Plan::Project(Project {
                input: Box::new(output.plan),
                items,
            })
        } else {
            output.plan
        };
        Ok(Typed {
            expr: Bound::Subquery(Subquery {
                kind: SubqueryKind::In { values: converted },
                plan: Box::new(plan),
                correlation: Vec::new(),
                data_type: DataType::Boolean,
                nullable: floor,
            }),
            shape: Shape::Subquery(Subqueried::In(shapes)),
        })
    }

    fn compared(
        &mut self,
        origin: &Origin,
        value: Typed,
        column: Typed,
    ) -> Result<(Bound, Bound), Error> {
        let types = [value.expr.data_type(), column.expr.data_type()];
        let mismatch = |binder: &Self| {
            let rules = binder.inputs.dialect.subqueries();
            binder.place(
                rules.refuse(&SubqueryRefusal::Types {
                    left: &types[0],
                    right: &types[1],
                }),
                origin,
            )
        };
        let Some(name) = self.inputs.dialect.operators().in_list() else {
            return Err(self.refuse(&Unsupported::Expression("IN"), origin));
        };
        let declaration = self.declared(origin, name, 2)?;
        let resolved = match self.call_typed(origin, declaration, vec![value, column]) {
            Ok(found) => found,
            Err(error) if error.condition() == repark_error::Condition::ReparkNotSupportedYet => {
                return Err(error);
            }
            Err(_) => return Err(mismatch(self)),
        };
        let Bound::Call(call) = resolved.expr else {
            return Err(self.refuse(
                &Unsupported::Conversion("an IN subquery".to_string()),
                origin,
            ));
        };
        let mut arguments = call.arguments.into_iter();
        match (arguments.next(), arguments.next(), arguments.next()) {
            (Some(left), Some(right), None) => Ok((left, right)),
            (_, _, _) => Err(mismatch(self)),
        }
    }

    fn inner(&mut self, query: &Relation, stack: &ScopeStack) -> Result<Output, Error> {
        let visible = self.visible.clone();
        let ctes: Vec<&Cte> = visible.iter().map(Rc::as_ref).collect();
        let enclosing = self.enclosing();
        let held = self.having_aliases.len();
        if enclosing.window_place == Some(WindowPlace::Having) {
            self.having_aliases
                .extend(enclosing.aliases.iter().cloned());
        }
        self.outer.push(stack.clone());
        let output = self.query(query, &ctes);
        self.outer.pop();
        self.having_aliases.truncate(held);
        self.restore(enclosing);
        output
    }

    fn enclosing(&mut self) -> Enclosing {
        Enclosing {
            aliases: std::mem::take(&mut self.aliases),
            fallbacks: self.fallbacks.take(),
            collected: self.collected.take(),
            misplaced: self.misplaced.take(),
            group_aliases: self.group_aliases.take(),
            aggregate_input: self.aggregate_input.take(),
            windows: self.windows.take(),
            window_place: self.window_place.take(),
            named_windows: std::mem::take(&mut self.named_windows),
        }
    }

    fn restore(&mut self, enclosing: Enclosing) {
        self.aliases = enclosing.aliases;
        self.fallbacks = enclosing.fallbacks;
        self.collected = enclosing.collected;
        self.misplaced = enclosing.misplaced;
        self.group_aliases = enclosing.group_aliases;
        self.aggregate_input = enclosing.aggregate_input;
        self.windows = enclosing.windows;
        self.window_place = enclosing.window_place;
        self.named_windows = enclosing.named_windows;
    }

    pub(crate) fn outer_holds(&self, parts: &[String]) -> bool {
        let lookup = Lookup {
            soft: false,
            ..self.lookup()
        };
        let aliased = parts.first().is_some_and(|first| {
            self.having_aliases
                .iter()
                .any(|alias| lookup.same(first, alias))
        });
        aliased
            || self.outer.iter().rev().any(|stack| {
                matches!(
                    lookup.find(stack, parts, |_| Ok(())),
                    Ok(Found::Bound(()) | Found::Ambiguous(_))
                )
            })
    }
}
