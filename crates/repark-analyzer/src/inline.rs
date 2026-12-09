use repark_error::Error;
use repark_function_api::Determinism;
use repark_plan_logical::{Expr as Bound, Limit, Plan, Values};
use repark_plan_spec::{Cte, Expr, Origin, Relation};
use repark_types::{DataType, Scalar};

use crate::analyze::Binder;
use crate::derived::entry_of;
use crate::output::Shape;
use crate::relation::{From, Output, OutputItem, stack_of};
use crate::rules::{LimitClause, LimitValue, Naming, RelationKind as Named};
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

enum Constancy {
    Constant,
    Undeclared(String),
    Varies,
}

fn literal_value(expr: &Bound) -> Option<Scalar> {
    match expr {
        Bound::Literal(value) => Some(value.clone()),
        Bound::Cast(cast) => match cast.input.as_ref() {
            Bound::Literal(Scalar::Null(_)) => Some(Scalar::Null(cast.data_type.clone())),
            Bound::Literal(_)
            | Bound::Column(_)
            | Bound::Outer(_)
            | Bound::Variable(_)
            | Bound::Call(_)
            | Bound::Cast(_)
            | Bound::Case(_)
            | Bound::Field(_)
            | Bound::Element(_)
            | Bound::Lambda(_)
            | Bound::Subquery(_) => None,
        },
        Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Call(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Element(_)
        | Bound::Lambda(_)
        | Bound::Subquery(_) => None,
    }
}

impl Binder<'_> {
    pub(crate) fn foldable(&self, expr: &Bound) -> bool {
        matches!(self.constancy(expr, false), Constancy::Constant)
    }

    pub(crate) fn may_fold(&self, expr: &Bound) -> bool {
        !matches!(self.constancy(expr, false), Constancy::Varies)
    }

    fn constancy(&self, expr: &Bound, late: bool) -> Constancy {
        let mut found = Constancy::Constant;
        let mut pending = vec![expr];
        while let Some(current) = pending.pop() {
            match current {
                Bound::Column(_)
                | Bound::Outer(_)
                | Bound::Variable(_)
                | Bound::Lambda(_)
                | Bound::Subquery(_) => return Constancy::Varies,
                Bound::Call(call) => {
                    let id = call.signature.id();
                    let declared = self
                        .inputs
                        .functions
                        .by_id(id)
                        .map(repark_function_api::Declaration::properties);
                    if declared
                        .is_some_and(|properties| properties.determinism == Determinism::PerRow)
                    {
                        return Constancy::Varies;
                    }
                    let foldable = declared.is_some_and(|properties| properties.foldable)
                        || (late && self.inputs.dialect.relations().evaluated_late(id.name()));
                    if !foldable && matches!(found, Constancy::Constant) {
                        found = Constancy::Undeclared(id.name().to_string());
                    }
                }
                Bound::Literal(_)
                | Bound::Cast(_)
                | Bound::Case(_)
                | Bound::Field(_)
                | Bound::Element(_) => {}
            }
            pending.extend(current.children());
        }
        found
    }

    pub(crate) fn inline(
        &mut self,
        origin: &Origin,
        rows: &[Vec<Expr>],
        names: &[String],
    ) -> Result<(Plan, Vec<OutputItem>), Error> {
        let rules = self.inputs.dialect.relations();
        let width = if names.is_empty() {
            rows.first().map_or(0, Vec::len)
        } else {
            names.len()
        };
        let labels: Vec<String> = if names.is_empty() {
            (0..width).map(|at| rules.inline_name(at)).collect()
        } else {
            names.to_vec()
        };
        let empty = ScopeStack::new();
        let mut bound: Vec<Vec<(Bound, &Origin, Shape)>> = Vec::new();
        for row in rows {
            let mut values = Vec::with_capacity(row.len());
            for value in row {
                let typed = self.expr(value, &empty)?;
                values.push((typed.expr, &value.origin, typed.shape));
            }
            bound.push(values);
        }
        for (at, row) in bound.iter().enumerate() {
            if row.len() != width {
                return Err(self.place(rules.inline_arity(width, row.len(), at), origin));
            }
        }
        for (value, place, shape) in bound.iter().flatten() {
            match self.constancy(value, true) {
                Constancy::Constant => {}
                Constancy::Undeclared(name) => {
                    return Err(self.refuse(&Unsupported::InlineCall(name), place));
                }
                Constancy::Varies => {
                    let sql = self.sql_of(shape).ok_or_else(|| self.unprinted(place))?;
                    return Err(self.place(rules.inline_value(&sql), place));
                }
            }
        }
        let mut columns = Vec::with_capacity(width);
        let mut items = Vec::with_capacity(width);
        let mode = self.mode.clone();
        for (position, label) in labels.iter().enumerate() {
            let types: Vec<DataType> = bound
                .iter()
                .map(|row| row[position].0.data_type())
                .collect();
            let common = self
                .types()
                .inline_column(&types, label, &mode)
                .map_err(|error| self.place(error, origin))?;
            let mut nullable = false;
            for row in &mut bound {
                let value =
                    std::mem::replace(&mut row[position].0, Bound::Literal(Scalar::Boolean(false)));
                nullable |= value.nullable();
                let fitted = if value
                    .data_type()
                    .equals_ignore_compatible_nullability(&common)
                {
                    value
                } else {
                    self.implicit(value, common.clone(), false)
                };
                row[position].0 = fitted;
            }
            let column = self.ids.column(label, common.clone(), nullable);
            items.push(OutputItem {
                id: column.id,
                name: label.clone(),
                data_type: common,
                nullable,
            });
            columns.push(column);
        }
        let rows = bound
            .into_iter()
            .map(|row| row.into_iter().map(|(value, _, _)| value).collect())
            .collect();
        Ok((Plan::Values(Values { columns, rows }), items))
    }

    pub(crate) fn inline_entry(
        &mut self,
        origin: &Origin,
        rows: &[Vec<Expr>],
        alias: Option<&String>,
        names: &[String],
    ) -> Result<From, Error> {
        let (plan, items) = self.inline(origin, rows, names)?;
        let qualifiers = self.inputs.dialect.names().qualifiers(Naming {
            kind: Named::Inline,
            name: &[],
            alias: alias.map(String::as_str),
        });
        Ok(From {
            plan,
            entries: vec![entry_of(&items, qualifiers)],
        })
    }

    pub(crate) fn limited<'q>(
        &mut self,
        input: &'q Relation,
        count: Option<&'q Expr>,
        clause: LimitClause,
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let output = self.query(input, ctes)?;
        let Some(count) = count else {
            return Ok(output);
        };
        let stack = stack_of(vec![entry_of(&output.columns, Vec::new())]);
        let typed = self.expr(count, &stack)?;
        let sql = self.sql_of(&typed.shape);
        let value = literal_value(&typed.expr);
        let data_type = typed.expr.data_type();
        let checked = self
            .inputs
            .dialect
            .relations()
            .limit(&LimitValue {
                clause,
                data_type: &data_type,
                foldable: self.foldable(&typed.expr),
                value: value.as_ref(),
                sql: sql.as_deref(),
            })
            .map_err(|error| self.place(error, &count.origin))?;
        let Some(rows) = checked else {
            return Err(self.refuse(&Unsupported::LimitValue, &count.origin));
        };
        let (offset, fetch) = match clause {
            LimitClause::Limit => (0, Some(rows)),
            LimitClause::Offset => (rows, None),
        };
        if let (Some(limit), Plan::Limit(below)) = (fetch, &output.plan)
            && below.fetch.is_none()
        {
            self.inputs
                .dialect
                .relations()
                .limit_and_offset(limit, below.offset)
                .map_err(|error| self.place(error, &count.origin))?;
        }
        Ok(Output {
            plan: Plan::Limit(Limit {
                input: Box::new(output.plan),
                offset,
                fetch,
            }),
            columns: output.columns,
        })
    }
}
