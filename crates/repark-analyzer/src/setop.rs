use repark_error::Error;
use repark_plan_logical::{
    Expr as Bound, Plan, Project, ProjectItem, Reference, SetKind, SetOperation as SetNode,
};
use repark_plan_spec::{Cte, Origin, Relation, SetOp};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::relation::{Output, OutputItem};
use crate::rules::{SetOperation, SetOperator};

#[derive(Clone, Copy)]
enum Fit {
    Compatible,
    Loose,
    Positional,
}

impl Binder<'_> {
    fn widened(
        &mut self,
        origin: &Origin,
        side: Output,
        targets: &[Option<DataType>],
        widening: bool,
        fit: Fit,
    ) -> Result<(Plan, Vec<bool>), Error> {
        let kept = |found: &DataType, wanted: &Option<DataType>| {
            let Some(wanted) = wanted else {
                return true;
            };
            let fits = match fit {
                Fit::Compatible => found.equals_ignore_compatible_nullability(wanted),
                Fit::Loose => found.equals_ignore_nullability(wanted),
                Fit::Positional => found.equals_structurally(wanted, true),
            };
            fits && (!widening || found == wanted)
        };
        let fits = side
            .columns
            .iter()
            .zip(targets)
            .all(|(column, wanted)| kept(&column.data_type, wanted));
        if fits {
            let nullable = side.columns.iter().map(|column| column.nullable).collect();
            return Ok((side.plan, nullable));
        }
        let mode = self.mode.clone();
        let mut items = Vec::with_capacity(targets.len());
        let mut nullable = Vec::with_capacity(targets.len());
        for (column, wanted) in side.columns.iter().zip(targets) {
            let reference = Reference {
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
            };
            let Some(wanted) = wanted.as_ref().filter(|_| !kept(&column.data_type, wanted)) else {
                nullable.push(column.nullable);
                items.push(ProjectItem::Keep(reference));
                continue;
            };
            let target = if matches!(fit, Fit::Loose) && !widening {
                let union = SetOperation {
                    operator: SetOperator::Union,
                    distinct: false,
                };
                self.types().set_merged(union, wanted, &column.data_type)
            } else {
                wanted.clone()
            };
            let may_be_null = self.types().may_be_null(&column.data_type, &target, &mode);
            let cast = self.implicit(
                origin,
                Bound::Column(reference),
                target.clone(),
                may_be_null,
            )?;
            nullable.push(cast.nullable());
            let defined = self.ids.column(&column.name, target, cast.nullable());
            items.push(defined.define(cast));
        }
        let plan = Plan::Project(Project {
            input: Box::new(side.plan),
            items,
        });
        Ok((plan, nullable))
    }

    pub(crate) fn set_operation<'q>(
        &mut self,
        origin: &Origin,
        left: &'q Relation,
        right: &'q Relation,
        op: &SetOp,
        all: bool,
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        let (operator, kind) = match op {
            SetOp::Union => (SetOperator::Union, SetKind::Union),
            SetOp::Intersect => (SetOperator::Intersect, SetKind::Intersect),
            SetOp::Except => (SetOperator::Except, SetKind::Except),
        };
        let operation = SetOperation {
            operator,
            distinct: !all,
        };
        let first = self.query(left, ctes)?;
        let second = self.query(right, ctes)?;
        if first.columns.len() != second.columns.len() {
            let error = self.inputs.dialect.relations().set_arity(
                operation,
                first.columns.len(),
                second.columns.len(),
            );
            return Err(self.place(error, origin));
        }
        let mode = self.mode.clone();
        let mut targets = Vec::with_capacity(first.columns.len());
        for (position, (one, two)) in first.columns.iter().zip(&second.columns).enumerate() {
            let pair = [one.data_type.clone(), two.data_type.clone()];
            match self.types().set_column(operation, position, &pair, &mode) {
                Ok(wider) => targets.push(Some(wider)),
                Err(_) if self.types().set_resolved(operation, &pair) => targets.push(None),
                Err(error) => return Err(self.place(error, origin)),
            }
        }
        let widening = !first.columns.iter().zip(&second.columns).all(|(one, two)| {
            self.types()
                .set_resolved(operation, &[one.data_type.clone(), two.data_type.clone()])
        });
        let mut types = Vec::with_capacity(targets.len());
        for ((one, two), target) in first.columns.iter().zip(&second.columns).zip(&mut targets) {
            let merged = self
                .types()
                .set_merged(operation, &one.data_type, &two.data_type);
            if !widening {
                *target = Some(merged.clone());
            }
            types.push(target.clone().unwrap_or(merged));
        }
        let names: Vec<String> = first.columns.iter().map(|c| c.name.clone()).collect();
        self.types()
            .set_output(operation, &names, &types)
            .map_err(|error| self.place(error, origin))?;
        let later = match kind {
            SetKind::Union => Fit::Positional,
            SetKind::Intersect | SetKind::Except => Fit::Loose,
        };
        let (one, one_nullable) =
            self.widened(origin, first, &targets, widening, Fit::Compatible)?;
        let (two, two_nullable) = self.widened(origin, second, &targets, widening, later)?;
        let mut columns = Vec::with_capacity(types.len());
        let mut items = Vec::with_capacity(types.len());
        for (position, (name, data_type)) in names.iter().zip(&types).enumerate() {
            let sides = [one_nullable[position], two_nullable[position]];
            let nullable = match kind {
                SetKind::Union => sides.iter().any(|side| *side),
                SetKind::Intersect => sides.iter().all(|side| *side),
                SetKind::Except => sides[0],
            };
            let column = self.ids.column(name, data_type.clone(), nullable);
            items.push(OutputItem {
                id: column.id,
                name: name.clone(),
                data_type: data_type.clone(),
                nullable,
            });
            columns.push(column);
        }
        Ok(Output {
            plan: Plan::SetOperation(SetNode {
                kind,
                distinct: operation.distinct,
                inputs: vec![one, two],
                columns,
            }),
            columns: items,
        })
    }
}
