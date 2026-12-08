use repark_error::Error;
use repark_plan_logical::{
    Expr as Bound, Plan, Project, ProjectItem, Reference, SetKind, SetOperation as SetNode,
};
use repark_plan_spec::{Cte, Origin, Relation, SetOp};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::relation::{Output, OutputItem};
use crate::rules::{SetOperation, SetOperator};

fn narrows(from: &DataType, to: &DataType) -> bool {
    let mut pending = vec![(from, to)];
    while let Some(pair) = pending.pop() {
        match pair {
            (
                DataType::Array {
                    element,
                    contains_null,
                },
                DataType::Array {
                    element: other,
                    contains_null: other_null,
                },
            ) => {
                if *contains_null && !*other_null {
                    return true;
                }
                pending.push((element, other));
            }
            (
                DataType::Map {
                    key,
                    value,
                    value_contains_null,
                },
                DataType::Map {
                    key: other_key,
                    value: other_value,
                    value_contains_null: other_null,
                },
            ) => {
                if *value_contains_null && !*other_null {
                    return true;
                }
                pending.push((key, other_key));
                pending.push((value, other_value));
            }
            (DataType::Struct(fields), DataType::Struct(others)) => {
                for (field, other) in fields.iter().zip(others.iter()) {
                    if field.nullable() && !other.nullable() {
                        return true;
                    }
                    pending.push((field.data_type(), other.data_type()));
                }
            }
            (_, _) => {}
        }
    }
    false
}

impl Binder<'_> {
    fn widened(&mut self, side: Output, types: &[DataType], widening: bool) -> (Plan, Vec<bool>) {
        let kept = |found: &DataType, wanted: &DataType| {
            found.equals_ignore_compatible_nullability(wanted) && (!widening || found == wanted)
        };
        let fits = side
            .columns
            .iter()
            .zip(types)
            .all(|(column, wanted)| kept(&column.data_type, wanted));
        if fits {
            let nullable = side.columns.iter().map(|column| column.nullable).collect();
            return (side.plan, nullable);
        }
        let mode = self.mode.clone();
        let mut items = Vec::with_capacity(types.len());
        let mut nullable = Vec::with_capacity(types.len());
        for (column, wanted) in side.columns.iter().zip(types) {
            let reference = Reference {
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
            };
            if kept(&column.data_type, wanted) {
                nullable.push(column.nullable);
                items.push(ProjectItem::Keep(reference));
                continue;
            }
            let may_be_null = self.types().may_be_null(&column.data_type, wanted, &mode);
            let cast = self.implicit(Bound::Column(reference), wanted.clone(), may_be_null);
            nullable.push(cast.nullable());
            let defined = self
                .ids
                .column(&column.name, wanted.clone(), cast.nullable());
            items.push(defined.define(cast));
        }
        let plan = Plan::Project(Project {
            input: Box::new(side.plan),
            items,
        });
        (plan, nullable)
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
        let mut types = Vec::with_capacity(first.columns.len());
        for (position, (one, two)) in first.columns.iter().zip(&second.columns).enumerate() {
            let pair = [one.data_type.clone(), two.data_type.clone()];
            let wider = self
                .types()
                .set_column(operation, position, &pair, &mode)
                .map_err(|error| self.place(error, origin))?;
            types.push(wider);
        }
        self.types()
            .set_output(operation, &types)
            .map_err(|error| self.place(error, origin))?;
        let widening = !first.columns.iter().zip(&second.columns).all(|(one, two)| {
            self.types()
                .set_resolved(&[one.data_type.clone(), two.data_type.clone()])
        });
        if !widening {
            for ((one, two), wider) in first.columns.iter().zip(&second.columns).zip(&mut types) {
                let merged = self
                    .types()
                    .set_merged(operation, &one.data_type, &two.data_type);
                if !narrows(&one.data_type, &merged) && !narrows(&two.data_type, &merged) {
                    *wider = merged;
                }
            }
        }
        let names: Vec<String> = first.columns.iter().map(|c| c.name.clone()).collect();
        let (one, one_nullable) = self.widened(first, &types, widening);
        let (two, two_nullable) = self.widened(second, &types, widening);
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
