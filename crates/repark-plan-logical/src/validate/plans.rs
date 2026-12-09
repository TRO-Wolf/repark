use repark_error::Error;
use repark_function_api::Output;
use repark_types::DataType;

use super::{Check, same_type};
use crate::id::Column;
use crate::invariant::Invariant;
use crate::plan::{
    Aggregate, DependentJoin, DependentKind, Generate, Grouping, Plan, ProjectItem, SetKind,
    SetOperation, Shown, Values,
};

impl<'a> Check<'a> {
    pub(super) fn plan(&mut self, plan: &'a Plan) -> Result<Vec<Shown<'a>>, Error> {
        self.path.push(plan.kind().name());
        let shown = self.operator(plan)?;
        self.path.pop();
        Ok(shown)
    }

    fn operator(&mut self, plan: &'a Plan) -> Result<Vec<Shown<'a>>, Error> {
        let inputs = match plan {
            Plan::Scan(scan) => return self.scan(scan),
            Plan::Values(values) => {
                self.values(values)?;
                Vec::new()
            }
            Plan::Project(node) => {
                let input = self.plan(&node.input)?;
                self.items(&node.items, &input)?;
                vec![input]
            }
            Plan::Filter(node) => {
                let input = self.plan(&node.input)?;
                self.condition("the filter condition", &node.condition, &input)?;
                vec![input]
            }
            Plan::Join(node) => {
                let left = self.plan(&node.left)?;
                let right = self.plan(&node.right)?;
                if let Some(condition) = &node.condition {
                    let mut both = left.clone();
                    both.extend(right.iter().copied());
                    self.condition("the join condition", condition, &both)?;
                }
                vec![left, right]
            }
            Plan::DependentJoin(node) => self.dependent(node)?,
            Plan::Aggregate(node) => vec![self.aggregate(node)?],
            Plan::Window(node) => {
                let input = self.plan(&node.input)?;
                for function in &node.functions {
                    self.window_call(&function.call, &input)?;
                    self.produce(&function.column)?;
                    self.computes(&function.column, function.call.signature())?;
                }
                vec![input]
            }
            Plan::Generate(node) => vec![self.generate(node)?],
            Plan::Sort(node) => {
                let input = self.plan(&node.input)?;
                self.keys(&node.keys, &input)?;
                vec![input]
            }
            Plan::Limit(node) => vec![self.plan(&node.input)?],
            Plan::SetOperation(node) => {
                self.set_operation(node)?;
                Vec::new()
            }
        };
        Ok(plan.shows_from(inputs))
    }

    fn values(&mut self, values: &'a Values) -> Result<(), Error> {
        for column in &values.columns {
            self.produce(column)?;
        }
        for row in &values.rows {
            if row.len() != values.columns.len() {
                return Err(self.fail(
                    Invariant::Types,
                    format!(
                        "a row holds {} values for {} columns",
                        row.len(),
                        values.columns.len()
                    ),
                ));
            }
            for (value, column) in row.iter().zip(&values.columns) {
                self.expr(value, &[])?;
                self.defines(column, &value.data_type(), value.nullable(), false)?;
            }
        }
        Ok(())
    }

    fn defines(
        &self,
        column: &Column,
        data_type: &DataType,
        nullable: bool,
        exact: bool,
    ) -> Result<(), Error> {
        let type_fits = if exact {
            column.data_type.equals_exact(data_type)
        } else {
            same_type(data_type, &column.data_type)
        };
        let nulls_fit = if exact {
            column.nullable == nullable
        } else {
            column.nullable || !nullable
        };
        if type_fits && nulls_fit {
            return Ok(());
        }
        Err(self.fail(
            Invariant::Types,
            format!(
                "{}#{} is {} nullable {}, its value is {} nullable {nullable}",
                column.label,
                column.id.get(),
                column.data_type.simple_string(),
                column.nullable,
                data_type.simple_string()
            ),
        ))
    }

    fn items(&mut self, items: &'a [ProjectItem], input: &[Shown<'a>]) -> Result<(), Error> {
        for item in items {
            match item {
                ProjectItem::Keep(reference) => self.column(reference, input)?,
                ProjectItem::Define(definition) => {
                    self.expr(&definition.value, input)?;
                    self.produce(&definition.column)?;
                    self.defines(
                        &definition.column,
                        &definition.value.data_type(),
                        definition.value.nullable(),
                        true,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn dependent(&mut self, node: &'a DependentJoin) -> Result<Vec<Vec<Shown<'a>>>, Error> {
        let outer = self.plan(&node.outer)?;
        let inner = self.nested("dependent join", &node.inner, &outer, &node.correlation)?;
        if let Some(condition) = &node.condition {
            let mut both = outer.clone();
            both.extend(inner.iter().copied());
            self.condition("the dependent join's condition", condition, &both)?;
        }
        match &node.kind {
            DependentKind::Mark(column) => {
                self.produce(column)?;
                if !matches!(column.data_type, DataType::Boolean) {
                    return Err(self.fail(
                        Invariant::Types,
                        format!("the mark column #{} is not boolean", column.id.get()),
                    ));
                }
            }
            DependentKind::Single if inner.len() != 1 => {
                return Err(self.fail(
                    Invariant::Types,
                    format!("a single-row dependent join shows {} columns", inner.len()),
                ));
            }
            DependentKind::Inner
            | DependentKind::Left
            | DependentKind::Semi
            | DependentKind::Anti
            | DependentKind::Single => {}
        }
        Ok(vec![outer, inner])
    }

    fn aggregate(&mut self, node: &'a Aggregate) -> Result<Vec<Shown<'a>>, Error> {
        let input = self.plan(&node.input)?;
        self.items(&node.keys, &input)?;
        if let Grouping::Sets { sets, id } = &node.grouping {
            for set in sets {
                if let Some(index) = set
                    .iter()
                    .find(|index| usize::try_from(**index).map_or(true, |i| i >= node.keys.len()))
                {
                    return Err(self.fail(
                        Invariant::OneProducer,
                        format!("a grouping set names key {index} of {}", node.keys.len()),
                    ));
                }
            }
            self.produce(id)?;
            if !matches!(id.data_type, DataType::Long) || id.nullable {
                return Err(self.fail(
                    Invariant::Types,
                    format!(
                        "the grouping id #{} is not a bigint that is never null",
                        id.id.get()
                    ),
                ));
            }
        }
        for aggregate in &node.aggregates {
            self.aggregate_call(&aggregate.call, &input)?;
            self.produce(&aggregate.column)?;
            self.computes(&aggregate.column, &aggregate.call.signature)?;
        }
        Ok(input)
    }

    fn generate(&mut self, node: &'a Generate) -> Result<Vec<Shown<'a>>, Error> {
        let input = self.plan(&node.input)?;
        self.signed(&node.call.signature, &node.call.arguments, &input)?;
        let Output::Columns(made) = node.call.signature.output() else {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{} returns one value, not columns",
                    node.call.signature.id()
                ),
            ));
        };
        if made.len() != node.columns.len() {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{} returns {} columns, the operator defines {}",
                    node.call.signature.id(),
                    made.len(),
                    node.columns.len()
                ),
            ));
        }
        for (column, made) in node.columns.iter().zip(made) {
            self.produce(column)?;
            self.defines(column, &made.data_type, made.nullable || node.outer, true)?;
        }
        Ok(input)
    }

    fn set_operation(&mut self, node: &'a SetOperation) -> Result<(), Error> {
        let arity_fits = match node.kind {
            SetKind::Union => node.inputs.len() >= 2,
            SetKind::Intersect | SetKind::Except => node.inputs.len() == 2,
        };
        if !arity_fits {
            return Err(self.fail(
                Invariant::Types,
                format!("the set operation has {} inputs", node.inputs.len()),
            ));
        }
        let mut shown = Vec::with_capacity(node.inputs.len());
        for input in &node.inputs {
            let columns = self.plan(input)?;
            if columns.len() != node.columns.len() {
                return Err(self.fail(
                    Invariant::Types,
                    format!(
                        "an input shows {} columns, the set operation has {}",
                        columns.len(),
                        node.columns.len()
                    ),
                ));
            }
            shown.push(columns);
        }
        for (position, column) in node.columns.iter().enumerate() {
            self.produce(column)?;
            let at: Vec<&Shown<'a>> = shown.iter().filter_map(|s| s.get(position)).collect();
            if let Some((_, found)) = at.iter().enumerate().find(|(index, s)| {
                let fits = match (node.kind, *index > 0) {
                    (_, false) => same_type(s.data_type, &column.data_type),
                    (SetKind::Union, true) => by_position(s.data_type, &column.data_type),
                    (SetKind::Intersect | SetKind::Except, true) => {
                        s.data_type.equals_ignore_nullability(&column.data_type)
                    }
                };
                !fits
            }) {
                return Err(self.fail(
                    Invariant::Types,
                    format!(
                        "position {} is {} in an input and {} in the output",
                        position + 1,
                        found.data_type.simple_string(),
                        column.data_type.simple_string()
                    ),
                ));
            }
            let nullable = match node.kind {
                SetKind::Union => at.iter().any(|s| s.nullable),
                SetKind::Intersect => at.iter().all(|s| s.nullable),
                SetKind::Except => at.first().is_some_and(|s| s.nullable),
            };
            if nullable != column.nullable {
                return Err(self.fail(
                    Invariant::Types,
                    format!(
                        "{}#{} stores nullable {}, its inputs give {nullable}",
                        column.label,
                        column.id.get(),
                        column.nullable
                    ),
                ));
            }
        }
        Ok(())
    }
}

fn by_position(found: &DataType, wanted: &DataType) -> bool {
    let widens = |from: bool, to: bool| to || !from;
    let mut pending = vec![(found, wanted)];
    while let Some((found, wanted)) = pending.pop() {
        let fits = match (found, wanted) {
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
                pending.push((element.as_ref(), other.as_ref()));
                widens(*contains_null, *other_null)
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
                pending.push((key.as_ref(), other_key.as_ref()));
                pending.push((value.as_ref(), other_value.as_ref()));
                widens(*value_contains_null, *other_null)
            }
            (DataType::Struct(fields), DataType::Struct(others)) => {
                let mut fits = fields.len() == others.len();
                for (field, other) in fields.iter().zip(others.iter()) {
                    fits = fits && widens(field.nullable(), other.nullable());
                    pending.push((field.data_type(), other.data_type()));
                }
                fits
            }
            _ => same_type(found, wanted),
        };
        if !fits {
            return false;
        }
    }
    true
}
