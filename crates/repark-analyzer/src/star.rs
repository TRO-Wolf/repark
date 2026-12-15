use repark_error::{Condition, Error};
use repark_plan_logical::{Expr as Bound, OuterReference, ProjectItem, Reference};
use repark_plan_spec::{Expr, ExprKind, Origin};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::{error, quoted};
use crate::lookup::Found;
use crate::output::Shape;
use crate::relation::OutputItem;
use crate::rules::StarTarget;
use crate::scope::{Access, Scope, ScopeColumn, ScopeStack};
use crate::unsupported::Unsupported;

type Item = (ProjectItem, OutputItem);

fn kept(column: &ScopeColumn, name: String) -> Item {
    let reference = Reference {
        id: column.id,
        data_type: column.data_type.clone(),
        nullable: column.nullable,
    };
    let output = OutputItem {
        id: column.id,
        name,
        data_type: column.data_type.clone(),
        nullable: column.nullable,
    };
    (ProjectItem::Keep(reference), output)
}

impl Binder<'_> {
    fn output_name(&self, shape: &Shape, origin: &Origin) -> Result<String, Error> {
        self.inputs
            .dialect
            .output()
            .name(shape)
            .ok_or_else(|| self.refuse(&Unsupported::OutputName(shape.kind().word()), origin))
    }

    fn defined(&mut self, expr: Bound, name: String) -> Item {
        let column = self.ids.column(&name, expr.data_type(), expr.nullable());
        let output = OutputItem {
            id: column.id,
            name,
            data_type: column.data_type.clone(),
            nullable: column.nullable,
        };
        (column.define(expr), output)
    }

    pub(crate) fn item(&mut self, item: &Expr, stack: &ScopeStack) -> Result<Item, Error> {
        let (typed, name) = self.item_typed(item, stack)?;
        if let Bound::Column(reference) = typed.expr {
            let output = OutputItem {
                id: reference.id,
                name,
                data_type: reference.data_type.clone(),
                nullable: reference.nullable,
            };
            return Ok((ProjectItem::Keep(reference), output));
        }
        Ok(self.defined(typed.expr, name))
    }

    pub(crate) fn item_typed(
        &mut self,
        item: &Expr,
        stack: &ScopeStack,
    ) -> Result<(crate::expr::Typed, String), Error> {
        let (value, alias) = match &item.kind {
            ExprKind::Alias {
                value,
                names,
                metadata,
            } => {
                let [name] = names.as_slice() else {
                    return Err(self.refuse(&Unsupported::Generator, &item.origin));
                };
                if !metadata.is_empty() {
                    return Err(self.refuse(
                        &Unsupported::Expression("an alias with metadata"),
                        &item.origin,
                    ));
                }
                (value.as_ref(), Some(name))
            }
            ExprKind::Column { .. }
            | ExprKind::Regex { .. }
            | ExprKind::Star { .. }
            | ExprKind::Literal { .. }
            | ExprKind::Parameter { .. }
            | ExprKind::Unary { .. }
            | ExprKind::Binary { .. }
            | ExprKind::InList { .. }
            | ExprKind::InSubquery { .. }
            | ExprKind::Exists { .. }
            | ExprKind::ScalarSubquery { .. }
            | ExprKind::Like { .. }
            | ExprKind::LikeMulti { .. }
            | ExprKind::Cast { .. }
            | ExprKind::Call { .. }
            | ExprKind::NamedArgument { .. }
            | ExprKind::Case { .. }
            | ExprKind::Lambda { .. }
            | ExprKind::LambdaVariable { .. }
            | ExprKind::Window { .. }
            | ExprKind::Extract { .. }
            | ExprKind::UpdateField { .. }
            | ExprKind::GroupingSet { .. }
            | ExprKind::TableArgument { .. }
            | ExprKind::Collate { .. }
            | ExprKind::SemiStructured { .. }
            | ExprKind::InlineFunction { .. }
            | ExprKind::PipeExpression { .. }
            | ExprKind::PipeOrdinal { .. } => (item, None),
        };
        let typed = self.expr(value, stack)?;
        let name = match alias {
            Some(name) => self.output_name(&Shape::Alias(name.clone()), &item.origin)?,
            None => {
                if crate::nanos::involves(&typed.expr) && !self.types().nanos_named(&typed.shape) {
                    return Err(self.refuse(
                        &Unsupported::Nanosecond("the output name of an expression"),
                        &item.origin,
                    ));
                }
                self.output_name(&typed.shape, &item.origin)?
            }
        };
        Ok((typed, name))
    }

    pub(crate) fn star(
        &mut self,
        item: &Expr,
        qualifier: &[String],
        stack: &ScopeStack,
    ) -> Result<Vec<Item>, Error> {
        let own = self.lateral == Some(self.outer.len()) && self.collected.is_some();
        let reach = (self.reaching || own) && !qualifier.is_empty() && !self.in_expression();
        let Some(scope) = stack.innermost().filter(|scope| !scope.entries.is_empty()) else {
            if reach && let Some(items) = self.outer_star(item, qualifier)? {
                return Ok(items);
            }
            return Err(self.refuse(
                &Unsupported::Expression("a star with no relation"),
                &item.origin,
            ));
        };
        if qualifier.is_empty() {
            let mut items = Vec::new();
            for entry in scope.entries.iter().filter(|entry| entry.sees.unqualified) {
                for column in entry.columns.iter().filter(|column| column.expanded()) {
                    self.metadata_read(column, &item.origin)?;
                    let name =
                        self.output_name(&Shape::Expanded(column.name.clone()), &item.origin)?;
                    items.push(kept(column, name));
                }
            }
            return Ok(items);
        }
        let lookup = self.lookup();
        for target in self.inputs.dialect.names().star() {
            match target {
                StarTarget::Relation => {
                    let mut items = Vec::new();
                    for column in self.qualified_columns(scope, qualifier) {
                        self.metadata_read(column, &item.origin)?;
                        let name =
                            self.output_name(&Shape::Expanded(column.name.clone()), &item.origin)?;
                        items.push(kept(column, name));
                    }
                    if !items.is_empty() {
                        return Ok(items);
                    }
                }
                StarTarget::Column => {
                    let found = lookup.find(stack, qualifier, |candidate| {
                        self.path(&item.origin, candidate, &qualifier[candidate.at..])
                    })?;
                    match found {
                        Found::Bound(typed) => {
                            return self.struct_star(item, qualifier, &typed.expr);
                        }
                        Found::Ambiguous(candidates) => {
                            return Err(self.ambiguous(&item.origin, qualifier, &candidates));
                        }
                        Found::Missing => {}
                    }
                }
            }
        }
        if reach && let Some(items) = self.outer_star(item, qualifier)? {
            return Ok(items);
        }
        let names: Vec<String> = scope
            .columns()
            .filter(|(_, column)| column.expanded())
            .map(|(_, column)| column.name.clone())
            .collect();
        let precedence = self.inputs.dialect.precedence();
        let columns: Vec<String> = precedence
            .star_columns(names)
            .iter()
            .map(|name| quoted(name))
            .collect();
        Err(self.place(
            error(
                Condition::CannotResolveStarExpand,
                &[
                    ("targetString", repark_connector_api::quoted(qualifier)),
                    ("columns", columns.join(", ")),
                ],
            ),
            &item.origin,
        ))
    }

    fn qualified_columns<'s>(
        &self,
        scope: &'s Scope,
        qualifier: &[String],
    ) -> Vec<&'s ScopeColumn> {
        let lookup = self.lookup();
        let hidden = self.inputs.dialect.joins().qualified_star_hidden();
        let matching: Vec<&ScopeColumn> = scope
            .entries
            .iter()
            .filter(|entry| {
                entry.sees.qualified
                    && entry
                        .qualifiers
                        .iter()
                        .any(|written| lookup.matches(qualifier, written))
            })
            .flat_map(|entry| entry.columns.iter())
            .collect();
        let first = matching
            .iter()
            .filter(|column| hidden && column.access == Access::Qualified);
        first
            .chain(matching.iter().filter(|column| column.expanded()))
            .copied()
            .collect()
    }

    fn outer_star(
        &mut self,
        item: &Expr,
        qualifier: &[String],
    ) -> Result<Option<Vec<Item>>, Error> {
        let columns: Vec<ScopeColumn> = self
            .outer
            .last()
            .and_then(ScopeStack::innermost)
            .map(|scope| self.qualified_columns(scope, qualifier))
            .unwrap_or_default()
            .into_iter()
            .cloned()
            .collect();
        if columns.is_empty() {
            if self.outer_holds(qualifier) {
                let what = Unsupported::Lateral("subquery with an outer star in its select list");
                return Err(self.refuse(&what, &item.origin));
            }
            return Ok(None);
        }
        if self.collected.is_some() {
            let what =
                Unsupported::Lateral("subquery with an outer reference in an aggregate query");
            return Err(self.refuse(&what, &item.origin));
        }
        let mut items = Vec::with_capacity(columns.len());
        for column in columns {
            self.metadata_read(&column, &item.origin)?;
            let name = self.output_name(&Shape::Expanded(column.name.clone()), &item.origin)?;
            let outer = Bound::Outer(OuterReference {
                id: column.id,
                depth: 1,
                data_type: column.data_type,
                nullable: column.nullable,
            });
            items.push(self.defined(outer, name));
        }
        Ok(Some(items))
    }

    fn struct_star(
        &mut self,
        item: &Expr,
        qualifier: &[String],
        value: &Bound,
    ) -> Result<Vec<Item>, Error> {
        let data_type = value.data_type();
        let DataType::Struct(fields) = &data_type else {
            return Err(self.place(
                error(
                    Condition::LegacyErrorTemp1050,
                    &[("attributes", format!("List({})", qualifier.join(", ")))],
                ),
                &item.origin,
            ));
        };
        let mut items = Vec::with_capacity(fields.len());
        for (at, field) in fields.iter().enumerate() {
            let ordinal =
                u32::try_from(at).map_err(|_| Error::internal("a struct field ordinal"))?;
            let Some(access) = value.clone().get_field(ordinal) else {
                return Err(Error::internal("a struct lost a field"));
            };
            let name =
                self.output_name(&Shape::Expanded(field.name().to_string()), &item.origin)?;
            items.push(self.defined(access, name));
        }
        Ok(items)
    }
}
