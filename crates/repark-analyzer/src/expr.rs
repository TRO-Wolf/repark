use repark_error::{Condition, Error};
use repark_plan_logical::{ElementAccess, Expr as Bound, Reference};
use repark_plan_spec::{Expr, ExprKind, Name, Origin};
use repark_types::{DataType, Scalar};

use crate::analyze::Binder;
use crate::lookup::{Candidate, Found};
use crate::output::Shape;
use crate::rules::{Container, KeyKind, Step};
use crate::scope::{Access, ScopeStack};
use crate::unsupported::Unsupported;

pub(crate) struct Typed {
    pub expr: Bound,
    pub shape: Shape,
}

pub(crate) fn quoted(part: &str) -> String {
    repark_connector_api::quoted(&[part.to_string()])
}

pub(crate) fn error(condition: Condition, parameters: &[(&str, String)]) -> Error {
    Error::new(
        condition,
        parameters
            .iter()
            .map(|(name, value)| (*name, value.clone())),
    )
    .unwrap_or_else(Error::from)
}

fn container(data_type: &DataType) -> Container {
    if let DataType::Struct(_) = data_type {
        return Container::Struct;
    }
    if let DataType::Array { element, .. } = data_type {
        if let DataType::Struct(_) = element.as_ref() {
            return Container::ArrayOfStruct;
        }
        return Container::Array;
    }
    if let DataType::Map { .. } = data_type {
        return Container::Map;
    }
    Container::Other
}

fn integral(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
    )
}

impl Binder<'_> {
    pub(crate) fn expr(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        self.enter(&expr.origin)?;
        let result = self.expr_here(expr, stack);
        self.leave();
        result
    }

    fn expr_here(&mut self, expr: &Expr, stack: &ScopeStack) -> Result<Typed, Error> {
        if let ExprKind::Column {
            name,
            plan_id,
            metadata,
        } = &expr.kind
        {
            if plan_id.is_some() {
                return Err(self.refuse(&Unsupported::DataFrameReference, &expr.origin));
            }
            if *metadata {
                return Err(self.refuse(
                    &Unsupported::Expression("a metadata column reference"),
                    &expr.origin,
                ));
            }
            return self.column(&expr.origin, name, stack);
        }
        if let ExprKind::Literal { value } = &expr.kind {
            return Ok(Typed {
                expr: Bound::Literal(value.clone()),
                shape: Shape::Literal(value.clone()),
            });
        }
        if let ExprKind::Extract { value, key } = &expr.kind {
            let input = self.expr(value, stack)?;
            let key = self.expr(key, stack)?;
            return self.extract(&expr.origin, input, key);
        }
        if let ExprKind::Unary { op, operand } = &expr.kind {
            let Some(name) = self.inputs.dialect.operators().unary(op) else {
                return Err(self.refuse(&Unsupported::Expression("this operator"), &expr.origin));
            };
            return self.call(&expr.origin, name, &[operand.as_ref()], stack);
        }
        if let ExprKind::Binary { op, left, right } = &expr.kind {
            let Some(name) = self.inputs.dialect.operators().binary(op) else {
                return Err(self.refuse(&Unsupported::Expression("this operator"), &expr.origin));
            };
            return self.call(&expr.origin, name, &[left.as_ref(), right.as_ref()], stack);
        }
        if let ExprKind::InList { value, list } = &expr.kind {
            let Some(name) = self.inputs.dialect.operators().in_list() else {
                return Err(self.refuse(&Unsupported::Expression("IN"), &expr.origin));
            };
            let mut arguments = vec![value.as_ref()];
            arguments.extend(list.iter());
            return self.call(&expr.origin, name, &arguments, stack);
        }
        if let ExprKind::Call { .. } = &expr.kind {
            return self.written_call(expr, stack);
        }
        Err(self.refuse(&Unsupported::Expression(expr.kind.tag()), &expr.origin))
    }

    fn column(&mut self, origin: &Origin, name: &Name, stack: &ScopeStack) -> Result<Typed, Error> {
        let Some(parts) = name.parts() else {
            return Err(self.refuse(&Unsupported::Expression("IDENTIFIER"), origin));
        };
        let lookup = self.lookup();
        let found = lookup.find(stack, parts, |candidate| {
            self.path(origin, candidate, &parts[candidate.at..])
        })?;
        match found {
            Found::Bound(typed) => Ok(typed),
            Found::Ambiguous(candidates) => {
                let names: Vec<String> = candidates
                    .iter()
                    .map(|candidate| {
                        let mut parts = candidate
                            .entry
                            .qualifiers
                            .first()
                            .cloned()
                            .unwrap_or_default();
                        parts.push(candidate.column.name.clone());
                        repark_connector_api::quoted(&parts)
                    })
                    .collect();
                Err(self.place(
                    error(
                        Condition::AmbiguousReference,
                        &[
                            ("name", repark_connector_api::quoted(parts)),
                            ("referenceNames", format!("[{}]", names.join(", "))),
                        ],
                    ),
                    origin,
                ))
            }
            Found::Missing => Err(self.missing(origin, parts, stack)),
        }
    }

    fn missing(&self, origin: &Origin, parts: &[String], stack: &ScopeStack) -> Error {
        let rules = self.inputs.dialect.names();
        if let [single] = parts
            && rules.literal_functions().iter().any(|function| {
                self.inputs
                    .dialect
                    .identifiers()
                    .same(single, function, false)
            })
        {
            return self.refuse(&Unsupported::LiteralFunction(single.clone()), origin);
        }
        let lookup = self.lookup();
        if rules.lateral_aliases()
            && let Some(first) = parts.first()
            && self.aliases.iter().any(|alias| lookup.same(first, alias))
        {
            return self.refuse(&Unsupported::LateralAlias, origin);
        }
        let identifiers = self.inputs.dialect.identifiers();
        if let Some(variable) = parts.iter().find(|part| {
            self.inputs
                .variables
                .iter()
                .any(|declared| identifiers.same(part, declared, false))
        }) {
            return self.refuse(&Unsupported::SessionVariable(variable.clone()), origin);
        }
        self.unresolved(origin, parts, stack)
    }

    fn unresolved(&self, origin: &Origin, parts: &[String], stack: &ScopeStack) -> Error {
        let proposal: Vec<String> = stack
            .innermost()
            .map(|scope| {
                scope
                    .columns()
                    .filter(|(_, column)| column.expanded())
                    .map(|(entry, column)| {
                        let mut named = entry.qualifiers.first().cloned().unwrap_or_default();
                        named.push(column.name.clone());
                        repark_connector_api::quoted(&named)
                    })
                    .collect()
            })
            .unwrap_or_default();
        let object = repark_connector_api::quoted(parts);
        let found = if proposal.is_empty() {
            error(
                Condition::UnresolvedColumnWithoutSuggestion,
                &[("objectName", object)],
            )
        } else {
            error(
                Condition::UnresolvedColumnWithSuggestion,
                &[("objectName", object), ("proposal", proposal.join(", "))],
            )
        };
        self.place(found, origin)
    }

    pub(crate) fn path(
        &self,
        origin: &Origin,
        candidate: &Candidate<'_>,
        parts: &[String],
    ) -> Result<Typed, Error> {
        if candidate.depth > 0 {
            return Err(self.refuse(&Unsupported::OuterReference, origin));
        }
        let column = candidate.column;
        if column.access != Access::Visible {
            return Err(self.refuse(&Unsupported::MetadataColumn(column.name.clone()), origin));
        }
        let mut expr = Bound::Column(Reference {
            id: column.id,
            data_type: column.data_type.clone(),
            nullable: column.nullable,
        });
        let Some((written, fields)) = parts.split_first() else {
            return Err(Error::internal("a column was found with no name part"));
        };
        let mut base = vec![written.clone()];
        for field in fields {
            let key = Bound::Literal(Scalar::string(field.clone()));
            let printed = format!("\"{}\"", base.join("."));
            expr = self.step(origin, expr, KeyKind::Name, key, &printed)?;
            base.push(field.clone());
        }
        let shape = if fields.is_empty() {
            Shape::Column(written.clone())
        } else {
            Shape::Path(parts.to_vec())
        };
        Ok(Typed { expr, shape })
    }

    fn extract(&self, origin: &Origin, input: Typed, key: Typed) -> Result<Typed, Error> {
        let text = if let Bound::Literal(Scalar::String(text, _)) = &key.expr {
            Some(text.clone())
        } else {
            None
        };
        let kind = if text.is_some() {
            KeyKind::Text
        } else {
            KeyKind::Value
        };
        let rules = self.inputs.dialect.names();
        let step = rules.step(container(&input.expr.data_type()), kind);
        if step == Step::RefuseBase {
            return Err(self.refuse(
                &Unsupported::Expression("an extraction from a value that is no column"),
                origin,
            ));
        }
        let shape = match (step, text) {
            (Step::Field, Some(text)) => Shape::Field {
                input: Box::new(input.shape),
                key: text,
            },
            (
                Step::Field
                | Step::ArrayFields
                | Step::Item
                | Step::MapValue
                | Step::RefuseBase
                | Step::RefuseKey,
                Some(_) | None,
            ) => Shape::Element {
                input: Box::new(input.shape),
                key: Box::new(key.shape),
            },
        };
        let expr = self.step(origin, input.expr, kind, key.expr, "")?;
        Ok(Typed { expr, shape })
    }

    pub(crate) fn step(
        &self,
        origin: &Origin,
        input: Bound,
        kind: KeyKind,
        key: Bound,
        base: &str,
    ) -> Result<Bound, Error> {
        let data_type = input.data_type();
        let rules = self.inputs.dialect.names();
        match rules.step(container(&data_type), kind) {
            Step::Field => self.field(origin, input, &data_type, &key),
            Step::ArrayFields => Err(self.refuse(&Unsupported::ArrayOfStructField, origin)),
            Step::Item => {
                if !integral(&key.data_type()) {
                    return Err(self.refuse(
                        &Unsupported::Conversion("an array index".to_string()),
                        origin,
                    ));
                }
                let DataType::Array { element, .. } = &data_type else {
                    return Err(Error::internal("an array step on a value that is no array"));
                };
                Ok(Bound::Element(ElementAccess {
                    input: Box::new(input),
                    key: Box::new(key),
                    mode: self.mode.clone(),
                    data_type: element.as_ref().clone(),
                    nullable: true,
                }))
            }
            Step::MapValue => {
                let DataType::Map {
                    key: key_type,
                    value,
                    ..
                } = &data_type
                else {
                    return Err(Error::internal("a map step on a value that is no map"));
                };
                if !key.data_type().equals_ignore_field_ids(key_type) {
                    return Err(
                        self.refuse(&Unsupported::Conversion("a map key".to_string()), origin)
                    );
                }
                Ok(Bound::Element(ElementAccess {
                    input: Box::new(input),
                    key: Box::new(key),
                    mode: repark_function_api::Mode::default(),
                    data_type: value.as_ref().clone(),
                    nullable: true,
                }))
            }
            Step::RefuseBase => Err(self.place(
                error(
                    Condition::InvalidExtractBaseFieldType,
                    &[
                        ("base", base.to_string()),
                        ("other", format!("\"{}\"", data_type.sql())),
                    ],
                ),
                origin,
            )),
            Step::RefuseKey => Err(self.refuse(
                &Unsupported::Expression("an extraction with this key"),
                origin,
            )),
        }
    }

    fn field(
        &self,
        origin: &Origin,
        input: Bound,
        data_type: &DataType,
        key: &Bound,
    ) -> Result<Bound, Error> {
        let (DataType::Struct(fields), Bound::Literal(Scalar::String(name, _))) = (data_type, key)
        else {
            return Err(Error::internal("a field step without a struct and a name"));
        };
        let lookup = self.lookup();
        let matching: Vec<usize> = fields
            .iter()
            .enumerate()
            .filter(|(_, field)| lookup.same(name, field.name()))
            .map(|(at, _)| at)
            .collect();
        let at = match matching.as_slice() {
            [at] => *at,
            [] => {
                let names: Vec<String> = fields.iter().map(|field| quoted(field.name())).collect();
                return Err(self.place(
                    error(
                        Condition::FieldNotFound,
                        &[("fieldName", quoted(name)), ("fields", names.join(", "))],
                    ),
                    origin,
                ));
            }
            [_, _, ..] => {
                return Err(self.refuse(
                    &Unsupported::Expression("a field name that matches two fields"),
                    origin,
                ));
            }
        };
        let ordinal = u32::try_from(at).map_err(|_| Error::internal("a struct field ordinal"))?;
        input
            .get_field(ordinal)
            .ok_or_else(|| Error::internal("a field step on a struct that lost the field"))
    }
}
