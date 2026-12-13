use repark_error::Error;
use repark_plan_logical::{Assignment, Cast, CastKind, Expr as Bound, Reference, ScanSource};
use repark_plan_spec::{Assignment as Written, ExprKind, Origin};
use repark_types::{DataType, Field, Scalar};

use crate::analyze::Binder;
use crate::change::{Target, form};
use crate::expr::{Typed, quoted};
use crate::output::Shape;
use crate::rules::{AssignmentFault, ChangeRefusal};
use crate::scope::{Access, ScopeStack};

pub(crate) struct Pair {
    pub field: u32,
    pub path: Vec<u32>,
    pub column: Vec<String>,
    pub written: String,
    pub shown: String,
    pub value: Typed,
    pub origin: Origin,
}

fn complex(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Struct(_) | DataType::Array { .. } | DataType::Map { .. }
    )
}

fn key_of(bound: &Bound, target: &Target) -> Option<(u32, Vec<u32>)> {
    if let Bound::Column(reference) = bound {
        return target.scan.columns.iter().find_map(|scanned| {
            match (scanned.column.id == reference.id, &scanned.source) {
                (true, ScanSource::Field(ordinal)) => Some((*ordinal, Vec::new())),
                (_, ScanSource::Field(_) | ScanSource::Metadata(_) | ScanSource::RowId) => None,
            }
        });
    }
    if let Bound::Field(access) = bound {
        let (field, mut path) = key_of(&access.input, target)?;
        path.push(access.ordinal);
        return Some((field, path));
    }
    None
}

fn fields_of(data_type: &DataType) -> &[Field] {
    if let DataType::Struct(fields) = data_type {
        return fields;
    }
    &[]
}

fn ordinal(at: usize) -> u32 {
    u32::try_from(at).unwrap_or(u32::MAX)
}

fn keeps_not_null(top: &DataType, assigned: &[&[u32]]) -> bool {
    let mut pending: Vec<(Vec<u32>, &Field)> = fields_of(top)
        .iter()
        .enumerate()
        .map(|(at, field)| (vec![ordinal(at)], field))
        .collect();
    while let Some((steps, field)) = pending.pop() {
        if assigned.contains(&steps.as_slice()) {
            continue;
        }
        if !assigned.iter().any(|written| written.starts_with(&steps)) {
            if field.nullable() {
                continue;
            }
            return true;
        }
        for (at, inner) in fields_of(field.data_type()).iter().enumerate() {
            let mut deeper = steps.clone();
            deeper.push(ordinal(at));
            pending.push((deeper, inner));
        }
    }
    false
}

impl Binder<'_> {
    pub(crate) fn pair(
        &self,
        target: &Target,
        assignment: &Written,
        key: &Typed,
        value: Typed,
    ) -> Result<Pair, Error> {
        let origin = &assignment.target.origin;
        let unkeyed = || {
            self.refuse(
                &form("an assignment to a map value or an array element"),
                origin,
            )
        };
        let (field, path) = key_of(&key.expr, target).ok_or_else(unkeyed)?;
        let ExprKind::Column { name, .. } = &assignment.target.kind else {
            return Err(unkeyed());
        };
        let parts = name.parts().ok_or_else(unkeyed)?;
        let top = target.scan.table.field(field).ok_or_else(unkeyed)?;
        let mut column = vec![top.name().to_string()];
        let mut current = top.data_type();
        for step in &path {
            let inner = fields_of(current)
                .get(usize::try_from(*step).unwrap_or(usize::MAX))
                .ok_or_else(unkeyed)?;
            column.push(inner.name().to_string());
            current = inner.data_type();
        }
        let shown = self
            .sql_of(&value.shape)
            .ok_or_else(|| self.unprinted(&assignment.value.origin))?;
        let keep = parts.len().saturating_sub(path.len() + 1);
        let written = format!("{} = {shown}", parts[keep..].join("."));
        Ok(Pair {
            field,
            path,
            column,
            written,
            shown,
            value,
            origin: assignment.value.origin.clone(),
        })
    }

    pub(crate) fn starred(
        &self,
        target: &Target,
        source: &ScopeStack,
        origin: &Origin,
    ) -> Result<Vec<Pair>, Error> {
        let columns: Vec<_> = source
            .innermost()
            .map(|scope| {
                scope
                    .columns()
                    .filter(|(_, column)| column.access == Access::Visible)
                    .map(|(_, column)| column.clone())
                    .collect()
            })
            .unwrap_or_default();
        let lookup = self.lookup();
        let mut pairs = Vec::new();
        for (at, field) in target.scan.table.schema.fields().iter().enumerate() {
            let found: Vec<_> = columns
                .iter()
                .filter(|column| lookup.same(field.name(), &column.name))
                .collect();
            let [column] = found.as_slice() else {
                if found.is_empty() {
                    let mut names: Vec<String> = columns.iter().map(|c| quoted(&c.name)).collect();
                    names.sort();
                    let rules = self.inputs.dialect.changes();
                    let refusal = rules.refuse(&ChangeRefusal::Unresolved {
                        name: &quoted(field.name()),
                        candidates: &names,
                    });
                    return Err(self.place(refusal, origin));
                }
                return Err(self.refuse(
                    &form("a source column that SET * or INSERT * finds twice"),
                    origin,
                ));
            };
            let value = Typed {
                expr: Bound::Column(Reference {
                    id: column.id,
                    data_type: column.data_type.clone(),
                    nullable: column.nullable,
                }),
                shape: Shape::Column(column.name.clone()),
            };
            pairs.push(Pair {
                field: u32::try_from(at).unwrap_or(u32::MAX),
                path: Vec::new(),
                column: vec![field.name().to_string()],
                written: format!("{} = {}", field.name(), column.name),
                shown: column.name.clone(),
                value,
                origin: origin.clone(),
            });
        }
        Ok(pairs)
    }

    fn stored(&self, pair: &Pair, to: &Field) -> Result<Assignment, Error> {
        let from = pair.value.expr.data_type();
        let value = pair.value.expr.clone();
        let converted = if from.equals_ignore_compatible_nullability(to.data_type()) {
            value
        } else if complex(&from) || (complex(to.data_type()) && from != DataType::Null) {
            return Err(self.refuse(
                &form("a struct, array or map value of another type stored into a column"),
                &pair.origin,
            ));
        } else {
            let rules = self.inputs.dialect.changes();
            let Some(mode) = rules.store(&from, to.data_type(), &self.mode) else {
                let refusal = rules.refuse(&ChangeRefusal::Unsafe {
                    column: &pair.column,
                    from: &from,
                    to: to.data_type(),
                });
                return Err(self.place(refusal, &pair.origin));
            };
            let nullable =
                value.nullable() || self.types().may_be_null(&from, to.data_type(), &mode);
            Bound::Cast(Cast {
                input: Box::new(value),
                data_type: to.data_type().clone(),
                nullable,
                kind: CastKind::Store,
                mode,
            })
        };
        let null_check = converted.nullable() && !to.nullable();
        Ok(Assignment {
            field: pair.field,
            path: pair.path.clone(),
            value: converted,
            null_check,
        })
    }

    fn faulted(&self, pairs: &[Pair], faults: &[AssignmentFault<'_>]) -> Error {
        let written: Vec<String> = pairs.iter().map(|pair| pair.written.clone()).collect();
        self.inputs
            .dialect
            .changes()
            .refuse(&ChangeRefusal::Assignments {
                written: &written,
                faults,
            })
    }

    pub(crate) fn updated(
        &self,
        target: &Target,
        pairs: &[Pair],
    ) -> Result<Vec<Assignment>, Error> {
        let mut faults = Vec::new();
        let mut out = Vec::new();
        for (at, field) in target.scan.table.schema.fields().iter().enumerate() {
            let mine: Vec<&Pair> = pairs
                .iter()
                .filter(|pair| usize::try_from(pair.field).ok() == Some(at))
                .collect();
            let (exact, nested): (Vec<&Pair>, Vec<&Pair>) =
                mine.iter().partition(|pair| pair.path.is_empty());
            match (exact.as_slice(), nested.is_empty()) {
                ([], true) => {}
                ([one], true) => out.push(self.stored(one, field)?),
                ([first, ..], true) => faults.push(AssignmentFault::Multiple {
                    column: &first.column,
                    values: exact.iter().map(|pair| pair.shown.clone()).collect(),
                }),
                ([first, ..], false) => faults.push(AssignmentFault::Conflicting {
                    column: &first.column[..1],
                    assignments: mine.iter().map(|pair| pair.written.clone()).collect(),
                }),
                ([], false) => self.nested(field, &nested, &mut out, &mut faults)?,
            }
        }
        if faults.is_empty() {
            return Ok(out);
        }
        Err(self.faulted(pairs, &faults))
    }

    fn nested<'p>(
        &self,
        field: &Field,
        nested: &[&'p Pair],
        out: &mut Vec<Assignment>,
        faults: &mut Vec<AssignmentFault<'p>>,
    ) -> Result<(), Error> {
        if let Some(deep) = nested.iter().find(|pair| pair.path.len() > 1) {
            return Err(self.refuse(
                &form("an assignment to a field nested in a struct field"),
                &deep.origin,
            ));
        }
        let assigned: Vec<&[u32]> = nested.iter().map(|pair| pair.path.as_slice()).collect();
        if let Some(first) = nested.first()
            && keeps_not_null(field.data_type(), &assigned)
        {
            return Err(self.refuse(
                &form("an assignment into a struct that keeps a NOT NULL field"),
                &first.origin,
            ));
        }
        for (at, inner) in fields_of(field.data_type()).iter().enumerate() {
            let mine: Vec<&Pair> = nested
                .iter()
                .copied()
                .filter(|pair| {
                    pair.path
                        .first()
                        .and_then(|step| usize::try_from(*step).ok())
                        == Some(at)
                })
                .collect();
            match mine.as_slice() {
                [] => {}
                [one] => out.push(self.stored(one, inner)?),
                [first, ..] => faults.push(AssignmentFault::Multiple {
                    column: &first.column,
                    values: mine.iter().map(|pair| pair.shown.clone()).collect(),
                }),
            }
        }
        Ok(())
    }

    pub(crate) fn inserted(
        &self,
        target: &Target,
        pairs: &[Pair],
    ) -> Result<Vec<Assignment>, Error> {
        let mut faults = Vec::new();
        let nested: Vec<String> = pairs
            .iter()
            .filter(|pair| !pair.path.is_empty())
            .map(|pair| pair.written.clone())
            .collect();
        if !nested.is_empty() {
            faults.push(AssignmentFault::Nested {
                assignments: nested,
            });
        }
        let mut out = Vec::new();
        for (at, field) in target.scan.table.schema.fields().iter().enumerate() {
            let mine: Vec<&Pair> = pairs
                .iter()
                .filter(|pair| pair.path.is_empty() && usize::try_from(pair.field).ok() == Some(at))
                .collect();
            match mine.as_slice() {
                [] if field.nullable() => out.push(Assignment {
                    field: u32::try_from(at).unwrap_or(u32::MAX),
                    path: Vec::new(),
                    value: Bound::Literal(Scalar::Null(field.data_type().clone())),
                    null_check: false,
                }),
                [] => faults.push(AssignmentFault::Missing {
                    column: field.name(),
                }),
                [one] => out.push(self.stored(one, field)?),
                [first, ..] => faults.push(AssignmentFault::Multiple {
                    column: &first.column,
                    values: mine.iter().map(|pair| pair.shown.clone()).collect(),
                }),
            }
        }
        if faults.is_empty() {
            return Ok(out);
        }
        Err(self.faulted(pairs, &faults))
    }
}
