mod exprs;
mod plans;

use std::collections::{BTreeSet, HashSet};

use repark_error::Error;
use repark_error::stack::with_depth;
use repark_types::{DataType, Field};

use crate::id::{Column, ColumnId};
use crate::invariant::{Invariant, broken};
use crate::plan::Shown;
use crate::statement::{
    Assignment, Insert, InsertMode, Merge, MergeAction, MergeWhen, Query, Statement, Update,
};
use crate::table::{Scan, ScanSource};
use crate::text::nesting;

pub fn validate(statement: &Statement) -> Result<(), Error> {
    let depth = nesting(statement)?;
    with_depth(depth, || Check::default().statement(statement))?
}

struct Scope<'a> {
    shown: Vec<Shown<'a>>,
    used: BTreeSet<ColumnId>,
}

#[derive(Default)]
struct Check<'a> {
    produced: HashSet<ColumnId>,
    row_ids: HashSet<ColumnId>,
    scopes: Vec<Scope<'a>>,
    variables: Vec<Shown<'a>>,
    path: Vec<&'static str>,
}

fn same_type(found: &DataType, wanted: &DataType) -> bool {
    found.equals_ignore_compatible_nullability(wanted)
}

fn ordinal(value: u32) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

impl<'a> Check<'a> {
    fn at(&self) -> String {
        if self.path.is_empty() {
            return "the statement".to_string();
        }
        self.path.join("/")
    }

    fn fail(&self, invariant: Invariant, detail: String) -> Error {
        broken(invariant, &self.at(), detail)
    }

    fn produce(&mut self, column: &Column) -> Result<(), Error> {
        if self.produced.insert(column.id) {
            return Ok(());
        }
        Err(self.fail(
            Invariant::OneProducer,
            format!("{}#{} has a second producer", column.label, column.id.get()),
        ))
    }

    fn boolean(&self, what: &str, data_type: &DataType) -> Result<(), Error> {
        if matches!(data_type, DataType::Boolean) {
            return Ok(());
        }
        Err(self.fail(
            Invariant::Types,
            format!(
                "{what} has the type {}, not boolean",
                data_type.simple_string()
            ),
        ))
    }

    fn statement(&mut self, statement: &'a Statement) -> Result<(), Error> {
        self.path.push(statement.kind().name());
        match statement {
            Statement::Query(query) => self.query(query)?,
            Statement::Insert(insert) => self.insert(insert)?,
            Statement::Delete(delete) => {
                let shown = self.target(&delete.target)?;
                self.condition("the condition", &delete.condition, &shown)?;
            }
            Statement::Update(update) => self.update(update)?,
            Statement::Merge(merge) => self.merge(merge)?,
        }
        self.path.pop();
        Ok(())
    }

    fn condition(
        &mut self,
        what: &str,
        condition: &'a crate::expr::Expr,
        sees: &[Shown<'a>],
    ) -> Result<(), Error> {
        self.expr(condition, sees)?;
        self.boolean(what, &condition.data_type())
    }

    fn query(&mut self, query: &'a Query) -> Result<(), Error> {
        let shown = self.plan(&query.input)?;
        for column in &query.columns {
            if self.row_ids.contains(&column.id) {
                return Err(self.fail(
                    Invariant::RowChange,
                    format!(
                        "the output names the row identifier #{} as {:?}",
                        column.id.get(),
                        column.name
                    ),
                ));
            }
            if !shown.iter().any(|s| s.id == column.id) {
                return Err(self.fail(
                    Invariant::OutputNames,
                    format!(
                        "the output names #{} as {:?}, which its input does not show",
                        column.id.get(),
                        column.name
                    ),
                ));
            }
        }
        Ok(())
    }

    fn scan(&mut self, scan: &'a Scan) -> Result<Vec<Shown<'a>>, Error> {
        let table = &scan.table;
        let mut shown = Vec::with_capacity(scan.columns.len());
        for scan_column in &scan.columns {
            let column = &scan_column.column;
            let field = match &scan_column.source {
                ScanSource::Field(index) => Some(("field", table.field(*index), *index)),
                ScanSource::Metadata(index) => {
                    Some(("metadata field", table.metadata_field(*index), *index))
                }
                ScanSource::RowId => None,
            };
            if let Some((what, found, index)) = field {
                let Some(found) = found else {
                    return Err(self.fail(
                        Invariant::ByReference,
                        format!(
                            "{}#{} reads {what} {index}, which the table does not have",
                            column.label,
                            column.id.get()
                        ),
                    ));
                };
                if !column.data_type.equals_exact(found.data_type())
                    || column.nullable != found.nullable()
                {
                    return Err(self.fail(
                        Invariant::ByReference,
                        format!(
                            "{}#{} is {} {}, but the table's {what} {index} is {} {}",
                            column.label,
                            column.id.get(),
                            column.data_type.simple_string(),
                            nullability(column.nullable),
                            found.data_type().simple_string(),
                            nullability(found.nullable())
                        ),
                    ));
                }
            } else {
                self.row_ids.insert(column.id);
            }
            self.produce(column)?;
            shown.push(Shown {
                id: column.id,
                data_type: &column.data_type,
                nullable: column.nullable,
            });
        }
        Ok(shown)
    }

    fn target(&mut self, scan: &'a Scan) -> Result<Vec<Shown<'a>>, Error> {
        self.path.push("target");
        let shown = self.scan(scan)?;
        let row_ids = scan.row_ids().count();
        if row_ids != 1 {
            return Err(self.fail(
                Invariant::RowChange,
                format!("the target scan holds {row_ids} row identifiers, not one"),
            ));
        }
        self.path.pop();
        Ok(shown)
    }

    fn insert(&mut self, insert: &'a Insert) -> Result<(), Error> {
        let shown = self.plan(&insert.source)?;
        let fields = insert.table.schema.fields();
        if insert.values.len() != fields.len() {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "the insertion gives {} values for {} fields",
                    insert.values.len(),
                    fields.len()
                ),
            ));
        }
        for (id, field) in insert.values.iter().zip(fields) {
            if self.row_ids.contains(id) {
                return Err(self.fail(
                    Invariant::RowChange,
                    format!("the row identifier #{} is written as a value", id.get()),
                ));
            }
            let Some(value) = shown.iter().find(|s| s.id == *id) else {
                return Err(self.fail(
                    Invariant::OneProducer,
                    format!("#{} is not shown by the insertion's source", id.get()),
                ));
            };
            self.stores(
                field,
                value.data_type,
                value.nullable,
                &format!("#{}", id.get()),
            )?;
        }
        if let InsertMode::OverwriteWhere(replace) = &insert.mode {
            if !tables_equal(&replace.target.table, &insert.table) {
                return Err(self.fail(
                    Invariant::ByReference,
                    "the replace condition reads another table than the target".to_string(),
                ));
            }
            self.path.push("replace");
            let target = self.scan(&replace.target)?;
            self.condition("the replace condition", &replace.condition, &target)?;
            self.path.pop();
        }
        Ok(())
    }

    fn stores(
        &self,
        field: &Field,
        data_type: &DataType,
        nullable: bool,
        what: &str,
    ) -> Result<(), Error> {
        if !same_type(data_type, field.data_type()) {
            return Err(self.fail(
                Invariant::Types,
                format!(
                    "{what} of the type {} is stored into {:?} of the type {}",
                    data_type.simple_string(),
                    field.name(),
                    field.data_type().simple_string()
                ),
            ));
        }
        if nullable && !field.nullable() {
            return Err(self.fail(
                Invariant::Types,
                format!("{what} may be null and {:?} may not", field.name()),
            ));
        }
        Ok(())
    }

    fn assigned_field(&self, scan: &Scan, assignment: &Assignment) -> Result<Field, Error> {
        let Some(top) = scan.table.field(assignment.field) else {
            return Err(self.fail(
                Invariant::ByReference,
                format!(
                    "an assignment names field {}, which the table does not have",
                    assignment.field
                ),
            ));
        };
        let mut current = top.clone();
        for step in &assignment.path {
            let next = match current.data_type() {
                DataType::Struct(fields) => fields.get(ordinal(*step)).cloned(),
                DataType::Null
                | DataType::Boolean
                | DataType::Byte
                | DataType::Short
                | DataType::Integer
                | DataType::Long
                | DataType::Float
                | DataType::Double
                | DataType::Decimal(_)
                | DataType::String(_)
                | DataType::Char(_)
                | DataType::Varchar(_)
                | DataType::Binary
                | DataType::Date
                | DataType::Timestamp
                | DataType::TimestampNtz
                | DataType::TimestampNs
                | DataType::TimestampTzNs
                | DataType::Time(_)
                | DataType::CalendarInterval
                | DataType::YearMonthInterval(_)
                | DataType::DayTimeInterval(_)
                | DataType::Array { .. }
                | DataType::Map { .. }
                | DataType::Variant
                | DataType::Geometry(_)
                | DataType::Geography(_) => None,
            };
            let Some(next) = next else {
                return Err(self.fail(
                    Invariant::ByReference,
                    format!(
                        "an assignment's path step {step} is not a field of {:?}",
                        current.name()
                    ),
                ));
            };
            current = next;
        }
        Ok(current)
    }

    fn assignments(
        &mut self,
        scan: &'a Scan,
        assignments: &'a [Assignment],
        sees: &[Shown<'a>],
    ) -> Result<(), Error> {
        let mut targets: Vec<Vec<u32>> = Vec::with_capacity(assignments.len());
        for assignment in assignments {
            let field = self.assigned_field(scan, assignment)?;
            let mut target = vec![assignment.field];
            target.extend(assignment.path.iter().copied());
            if let Some(other) = targets
                .iter()
                .find(|other| other.starts_with(&target) || target.starts_with(other))
            {
                return Err(self.fail(
                    Invariant::RowChange,
                    format!("two assignments write the same place: {other:?} and {target:?}"),
                ));
            }
            targets.push(target);
            self.expr(&assignment.value, sees)?;
            let nullable = assignment.value.nullable();
            if assignment.null_check && (!nullable || field.nullable()) {
                return Err(self.fail(
                    Invariant::RowChange,
                    format!(
                        "field {} checks for null a value that needs no check",
                        assignment.field
                    ),
                ));
            }
            self.stores(
                &field,
                &assignment.value.data_type(),
                nullable && !assignment.null_check,
                "an assigned value",
            )?;
        }
        Ok(())
    }

    fn update(&mut self, update: &'a Update) -> Result<(), Error> {
        let shown = self.target(&update.target)?;
        self.condition("the condition", &update.condition, &shown)?;
        self.assignments(&update.target, &update.assignments, &shown)
    }

    fn merge(&mut self, merge: &'a Merge) -> Result<(), Error> {
        let target = self.target(&merge.target)?;
        self.path.push("source");
        let source = self.plan(&merge.source)?;
        self.path.pop();
        let mut both = target.clone();
        both.extend(source.iter().copied());
        self.condition("the merge condition", &merge.on, &both)?;
        for clause in &merge.clauses {
            let sees = match clause.when {
                MergeWhen::Matched => both.clone(),
                MergeWhen::NotMatched => source.clone(),
                MergeWhen::NotMatchedBySource => target.clone(),
            };
            self.path.push(match clause.when {
                MergeWhen::Matched => "matched",
                MergeWhen::NotMatched => "not matched",
                MergeWhen::NotMatchedBySource => "not matched by source",
            });
            if let Some(condition) = &clause.condition {
                self.condition("a clause condition", condition, &sees)?;
            }
            match (&clause.action, clause.when) {
                (
                    MergeAction::Delete | MergeAction::Update(_),
                    MergeWhen::Matched | MergeWhen::NotMatchedBySource,
                )
                | (MergeAction::Insert(_), MergeWhen::NotMatched) => {}
                (MergeAction::Delete | MergeAction::Update(_), MergeWhen::NotMatched)
                | (MergeAction::Insert(_), MergeWhen::Matched | MergeWhen::NotMatchedBySource) => {
                    return Err(self.fail(
                        Invariant::RowChange,
                        "the clause's action does not fit when it applies".to_string(),
                    ));
                }
            }
            match &clause.action {
                MergeAction::Delete => {}
                MergeAction::Update(assignments) => {
                    self.assignments(&merge.target, assignments, &sees)?;
                }
                MergeAction::Insert(assignments) => {
                    self.inserted(&merge.target, assignments)?;
                    self.assignments(&merge.target, assignments, &sees)?;
                }
            }
            self.path.pop();
        }
        Ok(())
    }

    fn inserted(&self, scan: &Scan, assignments: &[Assignment]) -> Result<(), Error> {
        let count = scan.table.schema.fields().len();
        let mut fields: Vec<u32> = assignments.iter().map(|a| a.field).collect();
        fields.sort_unstable();
        let whole = assignments.iter().all(|a| a.path.is_empty());
        let every = fields.len() == count
            && fields
                .iter()
                .enumerate()
                .all(|(index, field)| ordinal(*field) == index);
        if whole && every {
            return Ok(());
        }
        Err(self.fail(
            Invariant::RowChange,
            format!("an inserted row sets fields {fields:?}, not each of the {count} fields once"),
        ))
    }
}

fn nullability(nullable: bool) -> &'static str {
    if nullable { "nullable" } else { "not null" }
}

fn tables_equal(left: &crate::table::TableRef, right: &crate::table::TableRef) -> bool {
    left == right
}

#[cfg(test)]
mod tests;
