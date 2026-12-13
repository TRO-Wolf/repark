use repark_analyzer::{AssignmentFault, ChangeRefusal, ChangeRules};
use repark_error::Error;
use repark_function_api::{Mode, Setting};
use repark_types::DataType;

use crate::coercion::store_assignable;
use crate::relations::spark_error;

pub struct SparkChanges;

pub static SPARK_CHANGES: SparkChanges = SparkChanges;

fn path(parts: &[String]) -> String {
    parts
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

fn sql_type(data_type: &DataType) -> String {
    format!("\"{}\"", data_type.sql())
}

fn fault(fault: &AssignmentFault<'_>) -> String {
    match fault {
        AssignmentFault::Multiple { column, values } => format!(
            "Multiple assignments for '{}': {}",
            column.join("."),
            values.join(", ")
        ),
        AssignmentFault::Conflicting {
            column,
            assignments,
        } => format!(
            "Conflicting assignments for '{}': {}",
            column.join("."),
            assignments.join(", ")
        ),
        AssignmentFault::Missing { column } => format!("No assignment for '{column}'"),
        AssignmentFault::Nested { assignments } => format!(
            "INSERT assignment keys cannot be nested fields: {}",
            assignments.join(", ")
        ),
    }
}

#[must_use]
pub fn refusal_parameters(
    refusal: &ChangeRefusal<'_>,
) -> (&'static str, Vec<(&'static str, String)>) {
    match refusal {
        ChangeRefusal::Unsafe { column, from, to } => (
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
            vec![
                ("tableName", "``".to_string()),
                ("colName", path(column)),
                ("srcType", sql_type(from)),
                ("targetType", sql_type(to)),
            ],
        ),
        ChangeRefusal::Assignments { written, faults } => {
            let mut errors = String::new();
            for one in *faults {
                errors.push_str("\n- ");
                errors.push_str(&fault(one));
            }
            let written: Vec<String> = written.iter().map(|text| format!("\"{text}\"")).collect();
            (
                "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS",
                vec![("sqlExpr", written.join(", ")), ("errors", errors)],
            )
        }
        ChangeRefusal::Unresolved { name, candidates } => (
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            vec![
                ("objectName", (*name).to_string()),
                ("proposal", crate::precedence::by_name(candidates)),
            ],
        ),
    }
}

impl ChangeRules for SparkChanges {
    fn store(&self, from: &DataType, to: &DataType, mode: &Mode) -> Option<Mode> {
        if !store_assignable(from, to) {
            return None;
        }
        let mut settings: Vec<Setting> = mode
            .settings()
            .iter()
            .filter(|setting| !matches!(setting, Setting::Ansi(_)))
            .cloned()
            .collect();
        settings.push(Setting::Ansi(true));
        Mode::new(settings)
            .ok()
            .map(|mode| mode.restrict(&[repark_function_api::Facet::Ansi]))
    }

    fn refuse(&self, refusal: &ChangeRefusal<'_>) -> Error {
        let (name, parameters) = refusal_parameters(refusal);
        spark_error(name, &parameters)
    }
}
