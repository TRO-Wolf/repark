use repark_plan_logical::{
    Assignment, ColumnId, Delete, Insert, InsertMode, Merge, MergeAction, MergeClause, MergeWhen,
    Replace, Scan, Statement, Update,
};
use repark_types::{DataType, Field};

use super::{Col, Gen, clone_table, scan_shown, shown};

impl Gen {
    fn assignments(
        &mut self,
        depth: usize,
        scan: &Scan,
        sees: &[Col],
        all: bool,
    ) -> Vec<Assignment> {
        let fields = scan.table.schema.fields();
        let mut values = Vec::new();
        for (index, field) in fields.iter().enumerate() {
            if !(all || self.rng.chance(50) || (values.is_empty() && index + 1 == fields.len())) {
                continue;
            }
            let path = if !all
                && matches!(field.data_type(), DataType::Struct(_))
                && self.rng.chance(50)
            {
                vec![u32::try_from(self.rng.below(2)).unwrap()]
            } else {
                Vec::new()
            };
            let (data_type, not_null) = assigned(field, &path);
            let value = self.typed(depth, sees, &data_type, not_null);
            values.push(Assignment {
                field: u32::try_from(index).unwrap(),
                path,
                value,
                null_check: false,
            });
        }
        values
    }

    #[expect(clippy::too_many_lines, reason = "one arm per statement kind")]
    pub fn statement(&mut self, depth: usize) -> Statement {
        let expr_depth = depth.min(2);
        match self.rng.below(10) {
            0 | 1 => {
                let table = self.table();
                let input = self.plan(depth);
                let sees = shown(&input);
                let items = table
                    .schema
                    .fields()
                    .iter()
                    .map(|field| {
                        let value =
                            self.typed(expr_depth, &sees, field.data_type(), !field.nullable());
                        let column = self.column(field.data_type().clone(), value.nullable());
                        column.define(value)
                    })
                    .collect();
                let source = input.project(items);
                let values = source.shows().iter().map(|s| s.id).collect();
                let mode = match self.rng.below(4) {
                    0 => InsertMode::Append,
                    1 => InsertMode::OverwriteAll,
                    2 => InsertMode::OverwriteDynamic,
                    _ => {
                        let target = self.scan(clone_table(&table), false);
                        let target_shown: Vec<Col> = scan_shown(&target);
                        let condition = self.boolean(expr_depth, &target_shown);
                        InsertMode::OverwriteWhere(Box::new(Replace { target, condition }))
                    }
                };
                Statement::Insert(Insert {
                    table,
                    source,
                    values,
                    mode,
                })
            }
            2 => {
                let table = self.table();
                let target = self.scan(table, true);
                let sees = scan_shown(&target);
                let condition = self.boolean(expr_depth, &sees);
                Statement::Delete(Delete { target, condition })
            }
            3 => {
                let table = self.table();
                let target = self.scan(table, true);
                let sees = scan_shown(&target);
                let condition = self.boolean(expr_depth, &sees);
                let assignments = self.assignments(expr_depth, &target, &sees, false);
                Statement::Update(Update {
                    target,
                    condition,
                    assignments,
                })
            }
            4 => {
                let table = self.table();
                let target = self.scan(table, true);
                let target_shown = scan_shown(&target);
                let source = self.plan(depth.saturating_sub(1));
                let source_shown = shown(&source);
                let mut both = target_shown.clone();
                both.extend(source_shown.iter().cloned());
                let on = self.boolean(expr_depth, &both);
                let clauses = (0..=self.rng.below(3))
                    .map(|_| {
                        let when = [
                            MergeWhen::Matched,
                            MergeWhen::NotMatched,
                            MergeWhen::NotMatchedBySource,
                        ][self.rng.below(3)];
                        let sees = match when {
                            MergeWhen::Matched => both.clone(),
                            MergeWhen::NotMatched => source_shown.clone(),
                            MergeWhen::NotMatchedBySource => target_shown.clone(),
                        };
                        let condition = if self.rng.chance(50) {
                            Some(self.boolean(expr_depth, &sees))
                        } else {
                            None
                        };
                        let action = match (when, self.rng.below(2)) {
                            (MergeWhen::NotMatched, _) => MergeAction::Insert(
                                self.assignments(expr_depth, &target, &sees, true),
                            ),
                            (MergeWhen::Matched | MergeWhen::NotMatchedBySource, 0) => {
                                MergeAction::Delete
                            }
                            (MergeWhen::Matched | MergeWhen::NotMatchedBySource, _) => {
                                MergeAction::Update(
                                    self.assignments(expr_depth, &target, &sees, false),
                                )
                            }
                        };
                        MergeClause {
                            when,
                            condition,
                            action,
                        }
                    })
                    .collect();
                Statement::Merge(Box::new(Merge {
                    target,
                    source,
                    on,
                    clauses,
                }))
            }
            _ => {
                let input = self.plan(depth);
                let sees = shown(&input);
                let mut outputs: Vec<(ColumnId, String)> = Vec::new();
                for c in &sees {
                    if !self.row_ids.contains(&c.id) && self.rng.chance(70) {
                        outputs.push((
                            c.id,
                            ["k", "k", "v", "", "名"][self.rng.below(5)].to_string(),
                        ));
                    }
                }
                let names: Vec<(ColumnId, &str)> = outputs
                    .iter()
                    .map(|(id, name)| (*id, name.as_str()))
                    .collect();
                Statement::query(input, &names)
            }
        }
    }
}

fn assigned(field: &Field, path: &[u32]) -> (DataType, bool) {
    let mut current = field.clone();
    for step in path {
        if let DataType::Struct(fields) = current.data_type() {
            current = fields[usize::try_from(*step).unwrap()].clone();
        }
    }
    (current.data_type().clone(), !current.nullable())
}
