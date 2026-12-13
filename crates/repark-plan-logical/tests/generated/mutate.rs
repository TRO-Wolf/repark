use repark_error::stack::PLAN_NESTING_LIMIT;
use repark_function_api::ResolvedSignature;
use repark_plan_logical::{
    Column, ColumnId, DependentKind, Expr, Grouping, Invariant, MergeAction, MergeWhen,
    OutputColumn, Plan, ProjectItem, ScanColumn, ScanSource, Statement,
};
use repark_types::DataType;

use super::generate::Gen;
use super::support::{exprs_mut, plan_tree_mut, plans_mut, scans_mut};

fn other_type(data_type: &DataType) -> DataType {
    if matches!(data_type, DataType::Integer) {
        DataType::Long
    } else {
        DataType::Integer
    }
}

fn nth_expr(
    statement: &mut Statement,
    g: &mut Gen,
    matches: &dyn Fn(&Expr) -> bool,
    change: &mut dyn FnMut(&mut Expr, &mut Gen),
) -> bool {
    let mut count = 0usize;
    exprs_mut(statement, &mut |value| {
        if matches(value) {
            count += 1;
        }
    });
    if count == 0 {
        return false;
    }
    let target = g.rng.below(count);
    let mut seen = 0usize;
    let mut done = false;
    exprs_mut(statement, &mut |value| {
        if matches(value) {
            if seen == target && !done {
                change(value, g);
                done = true;
            }
            seen += 1;
        }
    });
    done
}

fn produced_mut(plan: &mut Plan) -> Vec<&mut Column> {
    match plan {
        Plan::Scan(scan) => scan.columns.iter_mut().map(|c| &mut c.column).collect(),
        Plan::Values(values) => values.columns.iter_mut().collect(),
        Plan::Project(node) => node
            .items
            .iter_mut()
            .filter_map(|item| match item {
                ProjectItem::Define(definition) => Some(&mut definition.column),
                ProjectItem::Keep(_) => None,
            })
            .collect(),
        Plan::Aggregate(node) => {
            let mut all: Vec<&mut Column> = node
                .keys
                .iter_mut()
                .filter_map(|item| match item {
                    ProjectItem::Define(definition) => Some(&mut definition.column),
                    ProjectItem::Keep(_) => None,
                })
                .collect();
            if let Grouping::Sets { id, .. } = &mut node.grouping {
                all.push(id);
            }
            all.extend(node.aggregates.iter_mut().map(|a| &mut a.column));
            all
        }
        Plan::Window(node) => node.functions.iter_mut().map(|f| &mut f.column).collect(),
        Plan::Generate(node) => node.columns.iter_mut().collect(),
        Plan::SetOperation(node) => node.columns.iter_mut().collect(),
        Plan::DependentJoin(node) => match &mut node.kind {
            DependentKind::Mark(column) => vec![column],
            DependentKind::Inner
            | DependentKind::Left
            | DependentKind::Semi
            | DependentKind::Anti
            | DependentKind::Single => Vec::new(),
        },
        Plan::Filter(_) | Plan::Join(_) | Plan::Sort(_) | Plan::Limit(_) => Vec::new(),
    }
}

fn second_producer(statement: &mut Statement, g: &mut Gen) -> bool {
    let mut ids: Vec<ColumnId> = Vec::new();
    plans_mut(statement, &mut |plan| {
        ids.extend(produced_mut(plan).iter().map(|c| c.id));
    });
    if ids.len() < 2 {
        return false;
    }
    let from = g.rng.below(ids.len());
    let mut to = g.rng.below(ids.len());
    if to == from {
        to = (to + 1) % ids.len();
    }
    let (wanted, target) = (ids[from], ids[to]);
    let mut seen = 0usize;
    plans_mut(statement, &mut |plan| {
        for column in produced_mut(plan) {
            if seen == to && column.id == target {
                column.id = wanted;
            }
            seen += 1;
        }
    });
    true
}

fn fresh_reference(statement: &mut Statement, g: &mut Gen) -> bool {
    nth_expr(
        statement,
        g,
        &|e| matches!(e, Expr::Column(_)),
        &mut |e, g| {
            if let Expr::Column(r) = e {
                r.id = g.fresh();
            }
        },
    )
}

pub fn one_producer(statement: &mut Statement, g: &mut Gen) -> bool {
    if g.rng.chance(50) {
        second_producer(statement, g)
    } else {
        fresh_reference(statement, g)
    }
}

pub fn types(statement: &mut Statement, g: &mut Gen) -> bool {
    match g.rng.below(3) {
        0 => nth_expr(
            statement,
            g,
            &|e| matches!(e, Expr::Column(_) | Expr::Outer(_) | Expr::Variable(_)),
            &mut |e, _| {
                if let Expr::Column(r) | Expr::Variable(r) = e {
                    r.data_type = other_type(&r.data_type);
                } else if let Expr::Outer(r) = e {
                    r.data_type = other_type(&r.data_type);
                }
            },
        ),
        1 => nth_expr(
            statement,
            g,
            &|e| {
                matches!(e, Expr::Column(r) | Expr::Variable(r) if r.nullable)
                    || matches!(e, Expr::Outer(r) if r.nullable)
            },
            &mut |e, _| {
                if let Expr::Column(r) | Expr::Variable(r) = e {
                    r.nullable = false;
                } else if let Expr::Outer(r) = e {
                    r.nullable = false;
                }
            },
        ),
        _ => nth_expr(
            statement,
            g,
            &|e| matches!(e, Expr::Call(c) if !c.arguments.is_empty()),
            &mut |e, _| {
                if let Expr::Call(call) = e {
                    let s = &call.signature;
                    let mut arguments = s.arguments().to_vec();
                    arguments[0] = other_type(&arguments[0]);
                    call.signature = ResolvedSignature::new(
                        s.id().clone(),
                        arguments,
                        s.output().clone(),
                        s.mode().clone(),
                        s.can_fail(),
                    )
                    .unwrap();
                }
            },
        ),
    }
}

pub fn correlation(statement: &mut Statement, g: &mut Gen) -> bool {
    match g.rng.below(3) {
        0 => {
            let up = g.rng.chance(50);
            nth_expr(
                statement,
                g,
                &|e| matches!(e, Expr::Outer(_)),
                &mut |e, _| {
                    if let Expr::Outer(r) = e {
                        r.depth = if up || r.depth == 0 {
                            r.depth + 1
                        } else {
                            r.depth - 1
                        };
                    }
                },
            )
        }
        1 => {
            let mut done = false;
            let drop_from_join = g.rng.chance(50);
            if drop_from_join {
                plans_mut(statement, &mut |plan| {
                    if let Plan::DependentJoin(node) = plan
                        && !done
                        && !node.correlation.is_empty()
                    {
                        node.correlation.remove(0);
                        done = true;
                    }
                });
            }
            done || nth_expr(
                statement,
                g,
                &|e| matches!(e, Expr::Subquery(s) if !s.correlation.is_empty()),
                &mut |e, _| {
                    if let Expr::Subquery(s) = e {
                        s.correlation.pop();
                    }
                },
            )
        }
        _ => nth_expr(
            statement,
            g,
            &|e| matches!(e, Expr::Subquery(_)),
            &mut |e, g| {
                if let Expr::Subquery(s) = e {
                    let extra = g.fresh();
                    s.correlation.push(extra);
                }
            },
        ),
    }
}

pub fn row_change(statement: &mut Statement, g: &mut Gen) -> bool {
    let choice = g.rng.below(4);
    match statement {
        Statement::Query(query) => {
            let mut row_id = None;
            plan_tree_mut(&mut query.input, &mut |plan| {
                if let Plan::Scan(scan) = plan
                    && row_id.is_none()
                {
                    row_id = scan.row_ids().next().map(|c| c.id);
                }
            });
            let Some(row_id) = row_id else { return false };
            query.columns.push(OutputColumn {
                id: row_id,
                name: "_row_id".to_string(),
            });
            true
        }
        Statement::Update(update) if choice == 0 && !update.assignments.is_empty() => {
            let first = &update.assignments[0];
            let copy = repark_plan_logical::Assignment {
                field: first.field,
                path: first.path.clone(),
                value: first.value.clone(),
                null_check: false,
            };
            update.assignments.push(copy);
            true
        }
        Statement::Merge(merge) if choice == 0 && !merge.clauses.is_empty() => {
            let clause = &mut merge.clauses[0];
            clause.action = match clause.when {
                MergeWhen::NotMatched => MergeAction::Delete,
                MergeWhen::Matched | MergeWhen::NotMatchedBySource => {
                    MergeAction::Insert(Vec::new())
                }
            };
            true
        }
        Statement::Insert(_) => false,
        Statement::Delete(_) | Statement::Update(_) | Statement::Merge(_) => {
            let twice = choice == 1;
            let mut done = false;
            let extra = g.fresh();
            scans_mut(statement, &mut |scan, is_target| {
                if !is_target || done {
                    return;
                }
                if twice {
                    scan.columns.push(ScanColumn {
                        column: Column {
                            id: extra,
                            data_type: DataType::Long,
                            nullable: false,
                            label: "_row_id".to_string(),
                        },
                        source: ScanSource::RowId,
                    });
                } else {
                    scan.columns
                        .retain(|c| !matches!(c.source, ScanSource::RowId));
                }
                done = true;
            });
            done
        }
    }
}

pub fn by_reference(statement: &mut Statement, g: &mut Gen) -> bool {
    let mut scans: usize = 0;
    let wrong_type = g.rng.chance(50);
    let mut done = false;
    let mut first = |columns: &mut Vec<ScanColumn>, fields: usize| {
        if done {
            return;
        }
        if let Some(read) = columns
            .iter_mut()
            .find(|c| matches!(c.source, ScanSource::Field(_)))
        {
            if wrong_type {
                read.column.data_type = other_type(&read.column.data_type);
            } else {
                read.source = ScanSource::Field(u32::try_from(fields + 3).unwrap());
            }
            done = true;
        }
        scans += 1;
    };
    scans_mut(statement, &mut |scan, _| {
        let fields = scan.table.schema.fields().len();
        first(&mut scan.columns, fields);
    });
    plans_mut(statement, &mut |plan| {
        if let Plan::Scan(scan) = plan {
            let fields = scan.table.schema.fields().len();
            first(&mut scan.columns, fields);
        }
    });
    done
}

pub fn output_names(statement: &mut Statement, g: &mut Gen) -> bool {
    let Statement::Query(query) = statement else {
        return false;
    };
    let id = g.fresh();
    let at = g.rng.below(query.columns.len() + 1);
    query.columns.insert(
        at,
        OutputColumn {
            id,
            name: "k".to_string(),
        },
    );
    true
}

pub fn depth(statement: &mut Statement, g: &mut Gen) -> bool {
    let levels = PLAN_NESTING_LIMIT + 1 + g.rng.below(3);
    let mut done = false;
    let deepen = |plan: &mut Plan| {
        let mut current = std::mem::replace(plan, Plan::one_row());
        for _ in 0..levels {
            current = current.limit(0, None);
        }
        *plan = current;
    };
    match statement {
        Statement::Query(query) => {
            deepen(&mut query.input);
            done = true;
        }
        Statement::Insert(insert) => {
            deepen(&mut insert.source);
            done = true;
        }
        Statement::Merge(merge) => {
            deepen(&mut merge.source);
            done = true;
        }
        Statement::Delete(delete) => {
            let mut value = std::mem::replace(
                &mut delete.condition,
                Expr::Literal(repark_types::Scalar::Boolean(true)),
            );
            for _ in 0..levels {
                let nullable = value.nullable();
                value = value.cast(
                    DataType::Boolean,
                    nullable,
                    repark_plan_logical::CastKind::Implicit,
                    repark_function_api::Mode::default(),
                );
            }
            delete.condition = value;
            done = true;
        }
        Statement::Update(_) => {}
    }
    done
}

pub fn unwind(statement: Statement) {
    let mut plans: Vec<Plan> = Vec::new();
    let mut exprs: Vec<Expr> = Vec::new();
    match statement {
        Statement::Query(query) => plans.push(query.input),
        Statement::Insert(insert) => plans.push(insert.source),
        Statement::Merge(merge) => plans.push(merge.source),
        Statement::Delete(delete) => exprs.push(delete.condition),
        Statement::Update(update) => exprs.push(update.condition),
    }
    while let Some(plan) = plans.pop() {
        if let Plan::Limit(node) = plan {
            plans.push(*node.input);
        }
    }
    while let Some(value) = exprs.pop() {
        if let Expr::Cast(cast) = value {
            exprs.push(*cast.input);
        }
    }
}

pub type Mutator = fn(&mut Statement, &mut Gen) -> bool;

pub fn mutators() -> Vec<(Invariant, Mutator)> {
    vec![
        (Invariant::OneProducer, one_producer as Mutator),
        (Invariant::Types, types as Mutator),
        (Invariant::Correlation, correlation as Mutator),
        (Invariant::RowChange, row_change as Mutator),
        (Invariant::ByReference, by_reference as Mutator),
        (Invariant::OutputNames, output_names as Mutator),
        (Invariant::Depth, depth as Mutator),
    ]
}
