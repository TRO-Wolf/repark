use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::common::{Column, DFSchema, DataFusionError};
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::{
    EmptyRelation, Expr as Built, ExprSchemable, JoinType, LogicalPlan, LogicalPlanBuilder,
    TableSource, Values as DataFusionValues,
};
use repark_plan_logical::{
    Aggregate, CatalogRef, Grouping, Join, JoinKind, Plan, ProjectItem, Scan, ScanSource, Selector,
    SetKind, SetOperation, Shown, Values,
};
use repark_types::DataType;

use crate::combine;
use crate::functions::Functions;
use crate::names::Naming;
use crate::types;

pub(crate) const DEPTH: usize = 512;

pub trait Tables: Sync {
    fn source(&self, catalog: Option<&str>, name: &[String]) -> Option<Arc<dyn TableSource>>;

    fn falls_back(&self, _catalog: Option<&str>, _name: &[String]) -> Option<String> {
        None
    }
}

pub(crate) enum Stop {
    Not(String),
    Fail(DataFusionError),
}

impl Stop {
    pub(crate) fn not(what: String) -> Stop {
        Stop::Not(what)
    }
}

impl From<DataFusionError> for Stop {
    fn from(error: DataFusionError) -> Self {
        Stop::Fail(error)
    }
}

pub(crate) type Step<T> = Result<T, Stop>;

pub(crate) fn deeper(depth: usize) -> Step<usize> {
    if depth >= DEPTH {
        return Err(Stop::not(format!("a plan deeper than {DEPTH}")));
    }
    Ok(depth + 1)
}

pub(crate) struct Expected {
    pub(crate) data_type: DataType,
    pub(crate) nullable: BTreeSet<bool>,
}

pub(crate) struct Translator<'a> {
    pub(crate) naming: Naming,
    pub(crate) functions: &'a Functions,
    pub(crate) state: &'a SessionState,
    tables: &'a dyn Tables,
    pub(crate) expected: HashMap<u64, Expected>,
    pub(crate) labels: HashMap<u64, String>,
    pub(crate) relations: Vec<String>,
    pub(crate) union_inputs: HashMap<u64, Vec<u64>>,
    pub(crate) scope: Arc<DFSchema>,
}

impl<'a> Translator<'a> {
    pub(crate) fn new(
        naming: Naming,
        functions: &'a Functions,
        state: &'a SessionState,
        tables: &'a dyn Tables,
    ) -> Self {
        Translator {
            naming,
            functions,
            state,
            tables,
            expected: HashMap::new(),
            labels: HashMap::new(),
            relations: Vec::new(),
            union_inputs: HashMap::new(),
            scope: Arc::new(DFSchema::empty()),
        }
    }

    pub(crate) fn plan<'p>(
        &mut self,
        plan: &'p Plan,
        depth: usize,
    ) -> Step<(LogicalPlan, Vec<Shown<'p>>)> {
        let depth = deeper(depth)?;
        let mut inputs = Vec::new();
        let mut built = Vec::new();
        for input in plan.inputs() {
            let (translated, shows) = self.plan(input, depth)?;
            built.push(translated);
            inputs.push(shows);
        }
        let translated = self.node(plan, built, &inputs, depth)?;
        for column in plan.produced() {
            self.labels.insert(column.id.get(), column.label.clone());
        }
        let shows = plan.shows_from(inputs);
        for shown in &shows {
            self.expected
                .entry(shown.id.get())
                .or_insert_with(|| Expected {
                    data_type: shown.data_type.clone(),
                    nullable: BTreeSet::new(),
                })
                .nullable
                .insert(shown.nullable);
        }
        Ok((translated, shows))
    }

    fn node(
        &mut self,
        plan: &Plan,
        inputs: Vec<LogicalPlan>,
        shown: &[Vec<Shown<'_>>],
        depth: usize,
    ) -> Step<LogicalPlan> {
        self.scope = combine::scope(&inputs);
        let mut inputs = inputs.into_iter();
        let missing = || Stop::not(plan.kind().name().to_string());
        Ok(match plan {
            Plan::Scan(scan) => self.scan(scan)?,
            Plan::Values(values) => self.values(values, depth)?,
            Plan::Project(node) => {
                let items = self.items(&node.items, depth)?;
                LogicalPlanBuilder::from(inputs.next().ok_or_else(missing)?)
                    .project(items)?
                    .build()?
            }
            Plan::Filter(node) => {
                let condition = self.expr(&node.condition, depth)?;
                LogicalPlanBuilder::from(inputs.next().ok_or_else(missing)?)
                    .filter(condition)?
                    .build()?
            }
            Plan::Join(node) => {
                let left = inputs.next().ok_or_else(missing)?;
                let right = inputs.next().ok_or_else(missing)?;
                self.join(node, left, right, depth)?
            }
            Plan::Aggregate(node) => {
                self.aggregate_node(node, inputs.next().ok_or_else(missing)?, depth)?
            }
            Plan::Sort(node) => {
                let keys = self.sort_keys(&node.keys, depth)?;
                LogicalPlanBuilder::from(inputs.next().ok_or_else(missing)?)
                    .sort(keys)?
                    .build()?
            }
            Plan::Limit(node) => {
                let offset =
                    usize::try_from(node.offset).map_err(|_| Stop::not("Limit".to_string()))?;
                let fetch = match node.fetch {
                    Some(fetch) => {
                        Some(usize::try_from(fetch).map_err(|_| Stop::not("Limit".to_string()))?)
                    }
                    None => None,
                };
                LogicalPlanBuilder::from(inputs.next().ok_or_else(missing)?)
                    .limit(offset, fetch)?
                    .build()?
            }
            Plan::SetOperation(node) => {
                let all: Vec<LogicalPlan> = inputs.collect();
                self.set_operation(node, all, shown)?
            }
            Plan::Window(node) => {
                self.window_node(node, inputs.next().ok_or_else(missing)?, depth)?
            }
            Plan::Generate(node) => {
                let first = shown.first().map_or(&[][..], Vec::as_slice);
                self.generate_node(node, inputs.next().ok_or_else(missing)?, first, depth)?
            }
            Plan::DependentJoin(_) => {
                return Err(Stop::not(plan.kind().name().to_string()));
            }
        })
    }

    fn scan(&mut self, scan: &Scan) -> Step<LogicalPlan> {
        let table = &scan.table;
        if !matches!(table.selector, Selector::Current) {
            return Err(Stop::not("Scan of a selected version".to_string()));
        }
        let catalog = match &table.catalog {
            CatalogRef::Named(catalog) => Some(catalog.as_str()),
            CatalogRef::Session => None,
        };
        if let Some(construct) = self.tables.falls_back(catalog, &table.name) {
            return Err(Stop::not(construct));
        }
        let source = self
            .tables
            .source(catalog, &table.name)
            .ok_or_else(|| Stop::not("Scan of a relation the caller did not give".to_string()))?;
        let relation = self.naming.relation(self.relations.len());
        self.relations.push(table.name.join("."));
        let mut items = Vec::with_capacity(scan.columns.len());
        for column in &scan.columns {
            let ScanSource::Field(ordinal) = column.source else {
                return Err(Stop::not("Scan of a metadata column".to_string()));
            };
            let field = table
                .field(ordinal)
                .ok_or_else(|| Stop::not("Scan of a missing field".to_string()))?;
            let named = Column::new(Some(relation.clone()), field.name());
            items.push(Built::Column(named).alias(self.naming.id(column.column.id)));
        }
        Ok(LogicalPlanBuilder::scan(relation, source, None)?
            .project(items)?
            .build()?)
    }

    fn values(&mut self, values: &Values, depth: usize) -> Step<LogicalPlan> {
        if values.columns.is_empty() {
            return match values.rows.len() {
                1 => Ok(LogicalPlanBuilder::empty(true).build()?),
                _ => Err(Stop::not("Values without columns".to_string())),
            };
        }
        let mut fields = Vec::with_capacity(values.columns.len());
        for column in &values.columns {
            let data_type = types::arrow(&column.data_type).ok_or_else(|| {
                Stop::not(format!("Values of {}", column.data_type.simple_string()))
            })?;
            fields.push((
                None,
                Arc::new(datafusion::arrow::datatypes::Field::new(
                    self.naming.id(column.id),
                    data_type,
                    column.nullable,
                )),
            ));
        }
        let schema = Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?);
        if values.rows.is_empty() {
            return Ok(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema,
            }));
        }
        let mut rows = Vec::with_capacity(values.rows.len());
        for row in &values.rows {
            let mut built = Vec::with_capacity(row.len());
            for (value, column) in row.iter().zip(&values.columns) {
                if !types::represented(&value.data_type(), &column.data_type) {
                    return Err(Stop::not("Values of a cell of another type".to_string()));
                }
                built.push(self.expr(value, depth)?);
            }
            rows.push(built);
        }
        let tightened = rows.iter().any(|row| {
            row.iter().zip(schema.fields()).any(|(cell, field)| {
                cell.get_type(schema.as_ref())
                    .map_or(true, |seen| types::tightens(&seen, field.data_type()))
            })
        });
        let cast = if tightened {
            None
        } else {
            LogicalPlanBuilder::values_with_schema(rows.clone(), &schema)
                .and_then(LogicalPlanBuilder::build)
                .ok()
        };
        let values = match cast {
            Some(LogicalPlan::Values(cast)) => cast.values,
            _ => rows,
        };
        Ok(LogicalPlan::Values(DataFusionValues { schema, values }))
    }

    pub(crate) fn items(&mut self, items: &[ProjectItem], depth: usize) -> Step<Vec<Built>> {
        let mut seen = BTreeSet::new();
        let mut built = Vec::with_capacity(items.len());
        for item in items {
            if !seen.insert(item.id()) {
                continue;
            }
            built.push(match item {
                ProjectItem::Keep(reference) => self.naming.column(reference.id),
                ProjectItem::Define(definition) => self
                    .expr(&definition.value, depth)?
                    .alias(self.naming.id(definition.column.id)),
            });
        }
        Ok(built)
    }

    fn join(
        &mut self,
        node: &Join,
        left: LogicalPlan,
        right: LogicalPlan,
        depth: usize,
    ) -> Step<LogicalPlan> {
        let kind = match node.kind {
            JoinKind::Inner => JoinType::Inner,
            JoinKind::Left => JoinType::Left,
            JoinKind::Right => JoinType::Right,
            JoinKind::Full => JoinType::Full,
            JoinKind::Semi => JoinType::LeftSemi,
            JoinKind::Anti => JoinType::LeftAnti,
        };
        let builder = LogicalPlanBuilder::from(left);
        Ok(match &node.condition {
            Some(condition) => {
                let condition = self.expr(condition, depth)?;
                builder.join_on(right, kind, vec![condition])?.build()?
            }
            None if kind == JoinType::Inner => builder.cross_join(right)?.build()?,
            None => builder.join_on(right, kind, Vec::new())?.build()?,
        })
    }

    fn aggregate_node(
        &mut self,
        node: &Aggregate,
        input: LogicalPlan,
        depth: usize,
    ) -> Step<LogicalPlan> {
        if let Grouping::Sets { sets, id } = &node.grouping {
            return self.grouping_sets(node, input, (sets, id), depth);
        }
        let keys = self.items(&node.keys, depth)?;
        let mut calls = Vec::with_capacity(node.aggregates.len());
        for definition in &node.aggregates {
            calls.push(
                self.aggregate(&definition.call, depth)?
                    .alias(self.naming.id(definition.column.id)),
            );
        }
        Ok(LogicalPlanBuilder::from(input)
            .aggregate(keys, calls)?
            .build()?)
    }

    fn set_operation(
        &mut self,
        node: &SetOperation,
        inputs: Vec<LogicalPlan>,
        shown: &[Vec<Shown<'_>>],
    ) -> Step<LogicalPlan> {
        let union = node.kind == SetKind::Union;
        let inputs = if union {
            self.outputs_of(node, inputs, shown)?
        } else {
            combine::projected(inputs, &bound_types(node))?
        };
        let mut inputs = inputs.into_iter();
        let mut combined = inputs
            .next()
            .ok_or_else(|| Stop::not("SetOperation".to_string()))?;
        for next in inputs {
            combined = match (node.kind, node.distinct) {
                (SetKind::Union, false) => {
                    LogicalPlanBuilder::from(combined).union(next)?.build()?
                }
                (SetKind::Union, true) => LogicalPlanBuilder::from(combined)
                    .union_distinct(next)?
                    .build()?,
                (SetKind::Intersect, distinct) => {
                    LogicalPlanBuilder::intersect(combined, next, !distinct)?
                }
                (SetKind::Except, distinct) => {
                    LogicalPlanBuilder::except(combined, next, !distinct)?
                }
            };
        }
        if union {
            return Ok(combined);
        }
        if combined.schema().fields().len() != node.columns.len() {
            return Err(Stop::not("SetOperation of a different width".to_string()));
        }
        let fresh: Vec<Built> = combined
            .schema()
            .iter()
            .zip(&node.columns)
            .map(|((qualifier, field), column)| {
                Built::Column(Column::new(qualifier.cloned(), field.name()))
                    .alias(self.naming.id(column.id))
            })
            .collect();
        Ok(LogicalPlanBuilder::from(combined).project(fresh)?.build()?)
    }

    fn outputs_of(
        &mut self,
        node: &SetOperation,
        inputs: Vec<LogicalPlan>,
        shown: &[Vec<Shown<'_>>],
    ) -> Step<Vec<LogicalPlan>> {
        let mut parts = Vec::with_capacity(inputs.len());
        for (input, columns) in inputs.into_iter().zip(shown) {
            if columns.len() != node.columns.len() {
                return Err(Stop::not("SetOperation of a different width".to_string()));
            }
            let (below, sources) = self.sources(input, columns);
            for (one, column) in columns.iter().zip(&node.columns) {
                self.union_inputs
                    .entry(column.id.get())
                    .or_default()
                    .push(one.id.get());
            }
            parts.push((below, sources));
        }
        let found: Vec<Vec<_>> = parts
            .iter()
            .map(|(below, sources)| {
                sources
                    .iter()
                    .map(|source| source.get_type(below.schema()).ok())
                    .collect()
            })
            .collect();
        let targets = combine::columns(&found, &bound_types(node));
        let mut mapped = Vec::with_capacity(parts.len());
        for ((below, sources), targets) in parts.into_iter().zip(targets) {
            let items: Vec<Built> = sources
                .into_iter()
                .zip(targets)
                .zip(&node.columns)
                .map(|((source, target), column)| {
                    combine::cast(source, target).alias(self.naming.id(column.id))
                })
                .collect();
            mapped.push(LogicalPlanBuilder::from(below).project(items)?.build()?);
        }
        Ok(mapped)
    }

    fn sources(&self, input: LogicalPlan, columns: &[Shown<'_>]) -> (LogicalPlan, Vec<Built>) {
        let LogicalPlan::Projection(projection) = input else {
            let built = columns
                .iter()
                .map(|one| self.naming.column(one.id))
                .collect();
            return (input, built);
        };
        let named: HashMap<String, &Built> = projection
            .schema
            .iter()
            .zip(&projection.expr)
            .filter(|((qualifier, _), _)| qualifier.is_none())
            .map(|((_, field), expr)| (field.name().clone(), expr))
            .collect();
        let found: Option<Vec<Built>> = columns
            .iter()
            .map(|one| {
                named
                    .get(&self.naming.id(one.id))
                    .map(|expr| (*expr).clone().unalias())
            })
            .collect();
        if let Some(built) = found {
            return (Arc::unwrap_or_clone(projection.input), built);
        }
        let built = columns
            .iter()
            .map(|one| self.naming.column(one.id))
            .collect();
        (LogicalPlan::Projection(projection), built)
    }
}

fn bound_types(node: &SetOperation) -> Vec<Option<datafusion::arrow::datatypes::DataType>> {
    node.columns
        .iter()
        .map(|column| types::arrow(&column.data_type))
        .collect()
}
