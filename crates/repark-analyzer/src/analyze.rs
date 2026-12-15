use repark_conf::Snapshot;
use repark_conf::keys::CASE_SENSITIVE;
use repark_connector_api::{Context, RelationLookup, RelationName};
use repark_error::Error;
use repark_error::stack::{PLAN_NESTING_LIMIT, with_depth};
use repark_function_api::{Coercion, FunctionLookup, Mode};
use repark_plan_logical::{Ids, OutputColumn, Query, Statement as Bound, nesting};
use repark_plan_spec::{Origin, Relation, RelationKind, Statement, StatementKind, Visit, Walk};

use crate::lookup::Lookup;
use crate::reach::reach;
use crate::rules::{Dialect, Rules, TypeRules};
use crate::unsupported::{Unsupported, not_supported_yet};

pub struct Inputs<'a> {
    pub relations: &'a (dyn RelationLookup + Sync),
    pub context: &'a Context,
    pub views: &'a ViewBodies,
    pub functions: &'a (dyn FunctionLookup + Sync),
    pub dialect: &'a (dyn Dialect + Sync),
    pub settings: &'a Snapshot,
    pub variables: &'a [String],
    pub text: Option<&'a str>,
}

#[derive(Default)]
pub struct ViewBodies {
    bodies: Vec<(RelationName, Relation)>,
}

impl ViewBodies {
    #[must_use]
    pub fn new() -> ViewBodies {
        ViewBodies::default()
    }

    pub fn add(&mut self, name: RelationName, body: Relation) {
        if self.body(&name).is_none() {
            self.bodies.push((name, body));
        }
    }

    #[must_use]
    pub fn body(&self, name: &RelationName) -> Option<&Relation> {
        self.bodies
            .iter()
            .find(|(known, _)| known == name)
            .map(|(_, body)| body)
    }
}

pub(crate) struct Binder<'a> {
    pub inputs: &'a Inputs<'a>,
    pub context: Context,
    pub case_sensitive: bool,
    pub ids: Ids,
    pub mode: Mode,
    pub rules: Rules<'a>,
    pub depth: usize,
    pub aliases: Vec<String>,
    pub expansions: usize,
    pub fallbacks: Option<Vec<crate::sort::Fallback>>,
    pub collected: Option<Vec<repark_plan_logical::AggregateDef>>,
    pub misplaced: Option<crate::rules::Misplaced>,
    pub group_aliases: Option<Vec<(String, repark_plan_spec::Expr)>>,
    pub aggregate_input: Option<crate::scope::ScopeStack>,
    pub windows: Option<Vec<repark_plan_logical::WindowDef>>,
    pub window_place: Option<crate::rules::WindowPlace>,
    pub named_windows: Vec<(String, repark_plan_spec::WindowSpec)>,
    pub visible: Vec<std::rc::Rc<repark_plan_spec::Cte>>,
    pub outer: Vec<crate::scope::ScopeStack>,
    pub having_aliases: Vec<String>,
    pub own_where: Vec<*const repark_plan_spec::Expr>,
    pub own_items: Vec<*const [repark_plan_spec::Expr]>,
    pub reaching: bool,
    pub generated: Option<Vec<crate::generate::Generated>>,
    pub generator_place: Option<crate::rules::GeneratorPlace>,
    pub asks: Option<crate::group::grouping::Asks>,
    pub lambdas: Vec<repark_plan_logical::Column>,
    pub lateral: Option<usize>,
    pub laterals: Option<(usize, Vec<crate::group::Slot>)>,
    pub lateral_reads: usize,
    pub expression: Option<(usize, Option<crate::rules::SubqueryPlace>)>,
    pub table_arguments: bool,
    pub metadata: crate::metadata::Metadata,
    pub stand_ins: Vec<(usize, usize)>,
    pub nanos: crate::nanos::Reached,
}

impl<'a> Binder<'a> {
    pub(crate) fn new(inputs: &'a Inputs<'a>, origin: &Origin) -> Result<Binder<'a>, Error> {
        let rules = inputs
            .dialect
            .rules(inputs.settings)
            .map_err(|what| not_supported_yet(&what, origin, inputs.text))?;
        Ok(Binder {
            inputs,
            context: inputs.context.clone(),
            case_sensitive: inputs.settings.get(&CASE_SENSITIVE),
            ids: Ids::starting_at(1),
            mode: rules.mode.clone(),
            rules,
            depth: 0,
            aliases: Vec::new(),
            expansions: 0,
            fallbacks: None,
            collected: None,
            misplaced: None,
            group_aliases: None,
            aggregate_input: None,
            windows: None,
            window_place: None,
            named_windows: Vec::new(),
            visible: Vec::new(),
            outer: Vec::new(),
            having_aliases: Vec::new(),
            own_where: Vec::new(),
            own_items: Vec::new(),
            reaching: false,
            generated: None,
            generator_place: None,
            asks: None,
            lambdas: Vec::new(),
            lateral: None,
            laterals: None,
            lateral_reads: 0,
            expression: None,
            table_arguments: false,
            metadata: crate::metadata::Metadata::default(),
            stand_ins: Vec::new(),
            nanos: crate::nanos::Reached::No,
        })
    }

    pub(crate) fn types(&self) -> &dyn TypeRules {
        self.rules.types.as_ref()
    }

    pub(crate) fn coercion(&self) -> &dyn Coercion {
        self.rules.coercion.as_ref()
    }

    pub(crate) fn lookup(&self) -> Lookup<'a> {
        Lookup {
            names: self.inputs.dialect.names(),
            identifiers: self.inputs.dialect.identifiers(),
            case_sensitive: self.case_sensitive,
            soft: self.fallbacks.is_some()
                && self.inputs.dialect.sorts().on_failure() == crate::rules::OnFailure::FallThrough,
        }
    }

    pub(crate) fn refuse(&self, what: &Unsupported, origin: &Origin) -> Error {
        not_supported_yet(what, origin, self.inputs.text)
    }

    pub(crate) fn place(&self, error: Error, origin: &Origin) -> Error {
        crate::unsupported::placed(error, origin, self.inputs.text)
    }

    pub(crate) fn enter(&mut self, origin: &Origin) -> Result<(), Error> {
        self.depth = self.depth.saturating_add(1);
        if self.depth > PLAN_NESTING_LIMIT {
            return Err(self.refuse(&Unsupported::Nesting, origin));
        }
        Ok(())
    }

    pub(crate) fn stacks(&self, count: usize, origin: &Origin) -> Result<(), Error> {
        if self.depth.saturating_add(count) > PLAN_NESTING_LIMIT {
            return Err(self.refuse(&Unsupported::Nesting, origin));
        }
        Ok(())
    }

    pub(crate) fn leave(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }
}

pub fn analyze(statement: &Statement, inputs: &Inputs<'_>) -> Result<Bound, Error> {
    with_depth(PLAN_NESTING_LIMIT, || analyze_here(statement, inputs))?
}

pub fn analyze_reached(
    statement: &Statement,
    inputs: &Inputs<'_>,
    reached: usize,
) -> Result<Bound, Error> {
    with_depth(budget(statement, inputs.views, reached), || {
        analyze_here(statement, inputs)
    })?
}

pub(crate) fn budget(statement: &Statement, views: &ViewBodies, reached: usize) -> usize {
    if !views.bodies.is_empty() {
        return PLAN_NESTING_LIMIT;
    }
    let mut ctes = 0usize;
    let mut links = 0usize;
    statement.walk(&mut |visit| {
        if let Visit::Cte(_) = visit {
            ctes = ctes.saturating_add(1);
        }
        if let Visit::Relation(Relation {
            kind: RelationKind::SetOperation { .. },
            ..
        }) = visit
        {
            links = links.saturating_add(1);
        }
    });
    reached
        .saturating_add(links)
        .saturating_mul(ctes.saturating_add(1))
        .min(PLAN_NESTING_LIMIT)
}

fn analyze_here(statement: &Statement, inputs: &Inputs<'_>) -> Result<Bound, Error> {
    if let Some(changed) = changed(statement, inputs) {
        return changed;
    }
    let StatementKind::Query { query } = &statement.kind else {
        let changes = matches!(
            &statement.kind,
            StatementKind::Insert { .. } | StatementKind::MultiInsert { .. }
        );
        let what = if changes {
            Unsupported::RowChange(statement.kind.tag())
        } else {
            Unsupported::Statement(statement.kind.tag())
        };
        return Err(not_supported_yet(&what, &statement.origin, inputs.text));
    };
    reach(query, inputs.text)?;
    let mut binder = Binder::new(inputs, &statement.origin)?;
    let output = binder
        .query(query, &[])
        .map_err(|error| crate::precedence::winner(statement, query, inputs, error))
        .map_err(|error| crate::nanos::refused(&binder, error, &statement.origin))?;
    let bound = Bound::Query(Query {
        input: output.plan,
        columns: output
            .columns
            .into_iter()
            .map(|column| OutputColumn {
                id: column.id,
                name: column.name,
            })
            .collect(),
    });
    if nesting(&bound).is_err() {
        return Err(binder.refuse(&Unsupported::Nesting, &statement.origin));
    }
    if !check_plan(&binder, &bound) {
        return Err(binder.refuse(&Unsupported::TimeExpressionDisabled, &statement.origin));
    }
    crate::nanos::fence(&binder, &bound, &statement.origin)?;
    Ok(bound)
}

fn changed(statement: &Statement, inputs: &Inputs<'_>) -> Option<Result<Bound, Error>> {
    let origin = &statement.origin;
    if let StatementKind::Delete { target, condition } = &statement.kind {
        return Some(bound_change(statement, inputs, origin, |binder| {
            binder.delete(target, condition.as_ref(), origin)
        }));
    }
    if let StatementKind::Update {
        target,
        assignments,
        condition,
    } = &statement.kind
    {
        return Some(bound_change(statement, inputs, origin, |binder| {
            binder.update(target, assignments, condition.as_ref(), origin)
        }));
    }
    if let StatementKind::Merge {
        target,
        source,
        condition,
        clauses,
        schema_evolution,
    } = &statement.kind
    {
        return Some(bound_change(statement, inputs, origin, |binder| {
            if *schema_evolution {
                return Err(
                    binder.refuse(&crate::change::form("MERGE WITH SCHEMA EVOLUTION"), origin)
                );
            }
            binder.merge(target, source, condition, clauses, origin)
        }));
    }
    None
}

fn bound_change(
    statement: &Statement,
    inputs: &Inputs<'_>,
    origin: &Origin,
    run: impl FnOnce(&mut Binder<'_>) -> Result<Bound, Error>,
) -> Result<Bound, Error> {
    let mut binder = Binder::new(inputs, origin)?;
    let bound = run(&mut binder)
        .map_err(|error| crate::precedence::changed(statement, inputs, error))
        .map_err(|error| crate::nanos::refused(&binder, error, origin))?;
    if nesting(&bound).is_err() {
        return Err(binder.refuse(&Unsupported::Nesting, origin));
    }
    if !check_plan(&binder, &bound) {
        return Err(binder.refuse(&Unsupported::TimeExpressionDisabled, origin));
    }
    crate::nanos::fence(&binder, &bound, origin)?;
    Ok(bound)
}

fn values_has_late_call(
    values: &repark_plan_logical::Values,
    relations: &dyn crate::rules::RelationRules,
) -> bool {
    let mut pending: Vec<&repark_plan_logical::Expr> = values.rows.iter().flatten().collect();
    while let Some(current) = pending.pop() {
        if let repark_plan_logical::Expr::Call(call) = current
            && relations.evaluated_late(call.signature.id().name())
        {
            return true;
        }
        pending.extend(current.children());
    }
    false
}

fn check_plan(binder: &Binder<'_>, statement: &Bound) -> bool {
    let types = binder.types();
    let relations = binder.inputs.dialect.relations();
    let mut allowed = true;
    let mut early_inline_casts: Vec<*const repark_plan_logical::Expr> = Vec::new();
    repark_plan_logical::walk(statement, &mut |node| {
        if !allowed {
            return;
        }
        match node {
            repark_plan_logical::Node::Plan(repark_plan_logical::Plan::Values(values)) => {
                if !values_has_late_call(values, relations) {
                    for row in &values.rows {
                        for cell in row {
                            if matches!(
                                cell,
                                repark_plan_logical::Expr::Cast(cast)
                                    if cast.kind == repark_plan_logical::CastKind::Implicit
                            ) {
                                early_inline_casts.push(std::ptr::from_ref(cell));
                            }
                        }
                    }
                }
            }
            repark_plan_logical::Node::Plan(_) | repark_plan_logical::Node::Scan(_) => {}
            repark_plan_logical::Node::Expr(expr) => match expr {
                repark_plan_logical::Expr::Cast(cast) => {
                    if !early_inline_casts.contains(&std::ptr::from_ref(expr))
                        && !types.allow_cast(&cast.data_type)
                    {
                        allowed = false;
                    }
                }
                repark_plan_logical::Expr::Literal(repark_types::Scalar::Null(data_type)) => {
                    if !types.allow_cast(data_type) {
                        allowed = false;
                    }
                }
                repark_plan_logical::Expr::Call(call) => {
                    let described: Vec<repark_function_api::Argument> =
                        call.arguments.iter().map(crate::call::argument).collect();
                    if !types.allow_call(call.signature.id(), &described, call.signature.mode()) {
                        allowed = false;
                    }
                }
                repark_plan_logical::Expr::Column(_)
                | repark_plan_logical::Expr::Outer(_)
                | repark_plan_logical::Expr::Variable(_)
                | repark_plan_logical::Expr::Literal(_)
                | repark_plan_logical::Expr::Case(_)
                | repark_plan_logical::Expr::Field(_)
                | repark_plan_logical::Expr::Element(_)
                | repark_plan_logical::Expr::Lambda(_)
                | repark_plan_logical::Expr::Subquery(_) => {}
            },
        }
    });
    allowed
}

#[cfg(test)]
mod tests;
