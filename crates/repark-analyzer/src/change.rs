use repark_connector_api::{Read, Reference, Relation as Described, RowChange, TableDescription};
use repark_error::Error;
use repark_plan_logical::{
    ColumnId, Delete, Expr as Bound, Merge, MergeAction, MergeClause, MergeWhen, Node, Plan, Scan,
    ScanSource, Statement as Planned, Update, walk,
};
use repark_plan_spec::{
    Assignment as Written, Expr, ExprKind, MergeAction as Action, MergeClause as Clause,
    MergeWhen as When, Origin, Relation, RelationKind, Visit, Walk,
};
use repark_types::Scalar;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::relation::stack_of;
use crate::rules::ChangeRefusal;
use crate::scope::{Access, Entry, ScopeStack};
use crate::unsupported::Unsupported;

mod align;

pub(crate) use align::Pair;

pub(crate) struct Target {
    pub scan: Scan,
    pub entry: Entry,
    pub hidden: Vec<ColumnId>,
}

pub(crate) struct Sides {
    pub target: ScopeStack,
    pub source: ScopeStack,
    pub both: ScopeStack,
}

pub(crate) fn form(what: &'static str) -> Unsupported {
    Unsupported::ChangeForm(what)
}

fn named(relation: &Relation) -> Option<(&repark_plan_spec::Name, bool)> {
    if let RelationKind::Table {
        name, time_travel, ..
    } = &relation.kind
    {
        return Some((name, time_travel.is_none()));
    }
    if let RelationKind::Alias { input, columns, .. } = &relation.kind
        && columns.is_empty()
    {
        return named(input);
    }
    None
}

impl Binder<'_> {
    pub(crate) fn delete(
        &mut self,
        target: &Relation,
        condition: Option<&Expr>,
        origin: &Origin,
    ) -> Result<Planned, Error> {
        let target = self.target(target, RowChange::Delete)?;
        let stack = stack_of(vec![target.entry.clone()]);
        let condition = self.where_condition(condition, &stack)?;
        let planned = Planned::Delete(Delete {
            target: target.scan.clone(),
            condition,
        });
        self.unread(&target, planned, origin)
    }

    pub(crate) fn update(
        &mut self,
        target: &Relation,
        assignments: &[Written],
        condition: Option<&Expr>,
        origin: &Origin,
    ) -> Result<Planned, Error> {
        let target = self.target(target, RowChange::Update)?;
        let stack = stack_of(vec![target.entry.clone()]);
        let pairs = self.pairs(&target, assignments, &stack, &stack, None)?;
        let condition = self.where_condition(condition, &stack)?;
        let assignments = self.updated(&target, &pairs)?;
        let planned = Planned::Update(Update {
            target: target.scan.clone(),
            condition,
            assignments,
        });
        self.unread(&target, planned, origin)
    }

    fn target(&mut self, relation: &Relation, change: RowChange) -> Result<Target, Error> {
        let Some((name, current)) = named(relation) else {
            return Err(self.refuse(
                &form("a row change whose target is not a table"),
                &relation.origin,
            ));
        };
        let Some(parts) = name.parts() else {
            return Err(self.refuse(&Unsupported::Expression("IDENTIFIER"), &relation.origin));
        };
        let from = self.source(relation, &[])?;
        let reference = Reference {
            parts: parts.to_vec(),
            travel: None,
        };
        let described = self
            .inputs
            .relations
            .resolve(&self.context, &reference)
            .map_err(|error| self.place(error, &relation.origin))?;
        let (Plan::Scan(mut scan), [entry], Described::Table(table), true) =
            (from.plan, from.entries.as_slice(), &described, current)
        else {
            return Err(self.refuse(
                &form("a row change whose target is not a table"),
                &relation.origin,
            ));
        };
        if table.row_id.is_none() || table.capabilities.mode(change).is_none() {
            return Err(self.refuse(
                &form("a row change on a table with no row identifier for it"),
                &relation.origin,
            ));
        }
        self.row_id(&mut scan, table)?;
        let hidden = entry
            .columns
            .iter()
            .filter(|column| column.access != Access::Visible)
            .map(|column| column.id)
            .collect();
        Ok(Target {
            scan,
            entry: entry.clone(),
            hidden,
        })
    }

    fn row_id(&mut self, scan: &mut Scan, table: &TableDescription) -> Result<(), Error> {
        let read = table.scan(&mut self.ids, &[Read::RowId])?;
        scan.columns.extend(
            read.columns
                .into_iter()
                .filter(|column| matches!(column.source, ScanSource::RowId)),
        );
        Ok(())
    }

    fn where_condition(
        &mut self,
        condition: Option<&Expr>,
        stack: &ScopeStack,
    ) -> Result<Bound, Error> {
        let Some(condition) = condition else {
            return Ok(Bound::Literal(Scalar::Boolean(true)));
        };
        let bound = self.condition(condition, stack)?;
        if self.per_row(&bound) {
            return Err(self.refuse(
                &form("a row change condition that is not deterministic"),
                &condition.origin,
            ));
        }
        Ok(bound)
    }

    fn unread(&self, target: &Target, planned: Planned, origin: &Origin) -> Result<Planned, Error> {
        let mut metadata = false;
        walk(&planned, &mut |node| {
            if let Node::Expr(Bound::Column(reference)) = node
                && target.hidden.contains(&reference.id)
            {
                metadata = true;
            }
            if let Node::Expr(Bound::Outer(reference)) = node
                && target.hidden.contains(&reference.id)
            {
                metadata = true;
            }
        });
        if metadata {
            return Err(self.refuse(&form("a metadata column in a row change"), origin));
        }
        Ok(planned)
    }

    pub(crate) fn value(
        &mut self,
        value: &Expr,
        stack: &ScopeStack,
        merge: Option<&ScopeStack>,
    ) -> Result<Typed, Error> {
        if let ExprKind::Column { name, .. } = &value.kind
            && let Some([only]) = name.parts()
            && only.eq_ignore_ascii_case("default")
        {
            return Err(self.refuse(&form("DEFAULT in an assignment"), &value.origin));
        }
        let mut windowed = false;
        value.walk(&mut |visit| {
            if let Visit::Expr(expr) = visit
                && matches!(expr.kind, ExprKind::Window { .. })
            {
                windowed = true;
            }
        });
        if windowed {
            return Err(self.refuse(&form("a window function in an assignment"), &value.origin));
        }
        let bound = self.expr(value, stack);
        match (bound, merge) {
            (Err(error), Some(candidates)) => {
                Err(self.merge_unresolved(error, candidates, &value.origin))
            }
            (bound, _) => bound,
        }
    }

    pub(crate) fn merge_unresolved(
        &self,
        error: Error,
        candidates: &ScopeStack,
        origin: &Origin,
    ) -> Error {
        let Some(name) = error.parameter("objectName") else {
            return error;
        };
        let mut names: Vec<String> = candidates
            .innermost()
            .map(|scope| {
                scope
                    .columns()
                    .filter(|(_, column)| column.access == Access::Visible)
                    .map(|(_, column)| crate::expr::quoted(&column.name))
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        let rules = self.inputs.dialect.changes();
        let merged = rules.refuse(&ChangeRefusal::Unresolved {
            name,
            candidates: &names,
        });
        if merged.condition() != error.condition() {
            return error;
        }
        self.place(merged, origin)
    }

    pub(crate) fn merge(
        &mut self,
        target: &Relation,
        source: &Relation,
        on: &Expr,
        clauses: &[Clause],
        origin: &Origin,
    ) -> Result<Planned, Error> {
        let target = self.target(target, RowChange::Merge)?;
        if !matches!(
            source.kind,
            RelationKind::Alias { .. } | RelationKind::Table { .. }
        ) {
            return Err(self.refuse(
                &form("a MERGE source that is a subquery with no alias"),
                &source.origin,
            ));
        }
        let from = self.source(source, &[])?;
        let mut both = from.entries.clone();
        both.push(target.entry.clone());
        let sides = Sides {
            target: stack_of(vec![target.entry.clone()]),
            source: stack_of(from.entries.clone()),
            both: stack_of(both),
        };
        let on = self.merge_condition(on, &sides.both, &sides.both)?;
        let mut bound = Vec::with_capacity(clauses.len());
        for clause in clauses {
            bound.push(self.clause(&target, clause, &sides)?);
        }
        let row_by_row = bound.len() > 1
            || bound
                .iter()
                .any(|clause| !matches!(clause.when, MergeWhen::NotMatched));
        if row_by_row
            && bound
                .iter()
                .any(|clause| self.varying_action(&clause.action))
        {
            return Err(self.refuse(
                &form("a non-deterministic value in a MERGE that Spark merges row by row"),
                origin,
            ));
        }
        if self.varying_source(&from.plan) {
            return Err(self.refuse(
                &form("a MERGE source with a non-deterministic expression"),
                &source.origin,
            ));
        }
        let planned = Planned::Merge(Box::new(Merge {
            target: target.scan.clone(),
            source: from.plan,
            on,
            clauses: bound,
        }));
        let mut subquery = false;
        walk(&planned, &mut |node| {
            if let Node::Expr(Bound::Subquery(_)) = node {
                subquery = true;
            }
        });
        if subquery {
            return Err(self.refuse(&form("a subquery in MERGE"), origin));
        }
        self.unread(&target, planned, origin)
    }

    fn varying_action(&self, action: &MergeAction) -> bool {
        match action {
            MergeAction::Delete => false,
            MergeAction::Update(assignments) | MergeAction::Insert(assignments) => assignments
                .iter()
                .any(|assignment| self.per_row(&assignment.value)),
        }
    }

    fn varying_source(&self, source: &Plan) -> bool {
        let mut pending = vec![source];
        while let Some(plan) = pending.pop() {
            if plan
                .expressions()
                .into_iter()
                .any(|expr| self.per_row(expr))
            {
                return true;
            }
            pending.extend(plan.inputs());
        }
        false
    }

    fn merge_condition(
        &mut self,
        condition: &Expr,
        stack: &ScopeStack,
        both: &ScopeStack,
    ) -> Result<Bound, Error> {
        let bound = match self.condition(condition, stack) {
            Ok(bound) => bound,
            Err(error) if error.parameter("objectName").is_some() && !std::ptr::eq(stack, both) => {
                return Err(match self.condition(condition, both) {
                    Ok(_) => self.refuse(
                        &form("a MERGE clause condition that reads the side its clause cannot see"),
                        &condition.origin,
                    ),
                    Err(wider) => wider,
                });
            }
            Err(error) => return Err(error),
        };
        if self.per_row(&bound) {
            return Err(self.refuse(
                &form("a row change condition that is not deterministic"),
                &condition.origin,
            ));
        }
        Ok(bound)
    }

    fn clause(
        &mut self,
        target: &Target,
        clause: &Clause,
        sides: &Sides,
    ) -> Result<MergeClause, Error> {
        let (when, sees) = match clause.when {
            When::Matched => (MergeWhen::Matched, &sides.both),
            When::NotMatched => (MergeWhen::NotMatched, &sides.source),
            When::NotMatchedBySource => (MergeWhen::NotMatchedBySource, &sides.target),
        };
        let condition = clause
            .condition
            .as_ref()
            .map(|condition| self.merge_condition(condition, sees, &sides.both))
            .transpose()?;
        let action = match &clause.action {
            Action::Delete => MergeAction::Delete,
            Action::Update { assignments } => {
                let pairs = self.pairs(target, assignments, &sides.target, sees, Some(sees))?;
                MergeAction::Update(self.updated(target, &pairs)?)
            }
            Action::Insert { assignments } => {
                let pairs = self.pairs(target, assignments, &sides.target, sees, Some(sees))?;
                MergeAction::Insert(self.inserted(target, &pairs)?)
            }
            Action::UpdateAll => {
                let pairs = self.starred(target, &sides.source, &clause.origin)?;
                MergeAction::Update(self.updated(target, &pairs)?)
            }
            Action::InsertAll => {
                let pairs = self.starred(target, &sides.source, &clause.origin)?;
                MergeAction::Insert(self.inserted(target, &pairs)?)
            }
        };
        Ok(MergeClause {
            when,
            condition,
            action,
        })
    }

    fn pairs(
        &mut self,
        target: &Target,
        written: &[Written],
        keys: &ScopeStack,
        values: &ScopeStack,
        merge: Option<&ScopeStack>,
    ) -> Result<Vec<Pair>, Error> {
        let mut pairs = Vec::with_capacity(written.len());
        for assignment in written {
            let key = self
                .expr(&assignment.target, keys)
                .map_err(|error| match merge {
                    Some(_) => self.merge_unresolved(error, keys, &assignment.target.origin),
                    None => error,
                })?;
            let value = self.value(&assignment.value, values, merge)?;
            pairs.push(self.pair(target, assignment, &key, value)?);
        }
        Ok(pairs)
    }
}
