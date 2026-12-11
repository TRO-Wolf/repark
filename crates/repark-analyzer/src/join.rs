use repark_error::Error;
use repark_plan_logical::{
    ColumnId, Expr as Bound, Join, JoinKind, Plan, Project, ProjectItem, Reference,
};
use repark_plan_spec::{BinaryOp, Cte, Expr, JoinCondition, JoinKind as Written, Origin, Relation};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::relation::{From, stack_of};
use crate::rules::{CommonNames, JoinSide, UsingKey};
use crate::scope::{Access, Entry, ScopeColumn};
use crate::unsupported::Unsupported;

type Spot = (usize, usize);

fn logical(kind: &Written) -> JoinKind {
    match kind {
        Written::Inner | Written::Cross => JoinKind::Inner,
        Written::LeftOuter => JoinKind::Left,
        Written::RightOuter => JoinKind::Right,
        Written::FullOuter => JoinKind::Full,
        Written::LeftSemi => JoinKind::Semi,
        Written::LeftAnti => JoinKind::Anti,
    }
}

pub(crate) fn nulled(entries: &mut [Entry]) {
    for column in entries
        .iter_mut()
        .flat_map(|entry| entry.columns.iter_mut())
    {
        column.nullable = true;
    }
}

fn visible(entries: &[Entry]) -> impl Iterator<Item = (Spot, &ScopeColumn)> {
    entries.iter().enumerate().flat_map(|(at, entry)| {
        entry
            .columns
            .iter()
            .enumerate()
            .filter(|(_, column)| column.expanded())
            .map(move |(place, column)| ((at, place), column))
    })
}

fn reference(column: &ScopeColumn) -> Bound {
    Bound::Column(Reference {
        id: column.id,
        data_type: column.data_type.clone(),
        nullable: column.nullable,
    })
}

fn typed(column: &ScopeColumn) -> Typed {
    Typed {
        expr: reference(column),
        shape: Shape::Column(column.name.clone()),
    }
}

fn column_at(entries: &[Entry], (at, place): Spot) -> Result<&ScopeColumn, Error> {
    entries
        .get(at)
        .and_then(|entry| entry.columns.get(place))
        .ok_or_else(|| Error::internal("a join key left its scope"))
}

fn hidden(entries: &mut [Entry], keys: &[Spot]) {
    for (at, entry) in entries.iter_mut().enumerate() {
        let mut first: Vec<(usize, ScopeColumn)> = Vec::new();
        let mut rest = Vec::with_capacity(entry.columns.len());
        for (place, mut column) in std::mem::take(&mut entry.columns).into_iter().enumerate() {
            if let Some(order) = keys.iter().position(|key| *key == (at, place)) {
                column.access = Access::Qualified;
                first.push((order, column));
            } else {
                if column.access == Access::Hidden {
                    column.access = Access::Unreachable;
                }
                rest.push(column);
            }
        }
        first.sort_by_key(|(order, _)| *order);
        entry.columns = first.into_iter().map(|(_, column)| column).collect();
        entry.columns.extend(rest);
    }
}

fn front(entries: &[Entry], keys: &[Spot]) -> Result<Vec<Entry>, Error> {
    keys.iter()
        .map(|spot| {
            let column = column_at(entries, *spot)?.clone();
            let entry = &entries[spot.0];
            Ok(Entry {
                qualifiers: entry.qualifiers.clone(),
                columns: vec![column],
                sees: entry.sees,
            })
        })
        .collect()
}

fn without(mut entries: Vec<Entry>, keys: &[ColumnId]) -> Vec<Entry> {
    for entry in &mut entries {
        entry
            .columns
            .retain(|column| !column.expanded() || !keys.contains(&column.id));
    }
    entries
}

impl Binder<'_> {
    pub(crate) fn join<'q>(
        &mut self,
        origin: &Origin,
        sides: [&'q Relation; 2],
        written: &Written,
        condition: &'q JoinCondition,
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        let left = self.source(sides[0], ctes)?;
        let right = self.source(sides[1], ctes)?;
        let kind = logical(written);
        match condition {
            JoinCondition::Absent => Ok(joined(left, right, kind, None)),
            JoinCondition::On { condition } => {
                let mut both = left.entries.clone();
                both.extend(right.entries.iter().cloned());
                let own = self
                    .own_where
                    .iter()
                    .any(|own| std::ptr::eq(*own, std::ptr::from_ref(condition)));
                let held = std::mem::replace(&mut self.reaching, own);
                let bound = self.join_condition(condition, &stack_of(both));
                self.reaching = held;
                let bound = bound?;
                if own && self.outer_only(&bound) {
                    let what = self.correlated_what(
                        "subquery with a join condition that reads only the outer row",
                    );
                    return Err(self.refuse(&what, &condition.origin));
                }
                Ok(joined(left, right, kind, Some(bound)))
            }
            JoinCondition::Using { columns } => self.using(origin, left, right, kind, columns),
            JoinCondition::Natural => {
                if !self.inputs.dialect.joins().natural_kinds().contains(&kind) {
                    return Err(self.refuse(
                        &Unsupported::Relation("NATURAL with a semi or anti join"),
                        origin,
                    ));
                }
                let names = self.common_names(&left.entries, &right.entries);
                self.using(origin, left, right, kind, &names)
            }
        }
    }

    fn join_condition(
        &mut self,
        condition: &Expr,
        stack: &crate::scope::ScopeStack,
    ) -> Result<Bound, Error> {
        let outer = self.window_place.replace(crate::rules::WindowPlace::Join);
        let place = self
            .generator_place
            .replace(crate::rules::GeneratorPlace::Join);
        let bound = self.expr(condition, stack);
        self.generator_place = place;
        self.window_place = outer;
        let bound = bound?;
        let boolean = bound.expr.data_type() == DataType::Boolean;
        if !boolean || self.per_row(&bound.expr) {
            let sql = self.sql_of(&bound.shape).unwrap_or_default();
            let rules = self.inputs.dialect.joins();
            let error = if boolean {
                rules.not_deterministic(&sql)
            } else {
                rules.not_boolean(&sql, &bound.expr.data_type())
            };
            return Err(self.place(error, &condition.origin));
        }
        Ok(bound.expr)
    }

    fn outer_only(&self, condition: &Bound) -> bool {
        let and = self.inputs.dialect.operators().binary(&BinaryOp::And);
        let mut parts = vec![condition];
        let mut conjuncts = Vec::new();
        while let Some(part) = parts.pop() {
            if let Bound::Call(call) = part
                && Some(call.signature.id().name()) == and
            {
                parts.extend(&call.arguments);
            } else {
                conjuncts.push(part);
            }
        }
        conjuncts.into_iter().any(|conjunct| {
            let mut open = vec![conjunct];
            let (mut outer, mut inner) = (false, false);
            while let Some(next) = open.pop() {
                outer |= matches!(next, Bound::Outer(_));
                inner |= matches!(next, Bound::Column(_));
                open.extend(next.children());
            }
            outer && !inner
        })
    }

    fn common_names(&self, left: &[Entry], right: &[Entry]) -> Vec<String> {
        let rules = self.inputs.dialect.joins();
        let lookup = self.lookup();
        let mut offered: Vec<&str> = visible(right)
            .map(|(_, column)| column.name.as_str())
            .collect();
        let mut names = Vec::new();
        for (_, column) in visible(left) {
            let found = offered.iter().position(|name| match rules.natural() {
                CommonNames::Exact => *name == column.name,
                CommonNames::Lookup => lookup.same(name, &column.name),
            });
            if let Some(at) = found {
                offered.remove(at);
                names.push(column.name.clone());
            }
        }
        names
    }

    fn using_keys(
        &self,
        origin: &Origin,
        entries: &[Entry],
        names: &[String],
        side: JoinSide,
    ) -> Result<Vec<Spot>, Error> {
        let lookup = self.lookup();
        let mut keys = Vec::with_capacity(names.len());
        for name in names {
            let Some((spot, _)) =
                visible(entries).find(|(_, column)| lookup.same(name, &column.name))
            else {
                let offered: Vec<String> = visible(entries)
                    .map(|(_, column)| column.name.clone())
                    .collect();
                let error = self
                    .inputs
                    .dialect
                    .joins()
                    .using_missing(name, side, &offered);
                return Err(self.place(error, origin));
            };
            keys.push(spot);
        }
        Ok(keys)
    }

    fn both(&mut self, origin: &Origin, name: &str, given: Vec<Typed>) -> Result<Typed, Error> {
        let declaration = self.declared(origin, name, given.len())?;
        self.call_typed(origin, declaration, given, None)
    }

    fn equalities(
        &mut self,
        origin: &Origin,
        pairs: &[(&ScopeColumn, &ScopeColumn)],
    ) -> Result<Option<Bound>, Error> {
        let operators = self.inputs.dialect.operators();
        let (Some(equal), Some(and)) = (
            operators.binary(&BinaryOp::Eq),
            operators.binary(&BinaryOp::And),
        ) else {
            return Err(self.refuse(&Unsupported::Expression("USING"), origin));
        };
        let mut condition: Option<Typed> = None;
        for (left, right) in pairs {
            let compared = self.both(origin, equal, vec![typed(left), typed(right)])?;
            condition = Some(match condition {
                None => compared,
                Some(before) => self.both(origin, and, vec![before, compared])?,
            });
        }
        Ok(condition.map(|condition| condition.expr))
    }

    fn using(
        &mut self,
        origin: &Origin,
        left: From,
        right: From,
        kind: JoinKind,
        names: &[String],
    ) -> Result<From, Error> {
        let left_keys = self.using_keys(origin, &left.entries, names, JoinSide::Left)?;
        let right_keys = self.using_keys(origin, &right.entries, names, JoinSide::Right)?;
        let mut pairs = Vec::with_capacity(names.len());
        for (one, two) in left_keys.iter().zip(&right_keys) {
            pairs.push((
                column_at(&left.entries, *one)?,
                column_at(&right.entries, *two)?,
            ));
        }
        let condition = self.equalities(origin, &pairs)?;
        let ids: Vec<ColumnId> = pairs
            .iter()
            .flat_map(|(one, two)| [one.id, two.id])
            .collect();
        let width = left.entries.len();
        let shifted: Vec<Spot> = right_keys
            .iter()
            .map(|(at, place)| (at + width, *place))
            .collect();
        let From { plan, mut entries } = joined(left, right, kind, condition);
        let existence = matches!(kind, JoinKind::Semi | JoinKind::Anti);
        match self.inputs.dialect.joins().using_key(kind) {
            UsingKey::Left => {
                let mut out = front(&entries, &left_keys)?;
                if !existence {
                    hidden(&mut entries, &shifted);
                }
                out.extend(without(entries, &ids));
                Ok(From { plan, entries: out })
            }
            UsingKey::Right => {
                let mut out = front(&entries, &shifted)?;
                hidden(&mut entries, &left_keys);
                out.extend(without(entries, &ids));
                Ok(From { plan, entries: out })
            }
            UsingKey::Merged => self.merged(origin, plan, entries, [&left_keys, &shifted], &ids),
        }
    }

    fn merged(
        &mut self,
        origin: &Origin,
        plan: Plan,
        mut entries: Vec<Entry>,
        [left_keys, right_keys]: [&[Spot]; 2],
        ids: &[ColumnId],
    ) -> Result<From, Error> {
        if left_keys.is_empty() {
            return Ok(From { plan, entries });
        }
        let merge = self.inputs.dialect.joins().merge();
        let mut items: Vec<ProjectItem> = plan
            .shows()
            .iter()
            .map(|shown| {
                ProjectItem::Keep(Reference {
                    id: shown.id,
                    data_type: shown.data_type.clone(),
                    nullable: shown.nullable,
                })
            })
            .collect();
        let mut columns = Vec::with_capacity(left_keys.len());
        for (one, two) in left_keys.iter().zip(right_keys) {
            let left = column_at(&entries, *one)?.clone();
            let right = column_at(&entries, *two)?.clone();
            let value = self.both(origin, merge, vec![typed(&left), typed(&right)])?;
            let column = self
                .ids
                .column(&left.name, value.expr.data_type(), value.expr.nullable());
            columns.push(ScopeColumn {
                name: left.name.clone(),
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
                access: Access::Visible,
            });
            items.push(column.define(value.expr));
        }
        hidden(&mut entries, left_keys);
        hidden(&mut entries, right_keys);
        let mut out = vec![Entry {
            qualifiers: Vec::new(),
            columns,
            sees: crate::scope::Sees::ALL,
        }];
        out.extend(without(entries, ids));
        Ok(From {
            plan: Plan::Project(Project {
                input: Box::new(plan),
                items,
            }),
            entries: out,
        })
    }
}

pub(crate) fn joined(left: From, right: From, kind: JoinKind, condition: Option<Bound>) -> From {
    let mut entries = left.entries;
    if matches!(kind, JoinKind::Right | JoinKind::Full) {
        nulled(&mut entries);
    }
    if !matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        let mut more = right.entries;
        if matches!(kind, JoinKind::Left | JoinKind::Full) {
            nulled(&mut more);
        }
        entries.extend(more);
    }
    From {
        plan: Plan::Join(Join {
            left: Box::new(left.plan),
            right: Box::new(right.plan),
            kind,
            condition,
        }),
        entries,
    }
}
