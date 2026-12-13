use repark_error::{Condition, Error};
use repark_function_api::{DOC_ROOT, FunctionId};
use repark_plan_logical::{
    Cast, CastKind, Column, ColumnId, Expr as Bound, Grouping, Plan, Project, ProjectItem,
    SubqueryKind,
};
use repark_plan_spec::{Expr, ExprKind, Origin};
use repark_types::{DataType, Scalar};

use super::reference;
use crate::analyze::Binder;
use crate::expr::{Typed, error};
use crate::output::Shape;
use crate::relation::OutputItem;
use crate::rules::{Misplaced, WindowPlace};
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

const LITERAL: &str = "grouping__id";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Which {
    Bit,
    Id,
    Literal,
}

struct Arg {
    id: Option<ColumnId>,
    name: Option<String>,
    text: String,
}

struct Ask {
    column: Column,
    which: Which,
    args: Vec<Arg>,
    origin: Origin,
    having: bool,
    sorted: bool,
}

#[derive(Default)]
pub(crate) struct Asks {
    list: Vec<Ask>,
}

pub(crate) fn which(name: &str) -> Option<Which> {
    if name.eq_ignore_ascii_case("grouping") {
        Some(Which::Bit)
    } else if name.eq_ignore_ascii_case("grouping_id") {
        Some(Which::Id)
    } else {
        None
    }
}

fn last(expr: &Expr) -> Option<String> {
    if let ExprKind::Column { name, .. } = &expr.kind {
        name.parts().and_then(|parts| parts.last()).cloned()
    } else {
        None
    }
}

fn written_keys(keys: &[Expr]) -> Vec<&Expr> {
    let mut out = Vec::new();
    for key in keys {
        if let ExprKind::GroupingSet { sets, given, .. } = &key.kind {
            out.extend(given.iter());
            out.extend(sets.iter().flatten());
        } else {
            out.push(key);
        }
    }
    out
}

fn input_named(stack: &ScopeStack, name: &str, id: Option<ColumnId>) -> bool {
    stack.innermost().is_some_and(|scope| {
        scope.columns().any(|(_, column)| {
            column.name.eq_ignore_ascii_case(name) && id.is_none_or(|id| column.id == id)
        })
    })
}

fn shown_as(arg: &Arg, columns: &[OutputItem]) -> bool {
    columns.iter().any(|column| {
        Some(column.id) == arg.id
            && arg
                .name
                .as_ref()
                .is_some_and(|name| column.name.eq_ignore_ascii_case(name))
    })
}

fn misplaced_above(list: &[Ask], columns: &[OutputItem]) -> Option<&'static str> {
    let having: Vec<&Ask> = list.iter().filter(|ask| ask.having).collect();
    if having.is_empty() {
        return None;
    }
    if list.iter().any(|ask| ask.sorted) {
        return Some("grouping functions in both HAVING and ORDER BY");
    }
    let literal = |id: ColumnId| {
        list.iter()
            .any(|ask| ask.which == Which::Literal && ask.column.id == id)
    };
    if having.iter().any(|ask| ask.which == Which::Literal)
        && columns
            .iter()
            .any(|column| column.name.eq_ignore_ascii_case(LITERAL) && !literal(column.id))
    {
        return Some("grouping__id in HAVING beside a select alias of that name");
    }
    having
        .iter()
        .any(|ask| ask.args.iter().any(|arg| !shown_as(arg, columns)))
        .then_some("a grouping function in HAVING over a column the select list does not hold")
}

fn holds(item: &ProjectItem, id: ColumnId) -> bool {
    match item {
        ProjectItem::Keep(kept) => kept.id == id,
        ProjectItem::Define(definition) => {
            let mut pending = vec![&definition.value];
            while let Some(current) = pending.pop() {
                if matches!(current, Bound::Column(found) if found.id == id) {
                    return true;
                }
                pending.extend(current.children());
            }
            false
        }
    }
}

fn swap(expr: &mut Bound, answered: &[(ColumnId, Bound)]) {
    if let Bound::Column(found) = expr
        && let Some((_, value)) = answered.iter().find(|(id, _)| *id == found.id)
    {
        *expr = value.clone();
        return;
    }
    match expr {
        Bound::Call(call) => call
            .arguments
            .iter_mut()
            .for_each(|argument| swap(argument, answered)),
        Bound::Cast(cast) => swap(&mut cast.input, answered),
        Bound::Field(access) => swap(&mut access.input, answered),
        Bound::Element(access) => {
            swap(&mut access.input, answered);
            swap(&mut access.key, answered);
        }
        Bound::Case(case) => {
            for branch in &mut case.branches {
                swap(&mut branch.condition, answered);
                swap(&mut branch.value, answered);
            }
            if let Some(otherwise) = &mut case.otherwise {
                swap(otherwise, answered);
            }
        }
        Bound::Subquery(subquery) => {
            if let SubqueryKind::In { values } = &mut subquery.kind {
                for value in values.iter_mut() {
                    swap(value, answered);
                }
            }
        }
        Bound::Column(_)
        | Bound::Literal(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Lambda(_) => {}
    }
}

impl Binder<'_> {
    pub(crate) fn literal_call(
        &mut self,
        origin: &Origin,
        function: &str,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        if function == LITERAL {
            return self.ask(origin, Which::Literal, &[], stack);
        }
        self.call(origin, function, &[], stack)
    }

    pub(crate) fn ask(
        &mut self,
        origin: &Origin,
        which: Which,
        args: &[&Expr],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        if which == Which::Bit && args.len() != 1 {
            let wrong = error(
                Condition::WrongNumArgsWithoutSuggestion,
                &[
                    ("functionName", "`grouping`".to_string()),
                    ("expectedNum", "1".to_string()),
                    ("actualNum", args.len().to_string()),
                    ("docroot", DOC_ROOT.to_string()),
                ],
            );
            return Err(self.place(wrong, origin));
        }
        let mut bound = Vec::with_capacity(args.len());
        let mut shapes = Vec::with_capacity(args.len());
        for arg in args {
            let typed = self.expr(arg, stack)?;
            let id = if let Bound::Column(found) = &typed.expr {
                Some(found.id)
            } else {
                None
            };
            let text = self.sql_of(&typed.shape).unwrap_or_default();
            bound.push(Arg {
                id,
                name: last(arg),
                text,
            });
            shapes.push(typed.shape);
        }
        if self.misplaced == Some(Misplaced::Nested) {
            return Err(self.refuse(
                &Unsupported::Expression("a grouping function inside an aggregate"),
                origin,
            ));
        }
        let sorted = self.misplaced == Some(Misplaced::SortOverHaving);
        let grouping = self.misplaced == Some(Misplaced::Grouping);
        if self.asks.is_none() || grouping {
            return Err(self.place(error(Condition::UnsupportedGroupingExpression, &[]), origin));
        }
        let shown = |arg: &Arg| {
            arg.name
                .as_ref()
                .is_some_and(|name| input_named(stack, name, arg.id))
        };
        if sorted && !bound.iter().all(shown) {
            return Err(self.refuse(
                &Unsupported::Expression(
                    "a grouping function in ORDER BY over a column the select list does not hold",
                ),
                origin,
            ));
        }
        let (data_type, shape) = match which {
            Which::Bit => (DataType::Byte, Self::shaped("grouping", shapes)?),
            Which::Id => (DataType::Long, Self::shaped("grouping_id", shapes)?),
            Which::Literal => (DataType::Long, Shape::Alias(LITERAL.to_string())),
        };
        let label = self.sql_of(&shape).unwrap_or_default();
        let column = self.ids.column(&label, data_type, false);
        let expr = Bound::Column(reference(&column));
        if let Some(asks) = self.asks.as_mut() {
            asks.list.push(Ask {
                column,
                which,
                args: bound,
                origin: origin.clone(),
                having: self.window_place == Some(WindowPlace::Having),
                sorted,
            });
        }
        Ok(Typed { expr, shape })
    }

    fn shaped(name: &str, arguments: Vec<Shape>) -> Result<Shape, Error> {
        Ok(Shape::Call {
            function: FunctionId::builtin(name)?,
            arguments,
            spelled: None,
        })
    }

    pub(crate) fn asked(&self) -> Vec<ColumnId> {
        self.asks
            .iter()
            .flat_map(|asks| asks.list.iter().map(|ask| ask.column.id))
            .collect()
    }

    pub(crate) fn answer(
        &mut self,
        plan: &Plan,
        project: &mut [ProjectItem],
        columns: &[OutputItem],
        written: Option<&[Expr]>,
        stack: &ScopeStack,
    ) -> Result<bool, Error> {
        let list = self.asks.take().map(|asks| asks.list).unwrap_or_default();
        let unasked = project[columns.len()..]
            .iter()
            .any(|item| !list.iter().any(|ask| ask.column.id == item.id()));
        let Some(origin) = list.first().map(|ask| ask.origin.clone()) else {
            return Ok(unasked);
        };
        let Plan::Aggregate(node) = plan else {
            return Err(Error::internal("grouping functions without an aggregate"));
        };
        let Grouping::Sets { id, .. } = &node.grouping else {
            let unsupported = error(Condition::UnsupportedGroupingExpression, &[]);
            return Err(self.place(unsupported, &origin));
        };
        let list: Vec<Ask> = list
            .into_iter()
            .filter(|ask| project.iter().any(|item| holds(item, ask.column.id)))
            .collect();
        let literal = list.iter().any(|ask| ask.which == Which::Literal);
        if literal
            && columns
                .iter()
                .any(|column| column.name != LITERAL && column.name.contains(LITERAL))
        {
            return Err(self.refuse(
                &Unsupported::Expression("grouping__id inside an unaliased expression"),
                &origin,
            ));
        }
        if let Some(what) = misplaced_above(&list, columns) {
            return Err(self.refuse(&Unsupported::Expression(what), &origin));
        }
        let keys: Vec<ColumnId> = node.keys.iter().map(ProjectItem::id).collect();
        let direct = written.is_none_or(|written| {
            written_keys(written)
                .iter()
                .all(|key| last(key).is_some_and(|name| input_named(stack, &name, None)))
        });
        let mut answered = Vec::with_capacity(list.len());
        for ask in &list {
            let value = self.answered(ask, &keys, id, direct, stack)?;
            answered.push((ask.column.id, value));
        }
        for item in project.iter_mut() {
            if let ProjectItem::Keep(kept) = item
                && let Some(ask) = list.iter().find(|ask| ask.column.id == kept.id)
                && let Some((_, value)) = answered.iter().find(|(id, _)| *id == ask.column.id)
            {
                *item = ask.column.clone().define(value.clone());
            } else if let ProjectItem::Define(definition) = item {
                swap(&mut definition.value, &answered);
            }
        }
        Ok(unasked)
    }

    fn answered(
        &mut self,
        ask: &Ask,
        keys: &[ColumnId],
        id: &Column,
        direct: bool,
        stack: &ScopeStack,
    ) -> Result<Bound, Error> {
        let gid = Bound::Column(reference(id));
        if ask.which != Which::Bit && ask.args.is_empty() {
            return Ok(gid);
        }
        let named = ask.args.iter().any(|arg| {
            arg.name
                .as_ref()
                .is_some_and(|name| !input_named(stack, name, arg.id))
        });
        if !direct || named {
            return Err(self.refuse(
                &Unsupported::Expression(
                    "a grouping function over a select alias, an ordinal or an outer column",
                ),
                &ask.origin,
            ));
        }
        let found: Vec<Option<usize>> = ask
            .args
            .iter()
            .map(|arg| arg.id.and_then(|id| keys.iter().position(|key| *key == id)))
            .collect();
        let printed = Self::printed_keys(keys, stack);
        if ask.which != Which::Bit {
            let wanted: Vec<Option<usize>> = (0..keys.len()).map(Some).collect();
            if found == wanted {
                return Ok(gid);
            }
            let texts: Vec<&str> = ask.args.iter().map(|arg| arg.text.as_str()).collect();
            let mismatch = error(
                Condition::GroupingIdColumnMismatch,
                &[
                    ("groupingIdColumn", texts.join(",")),
                    ("groupByColumns", printed),
                ],
            );
            return Err(self.place(mismatch, &ask.origin));
        }
        let Some(Some(at)) = found.first().copied() else {
            let text = ask
                .args
                .first()
                .map(|arg| arg.text.clone())
                .unwrap_or_default();
            let mismatch = error(
                Condition::GroupingColumnMismatch,
                &[("grouping", text), ("groupingColumns", printed)],
            );
            return Err(self.place(mismatch, &ask.origin));
        };
        let shift = i32::try_from(keys.len() - 1 - at)
            .map_err(|_| Error::internal("more grouping keys than a shift holds"))?;
        let shifting = self.declared(&ask.origin, "shiftright", 2)?;
        let shifted = self.call_typed(
            &ask.origin,
            shifting,
            vec![
                Typed {
                    expr: gid,
                    shape: Shape::Column(String::new()),
                },
                Typed {
                    expr: Bound::Literal(Scalar::Integer(shift)),
                    shape: Shape::Literal(Scalar::Integer(shift)),
                },
            ],
            None,
        )?;
        let masking = self.declared(&ask.origin, "&", 2)?;
        let masked = self.call_typed(
            &ask.origin,
            masking,
            vec![
                shifted,
                Typed {
                    expr: Bound::Literal(Scalar::Long(1)),
                    shape: Shape::Literal(Scalar::Long(1)),
                },
            ],
            None,
        )?;
        Ok(Bound::Cast(Cast {
            input: Box::new(masked.expr),
            data_type: DataType::Byte,
            nullable: false,
            kind: CastKind::Explicit,
            mode: self.cast_mode(),
        }))
    }

    fn printed_keys(keys: &[ColumnId], stack: &ScopeStack) -> String {
        let names: Vec<String> = keys
            .iter()
            .filter_map(|key| {
                stack.innermost().and_then(|scope| {
                    scope
                        .columns()
                        .find(|(_, column)| column.id == *key)
                        .map(|(_, column)| column.name.clone())
                })
            })
            .collect();
        names.join(",")
    }
}

pub(super) fn keep_columns(plan: Plan, columns: &[OutputItem]) -> Plan {
    Plan::Project(Project {
        input: Box::new(plan),
        items: columns.iter().map(crate::sort::kept).collect(),
    })
}
