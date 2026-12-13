use repark_error::Error;
use repark_plan_logical::{Column, Expr as Bound, Grouping, Plan, Project, ProjectItem, Reference};
use repark_plan_spec::{Expr, Origin, SortItem};
use repark_types::DataType;

use super::{reference, uses};
use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::rules::{Misplaced, WindowPlace};
use crate::unsupported::Unsupported;

pub(crate) struct Slot {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub bare: Option<Reference>,
    pub column: Option<Column>,
}

impl Slot {
    pub(crate) fn of(name: &str, value: &Bound) -> Slot {
        Slot {
            name: name.to_string(),
            data_type: value.data_type(),
            nullable: value.nullable(),
            bare: if let Bound::Column(found) = value {
                Some(found.clone())
            } else {
                None
            },
            column: None,
        }
    }
}

fn spelled(name: &str) -> String {
    let plain = name
        .chars()
        .all(|found| found.is_ascii_alphanumeric() || found == '_')
        && !name.chars().all(|found| found.is_ascii_digit());
    if plain {
        return format!("lateralAliasReference({name})");
    }
    format!("lateralAliasReference(`{}`)", name.replace('`', "``"))
}

pub(crate) fn chain(values: &mut [Bound], slots: &[Slot]) -> Vec<Vec<ProjectItem>> {
    let mut levels: Vec<usize> = Vec::with_capacity(values.len());
    let mut inner: Vec<Vec<ProjectItem>> = Vec::new();
    for (at, value) in values.iter_mut().enumerate() {
        let level = slots
            .iter()
            .zip(&levels)
            .filter_map(|(slot, level)| {
                let column = slot.column.as_ref()?;
                uses(value, &[column.id]).then_some(level + 1)
            })
            .max()
            .unwrap_or(0);
        levels.push(level);
        if let Some(column) = slots.get(at).and_then(|slot| slot.column.as_ref()) {
            if inner.len() <= level {
                inner.resize_with(level + 1, Vec::new);
            }
            let defined = std::mem::replace(value, Bound::Column(reference(column)));
            if let Some(items) = inner.get_mut(level) {
                items.push(column.clone().define(defined));
            }
        }
    }
    inner
}

pub(crate) fn above(plan: Plan, items: Vec<ProjectItem>) -> Plan {
    let mut kept: Vec<ProjectItem> = plan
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
    kept.extend(items);
    Plan::Project(Project {
        input: Box::new(plan),
        items: kept,
    })
}

impl Binder<'_> {
    pub(crate) fn lateral_beside(
        &self,
        asked: bool,
        grouping: &Grouping,
        windowed: bool,
        origin: &Origin,
    ) -> Result<(), Error> {
        if self.lateral_reads == 0 {
            return Ok(());
        }
        if windowed {
            let what =
                Unsupported::LateralAliasIn("beside a window function in an aggregate query");
            return Err(self.refuse(&what, origin));
        }
        if asked || !matches!(grouping, Grouping::Plain) {
            return Err(self.refuse(&Unsupported::LateralAlias, origin));
        }
        Ok(())
    }

    pub(crate) fn lateral_order(
        &self,
        lifted: bool,
        order: &[SortItem],
        origin: &Origin,
    ) -> Result<(), Error> {
        if self.lateral_reads > 0
            && let [single] = order
            && let Some(word) = self.inputs.dialect.sorts().all()
            && crate::sort::is_word(single, word)
        {
            let what = Unsupported::LateralAliasIn("with ORDER BY ALL");
            return Err(self.refuse(&what, origin));
        }
        let written: Vec<Expr> = order.iter().map(|item| item.value.clone()).collect();
        if self.lateral_reads > 0 && lifted && self.holds_aggregate(&written) {
            let what = Unsupported::LateralAliasIn("with an ORDER BY aggregate over a HAVING");
            return Err(self.refuse(&what, origin));
        }
        Ok(())
    }

    pub(crate) fn lateral_read(
        &mut self,
        origin: &Origin,
        parts: &[String],
    ) -> Result<Option<Typed>, Error> {
        let [single] = parts else {
            return Ok(None);
        };
        let depth = self.outer.len();
        let found: Vec<usize> = {
            let lookup = self.lookup();
            match &self.laterals {
                Some((at, slots))
                    if *at == depth
                        && self.window_place != Some(WindowPlace::Window)
                        && self.lateral_alias(parts) =>
                {
                    slots
                        .iter()
                        .enumerate()
                        .filter(|(_, slot)| lookup.same(single, &slot.name))
                        .map(|(index, _)| index)
                        .collect()
                }
                Some(_) | None => Vec::new(),
            }
        };
        let index = match found.as_slice() {
            [] => return Ok(None),
            [index] if self.misplaced != Some(Misplaced::Nested) => *index,
            [_] => {
                let what = Unsupported::LateralAliasIn("in an aggregate function");
                return Err(self.refuse(&what, origin));
            }
            _ => {
                let what = Unsupported::LateralAliasIn("with an ambiguous name");
                return Err(self.refuse(&what, origin));
            }
        };
        self.lateral_reads += 1;
        let ids = &mut self.ids;
        let Some(slot) = self
            .laterals
            .as_mut()
            .and_then(|(_, slots)| slots.get_mut(index))
        else {
            return Ok(None);
        };
        if slot.bare.is_none() && slot.column.is_none() {
            slot.column = Some(ids.column(&slot.name, slot.data_type.clone(), slot.nullable));
        }
        let read = match (&slot.bare, &slot.column) {
            (Some(bare), _) => bare.clone(),
            (None, Some(column)) => reference(column),
            (None, None) => return Ok(None),
        };
        Ok(Some(Typed {
            expr: Bound::Column(read),
            shape: Shape::Column(spelled(&slot.name)),
        }))
    }
}
