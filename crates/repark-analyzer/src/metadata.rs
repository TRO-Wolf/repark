use std::cell::RefCell;

use repark_connector_api::TableDescription;
use repark_error::Error;
use repark_plan_logical::{
    Aggregate, Column, ColumnId, Expr, Grouping, Plan, Scan, ScanColumn, ScanSource, Selector,
};
use repark_plan_spec::Origin;

use crate::analyze::Binder;
use crate::scope::{Access, Entry, ScopeColumn, ScopeStack};
use crate::unsupported::Unsupported;

const ROW_SET: [&str; 2] = ["_deleted", "_partition"];
const PUSHED: [&str; 3] = ["min", "max", "count"];
const NAMES: [&str; 9] = [
    "_spec_id",
    "_partition",
    "_file",
    "_pos",
    "_deleted",
    "_row_id",
    "_last_updated_sequence_number",
    "_metadata",
    "_change_type",
];

struct Hidden {
    scan: Option<ColumnId>,
    ordinal: u32,
    column: Column,
    stop: Option<Unsupported>,
}

#[derive(Default)]
pub(crate) struct Metadata {
    hidden: Vec<Hidden>,
    reserved: Vec<ColumnId>,
    read: RefCell<Vec<ColumnId>>,
}

impl Binder<'_> {
    pub(crate) fn hide(
        &mut self,
        table: &TableDescription,
        scan: &Scan,
        columns: &mut Vec<ScopeColumn>,
    ) {
        let key = scan.columns.first().map(|read| read.column.id);
        let travelled = !matches!(
            table.version.selector,
            Selector::Current | Selector::Branch(_)
        );
        let lookup = self.lookup();
        for (at, field) in table.metadata.fields().iter().enumerate() {
            let name = field.name();
            let column = Column {
                id: self.ids.mint(),
                data_type: field.data_type().clone(),
                nullable: field.nullable(),
                label: name.to_string(),
            };
            self.metadata.reserved.extend(
                columns
                    .iter()
                    .filter(|data| data.access == Access::Visible && lookup.same(&data.name, name))
                    .map(|data| data.id),
            );
            let stop = if ROW_SET.contains(&name) {
                Some(Unsupported::MetadataColumn(name.to_string()))
            } else if travelled {
                Some(Unsupported::MetadataTravel)
            } else {
                None
            };
            columns.push(ScopeColumn {
                name: name.to_string(),
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
                access: Access::Hidden,
            });
            if let Ok(ordinal) = u32::try_from(at) {
                self.metadata.hidden.push(Hidden {
                    scan: key,
                    ordinal,
                    column,
                    stop,
                });
            }
        }
    }

    pub(crate) fn metadata_read(&self, column: &ScopeColumn, origin: &Origin) -> Result<(), Error> {
        if self.metadata.reserved.contains(&column.id) {
            return Err(self.refuse(&Unsupported::ReservedName(column.name.clone()), origin));
        }
        match column.access {
            Access::Visible | Access::Qualified => return Ok(()),
            Access::Hidden | Access::Unreachable => {}
        }
        if self.joined(column) {
            return Err(self.refuse(&Unsupported::MetadataJoined, origin));
        }
        let refused = Unsupported::MetadataColumn(column.name.clone());
        let Some(hidden) = self
            .metadata
            .hidden
            .iter()
            .find(|hidden| hidden.column.id == column.id && column.access == Access::Hidden)
        else {
            return Err(self.refuse(&refused, origin));
        };
        if let Some(stop) = &hidden.stop {
            return Err(self.refuse(stop, origin));
        }
        if hidden.scan.is_none() {
            return Err(self.refuse(&refused, origin));
        }
        let mut read = self.metadata.read.borrow_mut();
        if !read.contains(&column.id) {
            read.push(column.id);
        }
        Ok(())
    }

    pub(crate) fn joined(&self, column: &ScopeColumn) -> bool {
        column.access == Access::Unreachable
            && self
                .metadata
                .hidden
                .iter()
                .any(|hidden| hidden.column.id == column.id)
    }

    pub(crate) fn joined_metadata(&self, parts: &[String], stack: &ScopeStack) -> bool {
        let lookup = self.lookup();
        std::iter::once(stack)
            .chain(self.outer.iter())
            .chain(
                self.fallbacks
                    .iter()
                    .flatten()
                    .map(|fallback| &fallback.stack),
            )
            .flat_map(|held| (0..held.len()).filter_map(|depth| held.level(depth)))
            .flat_map(crate::scope::Scope::columns)
            .any(|(_, column)| {
                self.joined(column) && parts.iter().any(|part| lookup.same(part, &column.name))
            })
    }

    pub(crate) fn hidden_in(&self, entries: &[Entry], id: ColumnId) -> bool {
        let hidden = entries
            .iter()
            .flat_map(|entry| entry.columns.iter())
            .any(|column| {
                column.id == id && matches!(column.access, Access::Hidden | Access::Unreachable)
            });
        hidden
            && self
                .metadata
                .hidden
                .iter()
                .any(|known| known.column.id == id)
    }

    pub(crate) fn unresolved_metadata(&self, parts: &[String]) -> Option<Unsupported> {
        let [name] = parts else {
            return None;
        };
        let lookup = self.lookup();
        NAMES
            .iter()
            .any(|known| lookup.same(name, known))
            .then(|| Unsupported::UnresolvedMetadata(name.clone()))
    }

    pub(crate) fn read_metadata(&self, plan: &mut Plan, origin: &Origin) -> Result<(), Error> {
        if self.metadata.read.borrow().is_empty() {
            return Ok(());
        }
        let mut pending = vec![plan];
        while let Some(node) = pending.pop() {
            match node {
                Plan::Scan(scan) => self.place_reads(scan),
                Plan::Values(_) => {}
                Plan::Aggregate(node) => {
                    self.ungrouped(node, origin)?;
                    self.grouped_sets(node, origin)?;
                    pending.push(node.input.as_mut());
                }
                Plan::Project(node) => pending.push(node.input.as_mut()),
                Plan::Filter(node) => pending.push(node.input.as_mut()),
                Plan::Window(node) => pending.push(node.input.as_mut()),
                Plan::Generate(node) => pending.push(node.input.as_mut()),
                Plan::Sort(node) => pending.push(node.input.as_mut()),
                Plan::Limit(node) => pending.push(node.input.as_mut()),
                Plan::Join(node) => {
                    pending.push(node.left.as_mut());
                    pending.push(node.right.as_mut());
                }
                Plan::DependentJoin(node) => {
                    pending.push(node.outer.as_mut());
                    pending.push(node.inner.as_mut());
                }
                Plan::SetOperation(node) => pending.extend(node.inputs.iter_mut()),
            }
        }
        Ok(())
    }

    fn place_reads(&self, scan: &mut Scan) {
        let Some(key) = scan.columns.first().map(|read| read.column.id) else {
            return;
        };
        let read = self.metadata.read.borrow();
        for hidden in &self.metadata.hidden {
            let wanted = hidden.scan == Some(key)
                && read.contains(&hidden.column.id)
                && !scan
                    .columns
                    .iter()
                    .any(|placed| placed.column.id == hidden.column.id);
            if wanted {
                scan.columns.push(ScanColumn {
                    column: hidden.column.clone(),
                    source: ScanSource::Metadata(hidden.ordinal),
                });
            }
        }
    }

    fn grouped_sets(&self, node: &Aggregate, origin: &Origin) -> Result<(), Error> {
        if matches!(node.grouping, Grouping::Plain) {
            return Ok(());
        }
        let mut scans = Vec::new();
        let mut below = vec![node.input.as_ref()];
        while let Some(current) = below.pop() {
            match current {
                Plan::Scan(scan) => scans.extend(scan.columns.first().map(|read| read.column.id)),
                Plan::Filter(inner) => below.push(inner.input.as_ref()),
                Plan::Generate(inner) => below.push(inner.input.as_ref()),
                Plan::Join(inner) => {
                    below.push(inner.left.as_ref());
                    below.push(inner.right.as_ref());
                }
                Plan::DependentJoin(inner) => below.push(inner.outer.as_ref()),
                Plan::Values(_)
                | Plan::Project(_)
                | Plan::Aggregate(_)
                | Plan::Window(_)
                | Plan::Sort(_)
                | Plan::Limit(_)
                | Plan::SetOperation(_) => {}
            }
        }
        let read = self.metadata.read.borrow();
        let direct: Vec<ColumnId> = self
            .metadata
            .hidden
            .iter()
            .filter(|hidden| {
                hidden.scan.is_some_and(|key| scans.contains(&key))
                    && read.contains(&hidden.column.id)
            })
            .map(|hidden| hidden.column.id)
            .collect();
        let mut pending: Vec<&Expr> = node
            .aggregates
            .iter()
            .flat_map(|definition| {
                definition
                    .call
                    .arguments
                    .iter()
                    .chain(definition.call.filter.iter())
                    .chain(definition.call.order.iter().map(|key| &key.value))
            })
            .collect();
        while let Some(expr) = pending.pop() {
            if let Expr::Column(reference) = expr
                && direct.contains(&reference.id)
            {
                return Err(self.refuse(&Unsupported::MetadataGroupingSets, origin));
            }
            pending.extend(expr.children());
        }
        Ok(())
    }

    fn ungrouped(&self, node: &Aggregate, origin: &Origin) -> Result<(), Error> {
        if !node.keys.is_empty() || !matches!(node.grouping, Grouping::Plain) {
            return Ok(());
        }
        let read = self.metadata.read.borrow();
        for definition in &node.aggregates {
            let name = definition.call.signature.id().name();
            let Some(pushed) = PUSHED
                .iter()
                .find(|pushed| pushed.eq_ignore_ascii_case(name))
            else {
                continue;
            };
            let fails = definition.call.arguments.iter().any(|argument| {
                matches!(argument, Expr::Column(reference)
                    if read.contains(&reference.id) && (*pushed != "count" || reference.nullable))
            });
            if fails {
                return Err(self.refuse(&Unsupported::MetadataAggregate, origin));
            }
        }
        Ok(())
    }
}
