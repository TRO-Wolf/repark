use repark_conf::Snapshot;
use repark_conf::keys::SESSION_TIME_ZONE;
use repark_connector_api::{
    Read, Reference, Relation as Described, RelationName, TableDescription, TimeTravel as Travel,
    ViewDescription, ViewKind, quoted, time_travel_unsupported,
};
use repark_error::Error;
use repark_plan_logical::{CatalogRef, ColumnId, Filter, Plan, Project, ProjectItem};
use repark_plan_spec::{
    Cte, Expr, ExprKind, FilterClause, Name, Origin, Relation, RelationKind, TimeTravel,
};
use repark_types::DataType;

use crate::analyze::Binder;
use crate::reach::reach;
use crate::rules::{
    Dialect, Interpretation, LimitClause, LongQualifiers, Naming, RelationKind as Named,
    RelationSource,
};
use crate::scope::{Access, Entry, Scope, ScopeColumn, ScopeStack, Sees};
use crate::unsupported::Unsupported;

pub fn travel_of(
    clause: &TimeTravel,
    dialect: &dyn Dialect,
    settings: &Snapshot,
) -> Result<Travel, Error> {
    match clause {
        TimeTravel::Version { version } => Ok(Travel::Version(version.clone())),
        TimeTravel::Timestamp { at } => dialect
            .relations()
            .travel_time(at, &settings.get(&SESSION_TIME_ZONE))
            .map(Travel::Timestamp),
    }
}

type Listed = (Vec<ProjectItem>, Vec<OutputItem>, Vec<bool>);

pub(crate) struct OutputItem {
    pub id: ColumnId,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

pub(crate) struct Output {
    pub plan: Plan,
    pub columns: Vec<OutputItem>,
}

pub(crate) struct From {
    pub plan: Plan,
    pub entries: Vec<Entry>,
}

pub(crate) struct Selected {
    pub from: Plan,
    pub entries: Vec<Entry>,
    pub items: Vec<ProjectItem>,
    pub columns: Vec<OutputItem>,
    pub renamed: Vec<bool>,
}

impl Selected {
    pub(crate) fn qualifiers(&self) -> crate::sort::Qualifiers {
        self.items
            .iter()
            .zip(&self.renamed)
            .map(|(item, renamed)| match item {
                ProjectItem::Keep(reference) if !renamed => self
                    .entries
                    .iter()
                    .find(|entry| entry.columns.iter().any(|column| column.id == reference.id))
                    .map(|entry| entry.qualifiers.clone())
                    .unwrap_or_default(),
                ProjectItem::Keep(_) | ProjectItem::Define(_) => Vec::new(),
            })
            .collect()
    }

    pub(crate) fn project(self) -> Output {
        Output {
            plan: Plan::Project(Project {
                input: Box::new(self.from),
                items: self.items,
            }),
            columns: self.columns,
        }
    }
}

pub(crate) fn full_name(name: &RelationName) -> Vec<String> {
    let mut parts = match &name.catalog {
        CatalogRef::Named(catalog) => vec![catalog.clone()],
        CatalogRef::Session => Vec::new(),
    };
    parts.extend(name.identifier.namespace.iter().cloned());
    parts.push(name.identifier.name.clone());
    parts
}

pub(crate) fn stack_of(entries: Vec<Entry>) -> ScopeStack {
    let mut stack = ScopeStack::new();
    stack.push(Scope { entries });
    stack
}

pub(crate) fn entries_of(mut stack: ScopeStack) -> Vec<Entry> {
    stack.pop().map(|scope| scope.entries).unwrap_or_default()
}

impl Binder<'_> {
    pub(crate) fn query<'q>(
        &mut self,
        query: &'q Relation,
        ctes: &[&'q Cte],
    ) -> Result<Output, Error> {
        self.enter(&query.origin)?;
        let result = self.query_here(query, ctes);
        self.leave();
        let mut output = result?;
        self.read_metadata(&mut output.plan, &query.origin)?;
        Ok(output)
    }

    fn query_here<'q>(&mut self, query: &'q Relation, ctes: &[&'q Cte]) -> Result<Output, Error> {
        if let RelationKind::With {
            input,
            ctes: defined,
            ..
        } = &query.kind
        {
            return self.with(input, defined, ctes);
        }
        if let RelationKind::SetOperation {
            left,
            right,
            op,
            all,
            ..
        } = &query.kind
        {
            return self.set_operation(&query.origin, left, right, op, *all, ctes);
        }
        if let RelationKind::Limit { input, count } = &query.kind {
            return self.limited(input, count.as_ref(), LimitClause::Limit, ctes);
        }
        if let RelationKind::Offset { input, count } = &query.kind {
            return self.limited(input, Some(count), LimitClause::Offset, ctes);
        }
        if let RelationKind::Values { rows, .. } = &query.kind {
            let (plan, columns) = self.inline(&query.origin, rows, &[])?;
            return Ok(Output { plan, columns });
        }
        if let RelationKind::Sort { input, order, .. } = &query.kind {
            return self.sorted(&query.origin, input, order, ctes);
        }
        if let RelationKind::Distinct { input, .. } = &query.kind {
            return self
                .distinct(&query.origin, input, ctes)
                .map(|(output, _)| output);
        }
        let query = self.defining(query);
        if let Some(grouped) = self.grouped_shape(query) {
            return self.grouped(&grouped, &[], ctes);
        }
        let RelationKind::Project { input, items } = &query.kind else {
            return Err(self.refuse(&Unsupported::Relation(query.kind.tag()), &query.origin));
        };
        self.selected(input, items, ctes).map(Selected::project)
    }

    pub(crate) fn selected<'q>(
        &mut self,
        input: &'q Relation,
        items: &[Expr],
        ctes: &[&'q Cte],
    ) -> Result<Selected, Error> {
        let outer = std::mem::take(&mut self.aliases);
        let from = self.source(input, ctes);
        let listed = from.and_then(|from| self.listed(from, items));
        self.aliases = outer;
        listed
    }

    fn listed(&mut self, from: From, items: &[Expr]) -> Result<Selected, Error> {
        let stack = stack_of(from.entries);
        let outer = self.windows.replace(Vec::new());
        let generated = self.generated.replace(Vec::new());
        let place = self
            .generator_place
            .replace(crate::rules::GeneratorPlace::Nested);
        let own = self
            .own_items
            .iter()
            .any(|own| std::ptr::eq(*own, std::ptr::from_ref(items)));
        let reaching = std::mem::replace(&mut self.reaching, own);
        let bound = self.listed_items(items, &stack);
        self.reaching = reaching;
        self.generator_place = place;
        let found = std::mem::replace(&mut self.generated, generated).unwrap_or_default();
        let defs = std::mem::replace(&mut self.windows, outer).unwrap_or_default();
        let (project, columns, renamed) = bound?;
        if let Some(item) = items.first() {
            self.stacks(found.len(), &item.origin)?;
        }
        let plan = found
            .into_iter()
            .fold(from.plan, |input, generated| generated.over(input));
        Ok(Selected {
            from: crate::window::windowed(plan, defs),
            entries: entries_of(stack),
            items: project,
            columns,
            renamed,
        })
    }

    fn listed_items(&mut self, items: &[Expr], stack: &ScopeStack) -> Result<Listed, Error> {
        let mut project = Vec::with_capacity(items.len());
        let mut columns: Vec<OutputItem> = Vec::with_capacity(items.len());
        let mut renamed = Vec::with_capacity(items.len());
        for item in items {
            let bound = match self.generator_item(item, stack)? {
                Some(generated) => generated,
                None => self.items(item, stack)?,
            };
            for (bound, column) in bound {
                project.push(bound);
                columns.push(column);
                renamed.push(matches!(item.kind, ExprKind::Alias { .. }));
            }
            self.aliases = columns.iter().map(|column| column.name.clone()).collect();
        }
        Ok((project, columns, renamed))
    }

    pub(crate) fn source<'q>(
        &mut self,
        relation: &'q Relation,
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        self.enter(&relation.origin)?;
        let result = self.source_here(relation, ctes);
        self.leave();
        result
    }

    fn source_here<'q>(&mut self, relation: &'q Relation, ctes: &[&'q Cte]) -> Result<From, Error> {
        if let RelationKind::Table {
            name, time_travel, ..
        } = &relation.kind
        {
            let written = (name, time_travel.as_ref());
            return self.named(&relation.origin, written, None, &[], ctes);
        }
        if let RelationKind::Generate {
            input,
            generator,
            outer,
            alias,
            columns,
        } = &relation.kind
        {
            let written = (*outer, alias.as_ref(), columns.as_slice());
            return self.lateral_view(input, generator, written, ctes);
        }
        if let RelationKind::Function { name, args } = &relation.kind {
            return self.table_function(&relation.origin, (name, args), None, &[]);
        }
        if let RelationKind::Alias {
            input,
            name: alias,
            columns,
            ..
        } = &relation.kind
        {
            if let RelationKind::Table {
                name, time_travel, ..
            } = &input.kind
            {
                let written = (name, time_travel.as_ref());
                return self.named(&input.origin, written, Some(alias), columns, ctes);
            }
            if let RelationKind::Function { name, args } = &input.kind {
                return self.table_function(&input.origin, (name, args), Some(alias), columns);
            }
            if let RelationKind::Values { rows, .. } = &input.kind {
                return self.inline_entry(&input.origin, rows, Some(alias), columns);
            }
            return self.derived(input, Some(alias), columns, ctes);
        }
        if let RelationKind::Values { rows, .. } = &relation.kind {
            return self.inline_entry(&relation.origin, rows, None, &[]);
        }
        if let RelationKind::Join {
            left,
            right,
            kind,
            condition,
            lateral,
        } = &relation.kind
        {
            let sides = [left.as_ref(), right.as_ref()];
            if *lateral {
                return self.lateral_join(&relation.origin, sides, kind, condition, ctes);
            }
            return self.join(&relation.origin, sides, kind, condition, ctes);
        }
        if let RelationKind::Filter {
            input,
            condition,
            clause: FilterClause::Where,
        } = &relation.kind
        {
            return self.source_where(input, condition, ctes);
        }
        if let RelationKind::OneRow {} = &relation.kind {
            return Ok(From {
                plan: Plan::one_row(),
                entries: Vec::new(),
            });
        }
        if let RelationKind::Project { .. }
        | RelationKind::Aggregate { .. }
        | RelationKind::Filter { .. }
        | RelationKind::Sort { .. }
        | RelationKind::Distinct { .. }
        | RelationKind::With { .. }
        | RelationKind::SetOperation { .. }
        | RelationKind::Limit { .. }
        | RelationKind::Offset { .. } = &relation.kind
        {
            return self.derived(relation, None, &[], ctes);
        }
        Err(self.refuse(
            &Unsupported::Relation(relation.kind.tag()),
            &relation.origin,
        ))
    }

    fn source_where<'q>(
        &mut self,
        input: &'q Relation,
        condition: &Expr,
        ctes: &[&'q Cte],
    ) -> Result<From, Error> {
        let from = self.source(input, ctes)?;
        let stack = stack_of(from.entries);
        let own = self
            .own_where
            .iter()
            .any(|own| std::ptr::eq(*own, std::ptr::from_ref(condition)));
        let held = std::mem::replace(&mut self.reaching, own);
        let condition = self.condition(condition, &stack);
        self.reaching = held;
        let condition = condition?;
        Ok(From {
            plan: Plan::Filter(Filter {
                input: Box::new(from.plan),
                condition,
            }),
            entries: entries_of(stack),
        })
    }

    pub(crate) fn condition(
        &mut self,
        condition: &Expr,
        stack: &ScopeStack,
    ) -> Result<repark_plan_logical::Expr, Error> {
        let outer = self.misplaced.replace(crate::rules::Misplaced::Where);
        let place = self
            .generator_place
            .replace(crate::rules::GeneratorPlace::Where);
        let bound = self.expr(condition, stack);
        self.generator_place = place;
        self.misplaced = outer;
        let bound = bound?;
        if bound.expr.data_type() != DataType::Boolean {
            return Err(self.refuse(
                &Unsupported::Conversion("a filter condition".to_string()),
                &condition.origin,
            ));
        }
        Ok(bound.expr)
    }

    fn named(
        &mut self,
        origin: &Origin,
        (name, travel): (&Name, Option<&TimeTravel>),
        alias: Option<&String>,
        renames: &[String],
        ctes: &[&Cte],
    ) -> Result<From, Error> {
        let Some(parts) = name.parts() else {
            return Err(self.refuse(&Unsupported::Expression("IDENTIFIER"), origin));
        };
        for source in self.inputs.dialect.relations().order() {
            match source {
                RelationSource::CommonTable => {
                    if let [single] = parts
                        && let Some(at) = ctes
                            .iter()
                            .rposition(|cte| self.lookup().same(single, &cte.name))
                    {
                        if travel.is_some() {
                            let error = time_travel_unsupported(&quoted(parts));
                            return Err(self.place(error, origin));
                        }
                        return self.common_table(origin, single, at, alias, renames, ctes);
                    }
                }
                RelationSource::Catalog => {
                    let travel = travel
                        .map(|clause| travel_of(clause, self.inputs.dialect, self.inputs.settings))
                        .transpose()
                        .map_err(|error| self.place(error, origin))?;
                    return self.catalog(origin, parts, travel, alias, renames);
                }
            }
        }
        Err(self.place(
            Error::internal("the relation lookup order names no catalog"),
            origin,
        ))
    }

    fn catalog(
        &mut self,
        origin: &Origin,
        parts: &[String],
        travel: Option<Travel>,
        alias: Option<&String>,
        renames: &[String],
    ) -> Result<From, Error> {
        let reference = Reference {
            parts: parts.to_vec(),
            travel,
        };
        let described = self
            .inputs
            .relations
            .resolve(&self.context, &reference)
            .map_err(|error| self.place(error, origin))?;
        let mut entry = match &described {
            Described::Table(table)
                if table
                    .schema
                    .fields()
                    .iter()
                    .any(|field| crate::expr::holds_char(field.data_type())) =>
            {
                return Err(self.refuse(&Unsupported::CharColumn, origin));
            }
            Described::Table(table) => self.table(table)?,
            Described::View(view) => self.view(view, origin)?,
        };
        if entry
            .0
            .columns
            .iter()
            .any(|column| !self.types().allow_cast(&column.data_type))
        {
            return Err(self.refuse(&Unsupported::TimeRelation, origin));
        }
        let (kind, full) = match &described {
            Described::Table(table) => match &table.name.catalog {
                CatalogRef::Named(_) => (Named::Table, full_name(&table.name)),
                CatalogRef::Session => (Named::TemporaryView, full_name(&table.name)),
            },
            Described::View(view) => match view.kind {
                ViewKind::Temporary | ViewKind::GlobalTemporary => {
                    (Named::TemporaryView, full_name(&view.name))
                }
                ViewKind::Permanent => (Named::View, full_name(&view.name)),
            },
        };
        let rules = self.inputs.dialect.names();
        entry.0.qualifiers = rules.qualifiers(Naming {
            kind,
            name: &full,
            alias: alias.map(String::as_str),
        });
        let longest = rules
            .order()
            .iter()
            .map(|step| match step {
                Interpretation::Qualified(count) | Interpretation::HiddenQualified(count) => *count,
                Interpretation::Bare | Interpretation::HiddenBare => 0,
            })
            .max()
            .unwrap_or(0);
        if rules.long_qualifiers() == LongQualifiers::Refuse
            && entry
                .0
                .qualifiers
                .iter()
                .any(|qualifier| qualifier.len() > longest)
        {
            return Err(self.refuse(&Unsupported::LongQualifier, origin));
        }
        if !renames.is_empty() {
            let visible = entry
                .0
                .columns
                .iter()
                .filter(|column| column.access == Access::Visible)
                .count();
            if renames.len() != visible {
                return Err(self.refuse(&Unsupported::ColumnAliases, origin));
            }
            for (column, rename) in entry
                .0
                .columns
                .iter_mut()
                .filter(|column| column.access == Access::Visible)
                .zip(renames)
            {
                column.name.clone_from(rename);
            }
        }
        Ok(From {
            plan: entry.1,
            entries: vec![entry.0],
        })
    }

    fn table(&mut self, table: &TableDescription) -> Result<(Entry, Plan), Error> {
        let fields = table.schema.fields();
        let reads: Vec<Read> = (0..fields.len())
            .filter_map(|at| u32::try_from(at).ok().map(Read::Field))
            .collect();
        let scan = table.scan(&mut self.ids, &reads)?;
        let mut columns: Vec<ScopeColumn> = scan
            .columns
            .iter()
            .zip(fields)
            .map(|(read, field)| ScopeColumn {
                name: field.name().to_string(),
                id: read.column.id,
                data_type: read.column.data_type.clone(),
                nullable: read.column.nullable,
                access: Access::Visible,
            })
            .collect();
        if columns.iter().any(|column| column.data_type.holds_nanos()) {
            self.nanos = crate::nanos::Reached::Yes;
        }
        self.hide(table, &scan, &mut columns);
        let entry = Entry {
            qualifiers: Vec::new(),
            columns,
            sees: Sees::ALL,
        };
        Ok((entry, Plan::Scan(scan)))
    }

    fn view(&mut self, view: &ViewDescription, origin: &Origin) -> Result<(Entry, Plan), Error> {
        let Some(body) = self.inputs.views.body(&view.name) else {
            return Err(self.place(
                Error::internal(format!(
                    "the text of {} was not parsed before analysis",
                    view.name.quoted()
                )),
                origin,
            ));
        };
        reach(body, None)?;
        let inside = self.context.inside(view);
        let case_sensitive = inside.case_sensitive;
        let outer = std::mem::replace(&mut self.context, inside);
        let outer_case = std::mem::replace(&mut self.case_sensitive, case_sensitive);
        let visible = std::mem::take(&mut self.visible);
        let enclosing = std::mem::take(&mut self.outer);
        let output = self.query(body, &[]);
        self.visible = visible;
        self.outer = enclosing;
        self.context = outer;
        self.case_sensitive = outer_case;
        let output = output?;
        let fields = view.columns.fields();
        let changed = output.columns.len() != fields.len()
            || output.columns.iter().zip(fields).any(|(column, field)| {
                !column.data_type.equals_ignore_field_ids(field.data_type())
            });
        if changed {
            return Err(self.refuse(&Unsupported::ViewSchema(view.name.quoted()), origin));
        }
        let columns = output
            .columns
            .iter()
            .zip(fields)
            .map(|(column, field)| ScopeColumn {
                name: field.name().to_string(),
                id: column.id,
                data_type: column.data_type.clone(),
                nullable: column.nullable,
                access: Access::Visible,
            })
            .collect();
        let entry = Entry {
            qualifiers: Vec::new(),
            columns,
            sees: Sees::ALL,
        };
        Ok((entry, output.plan))
    }

    pub(crate) fn items(
        &mut self,
        item: &Expr,
        stack: &ScopeStack,
    ) -> Result<Vec<(ProjectItem, OutputItem)>, Error> {
        if let ExprKind::Star {
            qualifier,
            plan_id,
            except,
            replace,
        } = &item.kind
        {
            if plan_id.is_some() {
                return Err(self.refuse(&Unsupported::DataFrameReference, &item.origin));
            }
            if !except.is_empty() || !replace.is_empty() {
                return Err(self.refuse(
                    &Unsupported::Expression("a star with EXCEPT or REPLACE"),
                    &item.origin,
                ));
            }
            return self.star(item, qualifier, stack);
        }
        self.item(item, stack).map(|one| vec![one])
    }
}
