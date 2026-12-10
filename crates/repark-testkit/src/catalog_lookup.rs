mod fixture;
mod suite;

use repark_connector_api::{
    Answer, Capability, Catalog, Identifier, Pending, Relation, RelationLookup, RelationName,
    Request, TableDescription, TimeTravel, Version, ViewDescription, quoted,
};
use repark_error::{Condition, Error};
use repark_plan_logical::{CatalogRef, Selector};
use repark_types::Schema;

pub use fixture::{S1, S2, T1, T2, iceberg_metadata, iceberg_v3_metadata, suite_catalog};
pub use suite::{At, Case, Expected, Lookup, cases, run_suite};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Style {
    Session,
    Iceberg,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ref {
    Branch(String),
    Tag(String),
}

#[derive(Clone, Debug)]
struct Snapshot {
    id: i64,
    committed: i64,
    table: TableDescription,
    main: bool,
}

#[derive(Clone, Debug)]
struct TableEntry {
    base: TableDescription,
    snapshots: Vec<Snapshot>,
    refs: Vec<(Ref, i64)>,
}

#[derive(Clone, Debug)]
enum Entry {
    Table(Box<TableEntry>),
    View(Box<ViewDescription>),
}

#[derive(Clone, Debug)]
struct Space {
    name: String,
    style: Style,
    namespaces: Vec<Vec<String>>,
    entries: Vec<(Identifier, Entry)>,
}

#[derive(Clone, Debug, Default)]
pub struct MemoryCatalog {
    spaces: Vec<Space>,
    temporaries: Vec<Relation>,
}

fn same(stored: &str, wanted: &str, fold: bool) -> bool {
    if fold {
        stored.to_lowercase() == wanted.to_lowercase()
    } else {
        stored == wanted
    }
}

fn same_parts(stored: &[String], wanted: &[String], fold: bool) -> bool {
    stored.len() == wanted.len()
        && stored
            .iter()
            .zip(wanted)
            .all(|(left, right)| same(left, right, fold))
}

fn version_not_found(version: &str, name: &RelationName) -> Error {
    Error::new(
        Condition::ReparkTableVersionNotFound,
        [
            ("version", version.to_string()),
            ("relationName", name.quoted()),
        ],
    )
    .unwrap_or_else(Error::from)
}

fn catalog_name(name: &RelationName) -> Result<&str, Error> {
    match &name.catalog {
        CatalogRef::Named(catalog) => Ok(catalog),
        CatalogRef::Session => Err(Error::internal(
            "a session relation is a temporary, not a catalog entry",
        )),
    }
}

impl TableEntry {
    fn head(&self) -> Option<&Snapshot> {
        self.snapshots.iter().rev().find(|snapshot| snapshot.main)
    }

    fn current(&self) -> TableDescription {
        self.head()
            .map_or_else(|| self.base.clone(), |head| head.table.clone())
    }

    fn at(&self, snapshot: i64, selector: Selector) -> Option<TableDescription> {
        let found = self.snapshots.iter().find(|s| s.id == snapshot)?;
        let mut table = found.table.clone();
        table.version = Version {
            selector,
            snapshot: Some(snapshot),
        };
        Some(table)
    }

    fn by_ref(&self, name: &str, tag: bool) -> Option<TableDescription> {
        let snapshot = if !tag && name == "main" {
            self.head()?.id
        } else {
            self.refs.iter().find_map(|(found, snapshot)| match found {
                Ref::Branch(branch) if !tag && branch == name => Some(*snapshot),
                Ref::Tag(label) if tag && label == name => Some(*snapshot),
                Ref::Branch(_) | Ref::Tag(_) => None,
            })?
        };
        if tag {
            return self.at(snapshot, Selector::Tag(name.to_string()));
        }
        let mut table = self.at(snapshot, Selector::Branch(name.to_string()))?;
        table.schema = self.current().schema;
        Some(table)
    }

    fn travel(&self, travel: &TimeTravel) -> Result<TableDescription, Error> {
        let current = self.current();
        if !current.supports(Capability::TimeTravel) {
            return Ok(current);
        }
        let found = match travel {
            TimeTravel::Version(version) => match version.parse::<i64>() {
                Ok(id) if !version.starts_with('+') => self.at(id, Selector::Snapshot(id)),
                _ => self
                    .by_ref(version, false)
                    .or_else(|| self.by_ref(version, true)),
            },
            TimeTravel::Timestamp(micros) => self
                .snapshots
                .iter()
                .filter(|snapshot| snapshot.main && snapshot.committed <= *micros)
                .max_by_key(|snapshot| snapshot.committed)
                .and_then(|snapshot| self.at(snapshot.id, Selector::Timestamp(*micros))),
        };
        found.ok_or_else(|| {
            let text = match travel {
                TimeTravel::Version(version) => version.clone(),
                TimeTravel::Timestamp(micros) => micros.to_string(),
            };
            version_not_found(&text, &current.name)
        })
    }

    fn named_ref(&self, part: &str) -> Option<Result<TableDescription, Error>> {
        let current = self.current();
        let missing = |text: &str| Err(version_not_found(text, &current.name));
        if let Some(branch) = part.strip_prefix("branch_") {
            return Some(
                self.by_ref(branch, false)
                    .map_or_else(|| missing(branch), Ok),
            );
        }
        if let Some(tag) = part.strip_prefix("tag_") {
            return Some(self.by_ref(tag, true).map_or_else(|| missing(tag), Ok));
        }
        let id = part.strip_prefix("snapshot_id_")?;
        Some(
            id.parse::<i64>()
                .ok()
                .and_then(|id| self.at(id, Selector::Snapshot(id)))
                .map_or_else(|| missing(id), Ok),
        )
    }
}

impl Space {
    fn has_namespace(&self, namespace: &[String], fold: bool) -> bool {
        namespace.is_empty()
            || self
                .namespaces
                .iter()
                .any(|known| same_parts(known, namespace, fold))
    }

    fn entry(&self, identifier: &Identifier, fold: bool) -> Option<&Entry> {
        self.entries.iter().find_map(|(known, entry)| {
            (same_parts(&known.namespace, &identifier.namespace, fold)
                && same(&known.name, &identifier.name, fold))
            .then_some(entry)
        })
    }

    fn relation(
        &self,
        identifier: &Identifier,
        travel: Option<&TimeTravel>,
        case_sensitive: bool,
    ) -> Result<Answer, Error> {
        let fold = self.style == Style::Session && !case_sensitive;
        if self.style == Style::Session && identifier.namespace.len() != 1 {
            return Err(Error::new(
                Condition::RequiresSinglePartNamespace,
                [
                    ("sessionCatalog", self.name.clone()),
                    ("namespace", quoted(&identifier.namespace)),
                ],
            )
            .unwrap_or_else(Error::from));
        }
        if !self.has_namespace(&identifier.namespace, fold) {
            return self.named_ref_answer(identifier, travel);
        }
        match (self.entry(identifier, fold), travel) {
            (Some(Entry::View(view)), _) => Ok(Answer::Found(Box::new(Relation::View(
                view.as_ref().clone(),
            )))),
            (Some(Entry::Table(table)), None) => {
                Ok(Answer::Found(Box::new(Relation::Table(table.current()))))
            }
            (Some(Entry::Table(table)), Some(travel)) => table
                .travel(travel)
                .map(|t| Answer::Found(Box::new(Relation::Table(t)))),
            (None, _) => self.named_ref_answer(identifier, travel),
        }
    }

    fn named_ref_answer(
        &self,
        identifier: &Identifier,
        travel: Option<&TimeTravel>,
    ) -> Result<Answer, Error> {
        let parent = Identifier::of(&identifier.namespace);
        let found = match (self.style, parent) {
            (Style::Iceberg, Some(parent)) => match self.entry(&parent, false) {
                Some(Entry::Table(table)) => table.named_ref(&identifier.name),
                Some(Entry::View(_)) | None => None,
            },
            (Style::Iceberg | Style::Session, _) => None,
        };
        match (found, travel) {
            (None, _) => Ok(Answer::Missing),
            (Some(found), None) => found.map(|t| Answer::Found(Box::new(Relation::Table(t)))),
            (Some(found), Some(travel)) => {
                let table = found?;
                Err(version_not_found(
                    &format!("{travel:?} in {:?}", table.version.selector),
                    &table.name,
                ))
            }
        }
    }
}

impl MemoryCatalog {
    #[must_use]
    pub fn new() -> MemoryCatalog {
        MemoryCatalog::default()
    }

    pub fn catalog(&mut self, name: &str, style: Style, namespaces: &[&[&str]]) {
        self.spaces.push(Space {
            name: name.to_string(),
            style,
            namespaces: namespaces
                .iter()
                .map(|parts| parts.iter().map(|part| (*part).to_string()).collect())
                .collect(),
            entries: Vec::new(),
        });
    }

    fn space(&mut self, name: &RelationName) -> Result<&mut Space, Error> {
        let catalog = catalog_name(name)?;
        self.spaces
            .iter_mut()
            .find(|space| space.name == catalog)
            .ok_or_else(|| Error::internal(format!("no catalog {catalog}")))
    }

    fn table_entry(&mut self, name: &RelationName) -> Result<&mut TableEntry, Error> {
        let space = self.space(name)?;
        space
            .entries
            .iter_mut()
            .find_map(|(known, entry)| match entry {
                Entry::Table(table) if *known == name.identifier => Some(table.as_mut()),
                Entry::Table(_) | Entry::View(_) => None,
            })
            .ok_or_else(|| Error::internal(format!("no table {}", name.quoted())))
    }

    pub fn table(&mut self, table: TableDescription, committed: i64) -> Result<(), Error> {
        table.check()?;
        let snapshots = match table.version.snapshot {
            Some(id) => vec![Snapshot {
                id,
                committed,
                table: table.clone(),
                main: true,
            }],
            None => Vec::new(),
        };
        let identifier = table.name.identifier.clone();
        let space = self.space(&table.name)?;
        space.entries.push((
            identifier,
            Entry::Table(Box::new(TableEntry {
                base: table,
                snapshots,
                refs: Vec::new(),
            })),
        ));
        Ok(())
    }

    pub fn commit(
        &mut self,
        name: &RelationName,
        schema: Schema,
        snapshot: i64,
        committed: i64,
    ) -> Result<(), Error> {
        let entry = self.table_entry(name)?;
        let mut table = entry.current();
        table.schema = schema;
        table.version = Version::current(Some(snapshot));
        table.check()?;
        entry.snapshots.push(Snapshot {
            id: snapshot,
            committed,
            table,
            main: true,
        });
        Ok(())
    }

    pub fn commit_on_branch(
        &mut self,
        name: &RelationName,
        branch: &str,
        snapshot: i64,
        committed: i64,
    ) -> Result<(), Error> {
        let entry = self.table_entry(name)?;
        let mut table = entry.current();
        table.version = Version::current(Some(snapshot));
        entry.snapshots.push(Snapshot {
            id: snapshot,
            committed,
            table,
            main: false,
        });
        let reference = Ref::Branch(branch.to_string());
        entry.refs.retain(|(found, _)| *found != reference);
        entry.refs.push((reference, snapshot));
        Ok(())
    }

    pub fn reference(
        &mut self,
        name: &RelationName,
        reference: Ref,
        snapshot: i64,
    ) -> Result<(), Error> {
        let entry = self.table_entry(name)?;
        entry.refs.push((reference, snapshot));
        Ok(())
    }

    pub fn view(&mut self, view: ViewDescription) -> Result<(), Error> {
        view.check()?;
        let identifier = view.name.identifier.clone();
        let space = self.space(&view.name)?;
        space
            .entries
            .push((identifier, Entry::View(Box::new(view))));
        Ok(())
    }

    pub fn temporary(&mut self, relation: Relation) -> Result<(), Error> {
        relation.check()?;
        self.temporaries.push(relation);
        Ok(())
    }

    pub fn describe(&self, request: &Request) -> Result<Answer, Error> {
        let Some(space) = self
            .spaces
            .iter()
            .find(|space| space.name == request.catalog())
        else {
            return Ok(Answer::Missing);
        };
        match request {
            Request::Relation {
                identifier,
                travel,
                case_sensitive,
                ..
            } => space.relation(identifier, travel.as_ref(), *case_sensitive),
            Request::Namespace {
                namespace,
                case_sensitive,
                ..
            } => {
                let fold = space.style == Style::Session && !case_sensitive;
                Ok(if space.has_namespace(namespace, fold) {
                    Answer::Exists
                } else {
                    Answer::Missing
                })
            }
        }
    }
}

impl Catalog for MemoryCatalog {
    fn names(&self) -> Vec<String> {
        self.spaces.iter().map(|space| space.name.clone()).collect()
    }

    fn load<'a>(&'a self, request: &'a Request) -> Pending<'a> {
        Box::pin(std::future::ready(self.describe(request)))
    }
}

impl RelationLookup for MemoryCatalog {
    fn temporaries(&self) -> &[Relation] {
        &self.temporaries
    }

    fn answer(&self, request: &Request) -> Option<Result<Answer, Error>> {
        Some(self.describe(request))
    }
}

#[cfg(test)]
mod tests;
