use repark_error::{Condition, Error};
use repark_plan_logical::CatalogRef;

use crate::capability::Capability;
use crate::describe::{Relation, TimeTravel, ViewDescription};
use crate::load::{Answer, Request};
use crate::name::{Identifier, quoted};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Temporaries {
    All,
    Only(Vec<Vec<String>>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Context {
    pub catalog: String,
    pub namespace: Vec<String>,
    pub catalogs: Vec<String>,
    pub session_catalog: String,
    pub global_temporary: String,
    pub case_sensitive: bool,
    pub temporaries: Temporaries,
}

impl Context {
    #[must_use]
    pub fn spark(catalogs: &[&str]) -> Context {
        Context {
            catalog: "spark_catalog".to_string(),
            namespace: vec!["default".to_string()],
            catalogs: catalogs.iter().map(|name| (*name).to_string()).collect(),
            session_catalog: "spark_catalog".to_string(),
            global_temporary: "global_temp".to_string(),
            case_sensitive: false,
            temporaries: Temporaries::All,
        }
    }

    #[must_use]
    pub fn using(mut self, catalog: &str, namespace: &[&str]) -> Context {
        self.catalog = catalog.to_string();
        self.namespace = namespace.iter().map(|part| (*part).to_string()).collect();
        self
    }

    #[must_use]
    pub fn with_case_sensitive(mut self, case_sensitive: bool) -> Context {
        self.case_sensitive = case_sensitive;
        self
    }

    #[must_use]
    pub fn with_temporaries(mut self, temporaries: Temporaries) -> Context {
        self.temporaries = temporaries;
        self
    }

    #[must_use]
    pub fn inside(&self, view: &ViewDescription) -> Context {
        let case_sensitive = match view
            .settings
            .get("spark.sql.caseSensitive")
            .map(String::as_str)
        {
            Some("true") => true,
            Some("false") => false,
            Some(_) | None => self.case_sensitive,
        };
        Context {
            catalog: view.catalog.clone(),
            namespace: view.namespace.clone(),
            catalogs: self.catalogs.clone(),
            session_catalog: self.session_catalog.clone(),
            global_temporary: self.global_temporary.clone(),
            case_sensitive,
            temporaries: Temporaries::Only(view.temporaries.clone()),
        }
    }

    fn catalog_named(&self, part: &str) -> Option<String> {
        if same_ignoring_case(part, &self.session_catalog) {
            return Some(self.session_catalog.clone());
        }
        self.catalogs.iter().find(|name| *name == part).cloned()
    }

    fn sees_temporary(&self, parts: &[String]) -> bool {
        match &self.temporaries {
            Temporaries::All => true,
            Temporaries::Only(names) => names.iter().any(|name| {
                name.len() == parts.len()
                    && name
                        .iter()
                        .zip(parts)
                        .all(|(left, right)| names_equal(left, right, self.case_sensitive))
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Reference {
    pub parts: Vec<String>,
    pub travel: Option<TimeTravel>,
}

impl Reference {
    #[must_use]
    pub fn new(parts: &[&str], travel: Option<TimeTravel>) -> Reference {
        Reference {
            parts: parts.iter().map(|part| (*part).to_string()).collect(),
            travel,
        }
    }
}

fn same_ignoring_case(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
}

fn names_equal(left: &str, right: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        left == right
    } else {
        same_ignoring_case(left, right)
    }
}

pub(crate) fn refuse(condition: Condition, parameters: &[(&str, String)]) -> Error {
    Error::new(
        condition,
        parameters
            .iter()
            .map(|(name, value)| (*name, value.clone())),
    )
    .unwrap_or_else(Error::from)
}

#[must_use]
pub fn table_or_view_not_found(parts: &[String]) -> Error {
    refuse(
        Condition::TableOrViewNotFound,
        &[("relationName", quoted(parts))],
    )
}

#[must_use]
pub fn schema_not_found(catalog: &str, namespace: &[String]) -> Error {
    let mut parts = vec![catalog.to_string()];
    parts.extend(namespace.iter().cloned());
    refuse(Condition::SchemaNotFound, &[("schemaName", quoted(&parts))])
}

#[must_use]
pub fn time_travel_unsupported(relation: &str) -> Error {
    refuse(
        Condition::UnsupportedFeatureTimeTravel,
        &[("relationId", relation.to_string())],
    )
}

fn temporary_name<'a>(context: &Context, parts: &'a [String]) -> Option<(bool, &'a str)> {
    match parts {
        [name] => Some((false, name)),
        [database, name] if same_ignoring_case(database, &context.global_temporary) => {
            Some((true, name))
        }
        _ => None,
    }
}

#[must_use]
pub fn find_temporary<'a>(
    temporaries: &'a [Relation],
    context: &Context,
    parts: &[String],
) -> Option<&'a Relation> {
    let (global, name) = temporary_name(context, parts)?;
    if !context.sees_temporary(parts) {
        return None;
    }
    temporaries.iter().find(|relation| {
        let found = relation.name();
        let namespace = &found.identifier.namespace;
        let home = match namespace.as_slice() {
            [] => !global,
            [database] => global && same_ignoring_case(database, &context.global_temporary),
            _ => false,
        };
        matches!(found.catalog, CatalogRef::Session)
            && home
            && names_equal(&found.identifier.name, name, context.case_sensitive)
    })
}

pub fn relation_request(context: &Context, reference: &Reference) -> Result<Request, Error> {
    let parts = &reference.parts;
    let (catalog, identifier) = match parts.as_slice() {
        [] => return Err(Error::internal("a relation name with no part")),
        [name] => (
            context.catalog.clone(),
            Some(Identifier {
                namespace: context.namespace.clone(),
                name: name.clone(),
            }),
        ),
        [first, ..] if same_ignoring_case(first, &context.global_temporary) => {
            (context.session_catalog.clone(), Identifier::of(parts))
        }
        [first, rest @ ..] => match context.catalog_named(first) {
            Some(catalog) => (catalog, Identifier::of(rest)),
            None => (context.catalog.clone(), Identifier::of(parts)),
        },
    };
    let identifier = identifier.ok_or_else(|| Error::internal("a relation name with no part"))?;
    Ok(Request::Relation {
        catalog,
        identifier,
        travel: reference.travel.clone(),
        case_sensitive: context.case_sensitive,
    })
}

pub fn namespace_request(context: &Context, parts: &[String]) -> Result<Request, Error> {
    let (catalog, namespace) = match parts {
        [] => return Err(Error::internal("a namespace name with no part")),
        [first, rest @ ..] => match context.catalog_named(first) {
            Some(catalog) => (catalog, rest.to_vec()),
            None => (context.catalog.clone(), parts.to_vec()),
        },
    };
    Ok(Request::Namespace {
        catalog,
        namespace,
        case_sensitive: context.case_sensitive,
    })
}

fn not_loaded(parts: &[String]) -> Error {
    Error::internal(format!("{} was not loaded before analysis", quoted(parts)))
}

fn travelled(relation: Relation, travel: &TimeTravel) -> Result<Relation, Error> {
    match &relation {
        Relation::View(view) => Err(time_travel_unsupported(&view.name.quoted())),
        Relation::Table(table) if !table.supports(Capability::TimeTravel) => {
            Err(time_travel_unsupported(&table.name.quoted()))
        }
        Relation::Table(table) if !table.version.answers(travel) => Err(Error::internal(format!(
            "{} was asked for {travel:?} and described {:?}",
            table.name.quoted(),
            table.version.selector
        ))),
        Relation::Table(_) => Ok(relation),
    }
}

pub trait RelationLookup {
    fn temporaries(&self) -> &[Relation];

    fn answer(&self, request: &Request) -> Option<Result<Answer, Error>>;

    fn resolve(&self, context: &Context, reference: &Reference) -> Result<Relation, Error> {
        let parts = &reference.parts;
        if let Some(found) = find_temporary(self.temporaries(), context, parts) {
            if reference.travel.is_some() {
                return Err(time_travel_unsupported(&quoted(parts)));
            }
            return Ok(found.clone());
        }
        let request = relation_request(context, reference)?;
        match self.answer(&request) {
            None => Err(not_loaded(parts)),
            Some(Err(error)) => Err(error),
            Some(Ok(Answer::Missing)) => Err(table_or_view_not_found(parts)),
            Some(Ok(Answer::Exists)) => Err(Error::internal(format!(
                "{} was answered as a namespace",
                quoted(parts)
            ))),
            Some(Ok(Answer::Found(relation))) => match &reference.travel {
                Some(travel) => travelled(*relation, travel),
                None => Ok(*relation),
            },
        }
    }

    fn namespace(&self, context: &Context, parts: &[String]) -> Result<Request, Error> {
        let request = namespace_request(context, parts)?;
        let Request::Namespace {
            catalog, namespace, ..
        } = &request
        else {
            return Err(Error::internal("a namespace request was not one"));
        };
        match self.answer(&request) {
            None => Err(not_loaded(parts)),
            Some(Err(error)) => Err(error),
            Some(Ok(Answer::Exists)) => Ok(request),
            Some(Ok(Answer::Missing)) => Err(schema_not_found(catalog, namespace)),
            Some(Ok(Answer::Found(_))) => Err(Error::internal(format!(
                "{} was answered as a relation",
                quoted(parts)
            ))),
        }
    }
}

#[cfg(test)]
mod tests;
