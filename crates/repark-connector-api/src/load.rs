use std::future::Future;
use std::pin::Pin;

use repark_error::Error;

use crate::describe::{Relation, TimeTravel};
use crate::name::Identifier;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Request {
    Relation {
        catalog: String,
        identifier: Identifier,
        travel: Option<TimeTravel>,
        case_sensitive: bool,
    },
    Namespace {
        catalog: String,
        namespace: Vec<String>,
        case_sensitive: bool,
    },
}

impl Request {
    #[must_use]
    pub fn catalog(&self) -> &str {
        match self {
            Request::Relation { catalog, .. } | Request::Namespace { catalog, .. } => catalog,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    Found(Box<Relation>),
    Exists,
    Missing,
}

pub type Pending<'a> = Pin<Box<dyn Future<Output = Result<Answer, Error>> + Send + 'a>>;

pub trait Catalog: Send + Sync {
    fn names(&self) -> Vec<String>;

    fn load<'a>(&'a self, request: &'a Request) -> Pending<'a>;
}
