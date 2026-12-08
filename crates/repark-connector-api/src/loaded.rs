use repark_error::Error;

use crate::describe::Relation;
use crate::load::{Answer, Catalog, Request};
use crate::lookup::{Context, Reference, RelationLookup, find_temporary, relation_request};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Descriptions {
    temporaries: Vec<Relation>,
    answers: Vec<(Request, Result<Answer, Error>)>,
}

impl Descriptions {
    pub fn new(temporaries: Vec<Relation>) -> Result<Descriptions, Error> {
        for relation in &temporaries {
            relation.check()?;
        }
        Ok(Descriptions {
            temporaries,
            answers: Vec::new(),
        })
    }

    pub fn requests(
        &self,
        context: &Context,
        references: &[Reference],
    ) -> Result<Vec<Request>, Error> {
        let mut requests: Vec<Request> = Vec::new();
        for reference in references {
            if find_temporary(&self.temporaries, context, &reference.parts).is_some() {
                continue;
            }
            let request = relation_request(context, reference)?;
            if !self.answered(&request) && !requests.contains(&request) {
                requests.push(request);
            }
        }
        Ok(requests)
    }

    #[must_use]
    pub fn answered(&self, request: &Request) -> bool {
        self.answers.iter().any(|(known, _)| known == request)
    }

    pub fn add(&mut self, request: Request, answer: Result<Answer, Error>) {
        if self.answered(&request) {
            return;
        }
        let answer = answer.and_then(|answer| fits(&request, answer));
        self.answers.push((request, answer));
    }

    pub async fn load(&mut self, catalog: &dyn Catalog, requests: Vec<Request>) {
        for request in requests {
            let answer = catalog.load(&request).await;
            self.add(request, answer);
        }
    }
}

fn fits(request: &Request, answer: Answer) -> Result<Answer, Error> {
    match (request, &answer) {
        (Request::Relation { .. }, Answer::Found(relation)) => {
            relation.check()?;
            Ok(answer)
        }
        (Request::Relation { .. } | Request::Namespace { .. }, Answer::Missing)
        | (Request::Namespace { .. }, Answer::Exists) => Ok(answer),
        (Request::Relation { .. }, Answer::Exists)
        | (Request::Namespace { .. }, Answer::Found(_)) => Err(Error::internal(format!(
            "the catalog {} answered {request:?} with the wrong kind of answer",
            request.catalog()
        ))),
    }
}

impl RelationLookup for Descriptions {
    fn temporaries(&self) -> &[Relation] {
        &self.temporaries
    }

    fn answer(&self, request: &Request) -> Option<Result<Answer, Error>> {
        self.answers
            .iter()
            .find(|(known, _)| known == request)
            .map(|(_, answer)| answer.clone())
    }
}

#[cfg(test)]
mod tests;
