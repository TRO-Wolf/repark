// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use super::TableIdent;

const POINTER_CAPACITY: usize = 4096;

thread_local! {
    static FRESH: Cell<bool> = const { Cell::new(false) };
}

#[must_use]
pub fn wants_fresh_table() -> bool {
    FRESH.with(Cell::get)
}

#[must_use]
pub fn fresh_load<F: Future + Unpin>(inner: F) -> FreshLoad<F> {
    FreshLoad { inner }
}

pub struct FreshLoad<F> {
    inner: F,
}

impl<F: Future + Unpin> Future for FreshLoad<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let previous = FRESH.with(|flag| flag.replace(true));
        let polled = Pin::new(&mut self.inner).poll(context);
        FRESH.with(|flag| flag.set(previous));
        polled
    }
}

#[derive(Debug, Default)]
pub struct CommitPointers {
    seen: Mutex<HashMap<TableIdent, (String, String)>>,
}

impl CommitPointers {
    fn seen(&self) -> MutexGuard<'_, HashMap<TableIdent, (String, String)>> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn note(&self, table: &TableIdent, location: &str, token: Option<&str>) {
        let mut seen = self.seen();
        let Some(token) = token else {
            seen.remove(table);
            return;
        };
        if seen.len() >= POINTER_CAPACITY && !seen.contains_key(table) {
            seen.clear();
        }
        seen.insert(table.clone(), (location.to_string(), token.to_string()));
    }

    #[must_use]
    pub fn token_for(&self, table: &TableIdent, base_location: Option<&str>) -> Option<String> {
        let base_location = base_location?;
        let seen = self.seen();
        let (location, token) = seen.get(table)?;
        (location == base_location).then(|| token.clone())
    }

    #[must_use]
    pub fn location_of(&self, table: &TableIdent) -> Option<String> {
        self.seen().get(table).map(|(location, _)| location.clone())
    }

    pub fn forget(&self, table: &TableIdent) {
        self.seen().remove(table);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::NamespaceIdent;

    fn table(name: &str) -> TableIdent {
        TableIdent::new(NamespaceIdent::new("own".to_string()), name.to_string())
    }

    #[test]
    fn a_token_is_given_only_for_the_location_it_was_read_with() {
        let pointers = CommitPointers::default();
        pointers.note(&table("t"), "s3://b/t/v1.metadata.json", Some("token-1"));
        assert_eq!(
            pointers.token_for(&table("t"), Some("s3://b/t/v1.metadata.json")),
            Some("token-1".to_string())
        );
        assert_eq!(pointers.token_for(&table("t"), Some("s3://b/t/v2.metadata.json")), None);
        assert_eq!(pointers.token_for(&table("t"), None), None);
        assert_eq!(
            pointers.location_of(&table("t")),
            Some("s3://b/t/v1.metadata.json".to_string())
        );
        pointers.forget(&table("t"));
        assert_eq!(pointers.location_of(&table("t")), None);
    }

    #[test]
    fn a_read_without_a_token_drops_the_earlier_one() {
        let pointers = CommitPointers::default();
        pointers.note(&table("t"), "s3://b/t/v1.metadata.json", Some("token-1"));
        pointers.note(&table("t"), "s3://b/t/v2.metadata.json", None);
        assert_eq!(pointers.token_for(&table("t"), Some("s3://b/t/v1.metadata.json")), None);
        assert_eq!(pointers.location_of(&table("t")), None);
    }

    #[test]
    fn the_record_stays_bounded() {
        let pointers = CommitPointers::default();
        for index in 0..=POINTER_CAPACITY {
            pointers.note(&table(&format!("t{index}")), "s3://b/m.json", Some("token"));
        }
        assert!(pointers.seen().len() <= POINTER_CAPACITY);
        assert!(pointers.location_of(&table(&format!("t{POINTER_CAPACITY}"))).is_some());
    }

    #[tokio::test]
    async fn only_a_fresh_load_wants_a_fresh_table() {
        assert!(!wants_fresh_table());
        let seen = fresh_load(Box::pin(async { wants_fresh_table() })).await;
        assert!(seen);
        assert!(!wants_fresh_table());
    }
}
