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

use std::sync::{Arc, Mutex, PoisonError};

const MAX_PLANS: usize = 64;
const MAX_TEXT: usize = 4 << 20;

type Texts<'a> = [Option<&'a [u8]>];

struct Plan<T> {
    texts: Vec<Option<Box<[u8]>>>,
    plan: Arc<T>,
}

impl<T> Plan<T> {
    fn size(&self) -> usize {
        self.texts.iter().flatten().map(|text| text.len()).sum()
    }

    fn is_for(&self, texts: &Texts<'_>) -> bool {
        self.texts.len() == texts.len()
            && self
                .texts
                .iter()
                .zip(texts)
                .all(|(known, text)| known.as_deref() == *text)
    }
}

pub(crate) struct PlanCache<T> {
    plans: Mutex<Vec<Plan<T>>>,
}

impl<T> PlanCache<T> {
    pub(crate) const fn new() -> Self {
        Self {
            plans: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn get(&self, texts: &Texts<'_>) -> Option<Arc<T>> {
        let mut plans = self.plans.lock().unwrap_or_else(PoisonError::into_inner);
        let position = plans.iter().position(|plan| plan.is_for(texts))?;
        plans.get_mut(..=position)?.rotate_right(1);
        plans.first().map(|plan| Arc::clone(&plan.plan))
    }

    pub(crate) fn keep(&self, texts: &Texts<'_>, plan: &Arc<T>) {
        let kept = Plan {
            texts: texts.iter().map(|text| text.map(Box::from)).collect(),
            plan: Arc::clone(plan),
        };
        let mut size = kept.size();
        if size > MAX_TEXT {
            return;
        }
        let mut plans = self.plans.lock().unwrap_or_else(PoisonError::into_inner);
        if plans.iter().any(|plan| plan.is_for(texts)) {
            return;
        }
        plans.insert(0, kept);
        let fitting = plans
            .iter()
            .skip(1)
            .take(MAX_PLANS - 1)
            .take_while(|plan| {
                size += plan.size();
                size <= MAX_TEXT
            })
            .count();
        plans.truncate(1 + fitting);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_is_found_only_by_its_whole_text() {
        let cache = PlanCache::new();
        cache.keep(&[Some(b"schema"), None], &Arc::new(1));
        assert_eq!(cache.get(&[Some(b"schema"), None]).as_deref(), Some(&1));
        for texts in [
            &[Some(&b"schemb"[..]), None][..],
            &[Some(b"schema"), Some(b"")],
            &[Some(b"schema")],
            &[None, Some(b"schema")],
        ] {
            assert!(cache.get(texts).is_none());
        }
    }

    #[test]
    fn the_least_recently_used_plan_leaves_first() {
        let cache = PlanCache::new();
        let text = |number: usize| number.to_be_bytes();
        for number in 0..MAX_PLANS {
            cache.keep(&[Some(&text(number))], &Arc::new(number));
        }
        assert!(cache.get(&[Some(&text(0))]).is_some());
        cache.keep(&[Some(&text(MAX_PLANS))], &Arc::new(MAX_PLANS));
        assert!(cache.get(&[Some(&text(0))]).is_some());
        assert!(cache.get(&[Some(&text(1))]).is_none());
        assert_eq!(cache.plans.lock().unwrap().len(), MAX_PLANS);
    }

    #[test]
    fn the_text_that_is_kept_has_a_limit() {
        let cache = PlanCache::new();
        let quarter = |byte: u8| vec![byte; MAX_TEXT / 4];
        for byte in 0..6 {
            cache.keep(&[Some(&quarter(byte))], &Arc::new(byte));
        }
        let kept = |byte| cache.get(&[Some(&quarter(byte))]).is_some();
        assert_eq!((0..6).filter(|byte| kept(*byte)).collect::<Vec<_>>(), [
            2, 3, 4, 5
        ]);
        cache.keep(&[Some(&vec![9; MAX_TEXT + 1])], &Arc::new(9));
        assert_eq!(cache.plans.lock().unwrap().len(), 4);
    }
}
