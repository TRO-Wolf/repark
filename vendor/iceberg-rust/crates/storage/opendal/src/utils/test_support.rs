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

use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::fmt::Debug;
use std::net::{Ipv4Addr, TcpListener};
use std::sync::{Mutex, Once};
use std::thread::ThreadId;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

pub(crate) fn closed_local_port() -> u16 {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .expect("bind an ephemeral local port")
        .local_addr()
        .expect("the listener has a local address")
        .port()
}

pub(crate) fn error_renderings(error: &iceberg::Error) -> Vec<String> {
    let mut renderings = vec![
        format!("{error}"),
        format!("{error:?}"),
        format!("{error:#?}"),
    ];
    let mut level = error.source();
    while let Some(source) = level {
        renderings.push(format!("{source}"));
        renderings.push(format!("{source:?}"));
        renderings.push(format!("{source:#?}"));
        level = source.source();
    }
    renderings
}

pub(crate) fn error_chain_texts(error: &(dyn StdError + 'static)) -> Vec<String> {
    std::iter::successors(Some(error), |&level| level.source())
        .map(ToString::to_string)
        .collect()
}

#[derive(Clone, Debug)]
pub(crate) struct CapturedEvent {
    pub(crate) level: Level,
    pub(crate) target: String,
    pub(crate) fields: BTreeMap<&'static str, String>,
}

static CAPTURED_EVENTS: Mutex<Vec<(ThreadId, CapturedEvent)>> = Mutex::new(Vec::new());

static INSTALL_EVENT_CAPTURE: Once = Once::new();

pub(crate) struct ThreadEventCapture {
    thread: ThreadId,
}

impl ThreadEventCapture {
    pub(crate) fn start() -> Self {
        INSTALL_EVENT_CAPTURE.call_once(|| {
            tracing::subscriber::set_global_default(GlobalEventCapture)
                .expect("no other global tracing subscriber in this test binary");
        });
        let thread = std::thread::current().id();
        CAPTURED_EVENTS
            .lock()
            .expect("event capture lock is not poisoned")
            .retain(|(event_thread, _)| *event_thread != thread);
        Self { thread }
    }

    pub(crate) fn events(&self) -> Vec<CapturedEvent> {
        CAPTURED_EVENTS
            .lock()
            .expect("event capture lock is not poisoned")
            .iter()
            .filter(|(event_thread, _)| *event_thread == self.thread)
            .map(|(_, event)| event.clone())
            .collect()
    }
}

struct FieldText(BTreeMap<&'static str, String>);

impl Visit for FieldText {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name(), format!("{value:?}"));
    }
}

struct GlobalEventCapture;

impl Subscriber for GlobalEventCapture {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = FieldText(BTreeMap::new());
        event.record(&mut fields);
        CAPTURED_EVENTS
            .lock()
            .expect("event capture lock is not poisoned")
            .push((std::thread::current().id(), CapturedEvent {
                level: *event.metadata().level(),
                target: event.metadata().target().to_string(),
                fields: fields.0,
            }));
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}
