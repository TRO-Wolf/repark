use std::panic::{AssertUnwindSafe, catch_unwind, set_hook, take_hook};
use std::sync::Once;
use std::thread::{Builder, scope};
use std::time::{Duration, Instant};

use datafusion::error::Result as DfResult;
use datafusion::prelude::{DataFrame, SessionContext};
use repark_analyzer::{
    Inputs, Unsupported, ViewBodies, Written, analyze_reached, not_supported_yet, over_nanos,
    refers, refers_in, travel_of,
};
use repark_bridge_datafusion::{Outcome, Statement};
use repark_conf::Snapshot;
use repark_conf::keys::CASE_SENSITIVE;
use repark_connector_api::{
    Answer, Context, Descriptions, Reference, Relation, RelationName, Request, TableDescription,
    TimeTravel, ViewDescription, ViewKind, relation_request,
};
use repark_core::{CatalogRegistry, StatementOrigin, TempViewSession};
use repark_error::{Condition, Error};
use repark_parser_spark::{Measured, ParseOptions, parse_measured, parse_query};
use repark_semantics_spark::Spark;

use super::Said;
use super::adapter::{Adapter, Held, NOT_DESCRIBED, Scans, Temporary, table, temporary};
use super::bridge::{self, Session, Sources};
use super::record::{self, Column, Described, Head};
use super::rows::{self, Against};
use super::{functions, settings, types};

const VIEW_LEVELS: usize = 6;
const CONSTRUCT_WIDTH: usize = 160;
const PANIC: &str = "a panic in the new front";
pub(super) const SHADOW_THREAD: &str = "repark-shadow";
const SHADOW_STACK: usize = 128 * 1024 * 1024;
const UNLIKE_TODAY: &str = "an output unlike today's route";

static QUIET: Once = Once::new();

pub(super) type Binding = (Vec<Column>, Result<Option<Statement>, Error>);

pub(crate) struct Seen<'a> {
    pub(crate) ctx: &'a SessionContext,
    pub(crate) catalogs: &'a CatalogRegistry,
    pub(crate) temp_views: Option<&'a dyn TempViewSession>,
    pub(crate) said: Said<'a>,
    pub(crate) sql: &'a str,
    pub(crate) result: &'a DfResult<DataFrame>,
    pub(crate) old: Duration,
    pub(crate) rows: bool,
}

pub(super) struct World {
    pub(super) scans: Scans,
    pub(super) session: Vec<(String, Session)>,
    context: Context,
    descriptions: Descriptions,
    views: ViewBodies,
    settings: Snapshot,
    relations: Vec<Described>,
}

fn quiet() {
    QUIET.call_once(wrap);
}

fn wrap() {
    let wrapped = take_hook();
    set_hook(Box::new(move |info| {
        if std::thread::current().name() != Some(SHADOW_THREAD) {
            wrapped(info);
        }
    }));
}

fn guarded<T: Send>(work: impl FnOnce() -> T + Send) -> Result<Option<T>, Error> {
    on_thread(SHADOW_STACK, work)
}

fn on_thread<T: Send>(size: usize, work: impl FnOnce() -> T + Send) -> Result<Option<T>, Error> {
    quiet();
    scope(|scope| {
        Builder::new()
            .name(SHADOW_THREAD.to_string())
            .stack_size(size)
            .spawn_scoped(scope, || catch_unwind(AssertUnwindSafe(work)).ok())
            .map(|handle| handle.join().ok().flatten())
            .map_err(|error| {
                Error::internal(format!(
                    "the shadow's thread of {size} bytes could not be started: {error}"
                ))
            })
    })
}

pub(super) async fn shadow(seen: &Seen<'_>) -> String {
    let started = Instant::now();
    let mut head = Head {
        origin: seen.said.origin,
        kind: "-",
        outcome: "not yet plumbing".to_string(),
        stop: "plumbing",
        depth: None,
        old: seen.old,
        answered: seen.result.is_ok(),
        examine: None,
        bridge: None,
    };
    if seen.said.origin == StatementOrigin::Plumbing {
        return record::block(&head, &[], &[], started.elapsed());
    }
    let text = seen.said.original.unwrap_or(seen.sql);
    let (settings, parsed) = match parsed(seen, text) {
        Ok(read) => read,
        Err(unread) => {
            (head.outcome, head.stop) = (unread.outcome(), "settings");
            return record::block(&head, &[], &[], started.elapsed());
        }
    };
    let measured = match parsed {
        Ok(Some(Ok(measured))) => measured,
        Ok(Some(Err(error))) | Err(error) => {
            (head.outcome, head.stop) = classify(&error, "parse");
            head.examine = examine(&error, text);
            return record::block(&head, &[], &[], started.elapsed());
        }
        Ok(None) => {
            (head.outcome, head.stop) = ("not yet a panic".to_string(), "panic");
            head.examine = Some((PANIC.to_string(), text.to_string()));
            return record::block(&head, &[], &[], started.elapsed());
        }
    };
    head.kind = measured.statement.kind.tag();
    head.depth = Some(measured.depth);
    let world = gather(seen, &measured, settings).await;
    let bound = guarded(|| world.bind(&measured, text, seen.result, head.kind));
    let columns = match bound {
        Ok(Some(Ok((columns, Err(refusal))))) => {
            (head.outcome, head.stop) = classify(&refusal, "analyze");
            columns
        }
        Ok(Some(Ok((columns, Ok(bound))))) => {
            head.outcome = "bound".to_string();
            head.stop = "-";
            if let Some(bound) = bound {
                let sources = Sources {
                    scans: &world.scans,
                    session: &world.session,
                    temp_views: seen.temp_views,
                };
                let against = seen
                    .rows
                    .then(|| rows::again(head.kind, seen.result))
                    .flatten()
                    .map(|old| Against { old, text });
                head.bridge = Some(
                    match guarded(|| bridge::run(seen.ctx, &sources, &bound, against.as_ref())) {
                        Ok(Some(lines)) => lines,
                        Ok(None) => {
                            bridge::lines(&Outcome::Error("a panic in the bridge".to_string()), 0)
                        }
                        Err(error) => bridge::lines(&Outcome::Error(error.message()), 0),
                    },
                );
            }
            columns
        }
        Ok(Some(Err(error))) | Err(error) => {
            (head.outcome, head.stop) = classify(&error, "analyze");
            head.examine = examine(&error, text);
            Vec::new()
        }
        Ok(None) => {
            (head.outcome, head.stop) = ("not yet a panic".to_string(), "panic");
            head.examine = Some((PANIC.to_string(), text.to_string()));
            Vec::new()
        }
    };
    record::block(&head, &columns, &world.relations, started.elapsed())
}

pub(super) type Parsed = Result<Option<Result<Measured, Error>>, Error>;

pub(super) fn parsed(seen: &Seen<'_>, text: &str) -> Result<(Snapshot, Parsed), settings::Unread> {
    let settings = settings::of_session(seen.ctx)?;
    let options = settings::parse_options(&settings);
    let measured = guarded(|| parse_measured(text, &options));
    Ok((settings, measured))
}

fn classify(error: &Error, stage: &'static str) -> (String, &'static str) {
    match error.condition() {
        Condition::ReparkNotSupportedYet => {
            let construct = error.parameter("construct").unwrap_or("?");
            let construct = construct.split(", which").next().unwrap_or(construct);
            let construct: String = construct.chars().take(CONSTRUCT_WIDTH).collect();
            (format!("not yet {construct}"), stage)
        }
        Condition::InternalError if error.to_string().contains(NOT_DESCRIBED) => (
            "not yet a relation the shadow did not describe".to_string(),
            "describe",
        ),
        condition => (format!("refused {}", condition.name()), stage),
    }
}

fn examine(error: &Error, text: &str) -> Option<(String, String)> {
    let message = error.to_string();
    (matches!(error.condition(), Condition::InternalError) && !message.contains(NOT_DESCRIBED))
        .then(|| (message, text.to_string()))
}

fn travel_for(written: &Written, settings: &Snapshot, how: &mut Vec<String>) -> Option<TimeTravel> {
    let clause = written.time_travel.as_ref()?;
    if let Ok(travel) = travel_of(clause, &Spark, settings) {
        Some(travel)
    } else {
        how.push("not described: a time travel the analyzer does not read".to_string());
        None
    }
}

fn missing(result: &DfResult<DataFrame>) -> bool {
    result.as_ref().err().is_some_and(|error| {
        let text = error.to_string();
        text.contains("TABLE_OR_VIEW_NOT_FOUND") || text.contains("not found")
    })
}

struct Gathering<'a> {
    seen: &'a Seen<'a>,
    settings: Snapshot,
    scans: Scans,
    missing: bool,
    temporaries: Vec<Relation>,
    session: Vec<(String, Session)>,
    looked: Vec<String>,
    views: ViewBodies,
    described: Vec<(Request, Answer)>,
    requests: Vec<Request>,
    relations: Vec<Described>,
}

pub(super) async fn gather(seen: &Seen<'_>, measured: &Measured, settings: Snapshot) -> World {
    let defaults = {
        let state = seen.ctx.state_ref();
        let state = state.read();
        let options = state.config().options();
        (
            options.catalog.default_catalog.clone(),
            options.catalog.default_schema.clone(),
        )
    };
    let case_sensitive = settings.get(&CASE_SENSITIVE);
    let catalogs: Vec<String> = seen
        .catalogs
        .catalog_names()
        .into_iter()
        .filter(|name| name != "spark_catalog")
        .collect();
    let names: Vec<&str> = catalogs.iter().map(String::as_str).collect();
    let (catalog, namespace) = seen.catalogs.current_defaults();
    let space: Vec<&str> = namespace
        .split('.')
        .filter(|part| !part.is_empty())
        .collect();
    let context = Context::spark(&names)
        .using(&catalog, &space)
        .with_case_sensitive(case_sensitive);
    let mut gathering = Gathering {
        seen,
        settings,
        scans: Scans::of(defaults, seen.result),
        missing: missing(seen.result),
        temporaries: Vec::new(),
        session: Vec::new(),
        looked: Vec::new(),
        views: ViewBodies::new(),
        described: Vec::new(),
        requests: Vec::new(),
        relations: Vec::new(),
    };
    let written = parts_of(&refers(&measured.statement).relations);
    let mut pending = vec![(context.clone(), written, 0usize)];
    while let Some((inside, written, level)) = pending.pop() {
        for written in written {
            if let Some(next) = gathering.describe(&inside, &written, level).await {
                pending.push(next);
            }
        }
    }
    let mut descriptions = Descriptions::new(gathering.temporaries).unwrap_or_else(|_| {
        gathering.relations.push(Described {
            parts: Vec::new(),
            how: "not described: the temporaries fail the description check".to_string(),
        });
        Descriptions::default()
    });
    let adapter = Adapter {
        catalogs,
        described: gathering.described,
    };
    descriptions.load(&adapter, gathering.requests).await;
    World {
        scans: gathering.scans,
        session: gathering.session,
        context,
        descriptions,
        views: gathering.views,
        settings: gathering.settings,
        relations: gathering.relations,
    }
}

fn parts_of(written: &[Written]) -> Vec<Written> {
    let mut found: Vec<Written> = Vec::new();
    for listed in written {
        if !found
            .iter()
            .any(|known| known.parts == listed.parts && known.time_travel == listed.time_travel)
        {
            found.push(listed.clone());
        }
    }
    found
}

impl Gathering<'_> {
    async fn describe(
        &mut self,
        inside: &Context,
        written: &Written,
        level: usize,
    ) -> Option<(Context, Vec<Written>, usize)> {
        let parts = written.parts.as_slice();
        let mut next = None;
        let mut how = Vec::new();
        if let [name] = parts
            && !self.looked.contains(name)
        {
            self.looked.push(name.clone());
            match temporary(self.seen.ctx, self.seen.temp_views, name).await {
                Some(Temporary::Table(provider)) => {
                    let schema = provider.schema();
                    self.session.push((name.clone(), Session::of(provider)));
                    match types::schema(schema.fields().iter().map(AsRef::as_ref)) {
                        Ok(columns) => {
                            self.temporaries.push(Relation::Table(TableDescription::new(
                                RelationName::session(&[], name),
                                &format!("temporary-{name}"),
                                columns,
                            )));
                            how.push("temporary".to_string());
                        }
                        Err(reason) => how.push(format!("not described: {reason}")),
                    }
                }
                Some(Temporary::View {
                    text,
                    catalog,
                    namespace,
                    schema,
                }) => {
                    self.session
                        .push((name.clone(), Session::SqlView { inlined: true }));
                    let created: Vec<&str> = namespace.iter().map(String::as_str).collect();
                    match types::schema(schema.fields().iter().map(AsRef::as_ref)) {
                        Ok(columns) => {
                            let mut view = ViewDescription::new(
                                RelationName::session(&[], name),
                                ViewKind::Temporary,
                                &text,
                                (&catalog, &created),
                                columns,
                            );
                            next = self.body(inside, &mut view, level).await;
                            self.temporaries.push(Relation::View(view));
                            how.push("temporary view".to_string());
                        }
                        Err(reason) => how.push(format!("not described: {reason}")),
                    }
                }
                None => {}
            }
        }
        let travel = travel_for(written, &self.settings, &mut how);
        let reference = Reference {
            parts: parts.to_vec(),
            travel,
        };
        if (written.time_travel.is_none() || reference.travel.is_some())
            && let Ok(request) = relation_request(inside, &reference)
            && !self.requests.contains(&request)
        {
            let found = if let Some(travel) = &reference.travel {
                let snapshot = match travel {
                    TimeTravel::Version(version) => version.parse::<i64>().ok(),
                    TimeTravel::Timestamp(_) => None,
                };
                self.scans
                    .pinned(snapshot)
                    .map(|schema| Held { schema, data: true })
            } else {
                self.scans.find(parts)
            };
            let answer = match found {
                Ok(held) => table(&request, &held),
                Err(_) if self.missing => Ok(Answer::Missing),
                Err(reason) => Err(reason),
            };
            match answer {
                Ok(answer) => {
                    how.push(match &answer {
                        Answer::Missing => "missing".to_string(),
                        Answer::Found(_) | Answer::Exists => "described".to_string(),
                    });
                    self.described.push((request.clone(), answer));
                }
                Err(reason) if how.is_empty() => how.push(format!("not described: {reason}")),
                Err(_) => {}
            }
            self.requests.push(request);
        }
        if !how.is_empty() {
            self.relations.push(Described {
                parts: parts.to_vec(),
                how: how.join(", "),
            });
        }
        next
    }

    async fn body(
        &mut self,
        inside: &Context,
        view: &mut ViewDescription,
        level: usize,
    ) -> Option<(Context, Vec<Written>, usize)> {
        if level >= VIEW_LEVELS {
            return None;
        }
        let body = guarded(|| parse_query(&view.text, &ParseOptions::default()))
            .ok()??
            .ok()?;
        let written = parts_of(&refers_in(&body).relations);
        for listed in &written {
            if let [name] = listed.parts.as_slice()
                && temporary(self.seen.ctx, self.seen.temp_views, name)
                    .await
                    .is_some()
            {
                view.temporaries.push(listed.parts.clone());
            }
        }
        self.views.add(view.name.clone(), body);
        Some((inside.inside(view), written, level + 1))
    }
}

impl World {
    pub(super) fn bind(
        &self,
        measured: &Measured,
        text: &str,
        result: &DfResult<DataFrame>,
        kind: &str,
    ) -> Result<Binding, Error> {
        let functions = functions::declared().map_err(Error::internal)?;
        let inputs = Inputs {
            relations: &self.descriptions,
            context: &self.context,
            views: &self.views,
            functions,
            dialect: &Spark,
            settings: &self.settings,
            variables: &[],
            text: Some(text),
        };
        let bound = analyze_reached(&measured.statement, &inputs, measured.depth)?;
        let (Ok(frame), "Query") = (result, kind) else {
            return Ok((Vec::new(), Ok(None)));
        };
        let output = bound.output();
        let old = frame.schema().fields();
        let count = output.len().max(old.len());
        let columns: Vec<Column> = (0..count)
            .map(|at| {
                let new = output.get(at);
                let held = old.get(at);
                Column {
                    name: new.map_or_else(
                        || held.map_or_else(String::new, |field| field.name().clone()),
                        |shown| shown.name.to_string(),
                    ),
                    old: held.map(|field| {
                        let name = types::logical(field.data_type()).map_or_else(
                            || crate::spark_ddl_type_name(field.data_type()),
                            |data_type| data_type.catalog_string(),
                        );
                        (name, field.is_nullable())
                    }),
                    new: new.map(|shown| {
                        (
                            shown.column.data_type.catalog_string(),
                            shown.column.nullable,
                        )
                    }),
                    today: held.map(|field| field.name().clone()),
                }
            })
            .collect();
        let unlike = output
            .iter()
            .map(|shown| shown.name)
            .ne(old.iter().map(|field| field.name().as_str()))
            || columns.iter().any(|column| column.old != column.new);
        if unlike
            && (old
                .iter()
                .any(|field| types::holds_nanos(field.data_type()))
                || over_nanos(&bound))
        {
            let refusal = not_supported_yet(
                &Unsupported::Nanosecond(UNLIKE_TODAY),
                &measured.statement.origin,
                Some(text),
            );
            return Ok((columns, Err(refusal)));
        }
        Ok((columns, Ok(Some(bound))))
    }
}

#[cfg(test)]
mod tests;
