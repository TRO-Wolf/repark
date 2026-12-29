use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, SessionState};
use datafusion::prelude::{DataFrame, SessionConfig};
use futures::Stream;
use iceberg::table::Table;
use iceberg::view::View;
use iceberg::{Catalog, TableIdent};
use uuid::Uuid;

use super::{catalog_key, locked};

const PENDING_CAPACITY: usize = 256;

thread_local! {
    static STATEMENT: RefCell<Option<Arc<StatementTables>>> = const { RefCell::new(None) };
    static PINS: RefCell<Option<Arc<StatementPins>>> = const { RefCell::new(None) };
    static LOADING: Cell<Option<Loading>> = const { Cell::new(None) };
}

static PENDING: LazyLock<Mutex<VecDeque<String>>> = LazyLock::new(|| Mutex::new(VecDeque::new()));

type HandleKey = (usize, TableIdent);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableHandle {
    pub catalog: String,
    pub ident: TableIdent,
    pub metadata_location: String,
    pub snapshot_id: Option<i64>,
    pub table_uuid: Uuid,
    pub last_updated_ms: i64,
}

impl TableHandle {
    #[must_use]
    pub fn of(catalog: &str, table: &Table) -> Option<Self> {
        let metadata = table.metadata();
        Some(Self {
            catalog: catalog.to_string(),
            ident: table.identifier().clone(),
            metadata_location: table.metadata_location()?.to_string(),
            snapshot_id: metadata.current_snapshot_id(),
            table_uuid: metadata.uuid(),
            last_updated_ms: metadata.last_updated_ms(),
        })
    }

    #[must_use]
    pub fn names(&self, table: &Table) -> bool {
        let metadata = table.metadata();
        table.identifier() == &self.ident
            && table.metadata_location() == Some(self.metadata_location.as_str())
            && metadata.uuid() == self.table_uuid
            && metadata.last_updated_ms() == self.last_updated_ms
            && metadata.current_snapshot_id() == self.snapshot_id
    }
}

#[derive(Debug, Clone)]
pub enum Known {
    Present(Box<Table>),
    Absent,
}

#[derive(Debug, Default)]
pub struct StatementTables {
    handles: Mutex<HashMap<HandleKey, TableHandle>>,
    absent: Mutex<HashSet<HandleKey>>,
    spans_calls: AtomicBool,
}

impl StatementTables {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    #[must_use]
    pub fn spanning() -> Arc<Self> {
        let statement = Self::new();
        statement.spans_calls.store(true, Ordering::Release);
        statement
    }

    #[must_use]
    pub fn spans_calls(&self) -> bool {
        self.spans_calls.load(Ordering::Acquire)
    }

    fn handles(&self) -> MutexGuard<'_, HashMap<HandleKey, TableHandle>> {
        self.handles.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn absent(&self) -> MutexGuard<'_, HashSet<HandleKey>> {
        self.absent.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[must_use]
    pub fn handle(&self, catalog: usize, ident: &TableIdent) -> Option<TableHandle> {
        self.handles().get(&(catalog, ident.clone())).cloned()
    }

    #[must_use]
    pub fn knows_absent(&self, catalog: usize, ident: &TableIdent) -> bool {
        self.absent().contains(&(catalog, ident.clone()))
    }

    fn keep(&self, catalog: usize, handle: TableHandle) {
        self.absent().remove(&(catalog, handle.ident.clone()));
        self.handles()
            .insert((catalog, handle.ident.clone()), handle);
    }

    fn keep_absent(&self, catalog: usize, ident: &TableIdent) {
        self.handles().remove(&(catalog, ident.clone()));
        self.absent().insert((catalog, ident.clone()));
    }

    fn forget(&self, catalog: usize, ident: &TableIdent) {
        self.handles().remove(&(catalog, ident.clone()));
        self.absent().remove(&(catalog, ident.clone()));
    }

    #[must_use]
    pub fn handles_held(&self) -> Vec<TableHandle> {
        self.handles().values().cloned().collect()
    }
}

type HeldKey = (usize, TableIdent);
type Kept = (Weak<StatementTables>, Table, Option<u64>);
type TempViewPins = HashMap<usize, HashMap<String, Arc<dyn TableProvider>>>;

#[derive(Debug, Default)]
pub struct StatementLoads {
    held: Mutex<HashMap<HeldKey, Kept>>,
}

impl StatementLoads {
    fn held(&self) -> MutexGuard<'_, HashMap<HeldKey, Kept>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[must_use]
    pub fn known(&self, catalog: usize, ident: &TableIdent) -> Option<Known> {
        if iceberg::wants_fresh_table() {
            return None;
        }
        let statement = current_statement()?;
        if statement.knows_absent(catalog, ident) {
            return Some(Known::Absent);
        }
        let (table, loaded_at) = self.named(&statement, catalog, ident)?;
        answered_from(loaded_at);
        Some(Known::Present(Box::new(table)))
    }

    fn named(
        &self,
        statement: &Arc<StatementTables>,
        catalog: usize,
        ident: &TableIdent,
    ) -> Option<(Table, Option<u64>)> {
        let handle = statement.handle(catalog, ident)?;
        let held = self.held();
        let (holder, table, loaded_at) = held.get(&(address(statement), ident.clone()))?;
        let owned = holder
            .upgrade()
            .is_some_and(|holder| Arc::ptr_eq(&holder, statement));
        (owned && handle.names(table)).then(|| (table.clone(), *loaded_at))
    }

    pub fn keep(&self, catalog: usize, name: &str, table: &Table) {
        let Some(statement) = current_statement() else {
            return;
        };
        let key = (address(&statement), table.identifier().clone());
        let mut held = self.held();
        held.retain(|_, (owner, _, _)| owner.strong_count() > 0);
        if let Some(handle) = TableHandle::of(name, table) {
            statement.keep(catalog, handle);
            held.insert(
                key,
                (Arc::downgrade(&statement), table.clone(), loading_epoch()),
            );
        } else {
            statement.forget(catalog, table.identifier());
            held.remove(&key);
        }
    }

    pub fn keep_absent(&self, catalog: usize, ident: &TableIdent) {
        if let Some(statement) = current_statement() {
            statement.keep_absent(catalog, ident);
            self.held().remove(&(address(&statement), ident.clone()));
        }
    }

    #[must_use]
    pub fn spans_calls(&self) -> bool {
        current_statement().is_some_and(|statement| statement.spans_calls())
    }

    pub fn forget(&self, catalog: usize, ident: &TableIdent) {
        if let Some(statement) = current_statement() {
            statement.forget(catalog, ident);
        }
        self.held().retain(|(_, held), _| held != ident);
    }

    #[must_use]
    pub fn tables_held(&self) -> usize {
        self.held()
            .values()
            .filter(|(owner, _, _)| owner.strong_count() > 0)
            .count()
    }
}

#[derive(Debug, Default)]
pub struct StatementPins {
    written: Mutex<HashSet<HeldKey>>,
    roads: Mutex<HashMap<HeldKey, Table>>,
    tables: Mutex<HashMap<HeldKey, Table>>,
    views: Mutex<HashMap<HeldKey, View>>,
    temp_views: Mutex<TempViewPins>,
}

impl StatementPins {
    fn writes(&self, key: &HeldKey) -> bool {
        locked(&self.written).contains(key)
    }

    fn write(&self, key: HeldKey) {
        locked(&self.roads).remove(&key);
        locked(&self.tables).remove(&key);
        locked(&self.views).remove(&key);
        locked(&self.written).insert(key);
    }
}

fn entered_pins() -> Option<Arc<StatementPins>> {
    PINS.with(|current| current.borrow().clone())
}

fn open_pins() -> Option<Arc<StatementPins>> {
    if iceberg::wants_fresh_table() {
        return None;
    }
    entered_pins()
}

#[must_use]
pub fn pinned_table(catalog: usize, ident: &TableIdent) -> Option<Table> {
    let pins = open_pins()?;
    let key = (catalog, ident.clone());
    if pins.writes(&key) {
        return locked(&pins.roads).get(&key).cloned();
    }
    locked(&pins.tables).get(&key).cloned()
}

#[must_use]
pub fn pin_table(catalog: usize, ident: &TableIdent, table: Table) -> Table {
    let Some(pins) = open_pins() else {
        return table;
    };
    let key = (catalog, ident.clone());
    if pins.writes(&key) {
        return table;
    }
    locked(&pins.tables).entry(key).or_insert(table).clone()
}

#[must_use]
pub fn pinned_view(catalog: usize, ident: &TableIdent) -> Option<View> {
    let pins = open_pins()?;
    let key = (catalog, ident.clone());
    if pins.writes(&key) {
        return None;
    }
    locked(&pins.views).get(&key).cloned()
}

#[must_use]
pub fn pin_view(catalog: usize, ident: &TableIdent, view: View) -> View {
    let Some(pins) = open_pins() else {
        return view;
    };
    let key = (catalog, ident.clone());
    if pins.writes(&key) {
        return view;
    }
    locked(&pins.views).entry(key).or_insert(view).clone()
}

pub fn pin_road(catalog: &Arc<dyn Catalog>, ident: &TableIdent, table: &Table) {
    let Some(pins) = entered_pins() else {
        return;
    };
    let key = (catalog_key(catalog), ident.clone());
    if pins.writes(&key) {
        locked(&pins.roads).insert(key, table.clone());
    }
}

pub(crate) async fn load_written(
    catalog: &Arc<dyn Catalog>,
    ident: &TableIdent,
) -> iceberg::Result<Table> {
    let table = catalog.load_table(ident).await?;
    pin_road(catalog, ident, &table);
    Ok(table)
}

#[must_use]
pub fn pinned_temp_view(registry: usize, name: &str) -> Option<Arc<dyn TableProvider>> {
    let pins = entered_pins()?;
    let views = locked(&pins.temp_views);
    views.get(&registry)?.get(name).cloned()
}

#[must_use]
pub fn pin_temp_view(
    registry: usize,
    name: &str,
    provider: Arc<dyn TableProvider>,
) -> Arc<dyn TableProvider> {
    let Some(pins) = entered_pins() else {
        return provider;
    };
    let mut views = locked(&pins.temp_views);
    Arc::clone(
        views
            .entry(registry)
            .or_default()
            .entry(name.to_string())
            .or_insert(provider),
    )
}

fn address(statement: &Arc<StatementTables>) -> usize {
    Arc::as_ptr(statement).addr()
}

#[derive(Debug, Clone, Copy)]
struct Loading {
    epoch: u64,
    answered: Answered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answered {
    Loaded,
    Kept(Option<u64>),
}

fn loading_epoch() -> Option<u64> {
    LOADING.with(|loading| loading.get().map(|loading| loading.epoch))
}

fn answered_from(loaded_at: Option<u64>) {
    LOADING.with(|loading| {
        if let Some(current) = loading.get() {
            loading.set(Some(Loading {
                answered: Answered::Kept(loaded_at),
                ..current
            }));
        }
    });
}

pub(super) struct AtEpoch<F> {
    inner: F,
    loading: Loading,
}

pub(super) fn at_epoch<F: Future + Unpin>(epoch: u64, inner: F) -> AtEpoch<F> {
    AtEpoch {
        inner,
        loading: Loading {
            epoch,
            answered: Answered::Loaded,
        },
    }
}

impl<F: Future + Unpin> Future for AtEpoch<F> {
    type Output = (F::Output, Answered);

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let previous = LOADING.with(|loading| loading.replace(Some(self.loading)));
        let polled = Pin::new(&mut self.inner).poll(context);
        if let Some(loading) = LOADING.with(|loading| loading.replace(previous)) {
            self.loading = loading;
        }
        polled.map(|output| (output, self.loading.answered))
    }
}

pub fn notice(text: String) {
    tracing::warn!("{text}");
    let mut pending = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
    if pending.contains(&text) {
        return;
    }
    if pending.len() >= PENDING_CAPACITY {
        pending.pop_front();
    }
    pending.push_back(text);
}

#[must_use]
pub fn take_notices() -> Vec<String> {
    let mut pending = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
    pending.drain(..).collect()
}

#[must_use]
pub fn current_statement() -> Option<Arc<StatementTables>> {
    STATEMENT.with(|current| current.borrow().clone())
}

#[must_use]
pub fn statement_of(config: &SessionConfig) -> Option<Arc<StatementTables>> {
    config.get_extension::<StatementTables>()
}

#[must_use]
pub fn with_statement(frame: DataFrame, statement: Arc<StatementTables>) -> DataFrame {
    let (mut state, plan) = frame.into_parts();
    state.config_mut().set_extension(statement);
    DataFrame::new(state, plan)
}

#[must_use]
pub fn statement_of_frame(frame: &DataFrame) -> Option<Arc<StatementTables>> {
    statement_of(frame.task_ctx().session_config())
}

#[must_use]
pub fn statement_of_state(state: &SessionState) -> Option<Arc<StatementTables>> {
    statement_of(state.config())
}

pub struct StatementGuard {
    previous: Option<Arc<StatementTables>>,
    entered: Arc<StatementTables>,
}

impl StatementGuard {
    #[must_use]
    pub fn statement(&self) -> &Arc<StatementTables> {
        &self.entered
    }
}

impl Drop for StatementGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        STATEMENT.with(|current| *current.borrow_mut() = previous);
    }
}

#[must_use]
pub fn enter_statement(statement: Arc<StatementTables>) -> StatementGuard {
    let entered = Arc::clone(&statement);
    let previous = STATEMENT.with(|current| current.borrow_mut().replace(statement));
    StatementGuard { previous, entered }
}

#[must_use]
pub fn enter_statement_unless_open() -> Option<StatementGuard> {
    if current_statement().is_some() {
        return None;
    }
    Some(enter_statement(StatementTables::new()))
}

#[must_use]
pub fn enter_spanning_statement() -> Option<StatementGuard> {
    if current_statement().is_some() {
        return None;
    }
    Some(enter_statement(StatementTables::spanning()))
}

pub struct InStatement<F> {
    inner: Pin<Box<F>>,
    statement: Arc<StatementTables>,
}

#[must_use]
pub fn in_statement<F: Future>(statement: Arc<StatementTables>, inner: F) -> InStatement<F> {
    InStatement {
        inner: Box::pin(inner),
        statement,
    }
}

impl<F: Future> Future for InStatement<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let _entered = enter_statement(Arc::clone(&self.statement));
        self.inner.as_mut().poll(context)
    }
}

struct StatementStream {
    inner: SendableRecordBatchStream,
    statement: Arc<StatementTables>,
}

impl Stream for StatementStream {
    type Item = DataFusionResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let _entered = enter_statement(Arc::clone(&self.statement));
        self.inner.as_mut().poll_next(context)
    }
}

impl RecordBatchStream for StatementStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

#[must_use]
pub fn stream_in_statement(
    statement: Arc<StatementTables>,
    inner: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    Box::pin(StatementStream { inner, statement })
}

pub struct PinnedStatement<F> {
    inner: Pin<Box<F>>,
    pins: Arc<StatementPins>,
}

#[must_use]
pub fn pinned_statement<F: Future>(
    written: Option<(&Arc<dyn Catalog>, &TableIdent)>,
    inner: F,
) -> PinnedStatement<F> {
    let pins = entered_pins().unwrap_or_default();
    if let Some((catalog, ident)) = written {
        pins.write((catalog_key(catalog), ident.clone()));
    }
    PinnedStatement {
        inner: Box::pin(inner),
        pins,
    }
}

struct EnteredPins(Option<Arc<StatementPins>>);

impl Drop for EnteredPins {
    fn drop(&mut self) {
        let previous = self.0.take();
        PINS.with(|current| *current.borrow_mut() = previous);
    }
}

impl<F: Future> Future for PinnedStatement<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let pins = Arc::clone(&self.pins);
        let _entered = EnteredPins(PINS.with(|current| current.borrow_mut().replace(pins)));
        self.inner.as_mut().poll(context)
    }
}
