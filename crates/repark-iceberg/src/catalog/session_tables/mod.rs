use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::Result as DataFusionResult;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::table::Table;
use iceberg::view::{View, ViewCommit};
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent, ViewCreation,
};
use iceberg_datafusion::IcebergTableProvider;

use super::{EncryptionGuardCatalog, GuardedCatalog, LiveCatalogProvider};

mod conform;
pub mod statement;

pub use conform::conformed;
pub(crate) use statement::load_written;
use statement::{Answered, at_epoch};
pub use statement::{
    InStatement, Known, PinnedStatement, StatementGuard, StatementLoads, StatementPins,
    StatementTables, TableHandle, current_statement, enter_spanning_statement, enter_statement,
    enter_statement_unless_open, in_statement, notice, pin_road, pin_table, pin_temp_view,
    pin_view, pinned_statement, pinned_table, pinned_temp_view, pinned_view, statement_of,
    statement_of_frame, statement_of_state, stream_in_statement, take_notices, with_statement,
};

type TableKey = (String, TableIdent);
type Slot = Arc<Mutex<Option<Resolved>>>;
type BoxedResolve<'a> =
    Pin<Box<dyn Future<Output = DataFusionResult<Option<Arc<dyn TableProvider>>>> + Send + 'a>>;
type BoxedLoad<'a> = Pin<Box<dyn Future<Output = Result<Table>> + Send + 'a>>;
type OverGuards = Vec<(Weak<SessionTablesCatalog>, usize)>;

const SWEEP_FLOOR: usize = 64;

thread_local! {
    static RESOLVING: RefCell<Option<Slot>> = const { RefCell::new(None) };
    static REFRESHING: Cell<bool> = const { Cell::new(false) };
}

static OVER_GUARDS: LazyLock<Mutex<OverGuards>> = LazyLock::new(|| Mutex::new(Vec::new()));

static BINDINGS: LazyLock<Mutex<Bindings>> = LazyLock::new(|| {
    Mutex::new(Bindings {
        by_provider: HashMap::new(),
        sweep_at: SWEEP_FLOOR,
    })
});

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[must_use]
pub fn catalog_key(handle: &Arc<dyn Catalog>) -> usize {
    let address = Arc::as_ptr(handle).cast::<()>().addr();
    locked(&OVER_GUARDS)
        .iter()
        .find(|(held, _)| held.strong_count() > 0 && held.as_ptr().addr() == address)
        .map_or(address, |(_, guard)| *guard)
}

#[must_use]
pub fn same_state(seen: &Table, table: &Table) -> bool {
    seen.metadata_location().is_some()
        && seen.metadata_location() == table.metadata_location()
        && seen.metadata().uuid() == table.metadata().uuid()
        && seen.metadata().last_updated_ms() == table.metadata().last_updated_ms()
}

fn supersedes(newer: &Table, table: &Table) -> bool {
    let updated = table.metadata().last_updated_ms();
    newer.metadata().uuid() == table.metadata().uuid()
        && table.metadata_location().is_some_and(|location| {
            newer.metadata_location() != Some(location)
                && newer.metadata().metadata_log().iter().any(|earlier| {
                    earlier.metadata_file == location && earlier.timestamp_ms == updated
                })
        })
}

#[must_use]
pub fn same_data(seen: &Table, current: &Table) -> bool {
    let (seen, current) = (seen.metadata(), current.metadata());
    seen.uuid() == current.uuid()
        && seen.current_snapshot_id() == current.current_snapshot_id()
        && seen.history().last() == current.history().last()
}

#[derive(Debug, Clone)]
pub struct HeldTable(Table);

impl HeldTable {
    #[must_use]
    pub fn table(&self) -> &Table {
        &self.0
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum TableState {
    Live(HeldTable),
    Dropped,
}

impl TableState {
    fn same_as(&self, table: &Table) -> bool {
        match self {
            Self::Live(seen) => same_state(seen.table(), table),
            Self::Dropped => false,
        }
    }

    fn supersedes(&self, table: &Table) -> bool {
        match self {
            Self::Live(seen) => supersedes(seen.table(), table),
            Self::Dropped => false,
        }
    }

    fn same_data_as(&self, state: &TableState) -> bool {
        match (self, state) {
            (Self::Live(seen), Self::Live(table)) => same_data(seen.table(), table.table()),
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalEpoch {
    pub changed: u64,
    pub data: u64,
    pub refreshed: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Ticks {
    pub epoch: u64,
    pub local: LocalEpoch,
}

#[derive(Debug, Clone)]
struct Entry {
    epoch: u64,
    state_epoch: u64,
    local: LocalEpoch,
    state: TableState,
}

#[derive(Debug, Default)]
pub struct SessionTables {
    seen: Mutex<HashMap<TableKey, Entry>>,
    clock: AtomicU64,
}

impl SessionTables {
    #[must_use]
    pub fn epoch(&self, catalog: &str, ident: &TableIdent) -> u64 {
        locked(&self.seen)
            .get(&(catalog.to_string(), ident.clone()))
            .map_or(0, |entry| entry.epoch)
    }

    fn state_epoch(&self, catalog: &str, ident: &TableIdent) -> u64 {
        locked(&self.seen)
            .get(&(catalog.to_string(), ident.clone()))
            .map_or(0, |entry| entry.state_epoch)
    }

    #[must_use]
    pub fn local_epoch(&self, catalog: &str, ident: &TableIdent) -> LocalEpoch {
        self.ticks(catalog, ident).local
    }

    #[must_use]
    pub fn ticks(&self, catalog: &str, ident: &TableIdent) -> Ticks {
        locked(&self.seen)
            .get(&(catalog.to_string(), ident.clone()))
            .map(|entry| Ticks {
                epoch: entry.epoch,
                local: entry.local,
            })
            .unwrap_or_default()
    }

    #[must_use]
    pub fn current(&self, catalog: &str, ident: &TableIdent) -> Option<TableState> {
        locked(&self.seen)
            .get(&(catalog.to_string(), ident.clone()))
            .map(|entry| entry.state.clone())
    }

    #[must_use]
    pub fn tracked(&self) -> usize {
        locked(&self.seen).len()
    }

    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn observe(
        &self,
        catalog: &str,
        ident: &TableIdent,
        table: &HeldTable,
        before: u64,
        refresh: bool,
    ) {
        let key = (catalog.to_string(), ident.clone());
        let mut seen = locked(&self.seen);
        let carried = match seen.get_mut(&key) {
            Some(entry) if entry.epoch != before => {
                if refresh {
                    let tick = self.tick();
                    entry.local = LocalEpoch {
                        changed: tick,
                        data: tick,
                        refreshed: tick,
                    };
                }
                return;
            }
            Some(entry) if !refresh && entry.state.same_as(table.table()) => return,
            Some(entry) if !refresh => Some(entry.local),
            _ => None,
        };
        let epoch = self.tick();
        let local = carried.unwrap_or(LocalEpoch {
            changed: epoch,
            data: epoch,
            refreshed: if refresh { epoch } else { 0 },
        });
        let state_epoch = seen
            .get(&key)
            .filter(|entry| entry.state.same_as(table.table()))
            .map_or(epoch, |entry| entry.state_epoch);
        seen.insert(
            key,
            Entry {
                epoch,
                state_epoch,
                local,
                state: TableState::Live(table.clone()),
            },
        );
    }

    fn record(&self, catalog: &str, ident: &TableIdent, state: TableState, since: Option<u64>) {
        let epoch = self.tick();
        let key = (catalog.to_string(), ident.clone());
        let mut seen = locked(&self.seen);
        let local = seen.get(&key).map_or(
            LocalEpoch {
                changed: epoch,
                data: epoch,
                refreshed: 0,
            },
            |entry| LocalEpoch {
                changed: epoch,
                data: if entry.state.same_data_as(&state) {
                    entry.local.data
                } else {
                    epoch
                },
                refreshed: entry.local.refreshed,
            },
        );
        let (state, state_epoch) = match (seen.get(&key), state) {
            (Some(entry), TableState::Live(table))
                if since.is_some_and(|since| entry.state_epoch != since)
                    && entry.state.supersedes(table.table()) =>
            {
                (entry.state.clone(), entry.state_epoch)
            }
            (Some(entry), TableState::Live(table)) if entry.state.same_as(table.table()) => {
                (TableState::Live(table), entry.state_epoch)
            }
            (_, state) => (state, epoch),
        };
        seen.insert(
            key,
            Entry {
                epoch,
                state_epoch,
                local,
                state,
            },
        );
    }

    fn forget(&self, catalog: &str, ident: &TableIdent) {
        locked(&self.seen).remove(&(catalog.to_string(), ident.clone()));
    }
}

#[must_use]
pub fn table_epoch(config: &SessionConfig, catalog: &str, ident: &TableIdent) -> Option<u64> {
    config
        .get_extension::<SessionTables>()
        .map(|tables| tables.epoch(catalog, ident))
}

#[must_use]
pub fn with_session_tables(config: SessionConfig) -> SessionConfig {
    config.with_extension(Arc::new(SessionTables::default()))
}

#[allow(clippy::missing_errors_doc)]
pub async fn session_catalog_provider(
    context: &SessionContext,
    name: &str,
    catalog: Arc<dyn Catalog>,
) -> DataFusionResult<(Arc<dyn Catalog>, Arc<dyn CatalogProvider>)> {
    let session = session_catalog(context, name, Arc::clone(&catalog));
    let provider =
        super::ReparkCatalogProvider::try_new_over(Arc::clone(&session), name.to_string(), catalog)
            .await?;
    Ok((session, Arc::new(provider)))
}

#[must_use]
pub fn live_session_catalog_provider(
    context: &SessionContext,
    name: &str,
    catalog: Arc<dyn Catalog>,
) -> (Arc<dyn Catalog>, Arc<dyn CatalogProvider>) {
    let catalog = session_catalog(context, name, catalog);
    let provider = Arc::new(LiveCatalogProvider::new(Arc::clone(&catalog)));
    (catalog, provider)
}

fn session_catalog(
    context: &SessionContext,
    name: &str,
    catalog: Arc<dyn Catalog>,
) -> Arc<dyn Catalog> {
    let tables = context
        .state_ref()
        .read()
        .config()
        .get_extension::<SessionTables>();
    match (tables, EncryptionGuardCatalog::guarded(&catalog)) {
        (Some(tables), Some(guarded)) => SessionTablesCatalog::over(guarded, name, tables),
        _ => catalog,
    }
}

#[derive(Debug, Clone)]
struct Resolved {
    tables: Weak<SessionTables>,
    guard: usize,
    catalog: String,
    ident: TableIdent,
    table: HeldTable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindMode {
    Query,
    View,
    Command,
}

#[derive(Debug, Clone)]
pub struct Binding {
    resolved: Resolved,
    mode: BindMode,
}

impl Binding {
    #[must_use]
    pub fn table(&self) -> &Table {
        self.resolved.table.table()
    }

    #[must_use]
    pub fn mode(&self) -> BindMode {
        self.mode
    }

    #[must_use]
    pub fn ident(&self) -> &TableIdent {
        &self.resolved.ident
    }

    #[must_use]
    pub fn catalog(&self) -> &str {
        &self.resolved.catalog
    }

    #[must_use]
    pub fn current(&self) -> Option<TableState> {
        self.resolved
            .tables
            .upgrade()?
            .current(&self.resolved.catalog, &self.resolved.ident)
    }

    #[must_use]
    pub fn current_in_statement(&self) -> Option<TableState> {
        let guard = self.resolved.guard;
        if let Some(pinned) = pinned_table(guard, &self.resolved.ident) {
            return Some(TableState::Live(HeldTable(pinned)));
        }
        match self.current()? {
            TableState::Live(current) => Some(TableState::Live(HeldTable(pin_table(
                guard,
                &self.resolved.ident,
                current.0,
            )))),
            TableState::Dropped => Some(TableState::Dropped),
        }
    }

    #[must_use]
    pub fn memo_key(&self) -> String {
        format!(
            "{:p}/{}/{}",
            self.resolved.tables.as_ptr(),
            self.resolved.catalog,
            self.resolved.ident
        )
    }
}

struct Bindings {
    by_provider: HashMap<usize, (Weak<dyn TableProvider>, Binding)>,
    sweep_at: usize,
}

fn is_iceberg(provider: &Arc<dyn TableProvider>) -> bool {
    let any: &dyn Any = provider.as_ref();
    any.is::<IcebergTableProvider>()
}

fn provider_key(provider: &Arc<dyn TableProvider>) -> usize {
    Arc::as_ptr(provider).cast::<()>() as usize
}

fn note(provider: &Arc<dyn TableProvider>, binding: Binding) {
    let mut bindings = locked(&BINDINGS);
    if bindings.by_provider.len() >= bindings.sweep_at {
        bindings
            .by_provider
            .retain(|_, (held, _)| held.strong_count() > 0);
        bindings.sweep_at = (bindings.by_provider.len() * 2).max(SWEEP_FLOOR);
    }
    bindings
        .by_provider
        .insert(provider_key(provider), (Arc::downgrade(provider), binding));
}

#[must_use]
pub fn binding(provider: &Arc<dyn TableProvider>) -> Option<Binding> {
    let bindings = locked(&BINDINGS);
    let (held, binding) = bindings.by_provider.get(&provider_key(provider))?;
    let alive = held.upgrade()?;
    Arc::ptr_eq(&alive, provider).then(|| binding.clone())
}

#[must_use]
pub fn rebound_clone(
    provider: &Arc<dyn TableProvider>,
    mode: BindMode,
) -> Option<Arc<dyn TableProvider>> {
    let found = binding(provider)?;
    let any: &dyn Any = provider.as_ref();
    let iceberg = any.downcast_ref::<IcebergTableProvider>()?;
    let clone: Arc<dyn TableProvider> = Arc::new(iceberg.clone());
    let mode = if found.mode == BindMode::View {
        BindMode::View
    } else {
        mode
    };
    note(
        &clone,
        Binding {
            resolved: found.resolved,
            mode,
        },
    );
    Some(clone)
}

#[must_use]
pub fn referenced_clone(provider: &Arc<dyn TableProvider>) -> Option<Arc<dyn TableProvider>> {
    let found = binding(provider).filter(|found| found.mode == BindMode::View)?;
    let Some(TableState::Live(current)) = found.current_in_statement() else {
        return None;
    };
    let clone: Arc<dyn TableProvider> = if same_state(found.table(), current.table()) {
        let any: &dyn Any = provider.as_ref();
        Arc::new(any.downcast_ref::<IcebergTableProvider>()?.clone())
    } else {
        Arc::new(rebound_provider(&current).ok()?)
    };
    if clone.schema() != provider.schema() {
        return None;
    }
    note(
        &clone,
        Binding {
            resolved: Resolved {
                table: current,
                ..found.resolved
            },
            mode: BindMode::Query,
        },
    );
    Some(clone)
}

#[allow(clippy::missing_errors_doc)]
pub fn rebound_provider(table: &HeldTable) -> Result<IcebergTableProvider> {
    let ident = table.table().identifier().clone();
    let shim: Arc<dyn Catalog> = Arc::new(OneTableCatalog {
        table: table.clone(),
    });
    let built = IcebergTableProvider::try_new(shim, ident.namespace().clone(), ident.name());
    let mut built = pin!(built);
    match built.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(provider) => provider.map(|provider| provider.with_uuid_as_string(true)),
        Poll::Pending => Err(Error::new(
            ErrorKind::Unexpected,
            "a held Iceberg scan's table could not be bound without a catalog call",
        )),
    }
}

#[allow(clippy::missing_errors_doc)]
pub async fn refresh_load(catalog: &Arc<dyn Catalog>, ident: &TableIdent) -> Result<Table> {
    Refreshing {
        inner: Box::pin(iceberg::fresh_load(catalog.load_table(ident))),
    }
    .await
}

struct Refreshing<'a> {
    inner: BoxedLoad<'a>,
}

impl Future for Refreshing<'_> {
    type Output = Result<Table>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let previous = REFRESHING.with(|flag| flag.replace(true));
        let polled = self.inner.as_mut().poll(context);
        REFRESHING.with(|flag| flag.set(previous));
        polled
    }
}

struct Capturing<'a> {
    inner: BoxedResolve<'a>,
    slot: Slot,
}

impl Future for Capturing<'_> {
    type Output = DataFusionResult<Option<Arc<dyn TableProvider>>>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let slot = Arc::clone(&self.slot);
        let previous = RESOLVING.with(|current| current.replace(Some(slot)));
        let polled = self.inner.as_mut().poll(context);
        RESOLVING.with(|current| current.replace(previous));
        polled
    }
}

#[must_use]
pub fn capturing_schema(inner: Arc<dyn SchemaProvider>) -> Arc<dyn SchemaProvider> {
    Arc::new(CapturingSchema { inner })
}

#[derive(Debug)]
struct CapturingSchema {
    inner: Arc<dyn SchemaProvider>,
}

#[async_trait]
impl SchemaProvider for CapturingSchema {
    fn owner_name(&self) -> Option<&str> {
        self.inner.owner_name()
    }

    fn table_names(&self) -> Vec<String> {
        self.inner.table_names()
    }

    async fn table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        let slot: Slot = Arc::default();
        let found = Capturing {
            inner: self.inner.table(name),
            slot: Arc::clone(&slot),
        }
        .await?;
        if let Some(provider) = &found
            && is_iceberg(provider)
            && let Some(resolved) = locked(&slot).take()
        {
            note(
                provider,
                Binding {
                    resolved,
                    mode: BindMode::Query,
                },
            );
        }
        Ok(found)
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        self.inner.register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        self.inner.deregister_table(name)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.inner.table_exist(name)
    }
}

#[derive(Debug)]
struct OneTableCatalog {
    table: HeldTable,
}

fn outside_one_table() -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        "a held Iceberg scan reads only its decided table",
    )
}

#[async_trait]
impl Catalog for OneTableCatalog {
    async fn list_namespaces(&self, _: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        Err(outside_one_table())
    }

    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> Result<Namespace> {
        Err(outside_one_table())
    }

    async fn get_namespace(&self, _: &NamespaceIdent) -> Result<Namespace> {
        Err(outside_one_table())
    }

    async fn namespace_exists(&self, _: &NamespaceIdent) -> Result<bool> {
        Err(outside_one_table())
    }

    async fn update_namespace(&self, _: &NamespaceIdent, _: HashMap<String, String>) -> Result<()> {
        Err(outside_one_table())
    }

    async fn drop_namespace(&self, _: &NamespaceIdent) -> Result<()> {
        Err(outside_one_table())
    }

    async fn list_tables(&self, _: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        Err(outside_one_table())
    }

    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> Result<Table> {
        Err(outside_one_table())
    }

    async fn load_table(&self, ident: &TableIdent) -> Result<Table> {
        if ident == self.table.table().identifier() {
            Ok(self.table.table().clone())
        } else {
            Err(outside_one_table())
        }
    }

    async fn drop_table(&self, _: &TableIdent) -> Result<()> {
        Err(outside_one_table())
    }

    async fn table_exists(&self, ident: &TableIdent) -> Result<bool> {
        Ok(ident == self.table.table().identifier())
    }

    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
        Err(outside_one_table())
    }

    async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
        Err(outside_one_table())
    }

    async fn update_table(&self, _: TableCommit) -> Result<Table> {
        Err(outside_one_table())
    }
}

struct SessionTablesCatalog {
    guarded: GuardedCatalog,
    name: String,
    tables: Arc<SessionTables>,
}

impl fmt::Debug for SessionTablesCatalog {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner().fmt(formatter)
    }
}

impl SessionTablesCatalog {
    fn over(guarded: GuardedCatalog, name: &str, tables: Arc<SessionTables>) -> Arc<dyn Catalog> {
        let catalog = Arc::new(Self {
            guarded,
            name: name.to_string(),
            tables,
        });
        let mut over = locked(&OVER_GUARDS);
        over.retain(|(held, _)| held.strong_count() > 0);
        over.push((Arc::downgrade(&catalog), catalog.guard()));
        catalog
    }

    fn inner(&self) -> &dyn Catalog {
        self.guarded.handle().as_ref()
    }

    fn guard(&self) -> usize {
        Arc::as_ptr(self.guarded.handle()).cast::<()>().addr()
    }

    fn recorded(&self, table: Table, since: u64) -> Table {
        self.tables.record(
            &self.name,
            table.identifier(),
            TableState::Live(HeldTable(table.clone())),
            Some(since),
        );
        table
    }
}

#[async_trait]
impl Catalog for SessionTablesCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.inner().list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.inner().create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.inner().get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.inner().namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.inner().update_namespace(namespace, properties).await
    }

    async fn update_namespace_properties(
        &self,
        namespace: &NamespaceIdent,
        removals: HashSet<String>,
        updates: HashMap<String, String>,
    ) -> Result<()> {
        self.inner()
            .update_namespace_properties(namespace, removals, updates)
            .await
    }

    async fn set_namespace_properties(
        &self,
        namespace: &NamespaceIdent,
        updates: HashMap<String, String>,
    ) -> Result<()> {
        self.inner()
            .set_namespace_properties(namespace, updates)
            .await
    }

    async fn remove_namespace_properties(
        &self,
        namespace: &NamespaceIdent,
        removals: HashSet<String>,
    ) -> Result<()> {
        self.inner()
            .remove_namespace_properties(namespace, removals)
            .await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.inner().drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner().list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        let since = self.tables.state_epoch(
            &self.name,
            &TableIdent::new(namespace.clone(), creation.name.clone()),
        );
        let table = self.inner().create_table(namespace, creation).await?;
        Ok(self.recorded(table, since))
    }

    async fn load_table(&self, ident: &TableIdent) -> Result<Table> {
        let held = if let Some(pinned) = pinned_table(self.guard(), ident) {
            HeldTable(pinned)
        } else {
            let refresh = REFRESHING.with(Cell::get);
            let before = self.tables.epoch(&self.name, ident);
            let (answer, answered) = at_epoch(before, self.inner().load_table(ident)).await;
            let held = HeldTable(answer?);
            let since = match answered {
                Answered::Loaded => Some(before),
                Answered::Kept(loaded_at) => loaded_at,
            };
            if let Some(since) = since {
                self.tables
                    .observe(&self.name, ident, &held, since, refresh);
            }
            held
        };
        RESOLVING.with(|current| {
            if let Some(slot) = current.borrow().as_ref() {
                let mut slot = locked(slot);
                if slot.is_none() {
                    *slot = Some(Resolved {
                        tables: Arc::downgrade(&self.tables),
                        guard: self.guard(),
                        catalog: self.name.clone(),
                        ident: ident.clone(),
                        table: held.clone(),
                    });
                }
            }
        });
        Ok(held.0)
    }

    async fn drop_table(&self, ident: &TableIdent) -> Result<()> {
        let outcome = self.inner().drop_table(ident).await;
        let gone = match &outcome {
            Ok(()) => true,
            Err(error) => {
                error.kind() == ErrorKind::TableNotFound
                    && self.tables.current(&self.name, ident).is_some()
            }
        };
        if gone {
            self.tables
                .record(&self.name, ident, TableState::Dropped, None);
        }
        outcome
    }

    async fn table_exists(&self, ident: &TableIdent) -> Result<bool> {
        let before = self.tables.epoch(&self.name, ident);
        at_epoch(before, self.inner().table_exists(ident)).await.0
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.inner().rename_table(src, dest).await?;
        self.tables
            .record(&self.name, src, TableState::Dropped, None);
        self.tables.forget(&self.name, dest);
        Ok(())
    }

    async fn register_table(&self, ident: &TableIdent, metadata_location: String) -> Result<Table> {
        let since = self.tables.state_epoch(&self.name, ident);
        let table = self
            .inner()
            .register_table(ident, metadata_location)
            .await?;
        Ok(self.recorded(table, since))
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let since = self.tables.state_epoch(&self.name, commit.identifier());
        let table = self.inner().update_table(commit).await?;
        Ok(self.recorded(table, since))
    }

    async fn publish_create_table(&self, table: Table) -> Result<Table> {
        let since = self.tables.state_epoch(&self.name, table.identifier());
        let table = self.inner().publish_create_table(table).await?;
        Ok(self.recorded(table, since))
    }

    async fn publish_replace_table(
        &self,
        table: Table,
        expected_base_metadata_location: Option<String>,
    ) -> Result<Table> {
        let since = self.tables.state_epoch(&self.name, table.identifier());
        let table = self
            .inner()
            .publish_replace_table(table, expected_base_metadata_location)
            .await?;
        Ok(self.recorded(table, since))
    }

    async fn list_views(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner().list_views(namespace).await
    }

    async fn create_view(
        &self,
        namespace: &NamespaceIdent,
        creation: ViewCreation,
    ) -> Result<View> {
        self.inner().create_view(namespace, creation).await
    }

    async fn load_view(&self, view: &TableIdent) -> Result<View> {
        self.inner().load_view(view).await
    }

    async fn drop_view(&self, view: &TableIdent) -> Result<()> {
        self.inner().drop_view(view).await
    }

    async fn view_exists(&self, view: &TableIdent) -> Result<bool> {
        self.inner().view_exists(view).await
    }

    async fn rename_view(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.inner().rename_view(src, dest).await
    }

    async fn update_view(&self, commit: ViewCommit) -> Result<View> {
        self.inner().update_view(commit).await
    }

    fn name(&self) -> &str {
        self.inner().name()
    }

    fn properties(&self) -> &HashMap<String, String> {
        self.inner().properties()
    }

    async fn invalidate_table(&self, ident: &TableIdent) -> Result<()> {
        self.inner().invalidate_table(ident).await
    }

    async fn invalidate_view(&self, view: &TableIdent) -> Result<()> {
        self.inner().invalidate_view(view).await
    }
}

#[cfg(test)]
mod tests;
