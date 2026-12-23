use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::view::{View, ViewCommit};
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent, ViewCreation,
};
use tempfile::TempDir;

pub(super) const DENIED: &str = "AccessDeniedException";
pub(super) const STORAGE_DENIED: &str = "Failure in doing io operation, source: PermissionDenied \
    (permanent) at read => S3Error { code: \"AccessDenied\", message: \"Access Denied\" }";

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(super) fn denial(action: &str) -> String {
    format!(
        "User: arn:aws:sts::000000000000:assumed-role/least/privilege is not authorized to \
         perform: s3tables:{action} on resource: arn:aws:s3tables:us-east-1:000000000000:\
         bucket/shared because no identity-based policy allows the s3tables:{action} action"
    )
}

pub(super) fn sdk_dump(code: &str, message: &str) -> String {
    let meta = format!(
        "ErrorMetadata {{ code: Some({code:?}), message: Some({message:?}), \
         extras: Some({{\"aws_request_id\": \"f93fcc90\"}}) }}"
    );
    let body = format!("{{\"Message\":\"{message}\"}}");
    format!(
        "Operation failed for hitting aws sdk error: ServiceError(ServiceError {{ source: \
         Unhandled(Unhandled {{ source: {meta}, meta: {meta} }}), raw: Response {{ status: \
         StatusCode(403), headers: {{\"x-amzn-errortype\": {code:?}}}, body: SdkBody {{ inner: \
         Once(Some(b{body:?})), retryable: true }}, extensions: Extensions }} }})"
    )
}

pub(super) fn service_error(code: &str, message: &str) -> Error {
    Error::new(ErrorKind::Unexpected, sdk_dump(code, message))
}

type Script = Box<dyn Fn() -> Error + Send + Sync>;

#[derive(Default)]
pub(super) struct Refusals {
    listings: HashMap<String, Script>,
    loads: HashSet<String>,
    reads: HashSet<String>,
    lookups: HashSet<String>,
    absences: HashSet<String>,
    root: Option<Script>,
}

pub(super) struct RefusingCatalog {
    inner: Arc<dyn Catalog>,
    refusals: Mutex<Refusals>,
    calls: Mutex<BTreeMap<&'static str, usize>>,
}

impl std::fmt::Debug for RefusingCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("RefusingCatalog").finish()
    }
}

fn key(namespace: &NamespaceIdent) -> String {
    namespace.as_ref().join(".")
}

impl RefusingCatalog {
    pub(super) fn over(inner: Arc<dyn Catalog>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            refusals: Mutex::default(),
            calls: Mutex::default(),
        })
    }

    pub(super) fn refuse_listing(&self, namespace: &str) {
        self.fail_listing(namespace, || service_error(DENIED, &denial("ListTables")));
    }

    pub(super) fn fail_listing(
        &self,
        namespace: &str,
        script: impl Fn() -> Error + Send + Sync + 'static,
    ) {
        locked(&self.refusals)
            .listings
            .insert(namespace.to_string(), Box::new(script));
    }

    pub(super) fn refuse_loads(&self, namespace: &str) {
        locked(&self.refusals).loads.insert(namespace.to_string());
    }

    pub(super) fn refuse_reads(&self, namespace: &str) {
        locked(&self.refusals).reads.insert(namespace.to_string());
    }

    pub(super) fn refuse_lookups(&self, namespace: &str) {
        locked(&self.refusals).lookups.insert(namespace.to_string());
    }

    pub(super) fn answer_absence_as_the_service(&self, namespace: &str) {
        locked(&self.refusals)
            .absences
            .insert(namespace.to_string());
    }

    pub(super) fn refuse_root(&self) {
        self.fail_root(|| service_error(DENIED, &denial("ListNamespaces")));
    }

    pub(super) fn fail_root(&self, script: impl Fn() -> Error + Send + Sync + 'static) {
        locked(&self.refusals).root = Some(Box::new(script));
    }

    pub(super) fn allow_all(&self) {
        *locked(&self.refusals) = Refusals::default();
    }

    pub(super) fn take_calls(&self) -> BTreeMap<&'static str, usize> {
        std::mem::take(&mut *locked(&self.calls))
    }

    fn count(&self, call: &'static str) {
        *locked(&self.calls).entry(call).or_default() += 1;
    }

    fn listing(&self, namespace: &NamespaceIdent) -> Result<()> {
        match locked(&self.refusals).listings.get(&key(namespace)) {
            Some(script) => Err(script()),
            None => Ok(()),
        }
    }

    fn load(&self, table: &TableIdent, action: &str) -> Result<()> {
        if locked(&self.refusals)
            .loads
            .contains(&key(table.namespace()))
        {
            return Err(service_error(DENIED, &denial(action)));
        }
        Ok(())
    }

    fn lookup(&self, namespace: &NamespaceIdent) -> Result<()> {
        if locked(&self.refusals).lookups.contains(&key(namespace)) {
            return Err(service_error(DENIED, &denial("GetNamespace")));
        }
        Ok(())
    }
}

#[async_trait]
impl Catalog for RefusingCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.count(if parent.is_some() {
            "list_namespaces(child)"
        } else {
            "list_namespaces(root)"
        });
        if parent.is_none()
            && let Some(script) = &locked(&self.refusals).root
        {
            return Err(script());
        }
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.count("get_namespace");
        self.lookup(namespace)?;
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.count("namespace_exists");
        self.lookup(namespace)?;
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.count("list_tables");
        self.listing(namespace)?;
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.count("load_table");
        self.load(table, "GetTable")?;
        if locked(&self.refusals)
            .reads
            .contains(&key(table.namespace()))
        {
            return Err(Error::new(ErrorKind::Unexpected, STORAGE_DENIED));
        }
        let answered = self.inner.load_table(table).await;
        match answered {
            Err(error)
                if error.kind() == ErrorKind::TableNotFound
                    && locked(&self.refusals)
                        .absences
                        .contains(&key(table.namespace())) =>
            {
                Err(service_error(
                    "EntityNotFoundException",
                    &format!("Table {} not found.", table.name()),
                ))
            }
            answered => answered,
        }
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.count("table_exists");
        self.load(table, "GetTable")?;
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, location: String) -> Result<Table> {
        self.inner.register_table(table, location).await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        self.inner.update_table(commit).await
    }

    async fn list_views(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner.list_views(namespace).await
    }

    async fn create_view(
        &self,
        namespace: &NamespaceIdent,
        creation: ViewCreation,
    ) -> Result<View> {
        self.inner.create_view(namespace, creation).await
    }

    async fn load_view(&self, view: &TableIdent) -> Result<View> {
        self.inner.load_view(view).await
    }

    async fn view_exists(&self, view: &TableIdent) -> Result<bool> {
        self.inner.view_exists(view).await
    }

    async fn update_view(&self, commit: ViewCommit) -> Result<View> {
        self.inner.update_view(commit).await
    }
}

pub(super) fn id_schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("schema")
}

pub(super) fn levels(name: &str) -> NamespaceIdent {
    NamespaceIdent::from_strs(name.split('.')).expect("namespace")
}

pub(super) async fn add_table(catalog: &dyn Catalog, root: &TempDir, namespace: &str, name: &str) {
    let creation = TableCreation::builder()
        .name(name.to_string())
        .location(format!("{}/{namespace}/{name}", root.path().display()))
        .schema(id_schema())
        .properties(HashMap::new())
        .build();
    catalog
        .create_table(&levels(namespace), creation)
        .await
        .expect("table");
}

pub(super) async fn catalog_with(
    root: &TempDir,
    namespaces: &[&str],
) -> (Arc<RefusingCatalog>, Arc<dyn Catalog>) {
    let memory = super::super::memory_catalog(root.path().to_str().expect("utf8"))
        .await
        .expect("memory catalog");
    for name in namespaces {
        memory
            .create_namespace(&levels(name), HashMap::new())
            .await
            .expect("namespace");
        add_table(memory.as_ref(), root, name, "t").await;
    }
    let refusing = RefusingCatalog::over(memory);
    let handle: Arc<dyn Catalog> = Arc::clone(&refusing) as Arc<dyn Catalog>;
    (refusing, handle)
}

pub(super) struct Reply {
    pub(super) status: u16,
    pub(super) error: Option<&'static str>,
    pub(super) body: String,
}

impl Reply {
    pub(super) fn ok(body: &str) -> Self {
        Self {
            status: 200,
            error: None,
            body: body.to_string(),
        }
    }

    pub(super) fn error(status: u16, code: &'static str, message: &str) -> Self {
        Self {
            status,
            error: Some(code),
            body: format!("{{\"Message\":\"{message}\",\"message\":\"{message}\"}}"),
        }
    }
}

type Answer = dyn Fn(&str) -> Reply + Send + Sync;

fn answer_one(mut stream: TcpStream, answer: &Answer) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request = String::new();
    let mut length = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap_or(0);
        }
        request.push_str(&line);
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    request.push_str(&String::from_utf8_lossy(&body));
    let reply = answer(&request);
    let error = reply
        .error
        .map(|code| format!("x-amzn-errortype: {code}\r\n"))
        .unwrap_or_default();
    write!(
        stream,
        "HTTP/1.1 {} Scripted\r\ncontent-type: application/json\r\n{error}content-length: \
         {}\r\nconnection: close\r\n\r\n{}",
        reply.status,
        reply.body.len(),
        reply.body
    )
}

pub(super) fn endpoint(answer: impl Fn(&str) -> Reply + Send + Sync + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("loopback listener");
    let address = listener.local_addr().expect("address");
    let answer: Arc<Answer> = Arc::new(answer);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let answer = Arc::clone(&answer);
            std::thread::spawn(move || {
                let _ = answer_one(stream, answer.as_ref());
            });
        }
    });
    format!("http://{address}")
}
