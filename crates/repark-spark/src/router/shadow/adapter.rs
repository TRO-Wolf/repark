use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ResolvedTableReference, TableReference};
use datafusion::datasource::source_as_provider;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion::prelude::{DataFrame, SessionContext};
use repark_connector_api::{
    Answer, Capabilities, Capability, Catalog, Pending, Relation, RelationName, Request,
    TableDescription, Version,
};
use repark_core::TempViewSession;
use repark_error::Error;
use repark_types::{DataType, Field, FieldId, Schema};

use super::types;

pub(super) const NOT_DESCRIBED: &str = "was not described by the engine shadow";

const VIEW_LEVELS: usize = 64;

const METADATA: [(&str, i32); 7] = [
    ("_file", 2_147_483_646),
    ("_pos", 2_147_483_645),
    ("_spec_id", 2_147_483_643),
    ("_partition", 2_147_483_642),
    ("_deleted", 2_147_483_644),
    ("_row_id", 2_147_483_540),
    ("_last_updated_sequence_number", 2_147_483_539),
];

pub(super) struct Scans {
    defaults: (String, String),
    found: Vec<(ResolvedTableReference, Arc<dyn TableSource>)>,
}

pub(super) struct Held {
    pub(super) schema: SchemaRef,
    pub(super) data: bool,
}

pub(super) enum Temporary {
    Table(Arc<dyn TableProvider>),
    View {
        text: String,
        catalog: String,
        namespace: Vec<String>,
        schema: SchemaRef,
    },
}

impl Scans {
    pub(super) fn of(defaults: (String, String), result: &DfResult<DataFrame>) -> Scans {
        let mut scans = Scans {
            defaults,
            found: Vec::new(),
        };
        let mut plans: Vec<(LogicalPlan, usize)> = match result {
            Ok(frame) => vec![(frame.logical_plan().clone(), 0)],
            Err(_) => Vec::new(),
        };
        while let Some((plan, level)) = plans.pop() {
            let _ = plan.apply_with_subqueries(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    let resolved = scan
                        .table_name
                        .clone()
                        .resolve(&scans.defaults.0, &scans.defaults.1);
                    scans.found.push((resolved, Arc::clone(&scan.source)));
                    if level < VIEW_LEVELS
                        && let Ok(provider) = source_as_provider(&scan.source)
                        && let Some(view) =
                            crate::view_ddl::temp_view::shadow_definition(provider.as_ref())
                    {
                        plans.push((view.plan, level + 1));
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        scans
    }

    pub(super) fn find(&self, parts: &[String]) -> Result<Held, String> {
        if let Some(schema) = self.scanned(parts) {
            return Ok(Held { schema, data: true });
        }
        if let Some(schema) = self.derived(parts) {
            return Ok(Held {
                schema,
                data: false,
            });
        }
        if matches!(crate::time_travel::ref_selector_name(parts), Ok(Some(_))) {
            return self.pinned(None).map(|schema| Held { schema, data: true });
        }
        Err(match parts.len() {
            1..=3 => "the old route's plan holds no scan of it".to_string(),
            count => format!("a name of {count} parts"),
        })
    }

    fn scanned(&self, parts: &[String]) -> Option<SchemaRef> {
        self.exact(parts).map(|source| source.schema())
    }

    pub(super) fn source(&self, parts: &[String]) -> Option<Arc<dyn TableSource>> {
        self.exact(parts)
            .or_else(|| self.exact(&dollar_form(parts)?))
    }

    fn exact(&self, parts: &[String]) -> Option<Arc<dyn TableSource>> {
        let reference = match parts {
            [table] => TableReference::bare(table.as_str()),
            [schema, table] => TableReference::partial(schema.as_str(), table.as_str()),
            [catalog, schema, table] => {
                TableReference::full(catalog.as_str(), schema.as_str(), table.as_str())
            }
            _ => return None,
        };
        let resolved = reference.resolve(&self.defaults.0, &self.defaults.1);
        self.found
            .iter()
            .find(|(known, _)| {
                known.catalog.eq_ignore_ascii_case(&resolved.catalog)
                    && known.schema.eq_ignore_ascii_case(&resolved.schema)
                    && known.table.eq_ignore_ascii_case(&resolved.table)
            })
            .map(|(_, source)| Arc::clone(source))
    }

    fn derived(&self, parts: &[String]) -> Option<SchemaRef> {
        self.scanned(&dollar_form(parts)?)
    }

    pub(super) fn pinned(&self, snapshot: Option<i64>) -> Result<SchemaRef, String> {
        let pins: Vec<(i64, SchemaRef)> = self
            .found
            .iter()
            .filter_map(|(_, source)| source_as_provider(source).ok())
            .filter_map(|provider| {
                repark_core::time_travel::pin_of(&provider)
                    .map(|(_, pinned)| (pinned, provider.schema()))
            })
            .collect();
        let exact = pins.iter().any(|(pinned, _)| Some(*pinned) == snapshot);
        let mut shapes: Vec<SchemaRef> = Vec::new();
        for (pinned, schema) in pins {
            if (!exact || Some(pinned) == snapshot) && !shapes.contains(&schema) {
                shapes.push(schema);
            }
        }
        match shapes.as_slice() {
            [schema] => Ok(Arc::clone(schema)),
            [] => Err("the old route's plan holds no pinned read of it".to_string()),
            _ => Err("the old route's plan holds pinned reads of more than one shape".to_string()),
        }
    }
}

fn dollar_form(parts: &[String]) -> Option<Vec<String>> {
    let [base @ .., table, derived] = parts else {
        return None;
    };
    let mut joined = base.to_vec();
    joined.push(format!("{table}${derived}"));
    Some(joined)
}

pub(super) async fn temporary(
    ctx: &SessionContext,
    temp_views: Option<&dyn TempViewSession>,
    name: &str,
) -> Option<Temporary> {
    let home = temp_views?.resolve_temp_view_home_ref(name).ok()??;
    let [catalog, schema, table] = home.as_slice() else {
        return None;
    };
    let reference = TableReference::full(catalog.as_str(), schema.as_str(), table.as_str());
    let provider: Arc<dyn TableProvider> = ctx.table_provider(reference).await.ok()?;
    Some(
        match crate::view_ddl::temp_view::shadow_definition(provider.as_ref()) {
            Some(view) => Temporary::View {
                text: view.sql,
                catalog: view.catalog,
                namespace: view.namespace,
                schema: provider.schema(),
            },
            None => Temporary::Table(provider),
        },
    )
}

pub(super) fn sql_view(provider: &dyn TableProvider) -> bool {
    crate::view_ddl::temp_view::shadow_definition(provider).is_some()
        || provider
            .get_logical_plan()
            .is_some_and(|plan| crate::view_ddl::temp_view::replanning_scan(plan.as_ref()))
}

pub(super) fn table(request: &Request, held: &Held) -> Result<Answer, String> {
    let Request::Relation {
        catalog,
        identifier,
        travel,
        ..
    } = request
    else {
        return Err("a namespace request".to_string());
    };
    let scanned = &held.schema;
    let data = scanned
        .fields()
        .iter()
        .filter(|field| !held.data || !METADATA.iter().any(|(name, _)| name == field.name()))
        .map(AsRef::as_ref);
    let schema = types::schema(data)?;
    let namespace: Vec<&str> = identifier.namespace.iter().map(String::as_str).collect();
    let mut table = TableDescription::new(
        RelationName::named(catalog, &namespace, &identifier.name),
        &format!("scan-{catalog}.{}", identifier.parts().join(".")),
        schema,
    );
    if let Some(travel) = travel {
        table.version = Version::answering(travel);
        table.capabilities =
            Capabilities::new([Capability::TimeTravel]).map_err(|error| error.to_string())?;
    }
    if held.data && catalog != "datafusion" {
        let third = scanned
            .fields()
            .iter()
            .any(|field| field.name() == "_row_id");
        table.metadata = metadata(third);
    } else if !held.data && listed(&identifier.name) {
        table.metadata = metadata(false);
    }
    Ok(Answer::Found(Box::new(Relation::Table(table))))
}

fn listed(name: &str) -> bool {
    crate::metadata_tables::canonical_metadata_table_name(name)
        .is_some_and(|known| known != "position_deletes")
}

fn metadata(third: bool) -> Schema {
    let fields = METADATA
        .iter()
        .filter(|(name, _)| third || !matches!(*name, "_row_id" | "_last_updated_sequence_number"))
        .filter(|(name, _)| !third || *name != "_deleted")
        .map(|(name, id)| {
            let data_type = match *name {
                "_file" => DataType::string(),
                "_spec_id" => DataType::Integer,
                "_partition" => DataType::Struct(Vec::new()),
                "_deleted" => DataType::Boolean,
                _ => DataType::Long,
            };
            let nullable = !matches!(*name, "_file" | "_pos" | "_deleted");
            Field::new(*name, data_type, nullable).with_id(FieldId::new(*id))
        })
        .collect();
    Schema::new(fields)
}

pub(super) struct Adapter {
    pub(super) catalogs: Vec<String>,
    pub(super) described: Vec<(Request, Answer)>,
}

impl Catalog for Adapter {
    fn names(&self) -> Vec<String> {
        self.catalogs.clone()
    }

    fn load<'a>(&'a self, request: &'a Request) -> Pending<'a> {
        let answer = self
            .described
            .iter()
            .find(|(known, _)| known == request)
            .map(|(_, answer)| answer.clone())
            .ok_or_else(|| Error::internal(format!("{request:?} {NOT_DESCRIBED}")));
        Box::pin(std::future::ready(answer))
    }
}
