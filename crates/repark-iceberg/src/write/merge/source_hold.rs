use std::any::Any;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, MutableArrayData, RecordBatch, RecordBatchOptions, make_array,
};
use datafusion::arrow::compute::{max, min};
use datafusion::arrow::datatypes::{
    DataType, Int32Type, Int64Type, Schema as ArrowSchema, SchemaRef, TimeUnit,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::runtime::JoinSet;
use datafusion::common::stats::{Precision, Statistics};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::datasource::{MemTable, provider_as_source, source_as_provider};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::{ExecutionProps, SessionState};
use datafusion::execution::disk_manager::RefCountedTempFile;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    Aggregate, Distinct, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, SubqueryAlias,
    TableScan, TableType, Volatility,
};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion::prelude::{DataFrame, SessionContext};
use futures::{StreamExt, TryStreamExt, stream};
use iceberg_datafusion::{IcebergStaticTableProvider, IcebergTableProvider};
use tracing::Instrument;

use super::MergeSpec;
use crate::write::concurrency::concurrency_from_ctx;
use crate::write::resource_bound::{ByteBound, counted_bytes};
use crate::write::scan_prune::{BareEquality, IntKey, IntKeyWidth, int_keys};

const SOURCE_ALIAS: &str = "__repark_src_inner";
const HELD_SCAN: &str = "__repark_src_held";
pub(super) const VIEW_DEPTH: usize = 16;
const COMPACT_SLACK: usize = 1 << 16;
const SETTLED_AGGREGATES: [&str; 6] = [
    "count", "bool_and", "bool_or", "bit_and", "bit_or", "bit_xor",
];

type KeyRange = Option<(i64, i64)>;

pub(crate) struct MergeSource {
    clock: ExecutionProps,
    schema: ArrowSchema,
    hold: Option<Arc<SourceHold>>,
}

impl MergeSource {
    pub(crate) async fn settle(
        ctx: &SessionContext,
        spec: &MergeSpec,
        write_schema: &ArrowSchema,
        equalities: &[BareEquality],
    ) -> Result<Self> {
        let state = ctx.state();
        let plan = source_plan(&state, &spec.source_from_sql).await?;
        let mut source = Self {
            clock: state.execution_props().clone(),
            schema: plan.schema().as_arrow().clone(),
            hold: None,
        };
        if unchanging(&plan, VIEW_DEPTH) {
            return Ok(source);
        }
        let keys = int_keys(write_schema, &source.schema, equalities);
        let hold = SourceHold::drain(ctx, &state, &plan, keys)
            .instrument(tracing::info_span!("merge.source_hold"))
            .await?;
        note_hold(&hold);
        source.hold = Some(Arc::new(hold));
        Ok(source)
    }

    pub(crate) fn state(&self, ctx: &SessionContext) -> SessionState {
        let mut state = ctx.state();
        state.execution_props_mut().query_execution_start_time =
            self.clock.query_execution_start_time;
        state
    }

    pub(crate) fn frame(&self, ctx: &SessionContext, plan: LogicalPlan) -> Result<DataFrame> {
        self.frame_in(self.state(ctx), plan)
    }

    pub(crate) fn frame_in(&self, state: SessionState, plan: LogicalPlan) -> Result<DataFrame> {
        let plan = match &self.hold {
            Some(hold) => {
                let analyzed =
                    state
                        .analyzer()
                        .execute_and_check(plan, state.config_options(), |_, _| {})?;
                settled(analyzed, hold)?
            }
            None => plan,
        };
        Ok(DataFrame::new(state, plan))
    }

    pub(crate) fn schema(&self) -> &ArrowSchema {
        &self.schema
    }

    pub(crate) fn held_bounds(&self) -> Option<(&[IntKey], &[KeyRange])> {
        self.hold
            .as_ref()
            .map(|hold| (hold.keys.as_slice(), hold.ranges.as_slice()))
    }
}

fn settled(plan: LogicalPlan, hold: &Arc<SourceHold>) -> Result<LogicalPlan> {
    let mut swapped = 0usize;
    let plan = plan
        .transform_down_with_subqueries(|node| {
            let LogicalPlan::SubqueryAlias(alias) = &node else {
                return Ok(Transformed::no(node));
            };
            if alias.alias.table() != SOURCE_ALIAS {
                return Ok(Transformed::no(node));
            }
            let provider = HeldSourceTable::try_new(
                Arc::clone(hold),
                Arc::new(alias.input.schema().as_arrow().clone()),
            )?;
            let scan =
                LogicalPlanBuilder::scan(HELD_SCAN, provider_as_source(Arc::new(provider)), None)?
                    .build()?;
            let aliased = SubqueryAlias::try_new(Arc::new(scan), alias.alias.clone())?;
            swapped += 1;
            Ok(Transformed::new(
                LogicalPlan::SubqueryAlias(aliased),
                true,
                TreeNodeRecursion::Jump,
            ))
        })?
        .data;
    if swapped == 0 {
        return Err(DataFusionError::Internal(
            "a MERGE pass does not name its held source (executor bug)".to_string(),
        ));
    }
    Ok(plan)
}

pub(super) async fn source_plan(
    state: &SessionState,
    source_from_sql: &str,
) -> Result<LogicalPlan> {
    let sql = format!("SELECT * FROM {source_from_sql} AS {SOURCE_ALIAS}");
    let raw = state.create_logical_plan(&sql).await?;
    let analyzed = state
        .analyzer()
        .execute_and_check(raw, state.config_options(), |_, _| {})?;
    let mut found = None;
    analyzed.apply(|node| {
        if let LogicalPlan::SubqueryAlias(alias) = node
            && alias.alias.table() == SOURCE_ALIAS
        {
            found = Some(Arc::clone(&alias.input));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    found.map(Arc::unwrap_or_clone).ok_or_else(|| {
        DataFusionError::Internal("the MERGE source plan lost its alias (executor bug)".to_string())
    })
}

pub(crate) fn unchanging(plan: &LogicalPlan, depth: usize) -> bool {
    let mut settled = true;
    let walked = plan.apply_with_subqueries(|node| {
        settled = node_unchanging(node, depth) && expressions_unchanging(node);
        Ok(if settled {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    walked.is_ok() && settled
}

fn node_unchanging(node: &LogicalPlan, depth: usize) -> bool {
    match node {
        LogicalPlan::Projection(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Join(_)
        | LogicalPlan::Union(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Unnest(_)
        | LogicalPlan::Subquery(_)
        | LogicalPlan::EmptyRelation(_)
        | LogicalPlan::Values(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => true,
        LogicalPlan::Sort(sort) => sort.fetch.is_none(),
        LogicalPlan::Aggregate(aggregate) => aggregate_unchanging(aggregate),
        LogicalPlan::TableScan(scan) => scan.fetch.is_none() && leaf_unchanging(scan, depth),
        _ => false,
    }
}

fn aggregate_unchanging(aggregate: &Aggregate) -> bool {
    aggregate.aggr_expr.iter().all(|expr| {
        let mut inner = expr;
        while let Expr::Alias(alias) = inner {
            inner = &alias.expr;
        }
        let Expr::AggregateFunction(function) = inner else {
            return false;
        };
        let name = function.func.name().to_ascii_lowercase();
        if SETTLED_AGGREGATES.contains(&name.as_str()) {
            return true;
        }
        let argument = function
            .params
            .args
            .first()
            .and_then(|argument| argument.get_type(aggregate.input.schema().as_ref()).ok());
        match (name.as_str(), argument) {
            ("sum", Some(argument)) => argument.is_integer() || is_decimal(&argument),
            ("avg", Some(argument)) => is_decimal(&argument),
            ("min" | "max", Some(argument)) => exactly_ordered(&argument),
            _ => false,
        }
    })
}

fn exactly_ordered(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Decimal128(..)
            | DataType::Boolean
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, _)
    )
}

fn is_decimal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    )
}

fn expressions_unchanging(node: &LogicalPlan) -> bool {
    let mut settled = true;
    let walked = node.apply_expressions(|expr| {
        expr.apply(|inner| {
            settled = match inner {
                Expr::ScalarFunction(function) => {
                    function.func.signature().volatility == Volatility::Immutable
                }
                Expr::AggregateFunction(function) => {
                    function.func.signature().volatility == Volatility::Immutable
                }
                Expr::WindowFunction(_) | Expr::ScalarVariable(..) | Expr::Placeholder(_) => false,
                _ => true,
            };
            Ok(if settled {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })
    });
    walked.is_ok() && settled
}

fn leaf_unchanging(scan: &TableScan, depth: usize) -> bool {
    let Ok(provider) = source_as_provider(&scan.source) else {
        return false;
    };
    let any: &dyn Any = provider.as_ref();
    if any.is::<IcebergTableProvider>()
        || any.is::<IcebergStaticTableProvider>()
        || any.is::<MemTable>()
    {
        return true;
    }
    if depth == 0 {
        return false;
    }
    provider
        .get_logical_plan()
        .is_some_and(|plan| unchanging(&plan, depth - 1))
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(super) struct HoldProbe {
    pub(super) holds: AtomicUsize,
    pub(super) memory_batches: AtomicUsize,
    pub(super) spilled_partitions: AtomicUsize,
}

#[cfg(test)]
tokio::task_local! {
    pub(super) static HOLD_PROBE: Arc<HoldProbe>;
}

#[cfg(test)]
fn note_hold(hold: &SourceHold) {
    let _ = HOLD_PROBE.try_with(|probe| {
        probe.holds.fetch_add(1, Ordering::SeqCst);
        probe.memory_batches.fetch_add(
            hold.partitions
                .iter()
                .map(|partition| partition.batches.len())
                .sum(),
            Ordering::SeqCst,
        );
        probe.spilled_partitions.fetch_add(
            hold.partitions
                .iter()
                .filter(|partition| partition.spilled.is_some())
                .count(),
            Ordering::SeqCst,
        );
    });
}

#[cfg(not(test))]
fn note_hold(_hold: &SourceHold) {}

struct HeldPartition {
    batches: Vec<RecordBatch>,
    spilled: Option<RefCountedTempFile>,
    rows: usize,
}

struct SourceHold {
    schema: SchemaRef,
    partitions: Vec<HeldPartition>,
    spill: SpillManager,
    keys: Vec<IntKey>,
    ranges: Vec<KeyRange>,
}

impl std::fmt::Debug for SourceHold {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SourceHold")
            .field("partitions", &self.partitions.len())
            .field("rows", &self.rows())
            .finish_non_exhaustive()
    }
}

struct HoldBudget {
    bound: Option<ByteBound>,
    held: AtomicUsize,
    spills: bool,
}

impl HoldBudget {
    fn admit(&self, bytes: usize) -> bool {
        let Some(bound) = &self.bound else {
            return true;
        };
        let held = self.held.fetch_add(bytes, Ordering::SeqCst) + bytes;
        if held <= bound.limit_bytes() {
            return true;
        }
        self.held.fetch_sub(bytes, Ordering::SeqCst);
        false
    }

    fn refuse_unless_spilling(&self, bytes: usize) -> Result<()> {
        match &self.bound {
            Some(bound) if !self.spills => bound.check(self.held.load(Ordering::SeqCst) + bytes),
            _ => Ok(()),
        }
    }
}

impl SourceHold {
    async fn drain(
        ctx: &SessionContext,
        state: &SessionState,
        plan: &LogicalPlan,
        keys: Vec<IntKey>,
    ) -> Result<Self> {
        let physical = state.create_physical_plan(plan).await?;
        let schema = physical.schema();
        let runtime = ctx.runtime_env();
        let spill = SpillManager::new(
            Arc::clone(&runtime),
            SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
            Arc::clone(&schema),
        );
        let budget = Arc::new(HoldBudget {
            bound: concurrency_from_ctx(ctx).resource_bounds.merge_source(),
            held: AtomicUsize::new(0),
            spills: runtime.disk_manager.tmp_files_enabled(),
        });
        let keys = Arc::new(keys);
        let task = state.task_ctx();
        let count = physical.output_partitioning().partition_count();
        let mut drains = JoinSet::new();
        for index in 0..count {
            let stream = physical.execute(index, Arc::clone(&task))?;
            let (budget, spill, keys) = (Arc::clone(&budget), spill.clone(), Arc::clone(&keys));
            drains.spawn(
                async move { (index, drain_partition(stream, &budget, &spill, &keys).await) },
            );
        }
        let mut drained: Vec<Option<(HeldPartition, Vec<KeyRange>)>> =
            (0..count).map(|_| None).collect();
        while let Some(joined) = drains.join_next().await {
            let outcome = joined
                .map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))
                .and_then(|(index, partition)| Ok((index, partition?)));
            match outcome {
                Ok((index, partition)) => {
                    if let Some(slot) = drained.get_mut(index) {
                        *slot = Some(partition);
                    }
                }
                Err(error) => {
                    drains.abort_all();
                    while drains.join_next().await.is_some() {}
                    return Err(error);
                }
            }
        }
        let mut partitions = Vec::with_capacity(count);
        let mut ranges = vec![None; keys.len()];
        for slot in drained {
            let (partition, seen) = slot.ok_or_else(|| {
                DataFusionError::Internal("a held MERGE source partition went missing".to_string())
            })?;
            for (range, seen) in ranges.iter_mut().zip(seen) {
                *range = widened(*range, seen);
            }
            partitions.push(partition);
        }
        Ok(Self {
            schema,
            partitions,
            spill,
            keys: Arc::unwrap_or_clone(keys),
            ranges,
        })
    }

    fn rows(&self) -> usize {
        self.partitions.iter().map(|partition| partition.rows).sum()
    }

    fn partition(&self, index: usize) -> Result<&HeldPartition> {
        self.partitions.get(index).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "held MERGE source partition {index} is outside its {} partitions",
                self.partitions.len()
            ))
        })
    }
}

async fn drain_partition(
    mut stream: SendableRecordBatchStream,
    budget: &HoldBudget,
    spill: &SpillManager,
    keys: &[IntKey],
) -> Result<(HeldPartition, Vec<KeyRange>)> {
    let mut held = HeldPartition {
        batches: Vec::new(),
        spilled: None,
        rows: 0,
    };
    let mut ranges = vec![None; keys.len()];
    let mut spilling = None;
    while let Some(batch) = stream.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        note_ranges(&mut ranges, keys, &batch)?;
        held.rows += batch.num_rows();
        if spilling.is_none() {
            let batch = compacted(batch)?;
            let bytes = get_record_batch_memory_size(&batch);
            if budget.admit(bytes) {
                held.batches.push(batch);
            } else {
                budget.refuse_unless_spilling(bytes)?;
                let mut file = spill.create_in_progress_file("MERGE source")?;
                file.append_batch(&batch)?;
                spilling = Some(file);
            }
            continue;
        }
        if let Some(file) = spilling.as_mut() {
            file.append_batch(&batch)?;
        }
    }
    if let Some(mut file) = spilling {
        held.spilled = file.finish()?;
    }
    Ok((held, ranges))
}

fn widened(range: KeyRange, seen: KeyRange) -> KeyRange {
    match (range, seen) {
        (Some((low, high)), Some((seen_low, seen_high))) => {
            Some((low.min(seen_low), high.max(seen_high)))
        }
        (range, None) => range,
        (None, seen) => seen,
    }
}

fn note_ranges(ranges: &mut [KeyRange], keys: &[IntKey], batch: &RecordBatch) -> Result<()> {
    for (key, range) in keys.iter().zip(ranges.iter_mut()) {
        let column = batch.columns().get(key.source_index).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "held MERGE source key column {} is missing",
                key.source_index
            ))
        })?;
        let seen = match key.width {
            IntKeyWidth::I32 => column
                .as_primitive_opt::<Int32Type>()
                .and_then(|values| min(values).zip(max(values)))
                .map(|(low, high)| (i64::from(low), i64::from(high))),
            IntKeyWidth::I64 => column
                .as_primitive_opt::<Int64Type>()
                .and_then(|values| min(values).zip(max(values))),
        };
        *range = widened(*range, seen);
    }
    Ok(())
}

fn compacted(batch: RecordBatch) -> Result<RecordBatch> {
    let wanted = counted_bytes(&batch)
        .saturating_mul(2)
        .saturating_add(COMPACT_SLACK);
    if get_record_batch_memory_size(&batch) <= wanted {
        return Ok(batch);
    }
    let columns: Vec<ArrayRef> = batch.columns().iter().map(copied).collect();
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

fn copied(column: &ArrayRef) -> ArrayRef {
    match column.data_type() {
        DataType::Utf8View => Arc::new(column.as_string_view().gc()),
        DataType::BinaryView => Arc::new(column.as_binary_view().gc()),
        _ => {
            let data = column.to_data();
            let mut copy = MutableArrayData::new(vec![&data], false, data.len());
            copy.extend(0, 0, data.len());
            make_array(copy.freeze())
        }
    }
}

#[derive(Debug)]
struct HeldSourceTable {
    hold: Arc<SourceHold>,
    schema: SchemaRef,
}

impl HeldSourceTable {
    fn try_new(hold: Arc<SourceHold>, schema: SchemaRef) -> Result<Self> {
        let fields = hold.schema.fields();
        let matches = fields.len() == schema.fields().len()
            && fields.iter().zip(schema.fields()).all(|(field, wanted)| {
                field.name() == wanted.name() && field.data_type() == wanted.data_type()
            });
        if !matches {
            return Err(DataFusionError::Internal(format!(
                "a MERGE pass reads its source as {schema:?}, but the source was held as {:?} \
                 (executor bug)",
                hold.schema
            )));
        }
        Ok(Self { hold, schema })
    }
}

#[async_trait]
impl TableProvider for HeldSourceTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let columns =
            projection.map_or_else(|| (0..self.schema.fields().len()).collect(), Clone::clone);
        Ok(Arc::new(HeldSourceExec::try_new(
            Arc::clone(&self.hold),
            &self.schema,
            columns,
        )?))
    }
}

#[derive(Debug)]
struct HeldSourceExec {
    hold: Arc<SourceHold>,
    columns: Vec<usize>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl HeldSourceExec {
    fn try_new(hold: Arc<SourceHold>, table: &SchemaRef, columns: Vec<usize>) -> Result<Self> {
        let schema = Arc::new(table.project(&columns)?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(hold.partitions.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            hold,
            columns,
            schema,
            properties,
        })
    }
}

impl DisplayAs for HeldSourceExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut Formatter) -> std::fmt::Result {
        write!(
            formatter,
            "HeldSourceExec: partitions={}, rows={}",
            self.hold.partitions.len(),
            self.hold.rows()
        )
    }
}

impl ExecutionPlan for HeldSourceExec {
    fn name(&self) -> &'static str {
        "HeldSourceExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let rows = match partition {
            Some(partition) => self.hold.partition(partition)?.rows,
            None => self.hold.rows(),
        };
        let mut statistics = Statistics::new_unknown(&self.schema);
        statistics.num_rows = Precision::Exact(rows);
        Ok(Arc::new(statistics))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let held = self.hold.partition(partition)?;
        let memory = stream::iter(held.batches.clone().into_iter().map(Ok));
        let spilled: SendableRecordBatchStream = match &held.spilled {
            Some(file) => self
                .hold
                .spill
                .read_spill_as_stream_unbuffered(file.clone(), None)?,
            None => Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.hold.schema),
                stream::empty(),
            )),
        };
        let (columns, schema) = (self.columns.clone(), Arc::clone(&self.schema));
        let batches = memory
            .chain(spilled)
            .map(move |batch| shaped(&batch?, &columns, &schema));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}

fn shaped(batch: &RecordBatch, columns: &[usize], schema: &SchemaRef) -> Result<RecordBatch> {
    let projected = batch.project(columns)?;
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        projected.columns().to_vec(),
        &RecordBatchOptions::new().with_row_count(Some(projected.num_rows())),
    )?)
}
