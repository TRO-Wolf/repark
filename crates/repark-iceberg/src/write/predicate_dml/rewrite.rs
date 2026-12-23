use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, Int64Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{
    concat_batches, filter_record_batch, interleave_record_batch, take_record_batch,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::SessionConfig;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::scan::FileScanTask;
use iceberg::spec::FormatVersion;
use iceberg::table::Table;

use crate::write::merge::row_lineage::rows_schema_for_table;
use crate::write::merge::target_table::{files_at_once, split_tasks};
use crate::write::merge::{POS_COL, TargetScanStream, cast_one_batch_to_write_schema};
use crate::write::position_delete::PositionDeletePair;

type RowsByFile = HashMap<Arc<str>, Vec<i64>>;
type RowsInPlace = HashMap<Arc<str>, (Vec<i64>, RecordBatch)>;

pub(super) struct FileRewrite {
    pub(super) plan: Arc<dyn ExecutionPlan>,
    pub(super) rows_keep_their_partition: bool,
}

pub(super) fn affected_files(pairs: &[PositionDeletePair]) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    pairs
        .iter()
        .filter(|(path, _)| seen.insert(Arc::clone(path)))
        .map(|(path, _)| path.to_string())
        .collect()
}

pub(super) async fn plan_file_rewrite(
    table: &Table,
    write_schema: &SchemaRef,
    scan: TargetScanStream,
    config: &SessionConfig,
    pairs: &[PositionDeletePair],
    updated: Vec<RecordBatch>,
    assigned: &[String],
) -> Result<FileRewrite> {
    let tasks = scan.planned_tasks().await?;
    let groups = split_tasks(
        tasks.as_ref(),
        config.target_partitions(),
        scan.file_concurrency(),
        config.options().optimizer.repartition_file_min_size,
    );
    let rows_schema = rows_schema_for_table(write_schema, table);
    let (new_rows, in_place) = if rewrites_in_place(table, tasks.as_ref(), &updated) {
        let in_place = rows_in_place(pairs, &updated, &rows_schema)?;
        (vec![Vec::new(); groups.len()], in_place)
    } else {
        let new_rows = new_rows_by_group(&groups, pairs, updated, &rows_schema)?;
        (new_rows, RowsInPlace::new())
    };
    let in_place = Arc::new(in_place);
    let scan = Arc::new(scan);
    let selected = Arc::new(rows_by_file(pairs));
    let position = scan.scan_schema().index_of(POS_COL)?;
    let columns: Arc<[usize]> = (0..rows_schema.fields().len())
        .chain(std::iter::once(position))
        .collect();
    let partitions = groups.len();
    let streams = groups
        .into_iter()
        .zip(new_rows)
        .map(|(tasks, new_rows)| {
            Arc::new(RewrittenFiles {
                scan: Arc::clone(&scan),
                files_at_once: files_at_once(scan.file_concurrency(), partitions, tasks.len()),
                tasks,
                columns: Arc::clone(&columns),
                selected: Arc::clone(&selected),
                in_place: Arc::clone(&in_place),
                new_rows,
                schema: Arc::clone(&rows_schema),
            }) as Arc<dyn PartitionStream>
        })
        .collect();
    let plan = StreamingTableExec::try_new(rows_schema, streams, None, vec![], false, None)?;
    Ok(FileRewrite {
        plan: Arc::new(plan),
        rows_keep_their_partition: rows_keep_their_partition(table, tasks.as_ref(), assigned),
    })
}

fn rewrites_in_place(table: &Table, tasks: &[FileScanTask], updated: &[RecordBatch]) -> bool {
    table.metadata().format_version() >= FormatVersion::V3
        && !updated.is_empty()
        && tasks.iter().any(|task| task.first_row_id.is_none())
}

fn rows_in_place(
    pairs: &[PositionDeletePair],
    updated: &[RecordBatch],
    rows_schema: &SchemaRef,
) -> Result<RowsInPlace> {
    let cast = updated
        .iter()
        .map(|batch| cast_one_batch_to_write_schema(rows_schema, batch))
        .collect::<Result<Vec<_>>>()?;
    let rows = concat_batches(rows_schema, &cast)?;
    if rows.num_rows() != pairs.len() {
        return Err(DataFusionError::Internal(format!(
            "identity UPDATE has {} new rows for {} selected rows",
            rows.num_rows(),
            pairs.len()
        )));
    }
    let mut rows_of: HashMap<Arc<str>, Vec<(i64, u32)>> = HashMap::new();
    for (row, (path, position)) in pairs.iter().enumerate() {
        let row = u32::try_from(row).map_err(|_| {
            DataFusionError::Internal("identity UPDATE row index exceeds u32".into())
        })?;
        rows_of
            .entry(Arc::clone(path))
            .or_default()
            .push((*position, row));
    }
    rows_of
        .into_iter()
        .map(|(path, mut file_rows)| {
            file_rows.sort_unstable();
            let positions = file_rows.iter().map(|(position, _)| *position).collect();
            let take = UInt32Array::from_iter_values(file_rows.iter().map(|(_, row)| *row));
            Ok((path, (positions, take_record_batch(&rows, &take)?)))
        })
        .collect()
}

fn rows_keep_their_partition(table: &Table, tasks: &[FileScanTask], assigned: &[String]) -> bool {
    let metadata = table.metadata();
    let spec = metadata.default_partition_spec();
    let columns = metadata.current_schema().as_struct();
    let written_under_this_spec = tasks.iter().all(|task| {
        task.partition_spec
            .as_ref()
            .is_some_and(|written| written.spec_id() == spec.spec_id())
    });
    written_under_this_spec
        && (assigned.is_empty()
            || spec.fields().iter().all(|field| {
                columns.field_by_id(field.source_id).is_some_and(|source| {
                    !assigned
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(&source.name))
                })
            }))
}

fn rows_by_file(pairs: &[PositionDeletePair]) -> RowsByFile {
    let mut rows = RowsByFile::new();
    for (path, position) in pairs {
        match rows.get_mut(path) {
            Some(positions) => positions.push(*position),
            None => {
                rows.insert(Arc::clone(path), vec![*position]);
            }
        }
    }
    for positions in rows.values_mut() {
        positions.sort_unstable();
    }
    rows
}

fn new_rows_by_group(
    groups: &[Vec<FileScanTask>],
    pairs: &[PositionDeletePair],
    updated: Vec<RecordBatch>,
    rows_schema: &SchemaRef,
) -> Result<Vec<Vec<RecordBatch>>> {
    let mut new_rows = vec![Vec::new(); groups.len()];
    if updated.is_empty() {
        return Ok(new_rows);
    }
    let rows: usize = updated.iter().map(RecordBatch::num_rows).sum();
    if rows != pairs.len() {
        return Err(DataFusionError::Internal(format!(
            "identity UPDATE has {rows} new rows for {} selected rows",
            pairs.len()
        )));
    }
    let group_of: HashMap<&str, usize> = groups
        .iter()
        .enumerate()
        .flat_map(|(group, tasks)| tasks.iter().map(move |task| (task.data_file_path(), group)))
        .collect();
    let mut start = 0;
    for batch in updated {
        let batch = cast_one_batch_to_write_schema(rows_schema, &batch)?;
        let end = start + batch.num_rows();
        let mut rows_of: BTreeMap<usize, Vec<u32>> = BTreeMap::new();
        for (row, (path, _)) in pairs[start..end].iter().enumerate() {
            let group = group_of.get(path.as_ref()).ok_or_else(|| {
                DataFusionError::Internal(format!("no rewritten file group holds `{path}`"))
            })?;
            let row = u32::try_from(row).map_err(|_| {
                DataFusionError::Internal("identity UPDATE row index exceeds u32".into())
            })?;
            rows_of.entry(*group).or_default().push(row);
        }
        if rows_of.len() == 1 {
            for group in rows_of.into_keys() {
                new_rows[group].push(batch.clone());
            }
        } else {
            for (group, rows) in rows_of {
                new_rows[group].push(take_record_batch(&batch, &UInt32Array::from(rows))?);
            }
        }
        start = end;
    }
    Ok(new_rows)
}

#[derive(Debug)]
struct RewrittenFiles {
    scan: Arc<TargetScanStream>,
    tasks: Vec<FileScanTask>,
    files_at_once: usize,
    columns: Arc<[usize]>,
    selected: Arc<RowsByFile>,
    in_place: Arc<RowsInPlace>,
    new_rows: Vec<RecordBatch>,
    schema: SchemaRef,
}

impl PartitionStream for RewrittenFiles {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batch_size = context.session_config().batch_size();
        let scan = Arc::clone(&self.scan);
        let columns = Arc::clone(&self.columns);
        let selected = Arc::clone(&self.selected);
        let in_place = Arc::clone(&self.in_place);
        let schema = Arc::clone(&self.schema);
        let files = futures::stream::iter(self.tasks.clone()).map(move |task| {
            let file = FileRows {
                selected: Arc::clone(&selected),
                in_place: in_place.get(task.data_file_path.as_ref()).cloned(),
                schema: Arc::clone(&schema),
            };
            unselected_rows(&scan, task, &columns, file, batch_size)
                .unwrap_or_else(|error| futures::stream::iter([Err(error)]).boxed())
        });
        let kept = if self.files_at_once > 1 {
            files.flatten_unordered(self.files_at_once).boxed()
        } else {
            files.flatten().boxed()
        };
        let new_rows = futures::stream::iter(self.new_rows.clone().into_iter().map(Ok));
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            kept.chain(new_rows),
        ))
    }
}

struct FileRows {
    selected: Arc<RowsByFile>,
    in_place: Option<(Vec<i64>, RecordBatch)>,
    schema: SchemaRef,
}

fn unselected_rows(
    scan: &TargetScanStream,
    task: FileScanTask,
    columns: &[usize],
    file: FileRows,
    batch_size: usize,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let path = Arc::clone(&task.data_file_path);
    let batches = scan.read_columns(vec![task], columns, 1, batch_size)?;
    let FileRows {
        selected,
        in_place,
        schema,
    } = file;
    Ok(batches
        .map(move |batch| {
            let batch = batch?;
            let last = batch.num_columns() - 1;
            let positions = batch
                .column(last)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("rewrite scan `_pos` is not an Int64 array".into())
                })?;
            let rows = RecordBatch::try_new(Arc::clone(&schema), batch.columns()[..last].to_vec())?;
            if let Some((replaced, updated)) = &in_place {
                return rows_with_updates_in_place(&rows, positions, replaced, updated);
            }
            let dropped = selected.get(path.as_ref()).map_or(&[][..], Vec::as_slice);
            let kept = kept_rows(positions, dropped)?;
            match kept {
                None => Ok(rows),
                Some(kept) => Ok(filter_record_batch(&rows, &kept)?),
            }
        })
        .boxed())
}

fn rows_with_updates_in_place(
    rows: &RecordBatch,
    positions: &Int64Array,
    replaced: &[i64],
    updated: &RecordBatch,
) -> Result<RecordBatch> {
    if positions.null_count() > 0 {
        return Err(DataFusionError::Internal(
            "rewrite scan row has a NULL `_pos`".to_string(),
        ));
    }
    let indices: Vec<(usize, usize)> = positions
        .values()
        .iter()
        .enumerate()
        .map(|(row, position)| match replaced.binary_search(position) {
            Ok(index) => (1, index),
            Err(_) => (0, row),
        })
        .collect();
    Ok(interleave_record_batch(&[rows, updated], &indices)?)
}

fn kept_rows(positions: &Int64Array, dropped: &[i64]) -> Result<Option<BooleanArray>> {
    if positions.null_count() > 0 {
        return Err(DataFusionError::Internal(
            "rewrite scan row has a NULL `_pos`".to_string(),
        ));
    }
    let (Some(low), Some(high)) = (
        positions.values().iter().min(),
        positions.values().iter().max(),
    ) else {
        return Ok(None);
    };
    let from = dropped.partition_point(|position| position < low);
    let to = dropped.partition_point(|position| position <= high);
    let dropped = &dropped[from..to];
    if dropped.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        positions
            .values()
            .iter()
            .map(|position| Some(dropped.binary_search(position).is_err()))
            .collect(),
    ))
}
