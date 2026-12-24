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

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::{
    SortColumn, concat_batches, lexsort_to_indices, take_record_batch,
};
use datafusion::common::{DataFusionError, Result as DFResult};
use iceberg::dml::TableDataWriter;
use iceberg::spec::{DataFile, PartitionSpecRef};
use iceberg::table::Table;

use super::sort::{WriteSort, write_sort_plan};
use crate::error::dml_error;

pub(super) struct StreamingDataFileWriter {
    data: TableDataWriter,
    table: Table,
    sort: Option<WriteSort>,
    buffered: Vec<RecordBatch>,
    buffered_bytes: usize,
}

impl StreamingDataFileWriter {
    pub(super) fn try_new(table: &Table, partition_spec: PartitionSpecRef) -> DFResult<Self> {
        Ok(Self {
            data: TableDataWriter::try_new(table, partition_spec).map_err(dml_error)?,
            table: table.clone(),
            sort: None,
            buffered: Vec::new(),
            buffered_bytes: 0,
        })
    }

    async fn write_prepared(&mut self, batch: RecordBatch) -> DFResult<()> {
        let sort_order_id = self.sort.as_ref().and_then(|sort| sort.sort_order_id);
        self.data
            .write_prepared(batch, sort_order_id)
            .await
            .map_err(dml_error)
    }

    pub(super) async fn write_batch(&mut self, batch: RecordBatch) -> DFResult<()> {
        let batch = self.data.prepare_for_write(batch).map_err(dml_error)?;
        if self.sort.is_none() {
            self.sort = Some(write_sort_plan(&self.table, batch.schema().as_ref()));
        }
        if self.sort.as_ref().is_some_and(|sort| sort.exprs.is_some()) {
            self.buffered_bytes += batch.get_array_memory_size();
            self.buffered.push(batch);
            if self.buffered_bytes >= self.data.run_target() {
                self.flush_sorted_run().await?;
            }
            return Ok(());
        }
        self.write_prepared(batch).await
    }

    async fn flush_sorted_run(&mut self) -> DFResult<()> {
        if self.buffered.is_empty() {
            return Ok(());
        }
        let Some(exprs) = self.sort.as_ref().and_then(|sort| sort.exprs.as_ref()) else {
            return Err(DataFusionError::Internal(
                "buffered rows imply a sort plan".to_string(),
            ));
        };
        let sorted = {
            let schema = self.buffered[0].schema();
            let batch = concat_batches(&schema, &self.buffered)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            let sort_columns = exprs
                .iter()
                .map(|expr| {
                    Ok(SortColumn {
                        values: expr.expr.evaluate(&batch)?.into_array(batch.num_rows())?,
                        options: Some(expr.options),
                    })
                })
                .collect::<DFResult<Vec<_>>>()?;
            let indices = lexsort_to_indices(&sort_columns, None)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            take_record_batch(&batch, &indices)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
        };
        self.buffered.clear();
        self.buffered_bytes = 0;
        self.write_prepared(sorted).await?;
        self.data.close_run().await.map_err(dml_error)
    }

    pub(super) async fn finish(mut self) -> DFResult<Vec<DataFile>> {
        self.flush_sorted_run().await?;
        self.data.finish().await.map_err(dml_error)
    }
}
