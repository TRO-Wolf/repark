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

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{
    DataType, Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;
use iceberg::Catalog;
use iceberg::dml::{
    IcebergOperationId, InsertCommit, InsertMode, WrittenFiles, refuse_marked_operation_id,
};
use iceberg::spec::PartitionSpecRef;
use iceberg::table::Table;

use crate::error::dml_error;
use crate::physical_plan::commit_order::apply_commit_order;
use crate::physical_plan::write::IcebergWriteExec;
use crate::to_datafusion_error;

/// IcebergCommitExec is responsible for collecting the files written and committing them per the DML
/// write operation, stamping every produced snapshot with a unique [`OPERATION_ID_PROP`] (§8).
#[derive(Debug)]
pub(crate) struct IcebergCommitExec {
    table: Table,
    catalog: Arc<dyn Catalog>,
    input: Arc<dyn ExecutionPlan>,
    schema: ArrowSchemaRef,
    insert_op: InsertOp,
    count_schema: ArrowSchemaRef,
    plan_properties: Arc<PlanProperties>,
    commit_branch: Option<String>,
    stage_only: bool,
    snapshot_properties: HashMap<String, String>,
    output_spec: PartitionSpecRef,
}

impl IcebergCommitExec {
    pub fn new(
        table: Table,
        catalog: Arc<dyn Catalog>,
        input: Arc<dyn ExecutionPlan>,
        schema: ArrowSchemaRef,
        insert_op: InsertOp,
        output_spec: PartitionSpecRef,
    ) -> Self {
        let count_schema = Self::make_count_schema();

        let plan_properties = Self::compute_properties(Arc::clone(&count_schema));

        Self {
            table,
            catalog,
            input,
            schema,
            insert_op,
            count_schema,
            plan_properties,
            commit_branch: None,
            stage_only: false,
            snapshot_properties: HashMap::new(),
            output_spec,
        }
    }

    pub(crate) fn with_commit_branch(mut self, branch: Option<String>) -> Self {
        self.commit_branch = branch;
        self
    }

    pub(crate) fn with_stage_only(mut self, stage_only: bool) -> Self {
        self.stage_only = stage_only;
        self
    }

    pub(crate) fn with_snapshot_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = properties;
        self
    }

    // Compute the plan properties for this execution plan
    fn compute_properties(schema: ArrowSchemaRef) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }

    // Create a record batch with just the count of rows written
    fn make_count_batch(count: u64) -> DFResult<RecordBatch> {
        let count_array = Arc::new(UInt64Array::from(vec![count])) as ArrayRef;

        RecordBatch::try_from_iter_with_nullable(vec![("count", count_array, false)]).map_err(|e| {
            DataFusionError::ArrowError(
                Box::new(e),
                Some("Failed to make count batch!".to_string()),
            )
        })
    }

    fn make_count_schema() -> ArrowSchemaRef {
        // Define a schema.
        Arc::new(ArrowSchema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]))
    }
}

fn insert_mode(insert_op: InsertOp) -> InsertMode {
    match insert_op {
        InsertOp::Append => InsertMode::Append,
        InsertOp::Overwrite => InsertMode::Overwrite,
        InsertOp::Replace => InsertMode::Replace,
    }
}

fn write_into(input: Arc<dyn ExecutionPlan>, table: &Table) -> DFResult<Arc<dyn ExecutionPlan>> {
    let rebound = input.transform_down(|node| {
        let Some(write) = node.downcast_ref::<IcebergWriteExec>() else {
            return Ok(Transformed::no(node));
        };
        let write: Arc<dyn ExecutionPlan> = Arc::new(write.with_table(table.clone()));
        Ok(Transformed::new(write, true, TreeNodeRecursion::Stop))
    })?;
    Ok(rebound.data)
}

impl DisplayAs for IcebergCommitExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default => {
                write!(f, "IcebergCommitExec: table={}", self.table.identifier())
            }
            DisplayFormatType::Verbose => {
                write!(
                    f,
                    "IcebergCommitExec: table={}, schema={:?}",
                    self.table.identifier(),
                    self.schema
                )
            }
            DisplayFormatType::TreeRender => {
                write!(f, "IcebergCommitExec: table={}", self.table.identifier())
            }
        }
    }
}

impl ExecutionPlan for IcebergCommitExec {
    fn name(&self) -> &str {
        "IcebergCommitExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<datafusion::physical_plan::Distribution> {
        vec![datafusion::physical_plan::Distribution::SinglePartition; self.children().len()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "IcebergCommitExec expects exactly one child, but provided {}",
                children.len()
            )));
        }

        Ok(Arc::new(
            IcebergCommitExec::new(
                self.table.clone(),
                self.catalog.clone(),
                children[0].clone(),
                self.schema.clone(),
                self.insert_op,
                self.output_spec.clone(),
            )
            .with_commit_branch(self.commit_branch.clone())
            .with_stage_only(self.stage_only)
            .with_snapshot_properties(self.snapshot_properties.clone()),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        // IcebergCommitExec only has one partition (partition 0)
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "IcebergCommitExec only has one partition, but got partition {partition}"
            )));
        }

        let (table, attempt) = self
            .table
            .clone()
            .begin_write()
            .map_err(to_datafusion_error)?;
        let input_plan = write_into(Arc::clone(&self.input), &table)?;

        let current_schema = self.table.metadata().current_schema().clone();
        let mut written = WrittenFiles::try_new(&self.output_spec, current_schema)
            .map_err(to_datafusion_error)?;

        let catalog = Arc::clone(&self.catalog);
        let insert_op = insert_mode(self.insert_op);
        let commit_branch = self.commit_branch.clone();
        let stage_only = self.stage_only;
        let caller_properties = self.snapshot_properties.clone();
        let session_config = context.session_config().clone();
        let supplied_operation_id = session_config.get_extension::<IcebergOperationId>();

        // Process the input streams from all partitions and commit the data files
        let insert = async move {
            if let Some(supplied) = &supplied_operation_id {
                refuse_marked_operation_id(&table, supplied.as_str()).map_err(dml_error)?;
            }

            // Execute and collect results from the input coalesced plan
            let mut batch_stream = input_plan.execute(0, context)?;

            while let Some(batch_result) = batch_stream.next().await {
                let batch = batch_result?;
                written.add_batch(&batch).map_err(dml_error)?;
            }

            let total_record_count = written.record_count();
            let data_files = apply_commit_order(written.into_commit_order(), &session_config)?;

            InsertCommit {
                table: &table,
                catalog: catalog.as_ref(),
                insert_op,
                data_files,
                supplied_operation_id: supplied_operation_id
                    .as_deref()
                    .map(IcebergOperationId::as_str),
                caller_properties: &caller_properties,
                commit_branch: commit_branch.as_deref(),
                stage_only,
            }
            .commit()
            .await
            .map_err(dml_error)?;

            Self::make_count_batch(total_record_count)
        };
        let stream = futures::stream::once(async move {
            let inserted = insert.await;
            attempt.finish(inserted).await
        })
        .boxed();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.count_schema),
            stream,
        )))
    }
}

#[cfg(test)]
#[path = "commit_operation_id_tests.rs"]
mod operation_id_tests;
#[cfg(test)]
#[path = "commit_snapshot_properties_tests.rs"]
mod snapshot_properties_tests;
#[cfg(test)]
#[path = "commit_stage_only_tests.rs"]
mod stage_only_tests;
#[cfg(test)]
#[path = "commit_tests.rs"]
mod tests;
