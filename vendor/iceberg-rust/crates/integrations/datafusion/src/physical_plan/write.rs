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

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::common::Result as DFResult;
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, OrderingRequirements, Partitioning, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, execute_input_stream,
};
use futures::StreamExt;
use iceberg::arrow::PROJECTED_PARTITION_VALUE_COLUMN;
use iceberg::dml::{TableFileWriter, written_files_batch, written_files_schema};
use iceberg::spec::{PartitionSpecRef, TableProperties};
use iceberg::table::Table;

use crate::error::dml_error;
use crate::physical_plan::sort::write_sort_plan;
use crate::to_datafusion_error;

/// An execution plan node that writes data to an Iceberg table.
///
/// This execution plan takes input data from a child execution plan and writes it to an Iceberg table.
/// It handles the creation of data files in the appropriate format and returns information about the written files as its output.
#[derive(Debug)]
pub(crate) struct IcebergWriteExec {
    table: Table,
    input: Arc<dyn ExecutionPlan>,
    input_distribution: Distribution,
    input_ordering: Option<OrderingRequirements>,
    partition_spec: PartitionSpecRef,
    sort_order_id: Option<i32>,
    result_schema: ArrowSchemaRef,
    plan_properties: Arc<PlanProperties>,
}

impl IcebergWriteExec {
    /// Creates the write node.
    ///
    /// The node's advertised schema is its RESULT schema (the serialized data files), not the
    /// table's: `execute` emits result batches, and a node whose parents are planned against a
    /// schema it never emits is the BUG-011 skew in the write path. It also removes the last
    /// consumer of the provider's cached table schema from this branch of the plan.
    pub fn new(
        table: Table,
        input: Arc<dyn ExecutionPlan>,
        partition_spec: PartitionSpecRef,
        sort_order_id: Option<i32>,
    ) -> Self {
        let (input_distribution, input_ordering) =
            Self::input_requirements(&table, &input, &partition_spec);
        Self::new_with_requirements(
            table,
            input,
            input_distribution,
            input_ordering,
            partition_spec,
            sort_order_id,
        )
    }

    fn new_with_requirements(
        table: Table,
        input: Arc<dyn ExecutionPlan>,
        input_distribution: Distribution,
        input_ordering: Option<OrderingRequirements>,
        partition_spec: PartitionSpecRef,
        sort_order_id: Option<i32>,
    ) -> Self {
        let result_schema = written_files_schema();
        let plan_properties = Self::compute_properties(&input, Arc::clone(&result_schema));

        Self {
            table,
            input,
            input_distribution,
            input_ordering,
            partition_spec,
            sort_order_id,
            result_schema,
            plan_properties,
        }
    }

    pub(crate) fn with_table(&self, table: Table) -> Self {
        Self::new_with_requirements(
            table,
            Arc::clone(&self.input),
            self.input_distribution.clone(),
            self.input_ordering.clone(),
            self.partition_spec.clone(),
            self.sort_order_id,
        )
    }

    fn input_requirements(
        table: &Table,
        input: &Arc<dyn ExecutionPlan>,
        partition_spec: &PartitionSpecRef,
    ) -> (Distribution, Option<OrderingRequirements>) {
        let sort = write_sort_plan(table, input.schema().as_ref());
        let sort_ordering = sort
            .exprs
            .and_then(|exprs| LexOrdering::new(exprs).map(OrderingRequirements::from));
        if partition_spec.is_unpartitioned() {
            return (Distribution::UnspecifiedDistribution, sort_ordering);
        }

        let Ok(partition_column_index) = input.schema().index_of(PROJECTED_PARTITION_VALUE_COLUMN)
        else {
            return (Distribution::UnspecifiedDistribution, sort_ordering);
        };
        let partition_column = Arc::new(Column::new(
            PROJECTED_PARTITION_VALUE_COLUMN,
            partition_column_index,
        ));
        let distribution = Distribution::HashPartitioned(vec![partition_column.clone()]);
        let ordering = sort_ordering.or_else(|| {
            let fanout_enabled = table
                .metadata()
                .properties()
                .get(TableProperties::PROPERTY_DATAFUSION_WRITE_FANOUT_ENABLED)
                .and_then(|value| value.parse::<bool>().ok())
                .unwrap_or(TableProperties::PROPERTY_DATAFUSION_WRITE_FANOUT_ENABLED_DEFAULT);
            (!fanout_enabled)
                .then(|| {
                    LexOrdering::new(vec![PhysicalSortExpr {
                        expr: partition_column,
                        options: SortOptions::default(),
                    }])
                    .map(OrderingRequirements::from)
                })
                .flatten()
        });

        (distribution, ordering)
    }

    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        schema: ArrowSchemaRef,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }
}

impl DisplayAs for IcebergWriteExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default => {
                write!(f, "IcebergWriteExec: table={}", self.table.identifier())
            }
            DisplayFormatType::Verbose => {
                write!(
                    f,
                    "IcebergWriteExec: table={}, result_schema={:?}",
                    self.table.identifier(),
                    self.result_schema
                )
            }
            DisplayFormatType::TreeRender => {
                write!(f, "IcebergWriteExec: table={}", self.table.identifier())
            }
        }
    }
}

impl ExecutionPlan for IcebergWriteExec {
    fn name(&self) -> &str {
        "IcebergWriteExec"
    }

    /// Prevents the introduction of additional `RepartitionExec` and processing input in parallel.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![self.input_distribution.clone()]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.input_ordering.clone()]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // Maintains ordering in the sense that the written file will reflect the ordering of the input.
        vec![true; self.children().len()]
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "IcebergWriteExec expects exactly one child, but provided {}",
                children.len()
            )));
        }

        Ok(Arc::new(Self::new_with_requirements(
            self.table.clone(),
            Arc::clone(&children[0]),
            self.input_distribution.clone(),
            self.input_ordering.clone(),
            self.partition_spec.clone(),
            self.sort_order_id,
        )))
    }

    /// Executes the write operation for the given partition.
    ///
    /// This function:
    /// 1. Sets up a data file writer based on the table's configuration
    /// 2. Processes input data from the child execution plan
    /// 3. Writes the data to files using the configured writer
    /// 4. Returns a stream containing information about the written data files
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let task_writer =
            TableFileWriter::try_new(&self.table, self.partition_spec.clone(), self.sort_order_id)
                .map_err(to_datafusion_error)?;

        // Get input data
        let data = execute_input_stream(
            Arc::clone(&self.input),
            self.input.schema(), // input schema may have projected column `_partition`
            partition,
            Arc::clone(&context),
        )?;

        // Create write stream
        let stream = futures::stream::once(async move {
            let mut task_writer = task_writer;
            let mut input_stream = data;

            while let Some(batch) = input_stream.next().await {
                let batch = batch?;
                task_writer
                    .write(batch)
                    .await
                    .map_err(to_datafusion_error)?;
            }

            let data_files_strs = task_writer.close().await.map_err(to_datafusion_error)?;

            written_files_batch(data_files_strs, partition as u64).map_err(dml_error)
        })
        .boxed();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.result_schema),
            stream,
        )))
    }
}

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
