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

pub mod builder;
pub mod connect_by;
pub mod data_modifying_with;
mod ddl;
pub mod display;
pub mod dml;
mod extension;
pub(crate) mod invariants;
mod merge;
pub mod multitable_insert;
pub use invariants::{InvariantLevel, assert_expected_schema, check_subquery_expr};
mod plan;
pub(crate) use plan::unnested_list_metadata;
pub mod row_counter;
mod set_operation;
pub use set_operation::{SetOperation, SetOperationKind};
pub mod shared_input;
pub mod tree_node;
pub mod written_dml;
pub mod xml_table;

pub use builder::{
    LogicalPlanBuilder, LogicalPlanBuilderOptions, LogicalTableSource, UNNAMED_TABLE,
    build_join_schema, requalify_sides_if_needed,
    table_scan, union, wrap_projection_for_join_if_necessary,
};
pub use datafusion_common::format::ExplainFormat;
pub use ddl::{
    CreateExternalTable, CreateIndex, CreateMemoryTable, CreateMemoryTableSpec,
    CreateTableInlinePartition, CreateTablePartitionBound, CreateTablePartitionBoundValue,
    CreateTablePartitionKey, CreateTablePartitionOf, CreateTablePartitioning,
    CreateTablePartitioningStrategy, CreateView, CreateViewCheckOption, CreateViewColumn,
    CreateViewNotUpdatable, CreateViewSpec, CreateViewUpdatability, DdlStatement,
};
pub use dml::{
    CarriedJunkColumns, ConflictAssignment, ConflictTarget, DmlCheckOption, DmlStatement,
    DoUpdateAction, InsertOp, OnConflict, OnConflictAction, ReturningContext,
    TargetSelectRights, WriteOp, carried_junk_column_name, carried_presence_column_name,
};
pub use merge::{
    MERGE_SOURCE_PRESENT_COLUMN, MERGE_TARGET_PRESENT_COLUMN, Merge, MergeAction,
    MergeAssignment, MergeClause, MergeClauseKind, MergeIdentityOverride,
    MergeInsertExpr, MergeInsertKind, MergeUpdateExpr, marked_present, marks_presence,
};
pub use plan::{
    Aggregate, Analyze, ColumnUnnestList, DescribeTable, Distinct, DistinctOn,
    EdgeDirection, EdgePattern, EmptyRelation, Explain, ExplainOption, Extension,
    FetchType, Filter, GraphColumn, GraphPattern, GraphPatternElement, GraphPatternExpr,
    GraphTable, Join, JoinConstraint, JoinType, JsonTable, JsonTableColumnDef,
    JsonTableErrorHandling, JsonTableQuotes, LabelExpression, Limit,
    SQL_JSON_RETURNING_METADATA_PREFIX, LogicalPlan, NodePattern, Partitioning,
    PathFinding, PathMode, PlanType, Projection, RecursiveQuery, Repartition,
    RepetitionQuantifier, RowLimiting, SkipType, Sort, StringifiedPlan, Subquery,
    SubqueryAlias, TableScan,
    TableScanRowLock, TableScanRowLockMode, TableScanRowLockWaitPolicy, TableScanStaleness,
    TableScanVersion,
    ToStringifiedPlan, Union, Unnest, Values, Window, ambiguous_column_names, projection_schema,
    values_rows_are_payload,
};

pub use display::display_schema;

pub use extension::{UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
