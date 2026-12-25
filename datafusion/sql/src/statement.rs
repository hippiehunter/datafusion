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

use sqlparser::ast::{
    CheckConstraint, ForeignKeyConstraint, PrimaryKeyConstraint, UniqueConstraint,
};
use sqlparser::ast::{
    CreateTableLikeDefaults, CreateTableLikeOption, TableLikeOptionKind,
};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::ControlFlow;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use crate::ast_walk::Walk;
use crate::cte::StatementWith;
use crate::dml_carry::{
    ReturningList, ReturningReads, ReturningScope, ReturningStatement, carry_dml_input,
    returning_output, returning_passthrough_name,
};
use crate::dml_front::{InsertConflict, InsertSource};
use crate::parser::{
    CopyFromStatement, CopyToSource, CopyToStatement, CreateExternalTable, DFParser,
    ExplainStatement, LexOrdering, Statement as DFStatement,
};
use crate::planner::{
    AssignmentStep, ContextProvider, CreateTableLikeOptions, DmlGeneratedColumns,
    DmlViewEvent, IdentNormalizer, MergeRowAction, MergeRowActions, PlannerContext,
    PlannerResult, RawAssignmentTarget, SqlToRel, ValuesAssembly, ValuesDefault,
    ViewDmlTarget, object_name_to_qualifier,
};
use crate::rule_action::{DmlRuleMode, DmlRulePlanning, RuleRowValues, WriteUnderWith};
use crate::utils::{convert_parser_span, normalize_ident};
use crate::dml_front::{check_updated_column, is_default_identifier_expr};
use crate::values::is_default_identifier;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema};
use datafusion_common::error::_plan_err;
use datafusion_common::{refusal_datafusion_err, refusal_err};
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, Constraint, Constraints, DFSchema, DFSchemaRef, DataFusionError, Diagnostic,
    MatchType, NullsDistinct, ReferentialAction, Result, ScalarValue, Span,
    TableReference, ToDFSchema, internal_err, not_impl_err, plan_datafusion_err,
    plan_err,
};
use datafusion_expr::bound_row::{RowReads, reads_bound_row, rewrite_row_reads};
use datafusion_expr::dml::{
    CONFLICT_SOURCE_COLUMN_PREFIX, ConflictAssignment, ConflictTarget, CopyFrom, CopyTo,
    DoUpdateAction, EXCLUDED, InsertOp, OnConflict, OnConflictAction, TargetSelectRights,
    written_row_schema,
};
use datafusion_expr::expr::{
    AllExpr, AnyExpr, Cast, Exists, InSubquery, QuantifiedSource, ScalarFunction,
};
use datafusion_expr::expr_rewriter::{
    normalize_col_with_schemas_and_ambiguity_check, unnormalize_col,
};
use datafusion_expr::logical_plan::builder::project;
use datafusion_expr::logical_plan::data_modifying_with::StatementCompletionNode;
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::logical_plan::{DdlStatement, TableScan, build_join_schema};
use datafusion_expr::utils::{
    expand_wildcard, expr_to_columns, exprlist_to_fields, is_system_column,
};
use datafusion_expr::{
    Analyze, BoundSqlExpression, CreateExternalTable as PlanCreateExternalTable,
    CreateIndex as PlanCreateIndex, CreateMemoryTable, CreateMemoryTableSpec,
    CreateTableInlinePartition, CreateTablePartitionBound,
    CreateTablePartitionBoundValue, CreateTablePartitionKey, CreateTablePartitionOf,
    CreateTablePartitioning, CreateTablePartitioningStrategy, CreateView,
    CreateViewCheckOption, CreateViewSpec, DescribeTable, DmlStatement, EmptyRelation,
    Explain, ExplainFormat, Expr, ExprSchemable, Filter, JoinType, LogicalPlan,
    LogicalPlanBuilder, Merge, MergeAction, MergeAssignment, MergeAssignmentTarget,
    MergeClause, MergeClauseKind, MergeIdentityOverride, MergeInsertExpr,
    MergeInsertKind, MergeUpdateExpr, PlanType, Projection, SortExpr, ToStringifiedPlan,
    WriteOp, cast, col,
};
use datafusion_expr::{Subquery, TableSource};
use sqlparser::ast::{
    self, AstBox as SQLBox, IndexColumn, IndexType, OnConflict as SqlOnConflict,
    OnConflictAction as SqlOnConflictAction, OnInsert, OrderByExpr, OrderByOptions,
    OverridingKind, ShowStatementIn, ShowStatementOptions, TableObject,
    UpdateTableFromKind, ValueWithSpan,
};

use sqlparser::ast::{
    AccessExpr, Assignment, AssignmentTarget, ColumnDef, ColumnTarget, CreateIndex,
    CreateTable, CreateTableOptions, CreateTableWithData, Delete, DescribeAlias,
    Expr as SQLExpr, ForeignKeyColumnOrPeriod, FromTable, Ident, Insert, ObjectName,
    Query, SelectItem, SetExpr, ShowCreateObject, ShowStatementFilter, SqlOption,
    Statement, Subscript, TableConstraint, TableFactor, TableWithJoins, UnaryOperator,
    Value, Visitor,
};

/// The catalog spelling of a possibly qualified name: each part's identifier
/// value (a quoted part as written, an unquoted part as the dialect folded it)
/// joined with `.`. The name's `Display` re-adds quotes and never names a
/// catalog object.
/// Per target column, the INSERT source columns that write it, each with the
/// subscript or field path below the column it assigns.
type ColumnValueSources<'a> = Vec<Vec<(usize, &'a [AccessExpr])>>;

/// The name a sequence a MERGE draws once per source row takes as a column
/// of its source, followed by its position among the statement's draws.
const MERGE_SEQUENCE_DRAW_PREFIX: &str = "__merge_sequence_draw_";

/// The parser takes `SET ROW = record` only in an UPDATE a PL/SQL unit
/// embeds, whose lowering plans it as one assignment per field of the
/// record; reaching SQL planning means that lowering did not.
fn set_row_outside_plsql<T>() -> Result<T> {
    plan_err!(
        "PL/SQL record DML outside a PL/SQL unit: UPDATE ... SET ROW = record reached SQL planning unlowered"
    )
}

fn object_name_value(name: &ObjectName) -> Result<String> {
    name.0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.as_str())
                .ok_or_else(|| {
                    refusal_datafusion_err!("42601", "expected an identifier in the name {name}")
                })
        })
        .collect::<Result<Vec<_>>>()
        .map(|parts| parts.join("."))
}

/// The columns an UPDATE's assignments write, as the statement names them:
/// each assigned column, a tuple's columns, and the column a field or
/// subscript assignment writes into. `SET ROW = record` names none.
fn assigned_columns(assignments: &[Assignment]) -> Vec<Ident> {
    assignments
        .iter()
        .flat_map(|assignment| match &assignment.target {
            AssignmentTarget::ColumnName(name) => vec![name],
            AssignmentTarget::Tuple(names) => names.iter().collect(),
            AssignmentTarget::Indirection(target) => vec![&target.column],
            AssignmentTarget::Row(_) => Vec::new(),
        })
        .filter_map(|name| {
            name.0
                .last()
                .and_then(ast::ObjectNamePart::as_ident)
                .cloned()
        })
        .collect()
}

/// Statements whose semantics are owned by the embedding database rather than
/// the relational planner. Keeping this check at the borrowed front door is
/// important: a utility command must not be cloned merely to discover that it
/// has no relational plan representation.
/// Statements the host executes itself rather than through relational
/// planning: session and transaction control, catalog DDL, privileges,
/// prepared-statement control, and SQL/MED objects. Relational planning
/// refuses them; a host that dispatches its own utility statements checks
/// this before handing a statement to the planner.
pub fn is_host_utility_statement(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Set(_)
            | Statement::RefreshMaterializedView { .. }
            | Statement::AlterMaterializedView { .. }
            | Statement::AlterTable(_)
            | Statement::CreateDomain(_)
            | Statement::DropDomain(_)
            | Statement::CreateSequence { .. }
            | Statement::AlterSequence { .. }
            | Statement::CreateAssertion(_)
            | Statement::DropAssertion(_)
            | Statement::CreateServer(_)
            | Statement::AlterServer(_)
            | Statement::DropServer(_)
            | Statement::CreateForeignDataWrapper(_)
            | Statement::AlterForeignDataWrapper(_)
            | Statement::DropForeignDataWrapper(_)
            | Statement::CreateForeignTable(_)
            | Statement::AlterForeignTable(_)
            | Statement::DropForeignTable(_)
            | Statement::CreateUserMapping(_)
            | Statement::AlterUserMapping(_)
            | Statement::DropUserMapping(_)
            | Statement::ImportForeignSchema(_)
            | Statement::CreateSchema { .. }
            | Statement::CreateDatabase { .. }
            | Statement::Drop { .. }
            | Statement::Prepare { .. }
            | Statement::Execute { .. }
            | Statement::Deallocate { .. }
            | Statement::Grant { .. }
            | Statement::Revoke { .. }
            | Statement::GrantRole { .. }
            | Statement::RevokeRole { .. }
            | Statement::StartTransaction { .. }
            | Statement::Commit { .. }
            | Statement::Savepoint { .. }
            | Statement::ReleaseSavepoint { .. }
            | Statement::Rollback { .. }
            | Statement::CreateFunction(_)
            | Statement::CreateRole(_)
            | Statement::Analyze(_)
            | Statement::Truncate(_)
            | Statement::Vacuum(_)
            | Statement::Use(_)
            | Statement::CreateProcedure { .. }
            | Statement::Call(_)
            | Statement::CreatePropertyGraph(_)
            | Statement::DropPropertyGraph(_)
            | Statement::DropFunction(_)
            | Statement::DropProcedure { .. }
    )
}

/// Lower view policy while the parser-owned statement is still in scope.
/// Consumers of the logical plan must not reparse `definition` to recover it.
fn lower_create_view_check_option(view: &ast::CreateView) -> CreateViewCheckOption {
    if let Some(option) = &view.check_option {
        return match option {
            ast::ViewCheckOption::Local => CreateViewCheckOption::Local,
            ast::ViewCheckOption::Unqualified | ast::ViewCheckOption::Cascaded => {
                CreateViewCheckOption::Cascaded
            }
        };
    }
    // Oracle's `WITH CHECK OPTION` has no LOCAL spelling: it constrains the
    // view and every view it is defined over.
    if matches!(
        view.oracle
            .as_ref()
            .and_then(|oracle| oracle.constraint.as_ref()),
        Some(ast::OracleViewConstraint::CheckOption { .. })
    ) {
        return CreateViewCheckOption::Cascaded;
    }

    let CreateTableOptions::With(options) = &view.options else {
        return CreateViewCheckOption::None;
    };
    options
        .iter()
        .find_map(|option| {
            let SqlOption::KeyValue { key, value } = option else {
                return None;
            };
            if !key.value.eq_ignore_ascii_case("check_option") {
                return None;
            }
            let value = match value {
                SQLExpr::Identifier(ident) => ident.value.clone(),
                SQLExpr::Value(value) => match &value.value {
                    Value::DoubleQuotedString(value) => value.clone(),
                    value => value
                        .string_constant()
                        .map_or_else(|| value.to_string(), String::from),
                },
                value => value.to_string(),
            };
            match value.trim().to_ascii_lowercase().as_str() {
                "local" => Some(CreateViewCheckOption::Local),
                "cascaded" => Some(CreateViewCheckOption::Cascaded),
                _ => None,
            }
        })
        .unwrap_or_default()
}

/// Distill CHECK syntax into the neutral column-name facts needed by catalog
/// consumers. This runs while sqlparser still owns the tree; downstream
/// crates receive no syntax object and never need to reconstruct one.
fn check_referenced_columns(expression: &SQLExpr) -> Vec<String> {
    struct Collector {
        columns: Vec<String>,
        seen: HashSet<String>,
    }

    impl Visitor for Collector {
        type Break = ();

        fn pre_visit_expr(&mut self, expression: &SQLExpr) -> ControlFlow<Self::Break> {
            let name = match expression {
                SQLExpr::Identifier(identifier) => Some(identifier.value.as_str()),
                SQLExpr::CompoundIdentifier(parts) => {
                    parts.last().map(|identifier| identifier.value.as_str())
                }
                _ => None,
            };
            if let Some(name) = name
                && self.seen.insert(name.to_string())
            {
                self.columns.push(name.to_string());
            }
            ControlFlow::Continue(())
        }
    }

    let mut collector = Collector {
        columns: Vec::new(),
        seen: HashSet::new(),
    };
    let _ = expression.walk(&mut collector);
    collector.columns
}

/// Collapse the ordered syntax of one `LIKE` clause into the semantic
/// property request exposed to a catalog provider.
fn lower_create_table_like_options(
    like: &ast::CreateTableLike,
) -> CreateTableLikeOptions {
    let mut options = CreateTableLikeOptions {
        defaults: matches!(like.defaults, Some(CreateTableLikeDefaults::Including)),
        ..CreateTableLikeOptions::default()
    };
    let apply = |options: &mut CreateTableLikeOptions,
                 kind: TableLikeOptionKind,
                 included: bool| {
        match kind {
            TableLikeOptionKind::Comments => options.comments = included,
            TableLikeOptionKind::Compression => options.compression = included,
            TableLikeOptionKind::Storage => options.storage = included,
            TableLikeOptionKind::Constraints => options.constraints = included,
            TableLikeOptionKind::Defaults => options.defaults = included,
            TableLikeOptionKind::Generated => options.generated = included,
            TableLikeOptionKind::Identity => options.identity = included,
            TableLikeOptionKind::Indexes => options.indexes = included,
            TableLikeOptionKind::Statistics => {}
            TableLikeOptionKind::All => {
                options.comments = included;
                options.constraints = included;
                options.defaults = included;
                options.generated = included;
                options.identity = included;
                options.indexes = included;
                options.storage = included;
                options.compression = included;
            }
        }
    };
    for option in &like.options {
        match option {
            CreateTableLikeOption::IncludingDefaults => options.defaults = true,
            CreateTableLikeOption::ExcludingDefaults => options.defaults = false,
            CreateTableLikeOption::IncludingConstraints => options.constraints = true,
            CreateTableLikeOption::ExcludingConstraints => options.constraints = false,
            CreateTableLikeOption::Including(kind) => apply(&mut options, *kind, true),
            CreateTableLikeOption::Excluding(kind) => apply(&mut options, *kind, false),
        }
    }
    options
}

/// Move ordinal constraints from one LIKE source into the combined CREATE
/// TABLE schema. Name-based checks and foreign keys need no adjustment.
fn rebase_create_table_like_constraints(
    constraints: Constraints,
    field_offset: usize,
) -> Constraints {
    Constraints::new_unverified(
        constraints
            .into_iter()
            .map(|constraint| match constraint {
                Constraint::PrimaryKey(columns) => Constraint::PrimaryKey(
                    columns
                        .into_iter()
                        .map(|column| column + field_offset)
                        .collect(),
                ),
                Constraint::Unique {
                    columns,
                    nulls_distinct,
                } => Constraint::Unique {
                    columns: columns
                        .into_iter()
                        .map(|column| column + field_offset)
                        .collect(),
                    nulls_distinct,
                },
                other => other,
            })
            .collect(),
    )
}

/// Make the planned DML target the statement's result relation before FROM,
/// USING or a MERGE source joins it. Those sources may name the same table
/// again, so the role — not the table name — identifies the rows written.
/// Descendant and partition expansion inherit the role (and an UPDATE/DELETE
/// target's lock) from this scan; every other relation stays unmarked and
/// unlocked. A target whose source inlines a logical plan — a view whose
/// INSTEAD OF triggers own the write — has no result relation scan.
fn mark_dml_result_relation(
    plan: LogicalPlan,
    role: fn(TableScan) -> TableScan,
) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::TableScan(scan) => Ok(LogicalPlan::TableScan(role(scan))),
        LogicalPlan::SubqueryAlias(alias) => {
            let input =
                mark_dml_result_relation(Arc::unwrap_or_clone(alias.input), role)?;
            datafusion_expr::SubqueryAlias::try_new(Arc::new(input), alias.alias)
                .map(LogicalPlan::SubqueryAlias)
        }
        other => Ok(other),
    }
}

/// The relation a DML target's own columns are named through in the
/// statement's expressions: its alias, or the table reference it was named by.
fn dml_target_relation(
    ident_normalizer: &IdentNormalizer,
    table: &TableReference,
    alias: Option<&ast::TableAlias>,
) -> TableReference {
    match alias {
        Some(alias) => {
            TableReference::bare(ident_normalizer.normalize(alias.name.clone()))
        }
        None => table.clone(),
    }
}

/// Apply catalog-bound view restrictions to the target scan before UPDATE
/// FROM or DELETE USING introduces any other namespace. This both preserves
/// the restriction's binding to the old target row and avoids rebuilding SQL
/// syntax merely to feed it back through the parser.
fn apply_bound_view_row_restrictions(
    plan: LogicalPlan,
    restrictions: &[BoundSqlExpression],
) -> Result<LogicalPlan> {
    let Some(predicate) = restrictions
        .iter()
        .map(|restriction| restriction.expression().clone())
        .reduce(|left, right| left.and(right))
    else {
        return Ok(plan);
    };
    let predicate = normalize_bound_view_expression(predicate, plan.schema())?;
    Ok(LogicalPlan::Filter(Filter::try_new(
        predicate,
        Arc::new(plan),
    )?))
}

/// The name an UPDATE or DELETE reads its target row under: the alias the
/// statement gives the target, which hides the relation's own name, else a
/// view target's name or the table's (`target_relation`).
fn view_row_relation(
    view_target: Option<&ViewDmlTarget>,
    target_relation: &TableReference,
    alias: Option<&ast::TableAlias>,
) -> TableReference {
    match (view_target, alias) {
        (Some(target), None) => TableReference::bare(target.view_name.clone()),
        _ => target_relation.clone(),
    }
}

/// Build a temporary read-only row shape for expressions written against a
/// view, its columns named under `view_qualifier`, the name the statement
/// gives its target (its alias, else the view's name). The projection is
/// used only while binding SQL syntax: the resulting expression is
/// substituted back onto the base plan before the DML plan is constructed,
/// so no view-shaped plan or parser value crosses the frontend boundary.
fn view_expression_scope_under(
    plan: &LogicalPlan,
    target_width: usize,
    target: &ViewDmlTarget,
    view_qualifier: &TableReference,
) -> Result<LogicalPlan> {
    let target_schema = schema_prefix(plan.schema(), target_width)?;
    let mut expressions = Vec::with_capacity(
        target.read_expressions.len()
            + plan.schema().fields().len().saturating_sub(target_width),
    );
    for (name, expression) in &target.read_expressions {
        let expression = normalize_bound_view_expression(
            expression.expression().clone(),
            &target_schema,
        )?;
        expressions.push(expression.alias_qualified(Some(view_qualifier.clone()), name));
    }
    // UPDATE FROM and DELETE USING introduce additional relations. Retain
    // those fields in the binding-only scope after replacing the target
    // relation's fields with the view's public row.
    expressions.extend(
        plan.schema()
            .iter()
            .skip(target_width)
            .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field)))),
    );
    project(plan.clone(), expressions)
}

fn schema_prefix(schema: &DFSchema, width: usize) -> Result<DFSchema> {
    DFSchema::new_with_metadata(
        schema
            .iter()
            .take(width)
            .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
            .collect(),
        schema.metadata().clone(),
    )
}

/// Each view column's read over the base row, the first `target_width`
/// columns of `base_schema`, by the view column's name: what a RETURNING
/// list that names the view's columns reads in the base row images.
fn view_row_reads(
    target: &ViewDmlTarget,
    base_schema: &DFSchema,
    target_width: usize,
) -> Result<HashMap<String, Expr>> {
    let target_schema = schema_prefix(base_schema, target_width)?;
    target
        .read_expressions
        .iter()
        .map(|(name, expression)| {
            normalize_bound_view_expression(
                expression.expression().clone(),
                &target_schema,
            )
            .map(|expression| (name.clone(), expression))
        })
        .collect()
}

/// `expression`, over the base relation's row, over the columns of `schema`,
/// the scan the statement reads that row from. Its subqueries read the row
/// under the scan's name too.
fn normalize_bound_view_expression(expression: Expr, schema: &DFSchema) -> Result<Expr> {
    let mut using_columns = HashSet::new();
    expr_to_columns(&expression, &mut using_columns)?;
    let expression = normalize_col_with_schemas_and_ambiguity_check(
        expression,
        &[&[schema]],
        &[using_columns.into()],
    )?;
    rewrite_row_reads(expression, &ScannedRow(schema))
}

/// The base relation's row as a statement scans it.
struct ScannedRow<'a>(&'a DFSchema);

impl RowReads for ScannedRow<'_> {
    fn is_row(&self, column: &Column) -> bool {
        reads_bound_row(column)
    }

    fn read(&self, column: &Column) -> Result<Expr> {
        if !reads_bound_row(column) {
            return Ok(Expr::Column(column.clone()));
        }
        Ok(Expr::Column(Column::from(
            self.0.qualified_field_with_unqualified_name(&column.name)?,
        )))
    }

    fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
        let (_, field) = self.0.qualified_field_from_column(column)?;
        Ok((Arc::clone(field), column.clone()))
    }
}

/// The row of an updatable view as the statement writing through it reads
/// it, each column of it computed from the base relation's row.
struct ViewRow<'a> {
    /// The name the statement reads the view's row under.
    qualifier: &'a str,
    /// What each column of the view is over `base`, by its name.
    reads: HashMap<String, Expr>,
    /// The base relation's columns, as the statement scans them.
    base: DFSchema,
}

impl RowReads for ViewRow<'_> {
    fn is_row(&self, column: &Column) -> bool {
        column
            .relation
            .as_ref()
            .is_none_or(|relation| relation.table() == self.qualifier)
            && self.reads.contains_key(&column.name)
    }

    fn read(&self, column: &Column) -> Result<Expr> {
        Ok(match self.reads.get(&column.name) {
            Some(read) if self.is_row(column) => read.clone(),
            _ => Expr::Column(column.clone()),
        })
    }

    fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
        let (_, field) = self.base.qualified_field_from_column(column)?;
        Ok((Arc::clone(field), column.clone()))
    }
}

/// Replace columns bound against [`view_expression_scope_under`] under
/// `view_qualifier`, the name the statement reads its view target under,
/// with the catalog's semantic read expressions over the real base plan.
fn substitute_bound_view_reads(
    expression: Expr,
    target: &ViewDmlTarget,
    view_qualifier: &TableReference,
    base_schema: &DFSchema,
    target_width: usize,
) -> Result<Expr> {
    substitute_bound_view_reads_under(
        expression,
        target,
        view_qualifier.table(),
        base_schema,
        target_width,
    )
}

/// [`substitute_bound_view_reads`] for expressions bound against
/// [`view_expression_scope_under`], whose view columns are named under
/// `view_qualifier`.
fn substitute_bound_view_reads_under(
    expression: Expr,
    target: &ViewDmlTarget,
    view_qualifier: &str,
    base_schema: &DFSchema,
    target_width: usize,
) -> Result<Expr> {
    let base = schema_prefix(base_schema, target_width)?;
    let reads = target
        .read_expressions
        .iter()
        .map(|(name, expression)| {
            normalize_bound_view_expression(expression.expression().clone(), &base)
                .map(|expression| (name.clone(), expression))
        })
        .collect::<Result<HashMap<_, _>>>()?;
    rewrite_row_reads(
        expression,
        &ViewRow {
            qualifier: view_qualifier,
            reads,
            base,
        },
    )
}

/// Substitute a RETURNING list while preserving the names derived in the
/// public view scope. A plain `RETURNING alias` must not acquire the base
/// column's spelling merely because its semantic expression is a base column.
fn substitute_bound_view_returning(
    expressions: Vec<Expr>,
    binding_source: &LogicalPlan,
    target: &ViewDmlTarget,
    view_qualifier: &TableReference,
    base_schema: &DFSchema,
    target_width: usize,
) -> Result<Vec<Expr>> {
    let output_fields = exprlist_to_fields(expressions.iter(), binding_source)?;
    let expressions = expressions
        .into_iter()
        .zip(output_fields)
        .map(|(expression, (_, field))| {
            let expression = substitute_bound_view_reads(
                expression,
                target,
                view_qualifier,
                base_schema,
                target_width,
            )?;
            Ok(match expression {
                Expr::Alias(alias) => Expr::Alias(alias),
                other if other.schema_name().to_string() == field.name().as_str() => {
                    other
                }
                other => other.alias(field.name()),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(expressions)
}

/// A quoted reference to `field` of the relation `qualifier`, as the
/// expression planner reads one back.
fn column_reference(qualifier: Option<&TableReference>, field: &Field) -> SQLExpr {
    let quoted = |name: &str| Ident::with_quote('"', name);
    let mut parts = Vec::with_capacity(4);
    if let Some(qualifier) = qualifier {
        if let Some(catalog) = qualifier.catalog() {
            parts.push(quoted(catalog));
        }
        if let Some(schema) = qualifier.schema() {
            parts.push(quoted(schema));
        }
        parts.push(quoted(qualifier.table()));
    }
    parts.push(quoted(field.name()));
    if parts.len() == 1 {
        SQLExpr::Identifier(parts.remove(0))
    } else {
        SQLExpr::CompoundIdentifier(parts)
    }
}

fn ident_to_string(ident: &Ident) -> String {
    normalize_ident(ident.to_owned())
}

fn object_name_to_string(object_name: &ObjectName) -> String {
    object_name
        .0
        .iter()
        .map(|object_name_part| {
            object_name_part
                .as_ident()
                // This string-only helper substitutes an empty component for non-identifiers
                // because its callers do not accept a fallible result.
                .map_or_else(String::new, ident_to_string)
        })
        .collect::<Vec<String>>()
        .join(".")
}

/// The RETURNING list `returning` writes, with the names its WITH clause
/// gives the before and after rows. An OraDB `RETURNING ... INTO` stores the
/// row the list computes in the procedural unit's variables or binds, which
/// the unit does; the statement plans the list alone.
fn returning_clause_items(
    returning: Option<&ast::ReturningClause>,
) -> Option<ReturningList<'_>> {
    returning.map(|returning| ReturningList {
        items: &returning.expressions,
        row_aliases: returning.row_aliases.as_deref().unwrap_or_default(),
    })
}

/// The RETURNING list of a write retargeted through a view: the list the
/// retargeting carried, under the WITH clause of the list it was given.
fn rewritten_returning<'a>(
    items: Option<&'a [SelectItem]>,
    written: Option<ReturningList<'a>>,
) -> Option<ReturningList<'a>> {
    items.map(|items| ReturningList {
        items,
        row_aliases: written.map_or(&[], |written| written.row_aliases),
    })
}

/// Internal columns Gantry injects into a DML target's source schema (`_rowid`
/// surrogate key for PK-less tables, `ctid` physical row id). They are not
/// user-visible and must be excluded from `RETURNING *` expansion, otherwise a
/// `RETURNING *` on such a target would leak them to the client and desync the
/// output schema from the user-visible column-index resolution.
const GANTRY_HIDDEN_DML_COLUMNS: [&str; 2] = ["_rowid", "ctid"];

pub(crate) fn is_gantry_hidden_dml_column(name: &str) -> bool {
    GANTRY_HIDDEN_DML_COLUMNS.contains(&name)
}

/// Restate every column qualified by `from` under `to`, leaving the rest alone.
fn rename_column_qualifier(expr: Expr, from: &TableReference, to: &str) -> Result<Expr> {
    if from.table() == to {
        return Ok(expr);
    }
    expr.transform(|expr| match expr {
        Expr::Column(column)
            if column
                .relation
                .as_ref()
                .is_some_and(|relation| relation.resolved_eq(from)) =>
        {
            Ok(Transformed::yes(Expr::Column(Column::new(
                Some(TableReference::bare(to)),
                column.name,
            ))))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
}

/// Rewrite RETURNING expressions over the DML source into expressions over the
/// written row. `target_relation` is the name the target's own columns carry
/// in the source: its alias when it has one, which then hides the table's
/// name, so `UPDATE t AS x ... FROM t` reads `t.v` from the FROM relation.
fn rewrite_update_returning_exprs(
    exprs: Vec<Expr>,
    source_schema: &DFSchema,
    target_column_names: &HashSet<String>,
    target_relation: &TableReference,
) -> Result<(Vec<Expr>, Vec<Expr>)> {
    let mut passthrough_aliases: HashMap<Column, String> = HashMap::new();
    let mut passthrough_exprs: Vec<Expr> = Vec::new();
    let mut next_passthrough_idx = 0usize;
    let mut rewritten_exprs = Vec::with_capacity(exprs.len());

    for expr in exprs {
        // The output keeps the name the user's expression had; a joined-source
        // column is renamed to its passthrough slot below and must not leak
        // that slot's name into the result set. It keeps its relation too, so
        // `RETURNING *` over a target and a FROM relation that share a column
        // name lists both.
        let (output_relation, output_name) = match &expr {
            Expr::Alias(alias) => (None, alias.name.clone()),
            Expr::Column(column) => (column.relation.clone(), column.name.clone()),
            other => (None, other.schema_name().to_string()),
        };
        let rewritten = expr
            .transform_up(|node| {
                let Expr::Column(column) = node else {
                    return Ok(Transformed::no(node));
                };

                let relation_is_target = column
                    .relation
                    .as_ref()
                    .is_some_and(|relation| relation.resolved_eq(target_relation));

                // After UPDATE, RETURNING should observe target-table columns as their
                // post-update values. These live in the projected DML input as unqualified
                // columns named after the target table fields.
                if target_column_names.contains(&column.name)
                    && (column.relation.is_none() || relation_is_target)
                {
                    return Ok(Transformed::yes(Expr::Column(Column::from_name(
                        column.name,
                    ))));
                }

                let resolved_column =
                    match source_schema.qualified_field_from_column(&column) {
                        Ok((qualifier, field)) => Column::from((qualifier, field)),
                        Err(_) => column.clone(),
                    };

                let passthrough_alias = if let Some(alias) =
                    passthrough_aliases.get(&resolved_column)
                {
                    alias.clone()
                } else {
                    let alias = returning_passthrough_name(next_passthrough_idx);
                    next_passthrough_idx += 1;
                    passthrough_aliases.insert(resolved_column.clone(), alias.clone());
                    passthrough_exprs
                        .push(Expr::Column(resolved_column).alias(alias.clone()));
                    alias
                };

                Ok(Transformed::yes(Expr::Column(Column::from_name(
                    passthrough_alias,
                ))))
            })?
            .data;
        let rewritten = match rewritten {
            Expr::Alias(alias) => Expr::Alias(alias),
            other if other.schema_name().to_string() == output_name => other,
            other => other.alias_qualified(output_relation, output_name),
        };
        rewritten_exprs.push(rewritten);
    }

    Ok((rewritten_exprs, passthrough_exprs))
}

fn expr_contains_subquery(expr: &Expr) -> Result<bool> {
    expr.exists(|node| Ok(node.subquery().is_some()))
}

/// A RETURNING expression that contains a subquery is evaluated in the
/// source plan, where subquery unnesting can see it, and reaches RETURNING
/// as one more passthrough column. Returns the RETURNING list with those
/// expressions replaced by their passthrough column (keeping the output
/// name) and the projections to append to the source plan.
fn lift_subquery_returning_exprs(
    exprs: Vec<Expr>,
    first_passthrough_idx: usize,
) -> Result<(Vec<Expr>, Vec<Expr>)> {
    let mut lifted = Vec::new();
    let mut rewritten = Vec::with_capacity(exprs.len());
    for expr in exprs {
        if !expr_contains_subquery(&expr)? {
            rewritten.push(expr);
            continue;
        }
        let (inner, output_name) = match expr {
            Expr::Alias(alias) => (*alias.expr, alias.name),
            other => {
                let name = other.schema_name().to_string();
                (other, name)
            }
        };
        let passthrough =
            returning_passthrough_name(first_passthrough_idx + lifted.len());
        lifted.push(inner.alias(passthrough.clone()));
        rewritten.push(Expr::Column(Column::from_name(passthrough)).alias(output_name));
    }
    Ok((rewritten, lifted))
}

/// Widen `source` with `lifted` expressions computed over its current
/// output, keeping every existing column in place.
fn project_with_lifted_exprs(
    source: LogicalPlan,
    lifted: Vec<Expr>,
) -> Result<LogicalPlan> {
    if lifted.is_empty() {
        return Ok(source);
    }
    // The lifted expressions read the projected row by name. Folding them
    // into that projection keeps the DML input one projection over its
    // relation, the shape the mutation lowering reads assignments from.
    if let LogicalPlan::Projection(projection) = source {
        let outputs: HashMap<String, Expr> = projection
            .expr
            .iter()
            .map(|expr| {
                let inner = match expr {
                    Expr::Alias(alias) => alias.expr.as_ref().clone(),
                    other => other.clone(),
                };
                (expr.schema_name().to_string(), inner)
            })
            .collect();
        let mut exprs = projection.expr.clone();
        for expr in lifted {
            let folded = expr
                .transform_up(|node| {
                    if let Expr::Column(column) = &node
                        && column.relation.is_none()
                        && let Some(inner) = outputs.get(&column.name)
                    {
                        return Ok(Transformed::yes(inner.clone()));
                    }
                    Ok(Transformed::no(node))
                })?
                .data;
            exprs.push(folded);
        }
        return project(Arc::unwrap_or_clone(projection.input), exprs);
    }
    let mut exprs: Vec<Expr> = source
        .schema()
        .iter()
        .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
        .collect();
    exprs.extend(lifted);
    project(source, exprs)
}

/// The columns `*` lists for the relations an UPDATE's FROM, a DELETE's
/// USING or a MERGE's source joins beside the target, whose row fills the
/// first `target_width` columns of `scope`. System columns and the columns
/// a USING join merges away are not listed.
pub(crate) fn joined_relation_columns(
    scope: &LogicalPlan,
    target_width: usize,
) -> Result<Vec<Column>> {
    let listed = expand_wildcard(scope.schema(), scope, None)?
        .into_iter()
        .map(|expr| match expr {
            Expr::Column(column) => Ok(column),
            other => internal_err!("wildcard expanded to the non-column {other}"),
        })
        .collect::<Result<HashSet<_>>>()?;
    Ok(scope
        .schema()
        .iter()
        .skip(target_width)
        .map(Column::from)
        .filter(|column| listed.contains(column))
        .collect())
}

fn multiple_assignments_err<T>(column: &str) -> Result<T> {
    refusal_err!("42601", "multiple assignments to same column \"{column}\"")
}

/// Where a MERGE `INSERT` arm's columns take their defaults from, and which
/// written values its `OVERRIDING` clause discards.
struct MergeInsertDefaults<'a> {
    table_source: &'a dyn TableSource,
    generated: Option<&'a DmlGeneratedColumns>,
    overriding: Option<MergeIdentityOverride>,
    /// For a MERGE into a view, the view's own defaults, keyed by base
    /// column; they replace the base relation's.
    view_defaults: &'a [(String, BoundSqlExpression)],
}

impl MergeInsertDefaults<'_> {
    /// `OVERRIDING USER VALUE` replaces what the statement wrote for an
    /// identity column with the column's default. A serial or `DEFAULT
    /// nextval(...)` column is no identity and keeps its written value.
    fn discards_written_value(&self, column: &str) -> bool {
        matches!(self.overriding, Some(MergeIdentityOverride::UserValue))
            && self.generated.is_some_and(|generated| {
                generated.identity.iter().any(|identity| identity == column)
            })
    }

    /// The column's default: the view's default when the arm writes through
    /// a view that has one, else its planner default, else the bound draw of
    /// the sequence behind it, else NULL. A MERGE arm's kernel writes the
    /// row it is handed, so the draw a plain INSERT leaves to the host
    /// stands in the row here, where the rewriter puts it. The value that
    /// replaces a discarded one is the identity column's own, whatever
    /// default the view has.
    fn column_default(&self, column: &str) -> Expr {
        self.view_defaults
            .iter()
            .find(|(name, _)| name == column)
            .filter(|_| !self.discards_written_value(column))
            .map(|(_, expression)| expression.expression().clone())
            .or_else(|| self.table_source.get_column_default(column).cloned())
            .or_else(|| {
                self.generated
                    .and_then(|generated| generated.explicit_default(column))
            })
            .unwrap_or(Expr::Literal(ScalarValue::Null, None))
    }
}

/// Rebase a catalog-bound row expression onto a statement's semantic values.
/// Generated expressions are bound once against their owning table; UPDATE,
/// MERGE, and ON CONFLICT provide the would-be new value for every referenced
/// row column here without reconstructing SQL syntax.
fn substitute_bound_row_columns(
    expression: &BoundSqlExpression,
    values: &HashMap<String, Expr>,
) -> Result<Expr> {
    expression
        .expression()
        .clone()
        .transform_up(|expression| {
            let Expr::Column(column) = &expression else {
                return Ok(Transformed::no(expression));
            };
            Ok(match values.get(&column.name) {
                Some(replacement) => Transformed::yes(replacement.clone()),
                None => Transformed::no(expression),
            })
        })
        .map(|transformed| transformed.data)
}

fn expression_without_alias(expression: &Expr) -> Expr {
    match expression {
        Expr::Alias(alias) => alias.expr.as_ref().clone(),
        _ => expression.clone(),
    }
}

/// Construct `TableConstraint`(s) for the given columns by iterating over
/// `columns` and extracting individual inline constraint definitions.
fn calc_inline_constraints_from_columns(columns: &[ColumnDef]) -> Vec<TableConstraint> {
    inline_constraints(columns.iter().map(column_def_options))
}

/// A declared column's name and its options.
fn column_def_options(column: &ColumnDef) -> (&Ident, &[ast::ColumnOptionDef]) {
    (&column.name, column.options.as_slice())
}

/// The table constraints the column options of `columns`, each a column's
/// name and its options, declare.
fn inline_constraints<'a>(
    columns: impl IntoIterator<Item = (&'a Ident, &'a [ast::ColumnOptionDef])>,
) -> Vec<TableConstraint> {
    let mut constraints = vec![];
    for (column_name, options) in columns {
        for ast::ColumnOptionDef { name, option } in options {
            match option {
                ast::ColumnOption::Unique(unique_constraint) => {
                    // Create a new UniqueConstraint with the column from this definition
                    let column_expr = IndexColumn {
                        column: OrderByExpr {
                            expr: SQLExpr::Identifier(column_name.clone()),
                            options: OrderByOptions {
                                asc: None,
                                nulls_first: None,
                            },
                            with_fill: None,
                            using: None,
                        },
                        operator_class: None,
                    };
                    constraints.push(TableConstraint::Unique(UniqueConstraint {
                        name: name.clone(),
                        index_name: unique_constraint.index_name.clone(),
                        index_type_display: unique_constraint.index_type_display,
                        index_type: unique_constraint.index_type.clone(),
                        columns: vec![column_expr],
                        index_options: unique_constraint.index_options.clone(),
                        characteristics: unique_constraint.characteristics,
                        nulls_distinct: unique_constraint.nulls_distinct.clone(),
                        period_without_overlaps: unique_constraint
                            .period_without_overlaps
                            .clone(),
                        index_details: unique_constraint.index_details.clone(),
                    }));
                }
                ast::ColumnOption::PrimaryKey(pk_constraint) => {
                    let column_expr = IndexColumn {
                        column: OrderByExpr {
                            expr: SQLExpr::Identifier(column_name.clone()),
                            options: OrderByOptions {
                                asc: None,
                                nulls_first: None,
                            },
                            with_fill: None,
                            using: None,
                        },
                        operator_class: None,
                    };
                    constraints.push(TableConstraint::PrimaryKey(PrimaryKeyConstraint {
                        name: name.clone(),
                        index_name: pk_constraint.index_name.clone(),
                        index_type: pk_constraint.index_type.clone(),
                        columns: vec![column_expr],
                        index_options: pk_constraint.index_options.clone(),
                        characteristics: pk_constraint.characteristics,
                        index_details: pk_constraint.index_details.clone(),
                        period_without_overlaps: None,
                    }));
                }
                ast::ColumnOption::ForeignKey(fk_constraint) => {
                    constraints.push(TableConstraint::ForeignKey(ForeignKeyConstraint {
                        name: name.clone(),
                        index_name: fk_constraint.index_name.clone(),
                        columns: vec![ForeignKeyColumnOrPeriod::Column(
                            column_name.clone(),
                        )],
                        foreign_table: fk_constraint.foreign_table.clone(),
                        referred_columns: fk_constraint.referred_columns.clone(),
                        on_delete: fk_constraint.on_delete,
                        on_update: fk_constraint.on_update,
                        match_kind: fk_constraint.match_kind,
                        characteristics: fk_constraint.characteristics,
                        on_delete_columns: fk_constraint.on_delete_columns.clone(),
                    }));
                }
                ast::ColumnOption::Check(check_constraint) => {
                    constraints.push(TableConstraint::Check(CheckConstraint {
                        name: name.clone(),
                        expr: check_constraint.expr.clone(),
                        characteristics: check_constraint.characteristics,
                        open_paren: check_constraint.open_paren.clone(),
                        close_paren: check_constraint.close_paren.clone(),
                    }));
                }
                // Other options are not constraint related.
                ast::ColumnOption::Default(..)
                | ast::ColumnOption::DefaultOnNull(_)
                | ast::ColumnOption::Null
                | ast::ColumnOption::NotNull
                | ast::ColumnOption::DialectSpecific(_)
                | ast::ColumnOption::CharacterSet(_)
                | ast::ColumnOption::Generated { .. }
                | ast::ColumnOption::Comment(_)
                | ast::ColumnOption::Options(_)
                | ast::ColumnOption::OnUpdate(_)
                | ast::ColumnOption::Identity(_)
                | ast::ColumnOption::Srid(_)
                | ast::ColumnOption::Collation(_)
                | ast::ColumnOption::Invisible
                | ast::ColumnOption::NotNullNoInherit
                | ast::ColumnOption::Storage(_)
                | ast::ColumnOption::Compression(_)
                | ast::ColumnOption::ConstraintAttribute(..)
                | ast::ColumnOption::GenericOptions(_) => {}
            }
        }
    }
    constraints
}

impl SqlToRel<'_> {
    /// Bind WHERE before projecting away the other occurrences. Only the
    /// target occurrence's identities cross into the write scan.
    #[expect(clippy::too_many_arguments)]
    fn join_view_rows(
        &self,
        scan: LogicalPlan,
        rows: &(Arc<LogicalPlan>, String),
        read_relation: &TableReference,
        target_relation: &TableReference,
        predicate: Option<&SQLExpr>,
        planner_context: &mut PlannerContext,
        columns: &mut Vec<String>,
    ) -> Result<(LogicalPlan, TargetSelectRights)> {
        let body = LogicalPlan::SubqueryAlias(datafusion_expr::SubqueryAlias::try_new(
            Arc::clone(&rows.0),
            read_relation.clone(),
        )?);
        let width = body
            .schema()
            .fields()
            .len()
            .checked_sub(1)
            .ok_or_else(|| plan_datafusion_err!("join view has no row identity"))?;
        let identity = Expr::Column(Column::from(body.schema().qualified_field(width)));
        let mut body = LogicalPlanBuilder::from(body);
        let mut rights = TargetSelectRights::NotRequired;
        if let Some(predicate) = predicate {
            let schema = schema_prefix(body.schema(), width)?;
            let predicate = self.sql_to_expr_ref(predicate, &schema, planner_context)?;
            let predicate = self.plan_condition_expr(predicate, "WHERE", &schema)?;
            rights = TargetSelectRights::reading_and_recording(
                read_relation,
                [&predicate],
                columns,
            )?;
            body = body.filter(predicate)?;
        }
        let ids = body.project([identity])?.build()?;
        let base = Expr::Column(Column::new(Some(target_relation.clone()), &rows.1));
        let predicate = datafusion_expr::in_subquery(base, Arc::new(ids));
        Ok((self.qualify_dml_rows(scan, predicate)?, rights))
    }

    fn plan_create_table_partition_bound_value(
        &self,
        value: ast::Expr,
        planner_context: &mut PlannerContext,
    ) -> Result<CreateTablePartitionBoundValue> {
        if let ast::Expr::Identifier(identifier) = &value {
            if identifier.value.eq_ignore_ascii_case("minvalue") {
                return Ok(CreateTablePartitionBoundValue::MinValue);
            }
            if identifier.value.eq_ignore_ascii_case("maxvalue") {
                return Ok(CreateTablePartitionBoundValue::MaxValue);
            }
        }
        self.plan_create_table_partition_bound_expr(value, planner_context)
            .map(CreateTablePartitionBoundValue::Expr)
    }

    fn plan_create_table_partition_bound_expr(
        &self,
        value: ast::Expr,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let schema = DFSchema::empty();
        let bound = self.sql_to_expr(value, &schema, planner_context);
        self.context_provider
            .validate_partition_bound_expression(bound, &schema)
    }

    fn plan_create_table_partition_of(
        &self,
        parent: Option<ObjectName>,
        bound: Option<ast::PartitionBoundSpec>,
    ) -> Result<Option<CreateTablePartitionOf>> {
        let Some(parent) = parent else {
            return Ok(None);
        };
        let bound = bound.ok_or_else(|| {
            DataFusionError::Plan(
                "PARTITION OF is missing its partition bound".to_string(),
            )
        })?;
        Ok(Some(CreateTablePartitionOf {
            parent: self.object_name_to_table_reference(parent)?,
            bound: self.plan_partition_bound(bound)?,
        }))
    }

    /// Bind a CREATE, ATTACH or SPLIT partition bound without a row scope.
    pub fn plan_partition_bound(
        &self,
        bound: ast::PartitionBoundSpec,
    ) -> Result<CreateTablePartitionBound> {
        let mut planner_context = PlannerContext::without_parameters()
            .with_forbidden_subquery_position(Some("partition bound"));
        Ok(match bound {
            ast::PartitionBoundSpec::Range { from, to } => {
                CreateTablePartitionBound::Range {
                    lower: from
                        .into_iter()
                        .map(|value| {
                            self.plan_create_table_partition_bound_value(
                                value,
                                &mut planner_context,
                            )
                        })
                        .collect::<Result<Vec<_>>>()?,
                    upper: to
                        .into_iter()
                        .map(|value| {
                            self.plan_create_table_partition_bound_value(
                                value,
                                &mut planner_context,
                            )
                        })
                        .collect::<Result<Vec<_>>>()?,
                }
            }
            ast::PartitionBoundSpec::List { values } => CreateTablePartitionBound::List {
                values: values
                    .into_iter()
                    .map(|value| {
                        let values = match value {
                            ast::Expr::Tuple(values, _) => values,
                            value => vec![value],
                        };
                        values
                            .into_iter()
                            .map(|value| {
                                self.plan_create_table_partition_bound_expr(
                                    value,
                                    &mut planner_context,
                                )
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?,
            },
            ast::PartitionBoundSpec::Hash { modulus, remainder } => {
                CreateTablePartitionBound::Hash { modulus, remainder }
            }
            ast::PartitionBoundSpec::Default => CreateTablePartitionBound::Default,
        })
    }

    fn plan_create_table_partitioning(
        &self,
        partition_by: Option<ast::PartitionByClause>,
        schema: &DFSchema,
    ) -> Result<Option<CreateTablePartitioning>> {
        let Some(partition_by) = partition_by else {
            return Ok(None);
        };
        if partition_by.interval.is_some() {
            return not_impl_err!("Oracle interval partitioning is not supported");
        }
        let strategy = match partition_by.strategy {
            ast::PartitionStrategy::Range => CreateTablePartitioningStrategy::Range,
            ast::PartitionStrategy::List => CreateTablePartitioningStrategy::List,
            ast::PartitionStrategy::Hash => CreateTablePartitioningStrategy::Hash,
            ast::PartitionStrategy::Reference => {
                return not_impl_err!("reference partitioning is not supported");
            }
        };
        let mut keys = Vec::with_capacity(partition_by.columns.len());
        let mut key_context = PlannerContext::without_parameters()
            .with_forbidden_subquery_position(Some("partition key expression"));
        for key in partition_by.columns {
            let (column_name, sql_expr) = match key.column_or_expr {
                ast::PartitionKeyExpr::Column(identifier) => {
                    // A key column is a column of the table being created,
                    // never an outer reference or a whole-row value.
                    let name = self.ident_normalizer.normalize(identifier.clone());
                    let exists = schema.has_column_with_unqualified_name(&name)
                        || self
                            .context_provider
                            .resolve_unquoted_column_name(&identifier, schema)
                            .is_some_and(|provider_name| {
                                schema.has_column_with_unqualified_name(&provider_name)
                            });
                    if !exists {
                        let error =
                            datafusion_common::unqualified_field_not_found(&name, schema);
                        if let Some(refusal) = self
                            .context_provider
                            .partition_key_reference_refusal(&error, schema, true)
                        {
                            return Err(refusal);
                        }
                        return Err(sqlstate_datafusion_err(
                            "42703",
                            format!(
                                "column \"{name}\" named in partition key does not exist"
                            ),
                        ));
                    }
                    (
                        Some(identifier.value.clone()),
                        SQLExpr::Identifier(identifier),
                    )
                }
                ast::PartitionKeyExpr::Expr(expr) => (None, expr),
            };
            let expr = self
                .sql_to_expr(sql_expr, schema, &mut key_context)
                .map_err(|error| {
                    self.context_provider
                        .partition_key_reference_refusal(&error, schema, false)
                        .unwrap_or(error)
                })?;
            let result_type = expr.get_type(schema)?;
            // The key is evaluated against rows of whichever relation it
            // routes, so it keeps no table qualifier of its own.
            let expr = unnormalize_col(expr)?;
            keys.push(CreateTablePartitionKey {
                column_name,
                expr,
                result_type,
                opclass: key
                    .opclass
                    .map(|name| object_name_value(&name))
                    .transpose()?,
                collation: key
                    .collation
                    .map(|name| object_name_value(&name))
                    .transpose()?,
            });
        }
        let partitions =
            self.plan_inline_partitions(keys.len(), partition_by.partitions)?;
        Ok(Some(CreateTablePartitioning {
            strategy,
            keys,
            partitions,
        }))
    }

    /// Oracle's inline partition definitions of a table partitioned by
    /// `key_count` key columns, each with the bound a PostgreSQL `PARTITION
    /// OF` declares to hold the same rows, planned as that bound is: a range
    /// partition holds the keys from the previous partition's `VALUES LESS
    /// THAN` bound (the first partition's, from MINVALUE) up to its own, and
    /// `MAXVALUE` is unbounded; a list partition holds its values, or every
    /// key no other partition holds for `VALUES (DEFAULT)`; the hash
    /// partition at position `i` of `n` holds the keys of remainder `i`
    /// modulo `n`.
    fn plan_inline_partitions(
        &self,
        key_count: usize,
        definitions: Vec<ast::OraclePartitionDefinition>,
    ) -> Result<Vec<CreateTableInlinePartition>> {
        let mut planner_context = PlannerContext::without_parameters()
            .with_forbidden_subquery_position(Some("partition bound"));
        let modulus = definitions.len() as u64;
        let mut lower = vec![CreateTablePartitionBoundValue::MinValue; key_count];
        let mut partitions = Vec::with_capacity(definitions.len());
        for (position, definition) in definitions.into_iter().enumerate() {
            let [ast::ObjectNamePart::Identifier(name)] = definition.name.0.as_slice()
            else {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    format!(
                        "partition name {} is not an unqualified identifier",
                        definition.name
                    ),
                ));
            };
            let name = self.ident_normalizer.normalize(name.clone());
            let bound = match definition.bound {
                ast::OraclePartitionBound::LessThan(values) => {
                    let upper = values
                        .into_iter()
                        .map(|value| {
                            self.plan_create_table_partition_bound_value(
                                value,
                                &mut planner_context,
                            )
                        })
                        .collect::<Result<Vec<_>>>()?;
                    CreateTablePartitionBound::Range {
                        lower: std::mem::replace(&mut lower, upper.clone()),
                        upper,
                    }
                }
                ast::OraclePartitionBound::In(values) => {
                    CreateTablePartitionBound::List {
                        values: values
                            .into_iter()
                            .map(|value| {
                                let values = match value {
                                    ast::Expr::Tuple(values, _) => values,
                                    value => vec![value],
                                };
                                values
                                    .into_iter()
                                    .map(|value| {
                                        self.plan_create_table_partition_bound_expr(
                                            value,
                                            &mut planner_context,
                                        )
                                    })
                                    .collect::<Result<Vec<_>>>()
                            })
                            .collect::<Result<Vec<_>>>()?,
                    }
                }
                ast::OraclePartitionBound::Default => CreateTablePartitionBound::Default,
                ast::OraclePartitionBound::Hash => CreateTablePartitionBound::Hash {
                    modulus,
                    remainder: position as u64,
                },
            };
            partitions.push(CreateTableInlinePartition { name, bound });
        }
        Ok(partitions)
    }

    /// Generate a logical plan from an DataFusion SQL statement
    pub fn statement_to_plan(&self, statement: DFStatement) -> Result<LogicalPlan> {
        match statement {
            DFStatement::CreateExternalTable(s) => self.external_table_to_plan(s),
            DFStatement::Statement(s) => self.sql_statement_to_plan(*s),
            DFStatement::CopyTo(s) => self.copy_to_plan(s),
            DFStatement::CopyFrom(s) => self.copy_from_plan(s),
            DFStatement::Explain(ExplainStatement {
                verbose,
                analyze,
                format,
                statement,
            }) => self.explain_to_plan(
                verbose,
                analyze,
                format,
                *statement,
                &mut PlannerContext::new(),
            ),
            DFStatement::Reset(_) => {
                not_impl_err!("utility statements must bypass relational SQL planning")
            }
        }
    }

    /// Generate a logical plan from an SQL statement
    pub fn sql_statement_to_plan(&self, statement: Statement) -> Result<LogicalPlan> {
        self.sql_statement_to_plan_with_context_impl(
            statement,
            &mut PlannerContext::new(),
        )
    }

    /// Generate a logical plan while borrowing an SQL statement.
    ///
    /// The returned plan owns all translated semantic data and never retains
    /// the syntax reference. Query and DML traversal stays borrowed; branches
    /// that require a semantic AST rewrite create an explicit scratch clone.
    pub fn sql_statement_to_plan_ref(
        &self,
        statement: &Statement,
    ) -> Result<LogicalPlan> {
        self.sql_statement_to_plan_with_context_ref(statement, &mut PlannerContext::new())
    }

    /// Generate a logical plan from an SQL statement
    pub fn sql_statement_to_plan_with_context(
        &self,
        statement: Statement,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        self.sql_statement_to_plan_with_context_impl(statement, planner_context)
    }

    /// Generate a logical plan with caller-provided context while borrowing
    /// the SQL statement.
    pub fn sql_statement_to_plan_with_context_ref(
        &self,
        statement: &Statement,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if is_host_utility_statement(statement) {
            return not_impl_err!(
                "utility statements must bypass relational SQL planning"
            );
        }
        if matches!(
            statement,
            Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
        ) && let Some(holds_writes) = planner_context.take_statement_body()
        {
            return self.plan_write_under_with(
                statement,
                WriteUnderWith::Body { holds_writes },
                planner_context,
            );
        }
        match statement {
            Statement::Query(query) => {
                self.statement_query_to_plan(query.as_ref(), planner_context)
            }
            Statement::ExplainTable {
                describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
                table_name,
                ..
            } => self.describe_table_to_plan(table_name.clone()),
            Statement::Explain {
                describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
                statement,
                ..
            } => match statement.as_ref() {
                Statement::Query(query) => {
                    self.describe_query_to_plan_ref(query.as_ref())
                }
                _ => {
                    not_impl_err!("Describing statements other than SELECT not supported")
                }
            },
            Statement::Insert(insert) => self.insert_statement_to_plan_ref(
                insert,
                DmlRulePlanning::default(),
                true,
                planner_context,
            ),
            Statement::Delete(delete) => self.delete_statement_to_plan_ref(
                delete,
                DmlRulePlanning::default(),
                true,
                planner_context,
            ),
            Statement::Update(update) => self.update_statement_to_plan_ref(
                update,
                DmlRulePlanning::default(),
                true,
                planner_context,
            ),
            // Statement families whose DataFusion logical nodes intentionally
            // retain parser AST payloads detach at this explicit boundary.
            _ => self.sql_statement_to_plan_with_context_impl(
                statement.clone(),
                planner_context,
            ),
        }
    }

    /// A query that is a statement of its own. Its WITH list is the one list
    /// whose items may be data-modifying statements, as PostgreSQL's parser
    /// allows them only at a statement's top level, and a write that is its
    /// body is planned with the rewrite rules on the relation it writes
    /// ([`Self::plan_write_under_with`]).
    fn statement_query_to_plan(
        &self,
        query: &Query,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let carried = planner_context.replace_statement_with(StatementWith::of(query));
        let plan = self.query_to_plan_ref(query, planner_context);
        planner_context.replace_statement_with(carried);
        plan
    }

    /// A DELETE statement, shaped by `rule` when the rule system plans it.
    /// Its RETURNING list is planned when `plans_returning`.
    pub(crate) fn delete_statement_to_plan_ref(
        &self,
        delete: &Delete,
        rule: DmlRulePlanning<'_>,
        plans_returning: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // A definition planned to be printed keeps the write as it wrote it.
        if self.context_provider.plans_definitions_as_written() {
            return self.plan_written_delete(delete, rule, planner_context);
        }
        if !delete.tables.is_empty() {
            return refusal_err!("0A000", "DELETE <TABLE> not supported");
        }
        if !delete.order_by.is_empty() {
            return refusal_err!("0A000", "Delete-order-by clause not yet supported");
        }
        if delete.limit.is_some() {
            return refusal_err!("0A000", "Delete-limit clause not yet supported");
        }
        let table = self.get_delete_target_ref(&delete.from)?;
        self.delete_to_plan_ref(
            table,
            delete.using.as_deref(),
            delete.selection.as_ref(),
            returning_clause_items(delete.returning.as_ref()).filter(|_| plans_returning),
            None,
            rule,
            planner_context,
        )
    }

    /// An UPDATE statement, shaped by `rule` when the rule system plans it.
    /// Its RETURNING list is planned when `plans_returning`.
    pub(crate) fn update_statement_to_plan_ref(
        &self,
        update: &ast::Update,
        rule: DmlRulePlanning<'_>,
        plans_returning: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // A definition planned to be printed keeps the write as it wrote it.
        if self.context_provider.plans_definitions_as_written() {
            return self.plan_written_update(update, rule, planner_context);
        }
        if update.error_logging.is_some() {
            return not_impl_err!("Oracle DML error logging is not supported");
        }
        if let TableFactor::Table { name, alias, .. } = &update.table.relation {
            crate::dml_front::refuse_dupkey_hint(
                self.context_provider,
                &update.hints,
                &|hinted| {
                    self.names_dml_target(
                        hinted,
                        name,
                        alias.as_ref().map(|alias| &alias.name),
                    )
                },
            )?;
        }
        let from_clauses: &[TableWithJoins] = match &update.from {
            Some(UpdateTableFromKind::AfterSet(items)) => items,
            None => &[],
        };
        if update.limit.is_some() {
            return not_impl_err!("Update-limit clause not supported");
        }
        self.update_to_plan_ref(
            &update.table,
            &update.assignments,
            from_clauses,
            update.selection.as_ref(),
            returning_clause_items(update.returning.as_ref()).filter(|_| plans_returning),
            None,
            rule,
            planner_context,
        )
    }

    fn sql_statement_to_plan_with_context_impl(
        &self,
        statement: Statement,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if is_host_utility_statement(&statement) {
            return not_impl_err!(
                "utility statements must bypass relational SQL planning"
            );
        }
        match statement {
            Statement::ExplainTable {
                describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, // only parse 'DESCRIBE table_name' or 'DESC table_name' and not 'EXPLAIN table_name'
                table_name,
                ..
            } => self.describe_table_to_plan(table_name),
            Statement::Explain {
                describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, // only parse 'DESCRIBE statement' or 'DESC statement' and not 'EXPLAIN statement'
                statement,
                ..
            } => match SQLBox::into_owned(statement) {
                Statement::Query(query) => self.describe_query_to_plan_ref(&query),
                _ => {
                    not_impl_err!("Describing statements other than SELECT not supported")
                }
            },
            Statement::Explain {
                verbose,
                statement,
                analyze,
                format,
                ..
            } => {
                let format = format.map(|format| format.to_string());
                let statement =
                    DFStatement::Statement(Box::new(SQLBox::into_owned(statement)));
                self.explain_to_plan(verbose, analyze, format, statement, planner_context)
            }
            Statement::Query(query) => {
                self.statement_query_to_plan(&query, planner_context)
            }
            Statement::ShowVariable { variable, .. } => {
                self.show_variable_to_plan(&variable)
            }
            Statement::Set(_) => {
                not_impl_err!("utility statements must bypass relational SQL planning")
            }
            Statement::CreateTable(CreateTable {
                temporary,
                external,
                volatile,
                location,
                query,
                name,
                columns,
                constraints,
                if_not_exists,
                or_replace,
                without_rowid,
                like,
                clone,
                comment,
                on_commit,
                inherits,
                table_options,
                dynamic,
                version,
                column_aliases,
                like_elements,
                execute,
                with_data,
                partition_by,
                partition_of,
                partition_columns,
                partition_bound,
                ..
            }) => {
                if external {
                    return not_impl_err!("External tables not supported")?;
                }
                // The table's persistence (UNLOGGED, GLOBAL TEMPORARY, a
                // `pg_temp` target), its tablespace and its default collation
                // are the host's: its create-table request reads them from
                // this statement and sets `temporary` on the planned header.
                // `AS EXECUTE name(...)` defines the table by the prepared
                // statement's query, which the provider supplies as written;
                // the statement itself is planned as it was written.
                let execute_query = execute
                    .map(|execute| {
                        self.context_provider
                            .get_create_table_as_execute_query(&execute.name)
                    })
                    .transpose()?
                    .flatten();
                let query: Option<&Query> = match (&query, &execute_query) {
                    (Some(query), _) => Some(&**query),
                    (None, Some(query)) => Some(&**query),
                    (None, None) => None,
                };
                if !column_aliases.is_empty() && query.is_none() {
                    return refusal_err!("42601",
                        "a column name list names the columns of CREATE TABLE ... AS a query"
                    );
                }
                if volatile {
                    return not_impl_err!("Volatile tables not supported")?;
                }
                if location.is_some() {
                    return not_impl_err!("Location not supported")?;
                }
                if without_rowid {
                    return not_impl_err!("Without rowid not supported")?;
                }
                if clone.is_some() {
                    return not_impl_err!("Clone not supported")?;
                }
                if comment.is_some() {
                    return not_impl_err!("Comment not supported")?;
                }
                if dynamic {
                    return not_impl_err!("Dynamic tables not supported")?;
                }
                if version.is_some() {
                    return not_impl_err!("Version not supported")?;
                }
                let mut storage_parameters = match table_options {
                    CreateTableOptions::None => BTreeMap::new(),
                    CreateTableOptions::With(options) => {
                        self.parse_storage_parameters(options)?
                    }
                    // Oracle's `DEFAULT COLLATION` is the collation of the
                    // columns that declare none, which the host settles.
                    CreateTableOptions::Plain(options)
                        if options.iter().all(|option| {
                            matches!(option, SqlOption::DefaultCollation(_))
                        }) =>
                    {
                        BTreeMap::new()
                    }
                    other => {
                        return not_impl_err!(
                            "CREATE TABLE options not supported: {other}"
                        )?;
                    }
                };
                if let Some(on_commit) = on_commit {
                    if !temporary {
                        return refusal_err!("42P16",
                            "ON COMMIT can only be used on temporary tables"
                        );
                    }
                    let on_commit_value = match on_commit {
                        ast::OnCommit::PreserveRows => "preserve_rows",
                        ast::OnCommit::DeleteRows => "delete_rows",
                        ast::OnCommit::Drop => "drop",
                    };
                    // Internal marker consumed by downstream planners.
                    storage_parameters.insert(
                        "__dbl_on_commit".to_string(),
                        on_commit_value.to_string(),
                    );
                }
                // Lower user-authored columns first, then splice each
                // provider-resolved LIKE shape at its parser-recorded position.
                // Catalog properties enter as Arrow/DataFusion semantics and
                // are never reconstructed as SQL AST.
                // PostgreSQL creates a table's constraints in the order the
                // statement declares them, and a column's own constraints
                // come with the column, ahead of the table constraints.
                // A partition's element list names columns of its parent,
                // whose options it declares as a column's own.
                let declared_options = columns
                    .iter()
                    .map(column_def_options)
                    .chain(
                        partition_columns
                            .iter()
                            .map(|column| (&column.name, column.options.as_slice())),
                    )
                    .collect::<Vec<_>>();
                let mut all_constraints =
                    inline_constraints(declared_options.iter().copied());
                // A table-level NOT NULL makes the column it names NOT NULL,
                // a column of a LIKE source included. A column an inherited
                // parent supplies is merged, and constrained, by the host.
                let not_null_columns = constraints
                    .iter()
                    .filter_map(|constraint| match constraint {
                        TableConstraint::NotNull(not_null) => {
                            Some(self.ident_normalizer.normalize(not_null.column.clone()))
                        }
                        _ => None,
                    })
                    .collect::<HashSet<_>>();
                all_constraints.extend(constraints);
                let mut column_defaults = self.build_column_defaults(
                    declared_options.iter().copied(),
                    planner_context,
                )?;
                let explicit_schema = self.build_schema(
                    &columns,
                    &self.object_name_to_table_reference(name.clone())?,
                )?;
                let explicit_schema_metadata = explicit_schema.metadata().clone();
                let mut fields =
                    explicit_schema.fields().iter().cloned().collect::<Vec<_>>();
                let mut like_constraints = Constraints::default();
                let mut like_generated_expressions = Vec::new();

                if let Some(like) = like {
                    let like = match like {
                        ast::CreateTableLikeKind::Parenthesized(like)
                        | ast::CreateTableLikeKind::Plain(like) => like,
                    };
                    let source_name =
                        self.object_name_to_table_reference(like.name.clone())?;
                    let source = self.context_provider.get_create_table_like_source(
                        source_name,
                        lower_create_table_like_options(&like),
                    )?;
                    like_constraints.extend(rebase_create_table_like_constraints(
                        source.constraints,
                        0,
                    ));
                    column_defaults.extend(source.column_defaults);
                    like_generated_expressions.extend(source.generated_expressions);
                    fields.splice(0..0, source.schema.fields().iter().cloned());
                }

                let mut inserted = 0usize;
                for element in like_elements {
                    let source_name =
                        self.object_name_to_table_reference(element.source.name.clone())?;
                    let source = self.context_provider.get_create_table_like_source(
                        source_name,
                        lower_create_table_like_options(&element.source),
                    )?;
                    let at = (element.after_columns as usize)
                        .saturating_add(inserted)
                        .min(fields.len());
                    let source_len = source.schema.fields().len();
                    like_constraints.extend(rebase_create_table_like_constraints(
                        source.constraints,
                        at,
                    ));
                    column_defaults.extend(source.column_defaults);
                    like_generated_expressions.extend(source.generated_expressions);
                    fields.splice(at..at, source.schema.fields().iter().cloned());
                    inserted = inserted.saturating_add(source_len);
                }

                for field in &mut fields {
                    if field.is_nullable() && not_null_columns.contains(field.name()) {
                        *field = Arc::new(field.as_ref().clone().with_nullable(false));
                    }
                }
                let mut declared_columns = HashSet::with_capacity(fields.len());
                for field in &fields {
                    if !declared_columns.insert(field.name().clone()) {
                        return refusal_err!(
                            "42701",
                            "column \"{}\" specified more than once",
                            field.name()
                        );
                    }
                }

                let has_columns = !fields.is_empty();
                let schema = Schema::new_with_metadata(fields, explicit_schema_metadata)
                    .to_dfschema_ref()?;
                let mut generated_expressions = self
                    .new_generated_expressions_from_columns(
                        &columns,
                        &schema,
                        &self.object_name_to_table_reference(name.clone())?,
                        partition_of.iter().chain(inherits.iter().flatten()),
                    )?;
                generated_expressions.extend(like_generated_expressions);
                // A subpartition declaration inherits its columns from the
                // parent. Plan its typed partition keys against that parent
                // schema while preserving the empty local CREATE input for
                // the downstream inheritance merge.
                let partition_schema = if schema.fields().is_empty()
                    && let Some(parent) = partition_of.as_ref()
                {
                    let parent_ref =
                        self.object_name_to_table_reference(parent.clone())?;
                    let parent_source =
                        self.context_provider.get_table_source(parent_ref.clone())?;
                    Arc::new(DFSchema::try_from_qualified_schema(
                        parent_ref,
                        parent_source.schema().as_ref(),
                    )?)
                } else {
                    // A key may qualify a column with the table being
                    // created, `PARTITION BY HASH ((t.c))`, as the catalog's
                    // own rebinding of the stored key does.
                    let table = self.object_name_to_table_reference(name.clone())?;
                    Arc::new(DFSchema::try_from_qualified_schema(
                        TableReference::bare(table.table()),
                        schema.as_arrow(),
                    )?)
                };
                let partitioning = self.plan_create_table_partitioning(
                    partition_by,
                    partition_schema.as_ref(),
                )?;
                let partition_of =
                    self.plan_create_table_partition_of(partition_of, partition_bound)?;
                let inherits = inherits
                    .unwrap_or_default()
                    .into_iter()
                    .map(|parent| self.object_name_to_table_reference(parent))
                    .collect::<Result<Vec<_>>>()?;
                if has_columns {
                    planner_context.set_table_schema(Some(Arc::clone(&schema)));
                }
                // An inheriting table's columns merge with its parents' after
                // this plan, so a key over an inherited column names no column
                // of it. The embedding engine carries such a key through its
                // constraint hints and resolves it against the merged columns,
                // as it carries EXCLUDE.
                if !inherits.is_empty() || partition_of.is_some() {
                    let declared = schema.field_names();
                    all_constraints.retain(|constraint| {
                        let columns = match constraint {
                            TableConstraint::PrimaryKey(key) => &key.columns,
                            TableConstraint::Unique(key) => &key.columns,
                            _ => return true,
                        };
                        columns.iter().all(|column| match &column.column.expr {
                            SQLExpr::Identifier(ident) => declared.contains(
                                &self.ident_normalizer.normalize(ident.clone()),
                            ),
                            _ => true,
                        })
                    });
                }

                match query {
                    Some(query) => {
                        let plan = self.query_to_plan_ref(&query, planner_context)?;
                        // WITH NO DATA still plans the query so the created
                        // relation receives its names and types, but exposes a
                        // zero-row input to the CTAS executor.
                        let plan = if with_data == Some(CreateTableWithData::WithNoData) {
                            LogicalPlanBuilder::from(plan).limit(0, Some(0))?.build()?
                        } else {
                            plan
                        };
                        let input_schema = plan.schema();

                        let plan = if has_columns {
                            if schema.fields().len() != input_schema.fields().len() {
                                return refusal_err!("42601",
                                    "Mismatch: {} columns specified, but result has {} columns",
                                    schema.fields().len(),
                                    input_schema.fields().len()
                                );
                            }
                            let input_fields = input_schema.fields();
                            // The declared CREATE schema is authoritative for
                            // provider-owned metadata such as LIKE properties.
                            // Each alias carries its field's metadata so an
                            // optimizer pass that rebuilds the projection from
                            // its expressions re-derives the same metadata.
                            let project_exprs = schema
                                .fields()
                                .iter()
                                .zip(input_fields)
                                .map(|(field, input_field)| {
                                    cast(
                                        col(input_field.name()),
                                        field.data_type().clone(),
                                    )
                                    .alias_with_metadata(
                                        field.name(),
                                        Some(FieldMetadata::from(field.metadata())),
                                    )
                                })
                                .collect::<Vec<_>>();

                            // The declared schema also fixes nullability,
                            // which a re-derived projection schema would take
                            // from the cast expressions instead.
                            LogicalPlan::Projection(Projection::try_new_with_schema(
                                project_exprs,
                                Arc::new(plan),
                                Arc::clone(&schema),
                            )?)
                        } else {
                            self.name_created_relation_columns(
                                plan,
                                Self::naming_select_items(&query),
                                &column_aliases,
                            )?
                        };

                        let mut constraints = self
                            .new_constraint_from_table_constraints(
                                &all_constraints,
                                plan.schema(),
                            )?;
                        constraints.extend(like_constraints.clone());

                        Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                            CreateMemoryTable::new(
                                CreateMemoryTableSpec {
                                    name: self.object_name_to_table_reference(name)?,
                                    constraints,
                                    if_not_exists,
                                    or_replace,
                                    column_defaults,
                                    generated_expressions,
                                    temporary,
                                    storage_parameters: storage_parameters.clone(),
                                    partitioning: partitioning.clone(),
                                    partition_of: partition_of.clone(),
                                    inherits: inherits.clone(),
                                },
                                Arc::new(plan),
                            ),
                        )))
                    }

                    None => {
                        let plan = EmptyRelation {
                            produce_one_row: false,
                            schema,
                        };
                        let plan = LogicalPlan::EmptyRelation(plan);
                        let mut constraints = self
                            .new_constraint_from_table_constraints(
                                &all_constraints,
                                plan.schema(),
                            )?;
                        constraints.extend(like_constraints);
                        Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                            CreateMemoryTable::new(
                                CreateMemoryTableSpec {
                                    name: self.object_name_to_table_reference(name)?,
                                    constraints,
                                    if_not_exists,
                                    or_replace,
                                    column_defaults,
                                    generated_expressions,
                                    temporary,
                                    storage_parameters,
                                    partitioning,
                                    partition_of,
                                    inherits,
                                },
                                Arc::new(plan),
                            ),
                        )))
                    }
                }
            }
            Statement::CreateView(view) => {
                if view.materialized {
                    return not_impl_err!(
                        "CREATE MATERIALIZED VIEW is a utility statement and must bypass relational SQL planning"
                    );
                }
                // Oracle's READ ONLY, EDITIONING, EDITIONABLE and DEFAULT
                // COLLATION are catalog fields of the view the host reads
                // from this statement; its CHECK OPTION is lowered below.
                // FORCE, an object view and a named restriction constraint
                // have no plan.
                if view.oracle.as_ref().is_some_and(|oracle| {
                    oracle.force.is_some()
                        || oracle.object.is_some()
                        || matches!(
                            oracle.constraint,
                            Some(
                                ast::OracleViewConstraint::ReadOnly {
                                    constraint: Some(_)
                                } | ast::OracleViewConstraint::CheckOption {
                                    constraint: Some(_)
                                }
                            )
                        )
                }) {
                    return not_impl_err!("Oracle CREATE VIEW options are not supported");
                }
                // put the statement back together temporarily to get the SQL
                // string representation
                let sql = Statement::CreateView(view.clone()).to_string();
                let check_option = lower_create_view_check_option(&view);

                let columns = view
                    .columns
                    .into_iter()
                    .map(|view_column_def| {
                        if let Some(options) = view_column_def.options {
                            refusal_err!("0A000",
                                "Options not supported for view columns: {options:?}"
                            )
                        } else {
                            Ok(view_column_def.name)
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;

                let query = SQLBox::into_owned(view.query);
                if query.select_into().is_some() {
                    return refusal_err!(
                        "0A000",
                        "views must not contain SELECT INTO"
                    );
                }
                // The view's query is planned as a statement of its own, which
                // a view's definition must not be once it holds a write.
                let mut view_context = PlannerContext::without_parameters();
                view_context.replace_statement_with(StatementWith::of(&query));
                let plan = self.query_to_plan_ref(&query, &mut view_context)?;
                if matches!(&plan, LogicalPlan::Extension(extension)
                    if extension.node.as_any().is::<StatementCompletionNode>())
                {
                    return Err(sqlstate_datafusion_err(
                        "0A000",
                        "views must not contain data-modifying statements in WITH",
                    ));
                }
                let plan = self.name_created_relation_columns(
                    plan,
                    Self::naming_select_items(&query),
                    &columns,
                )?;
                // The SQL planner decides under PostgreSQL's rules; a host
                // whose database follows another system's decides again on
                // the body it records, under that system's rules.
                let updatability = crate::view_analysis::view_updatability(
                    &plan,
                    crate::view_analysis::QueryClauses::of(&query),
                    crate::view_analysis::ViewUpdateRules::PostgreSql,
                )?;
                // A temporary view whose name names no schema is created in
                // the session's temporary schema; a schema the name does name
                // is the host's to check against the view's persistence.
                let temporary_schema = self
                    .context_provider
                    .temporary_view_schema(view.temporary, &plan)?;
                let name = match (
                    self.object_name_to_table_reference(view.name)?,
                    &temporary_schema,
                ) {
                    (TableReference::Bare { table }, Some(schema)) => {
                        TableReference::partial(schema.as_str(), table)
                    }
                    (name, _) => name,
                };

                Ok(LogicalPlan::Ddl(DdlStatement::CreateView(CreateView::new(
                    CreateViewSpec {
                        name,
                        or_replace: view.or_replace,
                        if_not_exists: false,
                        definition: Some(sql),
                        temporary: temporary_schema.is_some(),
                        check_option,
                        updatability,
                    },
                    Arc::new(plan),
                ))))
            }
            Statement::ShowCreate {
                obj_type, obj_name, ..
            } => match obj_type {
                ShowCreateObject::Table => self.show_create_table_to_plan(obj_name),
                _ => {
                    not_impl_err!("Only `SHOW CREATE TABLE  ...` statement is supported")
                }
            },
            Statement::ShowTables {
                extended,
                full,
                terse,
                history,
                external,
                show_options,
                ..
            } => {
                // We only support the basic "SHOW TABLES"
                // https://github.com/apache/datafusion/issues/3188
                if extended {
                    return not_impl_err!("SHOW TABLES EXTENDED not supported")?;
                }
                if full {
                    return not_impl_err!("SHOW FULL TABLES not supported")?;
                }
                if terse {
                    return not_impl_err!("SHOW TERSE TABLES not supported")?;
                }
                if history {
                    return not_impl_err!("SHOW TABLES HISTORY not supported")?;
                }
                if external {
                    return not_impl_err!("SHOW EXTERNAL TABLES not supported")?;
                }
                let ShowStatementOptions {
                    show_in,
                    starts_with,
                    limit,
                    limit_from,
                    filter_position,
                } = show_options;
                if show_in.is_some() {
                    return not_impl_err!("SHOW TABLES IN not supported")?;
                }
                if starts_with.is_some() {
                    return not_impl_err!("SHOW TABLES LIKE not supported")?;
                }
                if limit.is_some() {
                    return not_impl_err!("SHOW TABLES LIMIT not supported")?;
                }
                if limit_from.is_some() {
                    return not_impl_err!("SHOW TABLES LIMIT FROM not supported")?;
                }
                if filter_position.is_some() {
                    return not_impl_err!("SHOW TABLES FILTER not supported")?;
                }
                self.show_tables_to_plan()
            }

            Statement::ShowColumns {
                extended,
                full,
                show_options,
                ..
            } => {
                let ShowStatementOptions {
                    show_in,
                    starts_with,
                    limit,
                    limit_from,
                    filter_position,
                } = show_options;
                if starts_with.is_some() {
                    return not_impl_err!("SHOW COLUMNS LIKE not supported")?;
                }
                if limit.is_some() {
                    return not_impl_err!("SHOW COLUMNS LIMIT not supported")?;
                }
                if limit_from.is_some() {
                    return not_impl_err!("SHOW COLUMNS LIMIT FROM not supported")?;
                }
                if filter_position.is_some() {
                    return not_impl_err!(
                        "SHOW COLUMNS with WHERE or LIKE is not supported"
                    )?;
                }
                let Some(ShowStatementIn {
                    // specifies if the syntax was `SHOW COLUMNS IN` or `SHOW
                    // COLUMNS FROM` which is not different in DataFusion
                    clause: _,
                    parent_type,
                    parent_name,
                }) = show_in
                else {
                    return refusal_err!("42601", "SHOW COLUMNS requires a table name");
                };

                if let Some(parent_type) = parent_type {
                    return not_impl_err!("SHOW COLUMNS IN {parent_type} not supported");
                }
                let Some(table_name) = parent_name else {
                    return refusal_err!("42601", "SHOW COLUMNS requires a table name");
                };

                self.show_columns_to_plan(extended, full, table_name)
            }

            Statement::ShowFunctions { filter, .. } => {
                self.show_functions_to_plan(filter)
            }

            Statement::Insert(insert) => self.insert_statement_to_plan_ref(
                &insert,
                DmlRulePlanning::default(),
                true,
                planner_context,
            ),
            Statement::Update(update) => self.update_statement_to_plan_ref(
                &update,
                DmlRulePlanning::default(),
                true,
                planner_context,
            ),
            Statement::Delete(delete) => self.delete_statement_to_plan_ref(
                &delete,
                DmlRulePlanning::default(),
                true,
                planner_context,
            ),
            // A definition planned to be printed keeps the MERGE as it wrote
            // it.
            merge @ Statement::Merge { .. }
                if self.context_provider.plans_definitions_as_written() =>
            {
                self.plan_written_merge(&merge, planner_context)
            }
            Statement::Merge {
                into,
                table,
                source,
                source_joins,
                on,
                clauses,
                output,
                error_logging,
                hints,
                ..
            } => {
                if error_logging.is_some() {
                    return not_impl_err!("Oracle DML error logging is not supported");
                }
                if let TableFactor::Table { name, alias, .. } = &table {
                    crate::dml_front::refuse_dupkey_hint(
                        self.context_provider,
                        &hints,
                        &|hinted| {
                            self.names_dml_target(
                                hinted,
                                name,
                                alias.as_ref().map(|alias| &alias.name),
                            )
                        },
                    )?;
                }
                self.merge_to_plan(
                    into,
                    table,
                    source,
                    source_joins,
                    Box::new(SQLBox::into_owned(on)),
                    clauses,
                    output.as_ref(),
                    planner_context,
                )
            }

            Statement::CreateIndex(CreateIndex {
                name,
                table_name,
                using,
                columns,
                unique,
                if_not_exists,
                ..
            }) => {
                let name: Option<String> = name.as_ref().map(object_name_to_string);
                let table = self.object_name_to_table_reference(table_name)?;
                let table_schema = self
                    .context_provider
                    .get_table_source(table.clone())?
                    .schema()
                    .to_dfschema_ref()?;
                let using: Option<String> =
                    using.as_ref().map(|index_type| match index_type {
                        IndexType::Custom(ident) => ident_to_string(ident),
                        _ => index_type.to_string().to_ascii_lowercase(),
                    });
                let order_by_exprs: Vec<OrderByExpr> =
                    columns.into_iter().map(|col| col.column).collect();
                let columns = self.order_by_to_sort_expr(
                    order_by_exprs,
                    &table_schema,
                    planner_context,
                    false,
                    None,
                )?;
                Ok(LogicalPlan::Ddl(DdlStatement::CreateIndex(
                    PlanCreateIndex {
                        name,
                        table,
                        using,
                        columns,
                        unique,
                        if_not_exists,
                        schema: DFSchemaRef::new(DFSchema::empty()),
                    },
                )))
            }
            Statement::OracleMultiTableInsert(insert) => {
                self.multitable_insert_to_plan(&insert, planner_context)
            }
            stmt => {
                not_impl_err!("Unsupported SQL statement: {stmt}")
            }
        }
    }

    fn get_delete_target_ref<'a>(
        &self,
        from: &'a FromTable,
    ) -> Result<&'a TableWithJoins> {
        let from = match from {
            FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from) => from,
        };
        if from.len() != 1 {
            return not_impl_err!(
                "DELETE FROM only supports single table, got {}: {from:?}",
                from.len()
            );
        }
        let table = &from[0];
        if !table.joins.is_empty() {
            return not_impl_err!("DELETE FROM only supports single table, got: joins");
        }
        Ok(table)
    }

    /// Generate a logical plan from a "SHOW TABLES" query
    fn show_tables_to_plan(&self) -> Result<LogicalPlan> {
        if self.has_table("information_schema", "tables") {
            let query = "SELECT * FROM information_schema.tables;";
            let mut rewrite = DFParser::parse_sql(query)?;
            assert_eq!(rewrite.len(), 1);
            self.statement_to_plan(rewrite.pop_front().unwrap()) // length of rewrite is 1
        } else {
            refusal_err!("0A000", "SHOW TABLES is not supported unless information_schema is enabled")
        }
    }

    fn describe_table_to_plan(&self, table_name: ObjectName) -> Result<LogicalPlan> {
        let table_ref = self.object_name_to_table_reference(table_name)?;

        let table_source = self.context_provider.get_table_source(table_ref)?;

        let schema = table_source.schema();

        let output_schema = DFSchema::try_from(LogicalPlan::describe_schema()).unwrap();

        Ok(LogicalPlan::DescribeTable(DescribeTable {
            schema,
            output_schema: Arc::new(output_schema),
        }))
    }

    fn describe_query_to_plan_ref(&self, query: &Query) -> Result<LogicalPlan> {
        let plan = self.query_to_plan_ref(query, &mut PlannerContext::new())?;

        let schema = Arc::new(plan.schema().as_arrow().clone());

        let output_schema = DFSchema::try_from(LogicalPlan::describe_schema()).unwrap();

        Ok(LogicalPlan::DescribeTable(DescribeTable {
            schema,
            output_schema: Arc::new(output_schema),
        }))
    }

    fn copy_to_plan(&self, statement: CopyToStatement) -> Result<LogicalPlan> {
        // Determine if source is table or query and handle accordingly
        let copy_source = statement.source;
        let (input, input_schema, table_ref) = match copy_source {
            CopyToSource::Relation(object_name) => {
                let table_name = object_name_to_string(&object_name);
                let table_ref = self.object_name_to_table_reference(object_name)?;
                let table_source =
                    self.context_provider.get_table_source(table_ref.clone())?;
                let plan =
                    LogicalPlanBuilder::scan(table_name, table_source, None)?.build()?;
                let input_schema = Arc::clone(plan.schema());
                (plan, input_schema, Some(table_ref))
            }
            CopyToSource::Query(query) => {
                let plan = self.query_to_plan_ref(&query, &mut PlannerContext::new())?;
                let input_schema = Arc::clone(plan.schema());
                (plan, input_schema, None)
            }
        };

        let options_map = self.parse_options_map(statement.options, true)?;

        let maybe_file_type = if let Some(stored_as) = &statement.stored_as {
            self.context_provider.get_file_type(stored_as).ok()
        } else {
            None
        };

        let file_type = match maybe_file_type {
            Some(ft) => ft,
            None => {
                let e = || {
                    DataFusionError::Configuration(
                        "Format not explicitly set and unable to get file extension! Use STORED AS to define file format."
                            .to_string(),
                    )
                };
                // Try to infer file format from file extension
                let extension: &str = &Path::new(&statement.target)
                    .extension()
                    .ok_or_else(e)?
                    .to_str()
                    .ok_or_else(e)?
                    .to_lowercase();

                self.context_provider.get_file_type(extension)?
            }
        };

        let partition_by = statement
            .partitioned_by
            .iter()
            .map(|col| input_schema.field_with_name(table_ref.as_ref(), col))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .map(|f| f.name().to_owned())
            .collect();

        Ok(LogicalPlan::Copy(CopyTo::new(
            Arc::new(input),
            statement.target,
            partition_by,
            file_type,
            options_map,
        )))
    }

    fn copy_from_plan(&self, statement: CopyFromStatement) -> Result<LogicalPlan> {
        let table_name = self.object_name_to_table_reference(statement.table_name)?;

        // Parse options into a HashMap
        let options_map = self.parse_options_map(statement.options, true)?;

        // Determine file type from stored_as or file extension
        let maybe_file_type = if let Some(stored_as) = &statement.stored_as {
            self.context_provider.get_file_type(stored_as).ok()
        } else {
            None
        };

        let file_type = match maybe_file_type {
            Some(ft) => ft,
            None => {
                let e = || {
                    DataFusionError::Configuration(
                        "Format not explicitly set and unable to get file extension! Use STORED AS to define file format."
                            .to_string(),
                    )
                };
                // Try to infer file format from file extension
                let extension: &str = &Path::new(&statement.source)
                    .extension()
                    .ok_or_else(e)?
                    .to_str()
                    .ok_or_else(e)?
                    .to_lowercase();

                self.context_provider.get_file_type(extension)?
            }
        };

        Ok(LogicalPlan::CopyFrom(CopyFrom::new(
            table_name,
            statement.source,
            statement.columns,
            file_type,
            options_map,
        )))
    }

    fn build_order_by(
        &self,
        order_exprs: Vec<LexOrdering>,
        schema: &DFSchemaRef,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Vec<SortExpr>>> {
        if !order_exprs.is_empty() && schema.fields().is_empty() {
            let results = order_exprs
                .iter()
                .map(|lex_order| {
                    let result = lex_order
                        .iter()
                        .map(|order_by_expr| {
                            let ordered_expr = &order_by_expr.expr;
                            let ordered_expr = ordered_expr.to_owned();
                            let ordered_expr = self.sql_expr_to_logical_expr(
                                ordered_expr,
                                schema,
                                planner_context,
                            )?;
                            let asc = order_by_expr.options.asc.unwrap_or(true);
                            let nulls_first =
                                order_by_expr.options.nulls_first.unwrap_or_else(|| {
                                    self.options.default_null_ordering.nulls_first(asc)
                                });

                            Ok(SortExpr::new(ordered_expr, asc, nulls_first))
                        })
                        .collect::<Result<Vec<SortExpr>>>()?;
                    Ok(result)
                })
                .collect::<Result<Vec<Vec<SortExpr>>>>()?;

            return Ok(results);
        }

        let mut all_results = vec![];
        for expr in order_exprs {
            // Convert each OrderByExpr to a SortExpr:
            let expr_vec =
                self.order_by_to_sort_expr(expr, schema, planner_context, true, None)?;
            // Verify that columns of all SortExprs exist in the schema:
            for sort in expr_vec.iter() {
                for column in sort.expr.column_refs().iter() {
                    if !schema.has_column(column) {
                        // Return an error if any column is not in the schema:
                        return refusal_err!("42703", "Column {column} is not in schema");
                    }
                }
            }
            // If all SortExprs are valid, return them as an expression vector
            all_results.push(expr_vec)
        }
        Ok(all_results)
    }

    /// Generate a logical plan from a CREATE EXTERNAL TABLE statement
    fn external_table_to_plan(
        &self,
        statement: CreateExternalTable,
    ) -> Result<LogicalPlan> {
        let definition = Some(statement.to_string());
        let CreateExternalTable {
            name,
            columns,
            file_type,
            location,
            table_partition_cols,
            if_not_exists,
            temporary,
            order_exprs,
            unbounded,
            options,
            constraints,
            or_replace,
        } = statement;

        // Merge inline constraints and existing constraints
        let mut all_constraints = constraints;
        let inline_constraints = calc_inline_constraints_from_columns(&columns);
        all_constraints.extend(inline_constraints);

        let options_map = self.parse_options_map(options, false)?;

        let compression = options_map
            .get("format.compression")
            .map(|c| CompressionTypeVariant::from_str(c))
            .transpose()?;
        if (file_type == "PARQUET" || file_type == "AVRO" || file_type == "ARROW")
            && compression
                .map(|c| c != CompressionTypeVariant::UNCOMPRESSED)
                .unwrap_or(false)
        {
            refusal_err!("22023",
                "File compression type cannot be set for PARQUET, AVRO, or ARROW files."
            )?;
        }

        let mut planner_context = PlannerContext::without_parameters();

        let column_defaults = self
            .build_column_defaults(
                columns.iter().map(column_def_options),
                &mut planner_context,
            )?
            .into_iter()
            .collect();

        let name = self.object_name_to_table_reference(name)?;
        let schema = self.build_schema(&columns, &name)?;
        let df_schema = schema.to_dfschema_ref()?;
        df_schema.check_names()?;

        let ordered_exprs =
            self.build_order_by(order_exprs, &df_schema, &mut planner_context)?;

        let constraints =
            self.new_constraint_from_table_constraints(&all_constraints, &df_schema)?;
        Ok(LogicalPlan::Ddl(DdlStatement::CreateExternalTable(
            PlanCreateExternalTable::builder(name, location, file_type, df_schema)
                .with_partition_cols(table_partition_cols)
                .with_if_not_exists(if_not_exists)
                .with_or_replace(or_replace)
                .with_temporary(temporary)
                .with_definition(definition)
                .with_order_exprs(ordered_exprs)
                .with_unbounded(unbounded)
                .with_options(options_map)
                .with_constraints(constraints)
                .with_column_defaults(column_defaults)
                .build(),
        )))
    }

    /// Get the indices of the constraint columns in the schema.
    /// If any column is not found, return an error.
    fn get_constraint_column_indices(
        &self,
        df_schema: &DFSchemaRef,
        columns: &[IndexColumn],
        constraint_name: &str,
    ) -> Result<Vec<usize>> {
        let field_names = df_schema.field_names();
        columns
            .iter()
            .map(|index_column| {
                let expr = &index_column.column.expr;
                let ident = if let SQLExpr::Identifier(ident) = expr {
                    ident
                } else {
                    return Err(refusal_datafusion_err!("42601",
                        "Column name for {constraint_name} must be an identifier: {expr}"
                    ));
                };
                let column = self.ident_normalizer.normalize(ident.clone());
                field_names
                    .iter()
                    .position(|item| *item == column)
                    .ok_or_else(|| {
                        refusal_datafusion_err!(
                            "42703",
                            "column \"{column}\" named in key does not exist"
                        )
                    })
            })
            .collect::<Result<Vec<_>>>()
    }

    /// Convert each [TableConstraint] to corresponding [Constraint]
    pub fn new_constraint_from_table_constraints(
        &self,
        constraints: &[TableConstraint],
        df_schema: &DFSchemaRef,
    ) -> Result<Constraints> {
        let constraints = constraints
            .iter()
            // EXCLUDE constraints are not representable as a DataFusion
            // `Constraint`; the embedding engine carries them out-of-band
            // (storage-parameter constraint hints), so drop them here. A
            // table-level NOT NULL is the nullability of the column it names,
            // which the CREATE TABLE schema carries.
            .filter(|c| {
                !matches!(c, TableConstraint::Exclude(_) | TableConstraint::NotNull(_))
            })
            .map(|c: &TableConstraint| match c {
                TableConstraint::Unique(unique) => {
                    let constraint_name = match &unique.name {
                        Some(name) => &format!("unique constraint with name '{name}'"),
                        None => "unique constraint",
                    };
                    // Get unique constraint indices in the schema
                    let indices = self.get_constraint_column_indices(
                        df_schema,
                        &unique.columns,
                        constraint_name,
                    )?;

                    // Convert sqlparser NullsDistinctOption to DataFusion NullsDistinct
                    let nulls_distinct = match &unique.nulls_distinct {
                        ast::NullsDistinctOption::Distinct => NullsDistinct::Distinct,
                        ast::NullsDistinctOption::NotDistinct => {
                            NullsDistinct::NotDistinct
                        }
                        ast::NullsDistinctOption::None => NullsDistinct::Distinct, // SQL default
                    };

                    Ok(Constraint::Unique {
                        columns: indices,
                        nulls_distinct,
                    })
                }
                TableConstraint::PrimaryKey(pk) => {
                    // Get primary key indices in the schema
                    let indices = self.get_constraint_column_indices(
                        df_schema,
                        &pk.columns,
                        "primary key",
                    )?;
                    Ok(Constraint::PrimaryKey(indices))
                }
                TableConstraint::ForeignKey(fk) => {
                    // Convert sqlparser ReferentialAction to DataFusion ReferentialAction
                    let convert_action =
                        |action: Option<ast::ReferentialAction>| match action {
                            None | Some(ast::ReferentialAction::NoAction) => {
                                ReferentialAction::NoAction
                            }
                            Some(ast::ReferentialAction::Restrict) => {
                                ReferentialAction::Restrict
                            }
                            Some(ast::ReferentialAction::Cascade) => {
                                ReferentialAction::Cascade
                            }
                            Some(ast::ReferentialAction::SetNull) => {
                                ReferentialAction::SetNull
                            }
                            Some(ast::ReferentialAction::SetDefault) => {
                                ReferentialAction::SetDefault
                            }
                        };

                    // Convert match kind to MatchType
                    let match_type = match fk.match_kind {
                        Some(ast::ConstraintReferenceMatchKind::Full) => MatchType::Full,
                        _ => MatchType::Simple,
                    };

                    let columns: Vec<String> = fk
                        .columns
                        .iter()
                        .map(|c| match c {
                            ForeignKeyColumnOrPeriod::Column(ident) => {
                                ident.value.clone()
                            }
                            ForeignKeyColumnOrPeriod::Period(ident) => {
                                ident.value.clone()
                            }
                        })
                        .collect();
                    let referenced_columns: Vec<String> = fk
                        .referred_columns
                        .iter()
                        .map(|c| match c {
                            ForeignKeyColumnOrPeriod::Column(ident) => {
                                ident.value.clone()
                            }
                            ForeignKeyColumnOrPeriod::Period(ident) => {
                                ident.value.clone()
                            }
                        })
                        .collect();

                    Ok(Constraint::ForeignKey {
                        name: fk.name.as_ref().map(|n| n.value.clone()),
                        columns,
                        referenced_table: object_name_value(&fk.foreign_table)?,
                        referenced_columns,
                        on_delete: convert_action(fk.on_delete),
                        on_update: convert_action(fk.on_update),
                        match_type,
                    })
                }
                TableConstraint::Check(check) => Ok(Constraint::Check {
                    name: check.name.as_ref().map(|n| n.value.clone()),
                    expr: check.expr.to_string(),
                    referenced_columns: check_referenced_columns(&check.expr),
                    enforced: check
                        .characteristics
                        .and_then(|characteristics| characteristics.enforced),
                }),
                TableConstraint::Index { .. } => {
                    refusal_err!("0A000", "Indexes are not currently supported")
                }
                // Filtered out above; kept only for match exhaustiveness.
                TableConstraint::Exclude { .. } => {
                    _plan_err!("Exclusion constraints are handled out-of-band")
                }
                TableConstraint::FulltextOrSpatial { .. } => {
                    refusal_err!("0A000", "Indexes are not currently supported")
                }
                TableConstraint::Period { .. } => {
                    refusal_err!("0A000", "PERIOD constraints are not currently supported")
                }
                // Filtered out above; kept only for match exhaustiveness.
                TableConstraint::NotNull(not_null) => {
                    _plan_err!("NOT NULL {not_null} is the column's nullability")
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Constraints::new_unverified(constraints))
    }

    /// Bind generated-column expressions while the parser-owned declaration
    /// and the completed table schema are both available. This is the sole
    /// syntax-to-semantic crossing for a newly declared generated column.
    pub fn new_generated_expressions_from_columns<'a>(
        &self,
        columns: &[ColumnDef],
        df_schema: &DFSchema,
        table: &TableReference,
        parents: impl IntoIterator<Item = &'a ObjectName>,
    ) -> Result<Vec<(String, BoundSqlExpression)>> {
        let mut planner_context = PlannerContext::without_parameters()
            .with_forbidden_subquery_position(Some("column generation expression"));
        let mut generated = Vec::new();
        let mut scope = None;
        let mut parents = parents.into_iter();
        for column in columns {
            let Some(expression) = column.options.iter().find_map(|option| match &option
                .option
            {
                ast::ColumnOption::Generated {
                    generation_expr: Some(expression),
                    ..
                } => Some(expression),
                _ => None,
            }) else {
                continue;
            };
            let scope = match &mut scope {
                Some(scope) => scope,
                slot => {
                    let mut fields = df_schema
                        .as_arrow()
                        .fields()
                        .iter()
                        .cloned()
                        .collect::<Vec<_>>();
                    for parent in parents.by_ref() {
                        let parent =
                            self.object_name_to_table_reference(parent.clone())?;
                        let source = self.context_provider.get_table_source(parent)?;
                        for field in source.schema().fields() {
                            if !is_system_column(field)
                                && !fields
                                    .iter()
                                    .any(|present| present.name() == field.name())
                            {
                                fields.push(Arc::clone(field));
                            }
                        }
                    }
                    slot.insert(DFSchema::try_from_qualified_schema(
                        table.clone(),
                        &Schema::new_with_metadata(
                            fields,
                            df_schema.as_arrow().metadata().clone(),
                        ),
                    )?)
                }
            };
            let expression = self
                .sql_to_expr_ref(expression, scope, &mut planner_context)
                .map_err(|error| {
                    self.context_provider
                        .generation_reference_refusal(error, scope)
                })?;
            generated.push((
                self.ident_normalizer.normalize(column.name.clone()),
                BoundSqlExpression::new(unnormalize_col(expression)?),
            ));
        }
        Ok(generated)
    }

    fn parse_options_map(
        &self,
        options: Vec<(String, Value)>,
        allow_duplicates: bool,
    ) -> Result<HashMap<String, String>> {
        let mut options_map = HashMap::new();
        for (key, value) in options {
            if !allow_duplicates && options_map.contains_key(&key) {
                return refusal_err!("22023", "Option {key} is specified multiple times");
            }

            let Some(value_string) = crate::utils::value_to_string(&value) else {
                return refusal_err!("0A000", "Unsupported Value {}", value);
            };

            if !(&key.contains('.')) {
                // If config does not belong to any namespace, assume it is
                // a format option and apply the format prefix for backwards
                // compatibility.
                let renamed_key = format!("format.{key}");
                options_map.insert(renamed_key.to_lowercase(), value_string);
            } else {
                options_map.insert(key.to_lowercase(), value_string);
            }
        }

        Ok(options_map)
    }

    fn parse_storage_parameters(
        &self,
        options: Vec<SqlOption>,
    ) -> Result<BTreeMap<String, String>> {
        let mut storage_parameters = BTreeMap::new();
        for option in options {
            // PostgreSQL's value-less parameter is a boolean set true, and a
            // namespaced one (`toast.autovacuum_enabled`) is named by its
            // dotted path.
            let (key, value) = match option {
                SqlOption::KeyValue { key, value } => (
                    ident_to_string(&key),
                    self.storage_parameter_value_to_string(value)?,
                ),
                SqlOption::Ident(name) => (ident_to_string(&name), "true".to_string()),
                SqlOption::Reloption(option) => (
                    option
                        .name
                        .0
                        .iter()
                        .map(|part| match part.as_ident() {
                            Some(ident) => ident_to_string(ident),
                            None => part.to_string(),
                        })
                        .collect::<Vec<_>>()
                        .join("."),
                    match option.value {
                        Some(value) => self.storage_parameter_value_to_string(value)?,
                        None => "true".to_string(),
                    },
                ),
                other => {
                    return not_impl_err!(
                        "Only key = value storage parameters are supported, got {other:?}"
                    );
                }
            };
            if storage_parameters.contains_key(&key) {
                return refusal_err!(
                    "22023",
                    "parameter \"{key}\" specified more than once"
                );
            }
            storage_parameters.insert(key, value);
        }

        Ok(storage_parameters)
    }

    fn storage_parameter_value_to_string(&self, value: SQLExpr) -> Result<String> {
        match value {
            SQLExpr::Identifier(ident) => Ok(ident_to_string(&ident)),
            SQLExpr::Value(value) => match crate::utils::value_to_string(&value.value) {
                Some(value_string) => Ok(value_string),
                None => {
                    refusal_err!("42601", "Unsupported storage parameter value {:?}", value.value)
                }
            },
            SQLExpr::UnaryOp { op, expr, .. } => match op {
                UnaryOperator::Plus => Ok(format!("+{expr}")),
                UnaryOperator::Minus => Ok(format!("-{expr}")),
                _ => {
                    refusal_err!("42601", "Unsupported unary op {:?} in storage parameter value", op)
                }
            },
            _ => refusal_err!("42601", "Unsupported storage parameter value {:?}", value),
        }
    }

    /// Generate a plan for EXPLAIN ... that will print out a plan
    ///
    /// Note this is the sqlparser explain statement, not the
    /// datafusion `EXPLAIN` statement.
    fn explain_to_plan(
        &self,
        verbose: bool,
        analyze: bool,
        format: Option<String>,
        statement: DFStatement,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // The explained statement's placeholders are the explain statement's
        // own: it plans with the caller's parameter list.
        let plan = match statement {
            DFStatement::Statement(statement) => {
                self.sql_statement_to_plan_with_context_impl(*statement, planner_context)?
            }
            statement => self.statement_to_plan(statement)?,
        };
        if matches!(plan, LogicalPlan::Explain(_)) {
            return refusal_err!("42601", "Nested EXPLAINs are not supported");
        }

        let plan = Arc::new(plan);
        let schema = LogicalPlan::explain_schema();
        let schema = schema.to_dfschema_ref()?;

        if verbose && format.is_some() {
            return refusal_err!("0A000", "EXPLAIN VERBOSE with FORMAT is not supported");
        }

        if analyze {
            if format.is_some() {
                return refusal_err!("0A000", "EXPLAIN ANALYZE with FORMAT is not supported");
            }
            Ok(LogicalPlan::Analyze(Analyze {
                verbose,
                input: plan,
                schema,
            }))
        } else {
            let stringified_plans =
                vec![plan.to_stringified(PlanType::InitialLogicalPlan)];

            // default to configuration value
            // verbose mode only supports indent format
            let options = self.context_provider.options();
            let format = if verbose {
                ExplainFormat::Indent
            } else if let Some(format) = format {
                ExplainFormat::from_str(&format)?
            } else {
                options.explain.format.clone()
            };

            Ok(LogicalPlan::Explain(Explain {
                verbose,
                explain_format: format,
                plan,
                stringified_plans,
                schema,
                logical_optimization_succeeded: false,
            }))
        }
    }

    fn show_variable_to_plan(&self, variable: &[Ident]) -> Result<LogicalPlan> {
        if !self.has_table("information_schema", "df_settings") {
            return refusal_err!("0A000",
                "SHOW [VARIABLE] is not supported unless information_schema is enabled"
            );
        }

        let verbose = variable
            .last()
            .map(|s| ident_to_string(s) == "verbose")
            .unwrap_or(false);
        let mut variable_vec = variable.to_vec();
        let mut columns: String = "name, value".to_owned();

        if verbose {
            columns = format!("{columns}, description");
            variable_vec = variable_vec.split_at(variable_vec.len() - 1).0.to_vec();
        }

        let variable = object_name_to_string(&ObjectName::from(variable_vec));
        let base_query = format!("SELECT {columns} FROM information_schema.df_settings");
        let query = if variable == "all" {
            // Add an ORDER BY so the output comes out in a consistent order
            format!("{base_query} ORDER BY name")
        } else if variable == "timezone" || variable == "time.zone" {
            // we could introduce alias in OptionDefinition if this string matching thing grows
            format!("{base_query} WHERE name = 'datafusion.execution.time_zone'")
        } else {
            // These values are what are used to make the information_schema table, so we just
            // check here, before actually planning or executing the query, if it would produce no
            // results, and error preemptively if it would (for a better UX)
            let is_valid_variable = self
                .context_provider
                .options()
                .entries()
                .iter()
                .any(|opt| opt.key == variable);

            // Check if it's a runtime variable
            let is_runtime_variable = variable.starts_with("datafusion.runtime.");

            if !is_valid_variable && !is_runtime_variable {
                return refusal_err!(
                    "42704",
                    "unrecognized configuration parameter \"{variable}\""
                );
            }

            format!("{base_query} WHERE name = '{variable}'")
        };

        let mut rewrite = DFParser::parse_sql(&query)?;
        assert_eq!(rewrite.len(), 1);

        self.statement_to_plan(rewrite.pop_front().unwrap())
    }

    /// The rows of `scan` an UPDATE or DELETE of `table`, read under
    /// `relation`, writes when its WHERE clause is `CURRENT OF cursor`: the
    /// one row the cursor stands on, by the condition the context provider
    /// plans on the row identity of `table`. PostgreSQL refuses the clause on
    /// a write through a view (0A000): a cursor stands on a row of a table.
    fn current_of_rows(
        &self,
        scan: LogicalPlan,
        cursor: &Ident,
        table: &TableReference,
        relation: &TableReference,
        view_target: Option<&ViewDmlTarget>,
    ) -> Result<LogicalPlan> {
        if view_target.is_some() {
            return Err(sqlstate_datafusion_err(
                "0A000",
                "WHERE CURRENT OF on a view is not implemented",
            ));
        }
        let condition = self
            .context_provider
            .plan_current_of(cursor, table, relation)?;
        self.qualify_dml_rows(scan, condition)
    }

    fn delete_to_plan_ref(
        &self,
        table: &TableWithJoins,
        using: Option<&[TableWithJoins]>,
        predicate_expr: Option<&SQLExpr>,
        returning: Option<ReturningList<'_>>,
        view_target: Option<&ViewDmlTarget>,
        rule: DmlRulePlanning<'_>,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // A delete through an automatically updatable view retargets onto its
        // base relation, restricted to the rows the view shows. The rows a
        // rule reads are the view's own.
        if !rule.plans_rows()
            && let TableFactor::Table { name, .. } = &table.relation
            && let Some(view_target) = self.context_provider.resolve_dml_view_target(
                name,
                DmlViewEvent::Delete,
                &[],
            )?
        {
            let rewritten = crate::view_dml::rewrite_delete(
                &view_target,
                table,
                predicate_expr,
                returning.map(|returning| returning.items),
            );
            let plan = self.delete_to_plan_ref(
                &rewritten.table,
                using,
                rewritten.predicate.as_ref(),
                rewritten_returning(rewritten.returning.as_deref(), returning),
                Some(&view_target),
                rule,
                outer_planner_context,
            )?;
            // A check option is over the rows a write leaves in the view's
            // relation, and a DELETE leaves none.
            return crate::view_dml::stamp_base_source(plan, &view_target);
        }
        // Extract table name from the TableWithJoins
        let (table_name, table_alias) = match &table.relation {
            TableFactor::Table { name, alias, .. } => (name.clone(), alias.clone()),
            _ => refusal_err!("42601", "Cannot delete from non-table relation!")?,
        };

        // Do a table lookup to verify the table exists
        let table_ref = self.object_name_to_table_reference(table_name)?;
        let table_source = self.context_provider.get_table_source(table_ref.clone())?;
        let table_schema = DFSchema::try_from(table_source.schema())?;
        let target_relation =
            dml_target_relation(&self.ident_normalizer, &table_ref, table_alias.as_ref());
        let mut target_select_rights = TargetSelectRights::NotRequired;
        let mut target_read_columns = Vec::new();
        let read_relation =
            view_row_relation(view_target, &target_relation, table_alias.as_ref());

        // Clone the outer planner context to inherit CTEs
        let mut planner_context = outer_planner_context.clone();

        // Build scan, joining with USING tables if present (similar to UPDATE FROM)
        // This implements PostgreSQL's DELETE ... USING syntax where additional
        // tables can be specified to form joins for the WHERE clause. The
        // rows a rule reads are read, not deleted.
        let mut scan = self.plan_table_with_joins_ref(table, &mut planner_context)?;
        if !rule.plans_rows() {
            scan = mark_dml_result_relation(scan, TableScan::into_update_delete_target)?;
        }
        scan = apply_bound_view_row_restrictions(
            scan,
            view_target.map_or(&[], |target| target.row_restrictions.as_slice()),
        )?;
        if let Some(using_tables) = using {
            let old_outer_from_schema =
                planner_context.set_outer_from_schema(Some(Arc::clone(scan.schema())));
            for using_table in using_tables {
                let right =
                    self.plan_table_with_joins_ref(using_table, &mut planner_context)?;
                scan = LogicalPlanBuilder::from(scan).cross_join(right)?.build()?;
                planner_context.set_outer_from_schema(Some(Arc::clone(scan.schema())));
            }
            planner_context.set_outer_from_schema(old_outer_from_schema);
        }
        let (joined, rule_rows) =
            self.join_rule_rows(scan, rule.scope, &mut planner_context)?;
        scan = joined;
        // Oracle's ROWNUM in the WHERE clause numbers the target rows.
        scan = self.number_dml_rows(scan, predicate_expr.as_slice())?;
        let read_rule_rows = |expr: Expr| match &rule_rows {
            Some(rows) => rows.read_in_place(expr),
            None => Ok(expr),
        };

        let predicate_expr =
            if let Some(rows) = view_target.and_then(|t| t.join_rows.as_ref()) {
                (scan, target_select_rights) = self.join_view_rows(
                    scan,
                    rows,
                    &read_relation,
                    &target_relation,
                    predicate_expr,
                    &mut planner_context,
                    &mut target_read_columns,
                )?;
                None
            } else {
                predicate_expr
            };
        let source = match predicate_expr {
            None => scan,
            Some(SQLExpr::CurrentOf { cursor_name, .. }) => self.current_of_rows(
                scan,
                cursor_name,
                &table_ref,
                &target_relation,
                view_target,
            )?,
            Some(predicate_expr) => {
                let statement_scan =
                    rule_rows.as_ref().map_or(&scan, |rows| rows.binding_scan());
                let binding_scope = view_target
                    .map(|target| {
                        view_expression_scope_under(
                            statement_scan,
                            table_schema.fields().len(),
                            target,
                            &read_relation,
                        )
                    })
                    .transpose()?;
                let binding_schema = binding_scope
                    .as_ref()
                    .map_or_else(|| statement_scan.schema(), LogicalPlan::schema);
                let mut filter_expr = self.sql_to_expr_ref(
                    predicate_expr,
                    binding_schema,
                    &mut planner_context,
                )?;
                filter_expr =
                    self.plan_condition_expr(filter_expr, "WHERE", binding_schema)?;
                filter_expr = read_rule_rows(filter_expr)?;
                target_select_rights = TargetSelectRights::reading_and_recording(
                    &read_relation,
                    [&filter_expr],
                    &mut target_read_columns,
                )?;
                if let Some(target) = view_target {
                    filter_expr = substitute_bound_view_reads(
                        filter_expr,
                        target,
                        &read_relation,
                        scan.schema(),
                        table_schema.fields().len(),
                    )?;
                }
                let mut using_columns = HashSet::new();
                expr_to_columns(&filter_expr, &mut using_columns)?;
                let filter_expr = normalize_col_with_schemas_and_ambiguity_check(
                    filter_expr,
                    &[&[scan.schema()]],
                    &[using_columns.into()],
                )?;
                self.qualify_dml_rows(scan, filter_expr)?
            }
        };

        let mut source = source;
        // A rule fired by the delete reads each deleted row as OLD.
        let rule_values = || {
            RuleRowValues::new(
                table_schema
                    .fields()
                    .iter()
                    .filter(|field| !is_system_column(field))
                    .map(|field| {
                        (
                            field.name().clone(),
                            Expr::Column(Column::new(
                                Some(target_relation.clone()),
                                field.name(),
                            )),
                        )
                    })
                    .collect(),
                Vec::new(),
            )
        };
        match rule.mode {
            DmlRuleMode::Rows => return rule_values().rows_over(source),
            DmlRuleMode::Unclaimed(conditions) => {
                source = self.keep_unclaimed_rows(
                    source,
                    conditions,
                    &rule_values(),
                    &mut planner_context,
                )?;
            }
            DmlRuleMode::Write => {}
        }
        // The relations the input carries beside the target, once planned
        // (after the RETURNING list is bound, so its wildcards never see a
        // junk column).
        let mut carried = None;
        let mut returning_exprs = None;
        let mut returning_col_names = None;
        let mut returning_output_schema = None;
        let mut returning_context = None;
        if let Some(returning) = returning {
            // RETURNING reads the deleted row: its own columns are projected
            // under their names, read under the relation it was scanned as (a
            // USING table may carry a column of the same name), and the
            // USING-source columns and subqueries the list reads ride
            // alongside as passthrough columns.
            let target_width = table_schema.fields().len();
            let mut projected_exprs = table_schema
                .fields()
                .iter()
                .map(|field| {
                    Expr::Column(Column::new(Some(target_relation.clone()), field.name()))
                        .alias(field.name())
                })
                .collect::<Vec<_>>();
            let binding = match (view_target, &rule_rows) {
                (Some(target), _) => view_expression_scope_under(
                    &source,
                    target_width,
                    target,
                    &read_relation,
                )?,
                (None, Some(rows)) => rows.binding_plan(&source)?,
                (None, None) => source.clone(),
            };
            let scope = ReturningScope {
                binding: &binding,
                target: read_relation.clone(),
                target_width: view_target
                    .map_or(target_width, |target| target.read_expressions.len()),
                statement: ReturningStatement::Delete,
            };
            let mut bound =
                self.bind_returning(&scope, returning, &mut planner_context)?;
            bound.exprs = bound
                .exprs
                .into_iter()
                .map(read_rule_rows)
                .collect::<Result<Vec<_>>>()?;
            target_select_rights = target_select_rights.and(
                bound.record_target_reads(&read_relation, &mut target_read_columns)?,
            );
            let view_reads = view_target
                .map(|target| view_row_reads(target, source.schema(), target_width))
                .transpose()?;
            let labels = bound.labels;
            let output = if bound.dual_image {
                let mut reads = ReturningReads::new(
                    &scope,
                    &bound.rows,
                    true,
                    &table_schema,
                    None,
                    view_reads,
                    None,
                    0,
                )?;
                let exprs = bound
                    .exprs
                    .into_iter()
                    .map(|expr| reads.read_item(expr))
                    .collect::<Result<Vec<_>>>()?;
                let carried_input = carry_dml_input(source, &target_relation, &mut [])?;
                source = carried_input.source;
                projected_exprs.extend(carried_input.junk);
                carried = Some(carried_input.carried);
                projected_exprs.extend(reads.take_passthrough());
                source = project(source, projected_exprs)?;
                let context = reads.dml_context(source.schema(), target_width)?;
                let output = returning_output(
                    exprs,
                    &labels,
                    context.eval_schema(),
                    source.schema().metadata().clone(),
                )?;
                returning_context = Some(context);
                output
            } else {
                let mut logical_exprs = bound.exprs;
                if let Some(target) = view_target {
                    logical_exprs = substitute_bound_view_returning(
                        logical_exprs,
                        &binding,
                        target,
                        &read_relation,
                        source.schema(),
                        target_width,
                    )?;
                }
                let target_column_names = table_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().to_string())
                    .collect::<HashSet<_>>();
                let (rewritten, passthrough_exprs) = rewrite_update_returning_exprs(
                    logical_exprs,
                    source.schema(),
                    &target_column_names,
                    &target_relation,
                )?;
                let (rewritten, lifted_exprs) =
                    lift_subquery_returning_exprs(rewritten, passthrough_exprs.len())?;
                let carried_input = carry_dml_input(source, &target_relation, &mut [])?;
                source = carried_input.source;
                projected_exprs.extend(carried_input.junk);
                carried = Some(carried_input.carried);
                projected_exprs.extend(passthrough_exprs);
                source = project(source, projected_exprs)?;
                source = project_with_lifted_exprs(source, lifted_exprs)?;
                let written_row =
                    written_row_schema(source.schema(), table_source.schema().as_ref())?;
                returning_output(
                    rewritten,
                    &labels,
                    &written_row,
                    source.schema().metadata().clone(),
                )?
            };
            returning_col_names = Some(labels);
            returning_exprs = Some(output.0);
            returning_output_schema = Some(output.1);
        }

        let carried = match carried {
            Some(carried) => carried,
            None => {
                let carried_input = carry_dml_input(source, &target_relation, &mut [])?;
                source = carried_input.source;
                if !carried_input.junk.is_empty() {
                    let mut exprs = table_schema
                        .fields()
                        .iter()
                        .map(|field| {
                            Expr::Column(Column::new(
                                Some(target_relation.clone()),
                                field.name(),
                            ))
                            .alias(field.name())
                        })
                        .collect::<Vec<_>>();
                    exprs.extend(carried_input.junk);
                    source = project(source, exprs)?;
                }
                carried_input.carried
            }
        };
        let mut dml = DmlStatement::new(
            table_ref,
            table_source,
            WriteOp::Delete,
            Arc::new(source),
            target_select_rights,
        )
        .with_carried(carried);
        dml.target_read_columns = Some(target_read_columns);
        if let Some(ret_cols) = returning_col_names {
            dml = dml.with_returning_columns(ret_cols);
        }
        if let Some(ret_exprs) = returning_exprs {
            dml = dml.with_returning_exprs(ret_exprs);
        }
        if let Some(context) = returning_context {
            dml = dml.with_returning_context(context);
        }
        if let Some(output_schema) = returning_output_schema {
            dml = dml.with_output_schema(output_schema);
        }
        let plan = LogicalPlan::Dml(dml);
        Ok(plan)
    }

    /// The query an INSERT reads its rows from, with each quoted literal its
    /// select list writes into a target column read as a value of that
    /// column where the literal is written: a literal's type is unknown
    /// until the column settles it, and a literal the column's input
    /// rejects is reported at the literal, as for `INSERT ... VALUES`.
    fn assign_selected_literals(
        &self,
        source: LogicalPlan,
        value_sources: &[Vec<(usize, &[AccessExpr])>],
        table_schema: &DFSchema,
    ) -> Result<LogicalPlan> {
        let LogicalPlan::Projection(projection) = source else {
            return Ok(source);
        };
        let mut exprs = projection.expr.clone();
        let mut assigned = false;
        for (index, sources) in value_sources.iter().enumerate() {
            let [(slot, [])] = sources.as_slice() else {
                continue;
            };
            let mut written = &exprs[*slot];
            let name = match written {
                Expr::Alias(alias) => Some(alias.name.clone()),
                _ => None,
            };
            // A second item of one name, as of two unnamed literals, is
            // renamed over the name it was given.
            while let Expr::Alias(alias) = written {
                written = alias.expr.as_ref();
            }
            if !matches!(
                written,
                Expr::Literal(
                    ScalarValue::Utf8(Some(_))
                        | ScalarValue::Utf8View(Some(_))
                        | ScalarValue::LargeUtf8(Some(_)),
                    None
                )
            ) {
                continue;
            }
            let output_name =
                name.unwrap_or_else(|| exprs[*slot].schema_name().to_string());
            let value = self.assign_to_column(
                written.clone(),
                table_schema.field(index),
                projection.input.schema(),
            )?;
            exprs[*slot] = value.alias(output_name);
            assigned = true;
        }
        if !assigned {
            return Ok(LogicalPlan::Projection(projection));
        }
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::clone(&projection.input),
        )?))
    }

    /// `value` as it reaches `column` by assignment: the provider's
    /// assignment coercion, else a cast to the column's type. Every value a
    /// statement writes into a column takes this one path, a default the
    /// statement leaves to the column included.
    pub(super) fn assign_to_column(
        &self,
        value: Expr,
        column: &FieldRef,
        schema: &DFSchema,
    ) -> Result<Expr> {
        match self
            .context_provider
            .plan_assignment_coercion(&value, column, schema)?
        {
            Some(coerced) => Ok(coerced),
            // NULL takes the column's complete identity. A carrier-only cast
            // would lose nominal types before VALUES common-type inference.
            None if matches!(value, Expr::Literal(ScalarValue::Null, _)) => Ok(
                Expr::Cast(Cast::new_from_field(Box::new(value), Arc::clone(column))),
            ),
            None => value.cast_to(column.data_type(), schema),
        }
    }

    /// The value `SET column = DEFAULT` assigns, bound: the default of the view
    /// the statement writes through, else the one of a sequence-backed column,
    /// else the column's own, or NULL when it has none.
    fn updated_column_default(
        &self,
        column: &str,
        view_default: Option<Expr>,
        generated: Option<&DmlGeneratedColumns>,
        table_source: &dyn TableSource,
    ) -> Result<Expr> {
        let default = view_default
            .or_else(|| generated.and_then(|generated| generated.explicit_default(column)))
            .or_else(|| table_source.get_column_default(column).cloned())
            .unwrap_or_else(|| Expr::Literal(ScalarValue::Null, None));
        self.context_provider.bind_column_default(default)
    }

    /// `assigned`, a value a write stores in `column` after its assignment,
    /// as the column stores it: in an Oracle `DEFAULT ON NULL` column
    /// declared for this write (an UPDATE's when `update`, else an
    /// INSERT's), `coalesce(assigned, default)`, the column's default
    /// reaching the column by assignment; in any other column, `assigned`.
    fn with_on_null_default(
        &self,
        assigned: Expr,
        column: &FieldRef,
        generated: Option<&DmlGeneratedColumns>,
        update: bool,
    ) -> Result<Expr> {
        let Some(default) = generated
            .and_then(|generated| generated.on_null_default(column.name(), update))
        else {
            return Ok(assigned);
        };
        let Some(coalesce) = self.context_provider.get_function_meta("coalesce") else {
            return internal_err!(
                "DEFAULT ON NULL column \"{}\" needs the coalesce function",
                column.name()
            );
        };
        let default = self.context_provider.bind_column_default(default)?;
        let default = self.assign_to_column(default, column, &DFSchema::empty())?;
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
            coalesce,
            vec![assigned, default],
        )))
    }

    /// Restate one MERGE `INSERT` value row as the complete target row in its
    /// own column order, as PostgreSQL's rewriter completes an INSERT target
    /// list: a column the statement does not name, or writes as `DEFAULT`
    /// (`None` in `values`), takes its default, and under `OVERRIDING USER
    /// VALUE` an identity column takes its default whatever was written. The
    /// arm's kernel and the READ COMMITTED recheck both write this row as it
    /// stands. `named_columns` empty means the row was written positionally
    /// over the whole target row; the columns it names are the target's, each
    /// named once.
    fn merge_insert_row_in_table_order(
        &self,
        target_schema: &Schema,
        named_columns: &[String],
        values: &[Option<Expr>],
        defaults: &MergeInsertDefaults<'_>,
        value_schema: &DFSchema,
    ) -> Result<Vec<Expr>> {
        let positions: HashMap<&str, usize> = if named_columns.is_empty() {
            let width = target_schema.fields().len();
            if values.len() > width
                || (values.len() < width
                    && self.context_provider.insert_targets_every_column())
            {
                return Err(self
                    .context_provider
                    .insert_width_error(values.len(), width));
            }
            // A positional row covers the leading columns of the target in
            // its own order and the rest come from their defaults; an empty
            // row is DEFAULT VALUES.
            target_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(index, _)| *index < values.len())
                .map(|(index, field)| (field.name().as_str(), index))
                .collect()
        } else {
            if named_columns.len() != values.len() {
                return Err(self
                    .context_provider
                    .insert_width_error(values.len(), named_columns.len()));
            }
            named_columns
                .iter()
                .enumerate()
                .map(|(index, column)| (column.as_str(), index))
                .collect()
        };

        let mut row = Vec::with_capacity(target_schema.fields().len());
        for field in target_schema.fields() {
            let written = positions
                .get(field.name().as_str())
                .and_then(|index| values[*index].as_ref())
                .filter(|_| !defaults.discards_written_value(field.name()));
            // Every value reaches its column by assignment, so an untyped
            // literal such as NULL reaches the writer as that column's value
            // rather than as an unresolved null.
            let expr = match written {
                Some(value) => {
                    let assigned =
                        self.assign_to_column(value.clone(), field, value_schema)?;
                    self.with_on_null_default(assigned, field, defaults.generated, false)?
                }
                None => self.assign_to_column(
                    self.context_provider
                        .bind_column_default(defaults.column_default(field.name()))?,
                    field,
                    &DFSchema::empty(),
                )?,
            };
            row.push(expr);
        }
        // The arm's kernel writes the row as it stands, so the row holds each
        // generated column's value: its generation expression over the row's
        // other values, reaching the column by assignment as an UPDATE's
        // recomputed value does.
        if let Some(generated) = defaults.generated {
            let row_values = target_schema
                .fields()
                .iter()
                .zip(&row)
                .map(|(field, value)| (field.name().clone(), value.clone()))
                .collect::<HashMap<_, _>>();
            for (column, expression) in &generated.generated_expressions {
                let position = target_schema.index_of(column)?;
                row[position] = self.assign_to_column(
                    substitute_bound_row_columns(expression, &row_values)?,
                    &target_schema.fields()[position],
                    value_schema,
                )?;
            }
        }
        Ok(row)
    }

    /// A MERGE whose dialect draws each sequence once per row of a statement
    /// ([`ContextProvider::row_sequence_draw`]): every sequence its clauses
    /// draw, written as NEXTVAL or the default of a column an INSERT arm
    /// leaves to its sequence or identity, becomes one column of `source`,
    /// drawn once for each source row whatever the row's action, a matched
    /// row and a row no arm takes included, and read by every clause that
    /// draws it. In any other
    /// dialect, and for a MERGE that draws no sequence, `source` and
    /// `clauses` as they are.
    fn draw_merge_sequences_per_source_row(
        &self,
        source: LogicalPlan,
        clauses: Vec<MergeClause>,
    ) -> Result<(LogicalPlan, Vec<MergeClause>)> {
        let mut draws: Vec<(String, Expr)> = Vec::new();
        let mut read_draws = |expr: Expr| -> Result<Expr> {
            expr.transform_up(|expr| {
                let Some(sequence) = self.context_provider.row_sequence_draw(&expr)
                else {
                    return Ok(Transformed::no(expr));
                };
                let position =
                    match draws.iter().position(|(drawn, _)| *drawn == sequence) {
                        Some(position) => position,
                        None => {
                            draws.push((sequence, expr));
                            draws.len() - 1
                        }
                    };
                Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                    format!("{MERGE_SEQUENCE_DRAW_PREFIX}{position}"),
                ))))
            })
            .map(|transformed| transformed.data)
        };
        let mut read_clauses = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let predicate = clause.predicate.map(&mut read_draws).transpose()?;
            let action = match clause.action {
                MergeAction::Insert(insert) => {
                    let kind = match insert.kind {
                        MergeInsertKind::Values(rows) => {
                            let mut read_rows = Vec::with_capacity(rows.len());
                            for row in rows {
                                read_rows.push(
                                    row.into_iter()
                                        .map(&mut read_draws)
                                        .collect::<Result<Vec<_>>>()?,
                                );
                            }
                            MergeInsertKind::Values(read_rows)
                        }
                        MergeInsertKind::Row => MergeInsertKind::Row,
                    };
                    MergeAction::Insert(MergeInsertExpr {
                        kind,
                        insert_predicate: insert
                            .insert_predicate
                            .map(&mut read_draws)
                            .transpose()?,
                        ..insert
                    })
                }
                MergeAction::Update(update) => {
                    let mut assignments = Vec::with_capacity(update.assignments.len());
                    for assignment in update.assignments {
                        assignments.push(MergeAssignment {
                            target: assignment.target,
                            value: read_draws(assignment.value)?,
                        });
                    }
                    MergeAction::Update(MergeUpdateExpr {
                        assignments,
                        update_predicate: update
                            .update_predicate
                            .map(&mut read_draws)
                            .transpose()?,
                        delete_predicate: update
                            .delete_predicate
                            .map(&mut read_draws)
                            .transpose()?,
                    })
                }
                action @ (MergeAction::Delete | MergeAction::DoNothing) => action,
            };
            read_clauses.push(MergeClause {
                clause_kind: clause.clause_kind,
                predicate,
                action,
            });
        }
        if draws.is_empty() {
            return Ok((source, read_clauses));
        }
        let mut columns = source
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        columns.extend(draws.into_iter().enumerate().map(|(position, (_, draw))| {
            draw.alias(format!("{MERGE_SEQUENCE_DRAW_PREFIX}{position}"))
        }));
        let source =
            LogicalPlan::Projection(Projection::try_new(columns, Arc::new(source))?);
        Ok((source, read_clauses))
    }

    fn lower_merge_object_name(&self, name: ObjectName) -> Result<Vec<String>> {
        name.0
            .into_iter()
            .map(|part| {
                part.as_ident()
                    .cloned()
                    .map(|ident| self.ident_normalizer.normalize(ident))
                    .ok_or_else(|| {
                        refusal_datafusion_err!("42601",
                            "MERGE assignment target contains a dynamic name part: {part}"
                        )
                    })
            })
            .collect()
    }

    fn lower_merge_assignment_target(
        &self,
        target: AssignmentTarget,
    ) -> Result<MergeAssignmentTarget> {
        Ok(match target {
            AssignmentTarget::ColumnName(name) => {
                MergeAssignmentTarget::ColumnName(self.lower_merge_object_name(name)?)
            }
            AssignmentTarget::Tuple(names) => MergeAssignmentTarget::Tuple(
                names
                    .into_iter()
                    .map(|name| self.lower_merge_object_name(name))
                    .collect::<Result<Vec<_>>>()?,
            ),
            AssignmentTarget::Indirection(target) => {
                MergeAssignmentTarget::Indirection(target.to_string())
            }
            AssignmentTarget::Row(_) => return set_row_outside_plsql(),
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn merge_to_plan(
        &self,
        _into: bool,
        table: TableFactor,
        source: TableFactor,
        source_joins: Vec<ast::Join>,
        on: Box<ast::Expr>,
        clauses: Vec<ast::MergeClause>,
        output: Option<&ast::OutputClause>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let returning = match output {
            None => None,
            Some(ast::OutputClause::Returning {
                select_items,
                row_aliases,
                ..
            }) => Some(ReturningList {
                items: select_items,
                row_aliases: row_aliases.as_deref().unwrap_or_default(),
            }),
            Some(ast::OutputClause::Output { .. }) => {
                return not_impl_err!("MERGE OUTPUT is not supported");
            }
        };

        // A MERGE into an automatically updatable view retargets onto the
        // view's base relation, as PostgreSQL's rewriteTargetView does: the
        // statement's expressions read the view's row, its arms write the
        // base columns behind the view's, the view's row restrictions limit
        // the rows the target offers, and its check option binds the rows
        // the arms write. The arms' row actions decide whether the view's
        // INSTEAD OF triggers own the statement instead, in which case it is
        // not retargeted at all.
        let mut row_actions = MergeRowActions::default();
        for clause in &clauses {
            match &clause.action {
                ast::MergeAction::Insert(_) => {
                    row_actions.declare(MergeRowAction::Insert)
                }
                ast::MergeAction::Update { .. } => {
                    row_actions.declare(MergeRowAction::Update)
                }
                ast::MergeAction::Delete => row_actions.declare(MergeRowAction::Delete),
                ast::MergeAction::DoNothing => {}
            }
        }
        let view_target = match &table {
            TableFactor::Table { name, .. } => self
                .context_provider
                .resolve_dml_view_target(name, DmlViewEvent::Merge(row_actions), &[])?,
            _ => None,
        };
        let mut table = table;
        let mut clauses = clauses;
        // Per arm, the view's own defaults for the columns an INSERT arm
        // leaves out, keyed by base column.
        let mut arm_view_defaults = vec![Vec::new(); clauses.len()];
        if let Some(view_target) = &view_target {
            arm_view_defaults =
                crate::view_dml::rewrite_merge_clauses(view_target, &mut clauses)
                    .map_err(|failure| {
                        self.context_provider
                            .dml_view_error(failure.as_view_error(&view_target.view_name))
                    })?;
            if let TableFactor::Table { name, alias, .. } = &mut table {
                *name = view_target.base_relation.clone();
                // Without an alias the statement names the target by the
                // view's name.
                if alias.is_none() {
                    *alias = Some(ast::TableAlias {
                        name: Ident::with_quote('"', view_target.view_name.as_str()),
                        columns: Vec::new(),
                        implicit: false,
                    });
                }
            }
        }

        // MERGE insert clauses face the same generated- and identity-column
        // contract as a standalone INSERT.
        let generated_columns = if let TableFactor::Table { name, .. } = &table {
            crate::dml_front::prepare_merge_insert_clauses(
                self.context_provider,
                name,
                &clauses,
            )?
        } else {
            None
        };

        let (table_name, table_alias) = match table {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                only: _,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                if args.is_some() {
                    return not_impl_err!("MERGE target table functions not supported");
                }
                if !with_hints.is_empty() {
                    return not_impl_err!("MERGE target table hints not supported");
                }
                if version.is_some() {
                    return not_impl_err!("MERGE target table version not supported");
                }
                if with_ordinality {
                    return not_impl_err!("MERGE target WITH ORDINALITY not supported");
                }
                if !partitions.is_empty() {
                    return not_impl_err!("MERGE target partitions not supported");
                }
                if json_path.is_some() {
                    return not_impl_err!("MERGE target JSON path not supported");
                }
                if sample.is_some() {
                    return not_impl_err!("MERGE target TABLESAMPLE not supported");
                }
                if !index_hints.is_empty() {
                    return not_impl_err!("MERGE target index hints not supported");
                }
                (name, alias)
            }
            _ => refusal_err!("42601", "MERGE target must be a table")?,
        };

        let table_ref = self.object_name_to_table_reference(table_name)?;
        let table_source = self.context_provider.get_table_source(table_ref.clone())?;
        let table_source = match view_target
            .as_ref()
            .and_then(|target| target.base_source.as_ref())
        {
            Some(base_source) => base_source.stamp(table_source)?,
            None => table_source,
        };
        let target_schema = table_source.schema();
        let target_relation =
            dml_target_relation(&self.ident_normalizer, &table_ref, table_alias.as_ref());
        let mut target_plan = mark_dml_result_relation(
            LogicalPlanBuilder::scan(table_ref.clone(), Arc::clone(&table_source), None)?
                .build()?,
            TableScan::into_merge_target,
        )?;
        if let Some(alias) = table_alias {
            target_plan = self.apply_table_alias(target_plan, alias)?;
        }

        // `USING a JOIN b ON ...` makes the whole join the source relation, so
        // dropping the joins would let rows the join excludes reach the WHEN
        // clauses and be written.
        let source_plan = self.plan_table_with_joins_ref(
            &TableWithJoins {
                relation: source,
                joins: source_joins,
            },
            planner_context,
        )?;

        let join_schema = build_join_schema(
            target_plan.schema(),
            source_plan.schema(),
            &JoinType::Inner,
        )?;
        // Through a view, the statement's expressions read the view's row
        // under the target's name: they bind against the view's columns and
        // then read the base row the view's columns are computed from.
        let target_width = target_schema.fields().len();
        let view_scope = view_target
            .as_ref()
            .map(|target| {
                view_expression_scope_under(
                    &target_plan,
                    target_width,
                    target,
                    &target_relation,
                )
            })
            .transpose()?;
        let binding_target_schema = view_scope
            .as_ref()
            .map_or_else(|| target_plan.schema(), LogicalPlan::schema);
        let binding_join_schema = build_join_schema(
            binding_target_schema,
            source_plan.schema(),
            &JoinType::Inner,
        )?;

        // A clause sees only the rows that exist for its match kind: a NOT
        // MATCHED [BY TARGET] clause has no target row, and a NOT MATCHED BY
        // SOURCE clause has no source row. Resolving their expressions against
        // the whole join would make a name the two sides share ambiguous, and
        // would let a clause read a row that is not there.
        let mut target_read_columns = Vec::new();
        let mut normalize_expr_in =
            |sql_expr: SQLExpr, schema: &DFSchema| -> Result<Expr> {
                let expr = self.sql_to_expr(sql_expr, schema, planner_context)?;
                let mut using_columns = HashSet::new();
                expr_to_columns(&expr, &mut using_columns)?;
                let expr = normalize_col_with_schemas_and_ambiguity_check(
                    expr,
                    &[&[schema]],
                    &[using_columns.into()],
                )?;
                TargetSelectRights::reading_and_recording(
                    &target_relation,
                    [&expr],
                    &mut target_read_columns,
                )?;
                match &view_target {
                    Some(target) => substitute_bound_view_reads_under(
                        expr,
                        target,
                        target_relation.table(),
                        target_plan.schema(),
                        target_width,
                    ),
                    None => Ok(expr),
                }
            };

        let on_expr = normalize_expr_in(*on, &binding_join_schema)?;

        let mut merge_clauses = Vec::with_capacity(clauses.len());
        for (clause, view_defaults) in clauses.into_iter().zip(&arm_view_defaults) {
            // The schema the clause's expressions are written against, and
            // the one their bound values read.
            let (clause_schema, value_schema) = match clause.clause_kind {
                ast::MergeClauseKind::NotMatched
                | ast::MergeClauseKind::NotMatchedByTarget => {
                    (source_plan.schema().as_ref(), source_plan.schema().as_ref())
                }
                ast::MergeClauseKind::NotMatchedBySource => (
                    binding_target_schema.as_ref(),
                    target_plan.schema().as_ref(),
                ),
                ast::MergeClauseKind::Matched => (&binding_join_schema, &join_schema),
            };
            // ROWNUM written in a WHEN clause numbers no rows: it is the
            // NUMBER 0 on every row.
            let clause_rows = LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(clause_schema.clone()),
            });
            let mut normalize_expr = |sql_expr: SQLExpr| -> Result<Expr> {
                let numbered = self.number_dml_rows(clause_rows.clone(), &[&sql_expr])?;
                let Some(counter) = RowCounter::of(&numbered)
                    .map(|numbered| Arc::clone(numbered.counter_field()))
                else {
                    return normalize_expr_in(sql_expr, clause_schema);
                };
                let zero = match self.context_provider.plan_number_literal("0", false)? {
                    Some(zero) => zero,
                    None => Expr::Literal(ScalarValue::Int64(Some(0)), None),
                };
                normalize_expr_in(sql_expr, numbered.schema())?
                    .transform_up(|expr| match &expr {
                        Expr::Column(column)
                            if column.relation.is_none()
                                && column.name == *counter.name() =>
                        {
                            Ok(Transformed::yes(zero.clone()))
                        }
                        _ => Ok(Transformed::no(expr)),
                    })
                    .map(|transformed| transformed.data)
            };
            // `WHEN ... AND` requires a boolean; a bare `ON` is planned as
            // written, as PostgreSQL leaves it uncoerced.
            let predicate = match clause.predicate {
                Some(predicate) => Some(self.plan_condition_expr(
                    normalize_expr(predicate)?,
                    "WHEN",
                    value_schema,
                )?),
                None => None,
            };

            let action = match clause.action {
                ast::MergeAction::Insert(insert) => {
                    let insert_predicate =
                        insert.where_clause.map(&mut normalize_expr).transpose()?;
                    let overriding = insert.overriding.map(|kind| match kind {
                        OverridingKind::SystemValue => MergeIdentityOverride::SystemValue,
                        OverridingKind::UserValue => MergeIdentityOverride::UserValue,
                    });
                    let named_columns = insert
                        .columns
                        .iter()
                        .map(|ident| self.ident_normalizer.normalize(ident.clone()))
                        .collect::<Vec<_>>();
                    let defaults = MergeInsertDefaults {
                        table_source: table_source.as_ref(),
                        generated: generated_columns.as_ref(),
                        overriding,
                        view_defaults,
                    };
                    // The row an INSERT arm writes is the target's stored
                    // columns: a system column the statement reads (the
                    // `tableoid` its RETURNING list names) is no column it
                    // writes, as an INSERT's target row never has one.
                    let written_row = Schema::new_with_metadata(
                        target_schema
                            .fields()
                            .iter()
                            .filter(|field| !is_system_column(field))
                            .cloned()
                            .collect::<Vec<_>>(),
                        target_schema.metadata().clone(),
                    );
                    for (index, (column, written)) in
                        named_columns.iter().zip(&insert.columns).enumerate()
                    {
                        let span = convert_parser_span(written.span);
                        if written_row.index_of(column).is_err() {
                            return Err(unknown_target_column(column, &table_ref, span));
                        }
                        if named_columns[..index].contains(column) {
                            return Err(repeated_target_column(column, span));
                        }
                    }
                    let written_columns: Vec<String> = if named_columns.is_empty() {
                        let width = match &insert.kind {
                            ast::MergeInsertKind::DefaultValues => 0,
                            ast::MergeInsertKind::Values(values) => {
                                values.rows.first().map_or(0, Vec::len)
                            }
                            ast::MergeInsertKind::Row => written_row.fields().len(),
                        };
                        written_row
                            .fields()
                            .iter()
                            .take(width)
                            .map(|field| field.name().clone())
                            .collect()
                    } else {
                        named_columns.clone()
                    };
                    let kind = match insert.kind {
                        // DEFAULT VALUES is the whole row taken from defaults:
                        // an empty explicit row that the expansion below fills.
                        ast::MergeInsertKind::DefaultValues => {
                            MergeInsertKind::Values(vec![
                                self.merge_insert_row_in_table_order(
                                    &written_row,
                                    &named_columns,
                                    &[],
                                    &defaults,
                                    value_schema,
                                )?,
                            ])
                        }
                        ast::MergeInsertKind::Values(values) => {
                            let mut rows = Vec::with_capacity(values.rows.len());
                            for row in values.rows {
                                let mut expr_row = Vec::with_capacity(row.len());
                                for value in row {
                                    expr_row.push(match value {
                                        SQLExpr::Identifier(ident)
                                            if is_default_identifier(&ident) =>
                                        {
                                            None
                                        }
                                        value => Some(normalize_expr(value)?),
                                    });
                                }
                                rows.push(self.merge_insert_row_in_table_order(
                                    &written_row,
                                    &named_columns,
                                    &expr_row,
                                    &defaults,
                                    value_schema,
                                )?);
                            }
                            MergeInsertKind::Values(rows)
                        }
                        ast::MergeInsertKind::Row => MergeInsertKind::Row,
                    };
                    // The column list the expansion produced is the target
                    // row's own, in table order, and the row the planner
                    // completed provides every one of them.
                    let columns: Vec<String> = written_row
                        .fields()
                        .iter()
                        .map(|field| field.name().clone())
                        .collect();
                    MergeAction::Insert(MergeInsertExpr {
                        columns,
                        written_columns,
                        overriding,
                        kind,
                        insert_predicate,
                    })
                }
                ast::MergeAction::Update {
                    assignments: update_assignments,
                    where_clause,
                    delete_where,
                } => {
                    let mut assignments = Vec::with_capacity(update_assignments.len());
                    for assignment in update_assignments {
                        let reference_span = match &assignment.target {
                            AssignmentTarget::ColumnName(name) => {
                                Self::reference_start_span(name)
                            }
                            _ => None,
                        };
                        let target =
                            self.lower_merge_assignment_target(assignment.target)?;
                        let is_default = is_default_identifier_expr(&assignment.value);
                        if let Some(name) = target.column_name() {
                            check_updated_column(
                                self.context_provider,
                                generated_columns.as_ref(),
                                name,
                                is_default,
                            )?;
                        }
                        let mut value = match target.column_name() {
                            Some(name) if is_default => {
                                // DEFAULT on a generated column writes its
                                // expression's value, which the write computes
                                // when it assigns a column the expression
                                // reads; otherwise the stored value stands.
                                if generated_columns.as_ref().is_some_and(|generated| {
                                    generated.columns.iter().any(|column| column == name)
                                }) {
                                    continue;
                                }
                                self.updated_column_default(
                                    name,
                                    view_target
                                        .as_ref()
                                        .and_then(|target| target.base_column_default(name)),
                                    generated_columns.as_ref(),
                                    table_source.as_ref(),
                                )?
                            }
                            _ => normalize_expr(assignment.value)?,
                        };
                        // A column's value reaches it by assignment, exactly
                        // as an UPDATE's does, and a target the relation has
                        // no column for is refused where it is written.
                        if let Some(name) = target.column_name() {
                            let (_, field) =
                                target_schema.fields().find(name).ok_or_else(|| {
                                    unknown_target_column(
                                        name,
                                        &table_ref,
                                        reference_span,
                                    )
                                })?;
                            let assigned =
                                self.assign_to_column(value, field, value_schema)?;
                            value = self.with_on_null_default(
                                assigned,
                                field,
                                generated_columns.as_ref(),
                                true,
                            )?;
                        }
                        assignments.push(MergeAssignment { target, value });
                    }
                    MergeAction::Update(MergeUpdateExpr {
                        assignments,
                        update_predicate: where_clause
                            .map(&mut normalize_expr)
                            .transpose()?,
                        delete_predicate: delete_where
                            .map(&mut normalize_expr)
                            .transpose()?,
                    })
                }
                ast::MergeAction::Delete => MergeAction::Delete,
                ast::MergeAction::DoNothing => MergeAction::DoNothing,
            };

            let clause_kind = match clause.clause_kind {
                ast::MergeClauseKind::Matched => MergeClauseKind::Matched,
                ast::MergeClauseKind::NotMatched => MergeClauseKind::NotMatched,
                ast::MergeClauseKind::NotMatchedByTarget => {
                    MergeClauseKind::NotMatchedByTarget
                }
                ast::MergeClauseKind::NotMatchedBySource => {
                    MergeClauseKind::NotMatchedBySource
                }
            };
            merge_clauses.push(MergeClause {
                clause_kind,
                predicate,
                action,
            });
        }
        let (source_plan, mut merge_clauses) =
            self.draw_merge_sequences_per_source_row(source_plan, merge_clauses)?;

        // The join condition, an arm's condition and an UPDATE arm's
        // assignments are where a target column can be named; an arm that
        // does nothing reads the row it leaves alone. RETURNING is bound by
        // the caller, which adds its own reads.
        let target_select_rights = if !target_read_columns.is_empty()
            || merge_clauses
                .iter()
                .any(|clause| matches!(clause.action, MergeAction::DoNothing))
        {
            TargetSelectRights::Required
        } else {
            TargetSelectRights::NotRequired
        };

        // The view's row restrictions limit the rows the target offers: a
        // base row the view hides matches no source row, so the source row
        // takes a NOT MATCHED arm, and no NOT MATCHED BY SOURCE arm acts on
        // it. They are the view's, not the statement's reads, so they add no
        // target privilege. A restriction that reads other relations is
        // applied to the target's own rows: a subquery of a MERGE condition
        // is evaluated for a source row.
        let mut on_expr = on_expr;
        if let Some(target) = &view_target {
            let mut reads_relations = false;
            for restriction in &target.row_restrictions {
                reads_relations |= restriction
                    .expression()
                    .exists(|node| Ok(node.subquery().is_some()))?;
            }
            if reads_relations {
                target_plan = apply_bound_view_row_restrictions(
                    target_plan,
                    &target.row_restrictions,
                )?;
            } else if let Some(restriction) = target
                .row_restrictions
                .iter()
                .map(|restriction| restriction.expression().clone())
                .reduce(Expr::and)
            {
                let restriction =
                    normalize_bound_view_expression(restriction, target_plan.schema())?;
                on_expr = on_expr.and(restriction.clone());
                for clause in &mut merge_clauses {
                    if clause.clause_kind == MergeClauseKind::NotMatchedBySource {
                        clause.predicate = Some(match clause.predicate.take() {
                            Some(predicate) => restriction.clone().and(predicate),
                            None => restriction.clone(),
                        });
                    }
                }
            }
        }

        // RETURNING reads the target's row as the row's action left it, the
        // source row the action joined, and the action itself.
        let mut target_select_rights = target_select_rights;
        let mut planned_returning = None;
        if let Some(returning) = returning {
            let binding = LogicalPlanBuilder::from(
                view_scope.clone().unwrap_or_else(|| target_plan.clone()),
            )
            .cross_join(source_plan.clone())?
            .build()?;
            let scope = ReturningScope {
                binding: &binding,
                target: target_relation.clone(),
                target_width: view_target
                    .as_ref()
                    .map_or(target_width, |target| target.read_expressions.len()),
                statement: ReturningStatement::Merge,
            };
            let bound = self.bind_returning(&scope, returning, planner_context)?;
            target_select_rights = target_select_rights.and(
                bound.record_target_reads(&target_relation, &mut target_read_columns)?,
            );
            let view_reads = view_target
                .as_ref()
                .map(|target| view_row_reads(target, target_plan.schema(), target_width))
                .transpose()?;
            let base_row = DFSchema::try_from(Arc::clone(&target_schema))?;
            let mut reads = ReturningReads::new(
                &scope,
                &bound.rows,
                bound.dual_image,
                &base_row,
                None,
                view_reads,
                self.merge_action_function(),
                0,
            )?;
            let exprs = bound
                .exprs
                .into_iter()
                .map(|expr| reads.read_item(expr))
                .collect::<Result<Vec<_>>>()?;
            let context = reads.merge_context()?;
            let (exprs, output_schema) = returning_output(
                exprs,
                &bound.labels,
                context.eval_schema(),
                HashMap::new(),
            )?;
            planned_returning = Some((bound.labels, exprs, context, output_schema));
        }

        let mut merge = Merge::new(
            table_ref,
            Arc::new(target_plan),
            Arc::new(source_plan),
            on_expr,
            merge_clauses,
            target_select_rights,
        );
        merge.check_options = view_target
            .as_ref()
            .map_or_else(Vec::new, |target| target.check_options.clone());
        merge.target_read_columns = Some(target_read_columns);
        if let Some((labels, exprs, context, output_schema)) = planned_returning {
            merge.returning_columns = Some(labels);
            merge.returning_exprs = Some(exprs);
            merge.returning_context = Some(context);
            merge.output_schema = output_schema;
        }
        Ok(LogicalPlan::Merge(merge))
    }

    /// Plan one assignment through a subscript or field path below a column.
    /// `base` is the column's value before the assignment; the result is its
    /// whole value after it.
    /// The values of a `ROW(...)` on the right of a tuple assignment, a
    /// wildcard argument expanded to the columns of the relation it names.
    fn row_constructor_values<'a>(
        &self,
        function: &'a ast::Function,
        schema: &DFSchema,
    ) -> Result<Vec<Cow<'a, SQLExpr>>> {
        let ast::FunctionArguments::List(list) = &function.args else {
            return refusal_err!("42601", "ROW() in a tuple assignment takes a value list");
        };
        let mut values = Vec::with_capacity(list.args.len());
        for arg in &list.args {
            match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => {
                    values.push(Cow::Borrowed(expr));
                }
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::QualifiedWildcard(
                    name,
                )) => {
                    let relation = self.object_name_to_table_reference(name.clone())?;
                    let mut expanded = 0;
                    for (qualifier, field) in schema.iter() {
                        if qualifier
                            .is_some_and(|qualifier| qualifier.resolved_eq(&relation))
                        {
                            values.push(Cow::Owned(column_reference(qualifier, field)));
                            expanded += 1;
                        }
                    }
                    if expanded == 0 {
                        return refusal_err!(
                            "42P01",
                            "missing FROM-clause entry for table \"{}\"",
                            relation.table()
                        );
                    }
                }
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard) => {
                    for (qualifier, field) in schema.iter() {
                        values.push(Cow::Owned(column_reference(qualifier, field)));
                    }
                }
                other => {
                    return refusal_err!("0A000",
                        "Unsupported ROW() argument in a tuple assignment: {other}"
                    );
                }
            }
        }
        Ok(values)
    }

    pub(crate) fn plan_assignment_target(
        &self,
        base: Expr,
        column: FieldRef,
        path: &[AccessExpr],
        value: Expr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        self.plan_assignment_target_with_reads(
            base,
            column,
            path,
            value,
            schema,
            schema,
            planner_context,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "assignment binding carries its original scope and target-read recorder"
    )]
    fn plan_assignment_target_with_reads(
        &self,
        base: Expr,
        column: FieldRef,
        path: &[AccessExpr],
        value: Expr,
        schema: &DFSchema,
        binding_schema: &DFSchema,
        planner_context: &mut PlannerContext,
        mut record_read: Option<&mut dyn FnMut(Expr) -> Result<Expr>>,
    ) -> Result<Expr> {
        let mut bind_step = |expression: &SQLExpr| {
            let expression =
                self.sql_to_expr_ref(expression, binding_schema, planner_context)?;
            match record_read.as_mut() {
                Some(record_read) => record_read(expression),
                None => Ok(expression),
            }
        };
        let mut steps = Vec::with_capacity(path.len());
        for access in path {
            steps.push(match access {
                AccessExpr::Subscript(Subscript::Index { index, .. }) => {
                    AssignmentStep::Index(bind_step(index)?)
                }
                AccessExpr::Subscript(Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride: None,
                }) => AssignmentStep::Slice {
                    lower: lower_bound
                        .as_ref()
                        .map(|bound| bind_step(bound))
                        .transpose()?,
                    upper: upper_bound
                        .as_ref()
                        .map(|bound| bind_step(bound))
                        .transpose()?,
                },
                AccessExpr::Dot(SQLExpr::Identifier(ident)) => {
                    AssignmentStep::Field(self.ident_normalizer.normalize(ident.clone()))
                }
                other => {
                    return not_impl_err!(
                        "Assignment target path element is not supported: {other}"
                    );
                }
            });
        }
        let mut target = RawAssignmentTarget {
            base,
            column,
            path: steps,
            value,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_assignment_target(target, schema)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(original) => target = original,
            }
        }
        not_impl_err!(
            "Assignment to a subscripted or field target is not supported: {}",
            target.column.name()
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn update_to_plan_ref(
        &self,
        table: &TableWithJoins,
        assignments: &[Assignment],
        from: &[TableWithJoins],
        predicate_expr: Option<&SQLExpr>,
        returning: Option<ReturningList<'_>>,
        view_target: Option<&ViewDmlTarget>,
        rule: DmlRulePlanning<'_>,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // A write on an automatically updatable view retargets onto its base
        // relation before planning, so defaults, hidden row identity and
        // RETURNING all resolve against the base relation. The recursion
        // terminates because the retargeted statement names a base table.
        // The rows a rule reads are the view's own.
        if !rule.plans_rows()
            && let TableFactor::Table { name, .. } = &table.relation
            && let Some(view_target) = self.context_provider.resolve_dml_view_target(
                name,
                DmlViewEvent::Update,
                &assigned_columns(assignments),
            )?
        {
            let rewritten = crate::view_dml::rewrite_update(
                &view_target,
                table,
                assignments,
                predicate_expr,
                returning.map(|returning| returning.items),
            )
            .map_err(|failure| {
                self.context_provider
                    .dml_view_error(failure.as_view_error(&view_target.view_name))
            })?;
            let plan = self.update_to_plan_ref(
                &rewritten.table,
                &rewritten.assignments,
                from,
                rewritten.predicate.as_ref(),
                rewritten_returning(rewritten.returning.as_deref(), returning),
                Some(&view_target),
                rule,
                outer_planner_context,
            )?;
            let plan = crate::view_dml::stamp_check_options(plan, &view_target)?;
            return crate::view_dml::stamp_base_source(plan, &view_target);
        }
        // The stored generated columns the statement's assignments reach are
        // computed again as part of the statement, so the new
        // row the plan produces — `RETURNING new.*` included — already
        // carries their values.
        let generated_columns = if let TableFactor::Table { name, .. } = &table.relation {
            self.context_provider.dml_generated_columns(name)?
        } else {
            None
        };
        let (table_name, table_alias) = match &table.relation {
            TableFactor::Table { name, alias, .. } => (name.clone(), alias.clone()),
            _ => refusal_err!("42601", "Cannot update non-table relation!")?,
        };
        let preserve_view_old = self
            .context_provider
            .dml_view_uses_instead_of_trigger(&table_name, DmlViewEvent::Update);

        // Do a table lookup to verify the table exists
        let table_name = self.object_name_to_table_reference(table_name)?;
        let table_source = self.context_provider.get_table_source(table_name.clone())?;
        let table_schema = Arc::new(DFSchema::try_from_qualified_schema(
            table_name.clone(),
            &table_source.schema(),
        )?);
        let target_relation = dml_target_relation(
            &self.ident_normalizer,
            &table_name,
            table_alias.as_ref(),
        );
        let mut target_select_rights = TargetSelectRights::NotRequired;
        let mut target_read_columns = Vec::new();
        let read_relation =
            view_row_relation(view_target, &target_relation, table_alias.as_ref());

        // Overwrite with assignment expressions
        // Clone the outer planner context to inherit CTEs
        let mut planner_context = outer_planner_context.clone();
        let mut assign_map: HashMap<String, Cow<'_, SQLExpr>> = HashMap::new();

        // Helper function to extract column name from ObjectName
        let extract_column_name = |obj_name: &ObjectName| -> Result<String> {
            let ident = obj_name
                .0
                .iter()
                .last()
                .ok_or_else(|| plan_datafusion_err!("Empty column id"))?
                .as_ident()
                .unwrap();
            Ok(self.ident_normalizer.normalize(ident.clone()))
        };

        // Assignments through a subscript or field path, per column in
        // statement order. A column takes either one whole-value assignment
        // or any number of path assignments, which apply in order.
        let mut path_assign_map: HashMap<String, Vec<(Vec<AccessExpr>, &SQLExpr)>> =
            HashMap::new();

        // A dotted target names the column first: `SET fn.first = ..` writes
        // field `first` of column `fn`, as PostgreSQL reads it. A leading
        // name that is not a column (a table alias) is a qualifier instead.
        let split_column_target =
            |name: &ObjectName| -> Result<(String, Vec<AccessExpr>)> {
                let idents = name
                    .0
                    .iter()
                    .map(|part| {
                        part.as_ident().cloned().ok_or_else(|| {
                            refusal_datafusion_err!("42601",
                                "Assignment target must be a column name"
                            )
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let Some(first) = idents.first() else {
                    return plan_err!("Empty column id");
                };
                let first_name = self.ident_normalizer.normalize(first.clone());
                if idents.len() > 1
                    && table_schema
                        .field_with_unqualified_name(&first_name)
                        .is_ok()
                {
                    let fields = idents[1..]
                        .iter()
                        .map(|ident| AccessExpr::Dot(SQLExpr::Identifier(ident.clone())))
                        .collect();
                    return Ok((first_name, fields));
                }
                Ok((extract_column_name(name)?, Vec::new()))
            };

        // A target the table has no column for is refused where the target
        // is written (PostgreSQL's `transformUpdateTargetList`).
        let check_target_column = |column: &str, written: &ObjectName| -> Result<()> {
            if table_schema.index_of_column_by_name(None, column).is_none() {
                return Err(unknown_target_column(
                    column,
                    &table_name,
                    Self::reference_start_span(written),
                ));
            }
            Ok(())
        };

        // Build scan, join with from table if it exists. The rows a rule
        // reads are read, not updated.
        let mut scan = self.plan_table_with_joins_ref(table, &mut planner_context)?;
        if !rule.plans_rows() {
            scan = mark_dml_result_relation(scan, TableScan::into_update_delete_target)?;
        }
        scan = apply_bound_view_row_restrictions(
            scan,
            view_target.map_or(&[], |target| target.row_restrictions.as_slice()),
        )?;
        // Each FROM item joins the target, as a FROM list's items join.
        if !from.is_empty() {
            let old_outer_from_schema =
                planner_context.set_outer_from_schema(Some(Arc::clone(scan.schema())));
            for from_table in from {
                let right =
                    self.plan_table_with_joins_ref(from_table, &mut planner_context)?;
                scan = LogicalPlanBuilder::from(scan).cross_join(right)?.build()?;
                planner_context.set_outer_from_schema(Some(Arc::clone(scan.schema())));
            }
            planner_context.set_outer_from_schema(old_outer_from_schema);
        }
        let (joined, rule_rows) =
            self.join_rule_rows(scan, rule.scope, &mut planner_context)?;
        scan = joined;
        // Oracle's ROWNUM in the WHERE clause or the SET list numbers the
        // target rows, and the SET list reads the number each row took.
        let written: Vec<&SQLExpr> = predicate_expr
            .into_iter()
            .chain(assignments.iter().map(|assignment| &assignment.value))
            .collect();
        scan = self.number_dml_rows(scan, &written)?;
        let read_rule_rows = |expr: Expr| match &rule_rows {
            Some(rows) => rows.read_in_place(expr),
            None => Ok(expr),
        };

        // Process each assignment
        for assign in assignments {
            match &assign.target {
                AssignmentTarget::Row(_) => return set_row_outside_plsql(),
                AssignmentTarget::Indirection(target) => {
                    let (col_name, mut path) = split_column_target(&target.column)?;
                    check_target_column(&col_name, &target.column)?;
                    if assign_map.contains_key(&col_name) {
                        return multiple_assignments_err(&col_name);
                    }
                    path.extend(target.indirection.iter().cloned());
                    path_assign_map
                        .entry(col_name)
                        .or_default()
                        .push((path, &assign.value));
                }
                AssignmentTarget::ColumnName(cols) => {
                    let (col_name, path) = split_column_target(cols)?;
                    check_target_column(&col_name, cols)?;
                    if !path.is_empty() {
                        if assign_map.contains_key(&col_name) {
                            return multiple_assignments_err(&col_name);
                        }
                        path_assign_map
                            .entry(col_name)
                            .or_default()
                            .push((path, &assign.value));
                        continue;
                    }
                    if assign_map.contains_key(&col_name)
                        || path_assign_map.contains_key(&col_name)
                    {
                        return multiple_assignments_err(&col_name);
                    }
                    assign_map.insert(col_name, Cow::Borrowed(&assign.value));
                }
                AssignmentTarget::Tuple(col_names) => {
                    // Tuple assignment: (a, b) = (val1, val2)
                    // Extract column names
                    let columns: Vec<String> = col_names
                        .iter()
                        .map(&extract_column_name)
                        .collect::<Result<Vec<_>>>()?;
                    for (column, written) in columns.iter().zip(col_names) {
                        check_target_column(column, written)?;
                    }

                    // Expand tuple value
                    let values = match &assign.value {
                        SQLExpr::Tuple(exprs, _) => {
                            exprs.iter().map(Cow::Borrowed).collect()
                        }
                        SQLExpr::Nested(inner, _) => {
                            // Handle ((a, b)) case
                            if let SQLExpr::Tuple(exprs, _) = inner.as_ref() {
                                exprs.iter().map(Cow::Borrowed).collect()
                            } else {
                                vec![Cow::Borrowed(inner.as_ref())]
                            }
                        }
                        SQLExpr::Function(function)
                            if function.name.to_string().eq_ignore_ascii_case("row") =>
                        {
                            self.row_constructor_values(function, scan.schema())?
                        }
                        SQLExpr::Subquery(query, _) => {
                            // For subqueries, the subquery is expected to return exactly 1 row with N columns
                            // matching the N target columns in the tuple assignment.
                            // For (a, b) = (SELECT x, y FROM t), we transform it to:
                            //   a = (SELECT x FROM (SELECT x, y FROM t))
                            //   b = (SELECT y FROM (SELECT x, y FROM t))
                            //
                            // This creates N separate scalar subqueries, each selecting one column from the result.

                            // Get the projection list from the query
                            let projection = if let SetExpr::Select(select) =
                                query.body.as_ref()
                            {
                                &select.projection
                            } else {
                                return refusal_err!(
                                    "0A000",
                                    "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
                                );
                            };

                            // Validate that the subquery returns the expected number of columns
                            if projection.len() != columns.len() {
                                return refusal_err!(
                                    "42601",
                                    "number of columns does not match number of values"
                                );
                            }

                            // For each target column, create a scalar subquery that selects just that column
                            (0..columns.len())
                                .map(|idx| {
                                    // Build a new query that wraps the original and selects just column idx
                                    // SELECT projection[idx] FROM (original_query) AS __tmp
                                    let mut wrapper_query = (**query).clone();

                                    // Modify the query to select only the idx-th column from the projection
                                    if let SetExpr::Select(select) =
                                        wrapper_query.body.as_mut()
                                    {
                                        // Replace the projection with just the idx-th item
                                        select.projection = vec![projection[idx].clone()];
                                    }

                                    Cow::Owned(SQLExpr::Subquery(
                                        SQLBox::new(wrapper_query),
                                        ast::AttachedToken::empty(),
                                    ))
                                })
                                .collect()
                        }
                        _ => {
                            return refusal_err!(
                                "0A000",
                                "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
                            );
                        }
                    };

                    // Validate counts match
                    if columns.len() != values.len() {
                        return refusal_err!(
                            "42601",
                            "number of columns does not match number of values"
                        );
                    }

                    // Add each column-value pair
                    for (col, val) in columns.into_iter().zip(values) {
                        if assign_map.contains_key(&col)
                            || path_assign_map.contains_key(&col)
                        {
                            return multiple_assignments_err(&col);
                        }
                        assign_map.insert(col, val);
                    }
                }
            }
        }

        // Filter
        let predicate_expr =
            if let Some(rows) = view_target.and_then(|t| t.join_rows.as_ref()) {
                (scan, target_select_rights) = self.join_view_rows(
                    scan,
                    rows,
                    &read_relation,
                    &target_relation,
                    predicate_expr,
                    &mut planner_context,
                    &mut target_read_columns,
                )?;
                None
            } else {
                predicate_expr
            };
        let mut source = match predicate_expr {
            None => scan,
            Some(SQLExpr::CurrentOf { cursor_name, .. }) => self.current_of_rows(
                scan,
                cursor_name,
                &table_name,
                &target_relation,
                view_target,
            )?,
            Some(predicate_expr) => {
                let statement_scan =
                    rule_rows.as_ref().map_or(&scan, |rows| rows.binding_scan());
                let binding_scope = view_target
                    .map(|target| {
                        view_expression_scope_under(
                            statement_scan,
                            table_schema.fields().len(),
                            target,
                            &read_relation,
                        )
                    })
                    .transpose()?;
                let binding_schema = binding_scope
                    .as_ref()
                    .map_or_else(|| statement_scan.schema(), LogicalPlan::schema);
                let mut filter_expr = self.sql_to_expr_ref(
                    predicate_expr,
                    binding_schema,
                    &mut planner_context,
                )?;
                filter_expr =
                    self.plan_condition_expr(filter_expr, "WHERE", binding_schema)?;
                filter_expr = read_rule_rows(filter_expr)?;
                target_select_rights = TargetSelectRights::reading_and_recording(
                    &read_relation,
                    [&filter_expr],
                    &mut target_read_columns,
                )?;
                if let Some(target) = view_target {
                    filter_expr = substitute_bound_view_reads(
                        filter_expr,
                        target,
                        &read_relation,
                        scan.schema(),
                        table_schema.fields().len(),
                    )?;
                }
                let mut using_columns = HashSet::new();
                expr_to_columns(&filter_expr, &mut using_columns)?;
                let filter_expr = normalize_col_with_schemas_and_ambiguity_check(
                    filter_expr,
                    &[&[scan.schema()]],
                    &[using_columns.into()],
                )?;
                self.qualify_dml_rows(scan, filter_expr)?
            }
        };

        let assignment_scope = view_target
            .map(|target| {
                view_expression_scope_under(
                    &source,
                    table_schema.fields().len(),
                    target,
                    &read_relation,
                )
            })
            .transpose()?;
        let assignment_schema = match (&assignment_scope, &rule_rows) {
            (Some(scope), _) => scope.schema(),
            (None, Some(rows)) => rows.binding_scan().schema(),
            (None, None) => source.schema(),
        };

        // The columns the SET list assigns, self-assignments and DEFAULT
        // included, in table order: PostgreSQL's updated columns, which
        // decide the stored generated columns the statement computes again
        // and the `UPDATE OF` triggers it fires.
        let assigned_columns = table_schema
            .fields()
            .iter()
            .map(|field| field.name())
            .filter(|name| {
                assign_map.contains_key(*name) || path_assign_map.contains_key(*name)
            })
            .cloned()
            .collect::<Vec<_>>();
        for column in &assigned_columns {
            let is_default = assign_map
                .get(column)
                .is_some_and(|value| is_default_identifier_expr(value));
            check_updated_column(
                self.context_provider,
                generated_columns.as_ref(),
                column,
                is_default,
            )?;
        }

        // Build updated values for each column, using the previous value if not modified
        let mut projected_exprs = table_schema
            .iter()
            .map(|(_, field)| {
                // The stored value is read under the relation the target was
                // scanned as: its alias, else its own name.
                let stored_column = || {
                    Expr::Column(Column::new(Some(target_relation.clone()), field.name()))
                };
                if let Some(path_assignments) = path_assign_map.remove(field.name()) {
                    let mut base = stored_column();
                    for (path, value) in path_assignments {
                        let mut value = read_rule_rows(self.sql_to_expr_ref(
                            value,
                            assignment_schema,
                            &mut planner_context,
                        )?)?;
                        target_select_rights = target_select_rights.and(
                            TargetSelectRights::reading_and_recording(
                                &read_relation,
                                [&value],
                                &mut target_read_columns,
                            )?,
                        );
                        if let Some(target) = view_target {
                            value = substitute_bound_view_reads(
                                value,
                                target,
                                &read_relation,
                                source.schema(),
                                table_schema.fields().len(),
                            )?;
                        }
                        let mut record_selector = |expr: Expr| {
                            target_select_rights = target_select_rights.and(
                                TargetSelectRights::reading_and_recording(
                                    &read_relation,
                                    [&expr],
                                    &mut target_read_columns,
                                )?,
                            );
                            match view_target {
                                Some(target) => substitute_bound_view_reads(
                                    expr,
                                    target,
                                    &read_relation,
                                    source.schema(),
                                    table_schema.fields().len(),
                                ),
                                None => read_rule_rows(expr),
                            }
                        };
                        base = self.plan_assignment_target_with_reads(
                            base,
                            Arc::clone(field),
                            &path,
                            value,
                            source.schema(),
                            assignment_schema,
                            &mut planner_context,
                            Some(&mut record_selector),
                        )?;
                    }
                    let expr = base.cast_to(field.data_type(), source.schema())?;
                    return Ok(expr.alias(field.name()));
                }
                let expr = match assign_map.remove(field.name()) {
                    // `SET col = DEFAULT` writes the column's declared default,
                    // the written view's before the base relation's, or NULL
                    // when it has none — the same resolution an omitted
                    // INSERT value takes.
                    Some(new_value) if is_default_identifier_expr(&new_value) => self
                        .updated_column_default(
                            field.name(),
                            view_target.and_then(|target| {
                                target.base_column_default(field.name())
                            }),
                            generated_columns.as_ref(),
                            table_source.as_ref(),
                        )?
                        .cast_to(field.data_type(), &DFSchema::empty())?,
                    Some(new_value) => {
                        let mut expr = read_rule_rows(self.sql_to_expr_ref(
                            new_value.as_ref(),
                            assignment_schema,
                            &mut planner_context,
                        )?)?;
                        target_select_rights = target_select_rights.and(
                            TargetSelectRights::reading_and_recording(
                                &read_relation,
                                [&expr],
                                &mut target_read_columns,
                            )?,
                        );
                        if let Some(target) = view_target {
                            expr = substitute_bound_view_reads(
                                expr,
                                target,
                                &read_relation,
                                source.schema(),
                                table_schema.fields().len(),
                            )?;
                        }
                        // Update placeholder's datatype to the type of the target column
                        if let Expr::Placeholder(placeholder) = &mut expr {
                            placeholder.field = placeholder
                                .field
                                .take()
                                .or_else(|| Some(Arc::clone(field)));
                        }
                        let assigned =
                            self.assign_to_column(expr, field, source.schema())?;
                        self.with_on_null_default(
                            assigned,
                            field,
                            generated_columns.as_ref(),
                            true,
                        )?
                    }
                    None => stored_column(),
                };
                Ok(expr.alias(field.name()))
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(generated) = &generated_columns
            && !generated.generated_expressions.is_empty()
        {
            let row_values = table_schema
                .fields()
                .iter()
                .zip(projected_exprs.iter())
                .map(|(field, expression)| {
                    (field.name().clone(), expression_without_alias(expression))
                })
                .collect::<HashMap<_, _>>();
            for (column, expression) in &generated.generated_expressions {
                let Some((position, field)) = table_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .find(|(_, field)| field.name() == column)
                else {
                    return plan_err!(
                        "stored generated expression targets unknown column {column}"
                    );
                };
                let value =
                    if generated.update_computes(column, expression, &assigned_columns) {
                        let value =
                            substitute_bound_row_columns(expression, &row_values)?;
                        self.assign_to_column(value, field, source.schema())?
                    } else {
                        Expr::Column(Column::new(
                            Some(target_relation.clone()),
                            field.name(),
                        ))
                    };
                projected_exprs[position] = value.alias(field.name());
            }
        }
        // A rule fired by the update reads each updated row as OLD and the
        // row the update writes in its place as NEW.
        let rule_values = || {
            let (old, new): (Vec<_>, Vec<_>) = table_schema
                .fields()
                .iter()
                .zip(projected_exprs.iter())
                .filter(|(field, _)| !is_system_column(field))
                .map(|(field, value)| {
                    (
                        (
                            field.name().clone(),
                            Expr::Column(Column::new(
                                Some(target_relation.clone()),
                                field.name(),
                            )),
                        ),
                        (field.name().clone(), expression_without_alias(value)),
                    )
                })
                .unzip();
            RuleRowValues::new(old, new)
        };
        match rule.mode {
            DmlRuleMode::Rows => return rule_values().rows_over(source),
            DmlRuleMode::Unclaimed(conditions) => {
                let values = rule_values();
                source = self.keep_unclaimed_rows(
                    source,
                    conditions,
                    &values,
                    &mut planner_context,
                )?;
            }
            DmlRuleMode::Write => {}
        }
        if preserve_view_old {
            projected_exprs.extend(table_schema.fields().iter().enumerate().map(
                |(index, field)| {
                    Expr::Column(Column::new(Some(target_relation.clone()), field.name()))
                        .alias(format!("__dbl_view_old_{index}"))
                },
            ));
        }

        // The relations the input carries beside the target (planned once the
        // RETURNING list is bound, so its wildcards never see a junk column).
        let mut carried = Vec::new();
        let mut returning_exprs = None;
        let mut returning_col_names = None;
        let mut output_schema = None;
        let mut returning_context = None;
        if let Some(returning) = returning {
            let target_width = table_schema.fields().len();
            let binding = match (view_target, &rule_rows) {
                (Some(target), _) => view_expression_scope_under(
                    &source,
                    target_width,
                    target,
                    &read_relation,
                )?,
                (None, Some(rows)) => rows.binding_plan(&source)?,
                (None, None) => source.clone(),
            };
            let scope = ReturningScope {
                binding: &binding,
                target: read_relation.clone(),
                target_width: view_target
                    .map_or(target_width, |target| target.read_expressions.len()),
                statement: ReturningStatement::Update,
            };
            let mut bound =
                self.bind_returning(&scope, returning, &mut planner_context)?;
            bound.exprs = bound
                .exprs
                .into_iter()
                .map(read_rule_rows)
                .collect::<Result<Vec<_>>>()?;
            target_select_rights = target_select_rights.and(
                bound.record_target_reads(&read_relation, &mut target_read_columns)?,
            );
            let view_reads = view_target
                .map(|target| view_row_reads(target, source.schema(), target_width))
                .transpose()?;
            let labels = bound.labels;
            let output = if bound.dual_image {
                let mut reads = ReturningReads::new(
                    &scope,
                    &bound.rows,
                    true,
                    &table_schema,
                    None,
                    view_reads,
                    None,
                    0,
                )?;
                let exprs = bound
                    .exprs
                    .into_iter()
                    .map(|expr| reads.read_item(expr))
                    .collect::<Result<Vec<_>>>()?;
                if !preserve_view_old {
                    let carried_input =
                        carry_dml_input(source, &target_relation, &mut projected_exprs)?;
                    source = carried_input.source;
                    projected_exprs.extend(carried_input.junk);
                    carried = carried_input.carried;
                }
                projected_exprs.extend(reads.take_passthrough());
                source = project(source, projected_exprs)?;
                let context = reads.dml_context(source.schema(), target_width)?;
                let output = returning_output(
                    exprs,
                    &labels,
                    context.eval_schema(),
                    source.schema().metadata().clone(),
                )?;
                returning_context = Some(context);
                output
            } else {
                let mut logical_exprs = bound.exprs;
                if let Some(target) = view_target {
                    logical_exprs = substitute_bound_view_returning(
                        logical_exprs,
                        &binding,
                        target,
                        &read_relation,
                        source.schema(),
                        target_width,
                    )?;
                }
                let target_column_names = table_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().to_string())
                    .collect::<HashSet<_>>();
                let (rewritten_returning_exprs, passthrough_exprs) =
                    rewrite_update_returning_exprs(
                        logical_exprs,
                        source.schema(),
                        &target_column_names,
                        &target_relation,
                    )?;
                let (rewritten_returning_exprs, lifted_exprs) =
                    lift_subquery_returning_exprs(
                        rewritten_returning_exprs,
                        passthrough_exprs.len(),
                    )?;
                if !preserve_view_old {
                    let carried_input =
                        carry_dml_input(source, &target_relation, &mut projected_exprs)?;
                    source = carried_input.source;
                    projected_exprs.extend(carried_input.junk);
                    carried = carried_input.carried;
                }
                projected_exprs.extend(passthrough_exprs);
                source = project(source, projected_exprs)?;
                source = project_with_lifted_exprs(source, lifted_exprs)?;
                let written_row =
                    written_row_schema(source.schema(), table_source.schema().as_ref())?;
                returning_output(
                    rewritten_returning_exprs,
                    &labels,
                    &written_row,
                    source.schema().metadata().clone(),
                )?
            };
            returning_col_names = Some(labels);
            returning_exprs = Some(output.0);
            output_schema = Some(output.1);
        } else {
            if !preserve_view_old {
                let carried_input =
                    carry_dml_input(source, &target_relation, &mut projected_exprs)?;
                source = carried_input.source;
                projected_exprs.extend(carried_input.junk);
                carried = carried_input.carried;
            }
            source = project(source, projected_exprs)?;
        }

        let mut dml = DmlStatement::new(
            table_name,
            table_source,
            WriteOp::Update,
            Arc::new(source),
            target_select_rights,
        )
        .with_target_columns(assigned_columns)
        .with_carried(carried);
        dml.target_read_columns = Some(target_read_columns);
        if let Some(ret_cols) = returning_col_names {
            dml = dml.with_returning_columns(ret_cols);
        }
        if let Some(ret_exprs) = returning_exprs {
            dml = dml.with_returning_exprs(ret_exprs);
        }
        if let Some(context) = returning_context {
            dml = dml.with_returning_context(context);
        }
        if let Some(schema) = output_schema {
            dml = dml.with_output_schema(schema);
        }
        let plan = LogicalPlan::Dml(dml);
        Ok(plan)
    }

    /// An INSERT statement, shaped by `rule` when the rule system plans it.
    /// Its RETURNING list is planned when `plans_returning`.
    pub(crate) fn insert_statement_to_plan_ref(
        &self,
        insert: &Insert,
        rule: DmlRulePlanning<'_>,
        plans_returning: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // A definition planned to be printed keeps the write as it wrote it.
        if self.context_provider.plans_definitions_as_written() {
            return self.plan_written_insert(insert, rule, planner_context);
        }
        if insert.error_logging.is_some() {
            return not_impl_err!("Oracle DML error logging is not supported");
        }
        let table_name = match &insert.table {
            TableObject::TableName(table_name) => table_name,
            TableObject::TableFunction(_) => {
                return not_impl_err!("INSERT INTO table functions not supported");
            }
        };
        if insert.partitioned.is_some() {
            return refusal_err!("0A000", "Partitioned inserts not yet supported");
        }
        if !insert.after_columns.is_empty() {
            return refusal_err!("0A000", "After-columns clause not supported");
        }
        let on_conflict = match &insert.on {
            Some(OnInsert::OnConflict(conflict)) => Some(conflict),
            Some(OnInsert::DuplicateKeyUpdate(_)) => {
                return refusal_err!("0A000", "ON DUPLICATE KEY UPDATE not supported");
            }
            Some(other) => {
                return refusal_err!("0A000", "Unsupported INSERT ON clause: {other:?}");
            }
            None => None,
        };
        let dupkey_indexes = crate::dml_front::dupkey_hint_indexes(
            self.context_provider,
            &insert.hints,
            &|name| self.names_dml_target(name, table_name, insert.table_alias.as_ref()),
        );
        let conflict = match (on_conflict, dupkey_indexes.as_deref()) {
            (Some(clause), None) => Some(InsertConflict::Clause(clause)),
            (None, Some(indexes)) => Some(InsertConflict::IgnoreOnIndex(indexes)),
            (None, None) => None,
            (Some(_), Some(_)) => {
                return refusal_err!("42601",
                    "an INSERT takes IGNORE_ROW_ON_DUPKEY_INDEX or ON CONFLICT, not both"
                );
            }
        };
        if insert.ignore {
            return refusal_err!("0A000", "Insert-ignore clause not supported");
        }
        if let Some(priority) = &insert.priority {
            return refusal_err!("0A000",
                "Inserts with a `PRIORITY` clause not supported: {priority:?}"
            );
        }
        if insert.insert_alias.is_some() {
            return refusal_err!("0A000", "Inserts with an alias not supported");
        }
        if !insert.assignments.is_empty() {
            return refusal_err!("0A000", "Inserts with assignments not supported");
        }

        let is_overriding_system =
            matches!(insert.overriding, Some(OverridingKind::SystemValue));
        let returning =
            returning_clause_items(insert.returning.as_ref()).filter(|_| plans_returning);
        let mut plan = if let Some(source) = &insert.source {
            self.insert_to_plan_ref(
                table_name,
                &insert.columns,
                insert.column_targets.as_deref(),
                InsertSource::Query(source.as_ref()),
                insert.overwrite,
                insert.replace_into,
                conflict,
                returning,
                insert.table_alias.as_ref(),
                insert.overriding.as_ref(),
                &[],
                None,
                rule,
                planner_context,
            )?
        } else {
            self.insert_default_values_to_plan(
                table_name.clone(),
                &insert.columns,
                insert.overwrite,
                insert.replace_into,
                conflict,
                returning,
                insert.table_alias.as_ref(),
                rule,
                planner_context,
            )?
        };

        if is_overriding_system && let LogicalPlan::Dml(dml) = &mut plan {
            dml.overriding_system_value = true;
        }
        Ok(plan)
    }

    /// Whether `name`, folded as the dialect folds it, names a DML statement's
    /// target written as `table` with `alias`: the alias when there is one,
    /// which hides the table's own name, else the table's name without its
    /// schema.
    fn names_dml_target(
        &self,
        name: &str,
        table: &ObjectName,
        alias: Option<&Ident>,
    ) -> bool {
        let written = match alias {
            Some(alias) => Some(alias),
            None => table.0.last().and_then(|part| part.as_ident()),
        };
        written.is_some_and(|written| {
            self.ident_normalizer.normalize(written.clone()) == name
        })
    }

    /// An OraDB object table takes a VALUES row of one value of its object
    /// type as the whole row. The source is then a query over those VALUES
    /// that projects each attribute of the value, so every column takes its
    /// attribute and each row's value is evaluated once. `None` for any other
    /// INSERT source.
    fn object_table_row_source(
        &self,
        table_schema: &Schema,
        columns: &[Ident],
        column_targets: Option<&[ColumnTarget]>,
        source: &Query,
        planner_context: &PlannerContext,
    ) -> Result<Option<Query>> {
        let SetExpr::Values(values) = source.body.as_ref() else {
            return Ok(None);
        };
        if !columns.is_empty()
            || column_targets.is_some()
            || values.rows.iter().any(|row| row.len() != 1)
        {
            return Ok(None);
        }
        let Some([first]) = values.rows.first().map(Vec::as_slice) else {
            return Ok(None);
        };
        if matches!(first, SQLExpr::Identifier(ident) if is_default_identifier(ident)) {
            return Ok(None);
        }
        let empty = DFSchema::empty();
        let value =
            self.sql_to_expr(first.clone(), &empty, &mut planner_context.clone())?;
        let Some(attributes) = self
            .context_provider
            .object_table_row_attributes(table_schema, &value.get_type(&empty)?)
        else {
            return Ok(None);
        };
        let row = Ident::with_quote('"', "__object_row");
        let value_column = Ident::with_quote('"', "__object_value");
        let projection = attributes
            .into_iter()
            .map(|attribute| {
                SelectItem::UnnamedExpr(SQLExpr::CompoundIdentifier(vec![
                    row.clone(),
                    value_column.clone(),
                    Ident::with_quote('"', attribute),
                ]))
            })
            .collect();
        let values_query = Query {
            with: None,
            body: SQLBox::new(SetExpr::Values(values.clone())),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
        };
        let select = ast::Select {
            hints: Vec::new(),
            select_token: ast::AttachedToken::empty(),
            distinct: None,
            top: None,
            top_before_distinct: false,
            projection,
            into: None,
            from: vec![TableWithJoins {
                relation: TableFactor::Derived {
                    lateral: false,
                    subquery: SQLBox::new(values_query),
                    alias: Some(ast::TableAlias::new(
                        row,
                        vec![ast::TableAliasColumnDef {
                            name: value_column,
                            data_type: None,
                            collation: None,
                        }],
                    )),
                },
                joins: Vec::new(),
            }],
            selection: None,
            group_by: ast::GroupByExpr::Expressions(Vec::new(), Vec::new()),
            having: None,
            qualify: None,
            named_window: Vec::new(),
            connect_by: None,
            flavor: ast::SelectFlavor::Standard,
        };
        Ok(Some(Query {
            with: source.with.clone(),
            body: SQLBox::new(SetExpr::Select(SQLBox::new(select))),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
        }))
    }

    /// How many columns the rows of an INSERT's `source` have. A query whose
    /// syntax does not tell is planned for it.
    fn insert_source_width(
        &self,
        source: InsertSource<'_>,
        rule: DmlRulePlanning<'_>,
        outer_planner_context: &PlannerContext,
    ) -> Result<usize> {
        let query = match source {
            InsertSource::Rows(rows) => return Ok(rows.schema().fields().len()),
            InsertSource::Query(query) => query,
        };
        if let Some(width) = crate::view_dml::written_width(&query.body) {
            return Ok(width);
        }
        let mut planner_context = outer_planner_context.clone();
        planner_context.set_resolve_unknowns(false);
        let rows = match rule.scope {
            Some(scope) => self.plan_rule_action_source(query, scope, &mut planner_context)?,
            None => self.query_to_plan_ref(query, &mut planner_context)?,
        };
        Ok(rows.schema().fields().len())
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn insert_to_plan_ref(
        &self,
        table_name: &ObjectName,
        columns: &[Ident],
        column_targets: Option<&[ColumnTarget]>,
        source: InsertSource<'_>,
        overwrite: bool,
        replace_into: bool,
        conflict: Option<InsertConflict<'_>>,
        returning: Option<ReturningList<'_>>,
        table_alias: Option<&Ident>,
        overriding: Option<&OverridingKind>,
        view_column_defaults: &[(String, BoundSqlExpression)],
        view_target: Option<&ViewDmlTarget>,
        rule: DmlRulePlanning<'_>,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let written_query = match source {
            InsertSource::Query(query) => Some(query),
            InsertSource::Rows(_) => None,
        };
        // An INSERT without a column list writes every column of its target,
        // which the view-write resolution is told by name. The target's
        // source read for them is the one the INSERT is planned over when no
        // view retargets it.
        let listless_source = if columns.is_empty() && !rule.plans_rows() {
            let target = self.object_name_to_table_reference(table_name.clone())?;
            Some(self.context_provider.get_table_source(target)?)
        } else {
            None
        };
        let every_column: Vec<Ident>;
        let written_columns = match &listless_source {
            Some(source) => {
                every_column = source
                    .schema()
                    .fields()
                    .iter()
                    .filter(|field| !is_system_column(field))
                    .map(|field| Ident::with_quote('"', field.name()))
                    .collect();
                every_column.as_slice()
            }
            None => columns,
        };
        // An insert into an automatically updatable view retargets onto its
        // base relation, with the column list materialized so the base
        // relation's own defaults fill the unwritten columns. The rows a rule
        // reads are the view's own.
        if !rule.plans_rows()
            && let Some(view_target) = self.context_provider.resolve_dml_view_target(
                table_name,
                DmlViewEvent::Insert,
                written_columns,
            )?
        {
            // A host whose INSERT targets every column writes every view
            // column, and the width check refuses a narrower source.
            let source_width = if columns.is_empty()
                && !self.context_provider.insert_targets_every_column()
            {
                Some(self.insert_source_width(source, rule, outer_planner_context)?)
            } else {
                None
            };
            let rewritten = crate::view_dml::rewrite_insert(
                &view_target,
                table_name,
                columns,
                source_width,
                returning.map(|returning| returning.items),
            )
            .map_err(|failure| {
                self.context_provider
                    .dml_view_error(failure.as_view_error(&view_target.view_name))
            })?;
            let plan = self.insert_to_plan_ref(
                &rewritten.table,
                &rewritten.columns,
                column_targets,
                source,
                overwrite,
                replace_into,
                conflict,
                rewritten_returning(rewritten.returning.as_deref(), returning),
                table_alias,
                overriding,
                &rewritten.column_defaults,
                Some(&view_target),
                rule,
                outer_planner_context,
            )?;
            let plan = crate::view_dml::stamp_check_options(plan, &view_target)?;
            return crate::view_dml::stamp_base_source(plan, &view_target);
        }
        // Generated columns accept only DEFAULT (their value is the
        // generation expression's), a GENERATED ALWAYS identity takes a write
        // only under an OVERRIDING clause, and an ON CONFLICT DO UPDATE
        // recomputes the stored generated columns as part of the statement
        // that changes their inputs. Rows planned before they reach here were
        // checked where their values were written.
        if let Some(query) = written_query {
            crate::dml_front::reject_insert_generated_writes(
                self.context_provider,
                table_name,
                columns,
                Some(query),
                overriding,
            )?;
        }
        let generated_columns =
            self.context_provider.dml_generated_columns(table_name)?;
        let overriding_user_value = matches!(overriding, Some(OverridingKind::UserValue));
        let overriding_user_identity_columns = if overriding_user_value {
            generated_columns
                .as_ref()
                .map(|generated| generated.identity.clone())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        // Do a table lookup to verify the table exists
        let table_name = self.object_name_to_table_reference(table_name.clone())?;
        let table_source = match listless_source {
            Some(source) => source,
            None => self.context_provider.get_table_source(table_name.clone())?,
        };
        let table_schema = DFSchema::try_from(table_source.schema())?;
        // A system column the statement reads is a column of the target's
        // planning schema, but no INSERT writes one: it is neither a position
        // nor a name the INSERT can target.
        let positional_columns: Vec<String> = table_schema
            .fields()
            .iter()
            .filter(|field| !is_system_column(field))
            .map(|field| field.name().clone())
            .collect();
        let object_row_source = match written_query {
            Some(query) => self.object_table_row_source(
                table_source.schema().as_ref(),
                columns,
                column_targets,
                query,
                outer_planner_context,
            )?,
            None => None,
        };
        let written_query = object_row_source.as_ref().or(written_query);
        // A positional VALUES list shorter than the table writes its leading
        // columns and leaves the rest to their defaults, exactly as a column
        // list naming those columns would, so it is planned as that list,
        // unless the host's INSERT targets every column, when the width
        // check below refuses it. Rows of unequal width are refused by the
        // values relation itself.
        let pads_narrow_rows = !self.context_provider.insert_targets_every_column();
        // A `NEW.*` or `OLD.*` item of a rule action's VALUES row fills one
        // position per column of the rule's rows; in a PL unit, one per field
        // of the record of that name (a trigger's `NEW`). A reference neither
        // answers is refused when the item itself is planned.
        let wildcard_width = |name: &ObjectName| -> Option<usize> {
            let Ok(relation) = self.object_name_to_table_reference(name.clone()) else {
                return None;
            };
            if let Some(scope) = rule.scope {
                let width = scope
                    .rows
                    .plan()
                    .schema()
                    .iter()
                    .filter(|(qualifier, _)| {
                        qualifier
                            .is_some_and(|qualifier| qualifier.resolved_eq(&relation))
                    })
                    .count();
                if width > 0 {
                    return Some(width);
                }
            }
            match self.pl_record_columns(&relation) {
                Ok(Some(columns)) => Some(columns.len()),
                Ok(None) | Err(_) => None,
            }
        };
        let written_values = written_query.and_then(|query| match query.body.as_ref() {
            SetExpr::Values(values) => Some(values),
            _ => None,
        });
        let implied_columns: Vec<Ident> = match written_values {
            Some(values)
                if pads_narrow_rows && columns.is_empty() && column_targets.is_none() =>
            {
                values
                    .rows
                    .first()
                    .map(|row| crate::dml_front::values_row_width(row, &wildcard_width))
                    .filter(|&width| width < positional_columns.len())
                    .map(|width| {
                        positional_columns[..width]
                            .iter()
                            .map(|name| Ident::with_quote('"', name.clone()))
                            .collect()
                    })
                    .unwrap_or_default()
            }
            _ => Vec::new(),
        };
        let columns: &[Ident] = if implied_columns.is_empty() {
            columns
        } else {
            &implied_columns
        };
        let view_default = |name: &str| {
            view_column_defaults
                .iter()
                .find(|(column, _)| column == name)
                .map(|(_, expression)| expression.expression().clone())
        };
        let column_default = |name: &str| {
            view_default(name)
                .or_else(|| table_source.get_column_default(name).cloned())
        };

        // A VALUES position every row leaves to the column's default is not a
        // storage-provided column. Keep that typed contract separately from
        // the parsed source; planning still sees the statement's declared
        // target shape unchanged.
        // A subscript or field target (`f2[1]`, `f3.if1`) never resolves to
        // the column's default: the planner refuses `DEFAULT` in such a slot.
        let written_columns = match written_query {
            Some(query) if column_targets.is_none() => {
                crate::dml_front::insert_written_columns(
                    columns,
                    query,
                    &positional_columns,
                    &wildcard_width,
                )
            }
            _ => None,
        };

        // Get insert fields and target table's value indices
        //
        // If value_indices[i] = Some(j), it means that the value of the i-th target table's column is
        // derived from the j-th output of the source.
        //
        // If value_indices[i] = None, it means that the value of the i-th target table's column is
        // not provided, and should be filled with a default value later.
        // A column written through several paths is one target column.
        let provided_columns = written_columns.as_deref().unwrap_or(columns);
        // The columns the write provides, `provided`, or every column when
        // `whole_row`.
        let target_column_names = |provided: &[Ident], whole_row: bool| {
            let mut names: Vec<String> = if overriding_user_value && whole_row {
                positional_columns.clone()
            } else {
                Vec::with_capacity(provided.len())
            };
            for column in provided {
                let name = self.ident_normalizer.normalize(column.clone());
                if !names.contains(&name) {
                    names.push(name);
                }
            }
            // A view-level default is materialized by the projection below
            // and is therefore a supplied base-row value. If it remained
            // absent from the write contract, the mutation adapter would
            // replace it with the base table's own default.
            for (column, _) in view_column_defaults {
                if !names
                    .iter()
                    .any(|written| written == column)
                {
                    names.push(column.clone());
                }
            }
            if overriding_user_value {
                names.retain(|column| {
                    !overriding_user_identity_columns
                        .iter()
                        .any(|identity| identity == column)
                });
            }
            names
        };
        let target_col_names = target_column_names(
            provided_columns,
            written_columns.is_none() && columns.is_empty(),
        );
        // Without a recorded column list the write provides every column of
        // the relation.
        let records_target_columns =
            written_columns.is_some() || !columns.is_empty() || overriding_user_value;

        // Per target table column, the source columns feeding it, each with
        // the subscript/field path below the column it writes (`a[2]`,
        // `fn.first`); a whole-column target has an empty path.
        let empty_path: &[AccessExpr] = &[];
        let (fields, value_sources): (Fields, ColumnValueSources<'_>) =
            if columns.is_empty() {
                // Empty means we're inserting into all columns of the table, each
                // but a system column taking the next source column.
                let mut slot = 0;
                let value_sources = table_schema
                    .fields()
                    .iter()
                    .map(|field| {
                        if is_system_column(field) {
                            return Vec::new();
                        }
                        slot += 1;
                        vec![(slot - 1, empty_path)]
                    })
                    .collect::<Vec<_>>();
                (
                    table_schema
                        .fields()
                        .iter()
                        .filter(|field| !is_system_column(field))
                        .cloned()
                        .collect(),
                    value_sources,
                )
            } else {
                let mut value_sources: Vec<Vec<(usize, &[AccessExpr])>> =
                    vec![Vec::new(); table_schema.fields().len()];
                let fields = columns
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(i, c)| {
                        let reference_span = convert_parser_span(c.span);
                        let c = self.ident_normalizer.normalize(c);
                        let column_index = table_schema
                            .index_of_column_by_name(None, &c)
                            .filter(|&index| !is_system_column(table_schema.field(index)))
                            .ok_or_else(|| {
                                unknown_target_column(&c, &table_name, reference_span)
                            })?;
                        let path = column_targets
                            .and_then(|targets| targets.get(i))
                            .map(|target| target.indirection.as_slice())
                            .unwrap_or(empty_path);
                        let sources = &mut value_sources[column_index];
                        // A column may be written through several paths, but
                        // only once as a whole.
                        if path.is_empty() && !sources.is_empty()
                            || sources.iter().any(|(_, p)| p.is_empty())
                        {
                            return Err(repeated_target_column(&c, reference_span));
                        }
                        sources.push((i, path));
                        let field = table_schema.field(column_index);
                        // A value written through an element subscript has the
                        // element's type, and one written through a slice the
                        // column's own. A value written into a field of a
                        // composite has the field's type, which the dialect's
                        // type registry holds rather than this schema, so the
                        // slot is left untyped for the value to type.
                        Ok(match path {
                            [] | [AccessExpr::Subscript(Subscript::Slice { .. })] => {
                                Arc::clone(field)
                            }
                            [AccessExpr::Subscript(Subscript::Index { .. })] => {
                                match field.data_type() {
                                    DataType::List(item)
                                    | DataType::LargeList(item)
                                    | DataType::FixedSizeList(item, _) => Arc::new(
                                        Field::new(
                                            field.name(),
                                            item.data_type().clone(),
                                            true,
                                        )
                                        .with_metadata(field.metadata().clone()),
                                    ),
                                    _ => Arc::clone(field),
                                }
                            }
                            _ => Arc::new(Field::new(field.name(), DataType::Null, true)),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                (Fields::from(fields), value_sources)
            };

        // A VALUES list pairs with the target columns before it is planned.
        if let Some(values) = written_values
            && let Some(first) = values.rows.first()
        {
            let width = crate::dml_front::values_row_width(first, &wildcard_width);
            if values.rows.iter().any(|row| {
                crate::dml_front::values_row_width(row, &wildcard_width) != width
            }) {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    "VALUES lists must all be the same length",
                ));
            }
            check_insert_width(self.context_provider, width, fields.len())?;
        }

        // Projection
        // Create a new context with INSERT-specific settings, starting from the outer context to inherit CTEs
        let mut planner_context = outer_planner_context.clone();
        // A caller that declared the statement's parameter list owns every
        // parameter's type: a declared one keeps it and is converted by the
        // assignment below, and an untyped one is settled by the context it
        // appears in. Without such a list, a bare placeholder in a VALUES row
        // takes the type of the column it writes, at its own ordinal.
        if !planner_context.parameter_list_is_fixed()
            && let Some(ast::Values { rows, .. }) = written_values
        {
            let mut param_fields = planner_context.prepare_param_data_types().to_vec();
            let mut typed_from_target = false;
            for row in rows.iter() {
                let positions =
                    crate::dml_front::values_item_positions(row, &wildcard_width);
                for (idx, val) in positions.into_iter().zip(row.iter()) {
                    let SQLExpr::Value(ValueWithSpan {
                        value: Value::Placeholder(name),
                        span: _,
                    }) = val
                    else {
                        continue;
                    };
                    let ordinal = name
                        .strip_prefix('$')
                        .and_then(|digits| digits.parse::<usize>().ok())
                        .and_then(|ordinal| ordinal.checked_sub(1))
                        .ok_or_else(|| {
                            plan_datafusion_err!("Can't parse placeholder: {name}")
                        })?;
                    let field = fields.get(idx).ok_or_else(|| {
                        refusal_datafusion_err!(
                            "42601",
                            "INSERT has more expressions than target columns"
                        )
                    })?;
                    while param_fields.len() <= ordinal {
                        let unknown = format!("${}", param_fields.len() + 1);
                        param_fields.push(Arc::new(Field::new(
                            unknown,
                            DataType::Null,
                            true,
                        )));
                    }
                    if param_fields[ordinal].data_type() == &DataType::Null {
                        param_fields[ordinal] = Arc::new(
                            Field::new(name.as_str(), field.data_type().clone(), true)
                                .with_metadata(field.metadata().clone()),
                        );
                        typed_from_target = true;
                    }
                }
            }
            if typed_from_target {
                planner_context =
                    planner_context.with_prepare_param_data_types(param_fields);
            }
        }
        // A source row is a row of the inserted relation, not of the target
        // table: several of its fields may write parts of one column, so they
        // are named by position, the way a values list names its columns.
        // A values list under such a part target assembles the table's rows
        // itself, so each slot is typed by the part it writes while it is
        // still the written expression; any other source is assembled by a
        // projection over it.
        let assemble_values = written_values.is_some()
            && value_sources
                .iter()
                .flatten()
                .any(|(_, path)| !path.is_empty());
        let row_fields = if assemble_values {
            table_schema.fields().clone()
        } else {
            fields.clone()
        };
        let source_fields = Fields::from(
            row_fields
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    Arc::new(field.as_ref().clone().with_name(format!("column{}", i + 1)))
                })
                .collect::<Vec<_>>(),
        );
        // Only a top-level VALUES list is a row of the INSERT target.
        // A SELECT binds its own FROM/subqueries independently; the target
        // supplies assignment types to its still-unknown outputs afterwards.
        planner_context.set_table_schema(if written_values.is_some() {
            Some(DFSchemaRef::new(DFSchema::from_unqualified_fields(
                source_fields,
                Default::default(),
            )?))
        } else {
            None
        });
        planner_context.set_values_defaults(None);
        planner_context.set_values_assembly(None);
        if written_values.is_some() {
            let mut defaults = vec![ValuesDefault::Column(None); fields.len()];
            for (column_index, sources) in value_sources.iter().enumerate() {
                for (slot, path) in sources {
                    defaults[*slot] = match path.last() {
                        None => {
                            let name = table_schema.field(column_index).name();
                            // A DEFAULT slot of a column the write provides
                            // (another row writes it) evaluates the column's
                            // default here, drawing its sequence row by row.
                            // A column the write omits is filled by the host,
                            // so its slots draw nothing of their own. A
                            // default of the view the statement writes comes
                            // before either.
                            let provided = !records_target_columns
                                || target_col_names.iter().any(|column| column == name);
                            let explicit = view_default(name).or_else(|| {
                                generated_columns
                                    .as_ref()
                                    .filter(|_| provided)
                                    .and_then(|generated| {
                                        generated.explicit_default(name)
                                    })
                            });
                            ValuesDefault::Column(
                                explicit.or_else(|| column_default(name)),
                            )
                        }
                        Some(AccessExpr::Subscript(_)) => ValuesDefault::Refused(
                            "cannot set an array element to DEFAULT",
                        ),
                        Some(_) => {
                            ValuesDefault::Refused("cannot set a subfield to DEFAULT")
                        }
                    };
                }
            }
            planner_context.set_values_defaults(Some(crate::planner::ValuesDefaults {
                slots: defaults,
                targets: row_fields.clone(),
            }));
        }
        if assemble_values {
            planner_context.set_values_assembly(Some(ValuesAssembly {
                fields: table_schema.fields().clone(),
                sources: value_sources
                    .iter()
                    .map(|sources| {
                        sources
                            .iter()
                            .map(|(slot, path)| (*slot, path.to_vec()))
                            .collect()
                    })
                    .collect(),
                defaults: table_schema
                    .fields()
                    .iter()
                    .map(|field| column_default(field.name()))
                    .collect(),
            }));
        }
        // The source's untyped values take the types of the columns they are
        // assigned to.
        planner_context.set_resolve_unknowns(false);
        // A rule's INSERT action takes its source's rows once per row of the
        // rule's NEW and OLD, which the source reads.
        let source = match (written_query, rule.scope) {
            (Some(query), Some(scope)) => {
                self.plan_rule_action_source(query, scope, &mut planner_context)?
            }
            (Some(query), None) => self.query_to_plan_ref(query, &mut planner_context)?,
            (None, _) => match source {
                InsertSource::Rows(rows) => rows.clone(),
                InsertSource::Query(_) => {
                    return internal_err!("an INSERT lost the query it was written with");
                }
            },
        };
        let (fields, value_sources) = if assemble_values {
            (
                table_schema.fields().clone(),
                (0..table_schema.fields().len())
                    .map(|i| vec![(i, empty_path)])
                    .collect::<Vec<_>>(),
            )
        } else {
            (fields, value_sources)
        };
        // A query narrower than the table, written with no column list,
        // writes the table's leading columns and leaves the rest to their
        // defaults, as a VALUES list does: PostgreSQL pairs the query's
        // columns with the table's in order. A host whose INSERT targets
        // every column refuses it below instead.
        let source_width = source.schema().fields().len();
        let implied_by_source = pads_narrow_rows
            && columns.is_empty()
            && column_targets.is_none()
            && source_width < fields.len();
        let (fields, value_sources, target_col_names, records_target_columns) =
            if implied_by_source {
                let implied = positional_columns[..source_width]
                    .iter()
                    .map(|name| Ident::with_quote('"', name.clone()))
                    .collect::<Vec<_>>();
                (
                    fields
                        .iter()
                        .take(source_width)
                        .cloned()
                        .collect::<Fields>(),
                    value_sources
                        .into_iter()
                        .map(|sources| {
                            sources
                                .into_iter()
                                .filter(|(slot, _)| *slot < source_width)
                                .collect()
                        })
                        .collect(),
                    target_column_names(&implied, false),
                    true,
                )
            } else {
                (
                    fields,
                    value_sources,
                    target_col_names,
                    records_target_columns,
                )
            };
        check_insert_width(self.context_provider, source_width, fields.len())?;
        let source =
            self.assign_selected_literals(source, &value_sources, &table_schema)?;

        // No INSERT writes a system column, so its row carries none.
        let exprs = value_sources
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !is_system_column(table_schema.field(*i)))
            .map(|(i, sources)| {
                let target_field = table_schema.field(i);
                let expr = match sources.as_slice() {
                    [(v, [])] => {
                        let value = Expr::Column(Column::from(
                            source.schema().qualified_field(*v),
                        ));
                        let assigned =
                            self.assign_to_column(value, target_field, source.schema())?;
                        self.with_on_null_default(
                            assigned,
                            target_field,
                            generated_columns.as_ref(),
                            false,
                        )?
                    }
                    // The value is not specified. Fill in the default value for the column.
                    [] => {
                        let default =
                            column_default(target_field.name()).unwrap_or_else(|| {
                                // If there is no default for the column, then the default is NULL
                                Expr::Literal(ScalarValue::Null, None)
                            });
                        // A default reaches the column by assignment, exactly as
                        // a written value does, so it takes the same coercion: a
                        // dialect whose column carrier has no Arrow cast from the
                        // default expression's type resolves the pair here.
                        let default =
                            self.context_provider.bind_column_default(default)?;
                        self.assign_to_column(default, target_field, &DFSchema::empty())?
                    }
                    // Written through paths: each applies to the result of the
                    // previous one, starting from a NULL of the column's type.
                    paths => {
                        let mut base = Expr::Literal(ScalarValue::Null, None)
                            .cast_to(target_field.data_type(), &DFSchema::empty())?;
                        for (v, path) in paths {
                            let value = Expr::Column(Column::from(
                                source.schema().qualified_field(*v),
                            ));
                            base = self.plan_assignment_target(
                                base,
                                Arc::clone(target_field),
                                path,
                                value,
                                source.schema(),
                                &mut planner_context,
                            )?;
                        }
                        base.cast_to(target_field.data_type(), source.schema())?
                    }
                };
                Ok(expr.alias(target_field.name()))
            })
            .collect::<Result<Vec<Expr>>>()?;
        let mut source = project(source, exprs)?;
        // A rule fired by the insert reads each inserted row as NEW: the
        // value the statement writes to each column, and for a column it
        // leaves to the sequence the host draws from, a draw of its own.
        let rule_values = |source: &LogicalPlan| -> Result<RuleRowValues> {
            let new = source
                .schema()
                .iter()
                .map(|(qualifier, field)| {
                    let written = !records_target_columns
                        || target_col_names.iter().any(|column| column == field.name());
                    let drawn = generated_columns
                        .as_ref()
                        .filter(|_| !written)
                        .and_then(|generated| generated.explicit_default(field.name()));
                    let value = match (
                        drawn,
                        table_schema.index_of_column_by_name(None, field.name()),
                    ) {
                        (Some(default), Some(index)) => self.assign_to_column(
                            self.context_provider.bind_column_default(default)?,
                            table_schema.field(index),
                            &DFSchema::empty(),
                        )?,
                        _ => Expr::Column(Column::from((qualifier, field))),
                    };
                    Ok((field.name().clone(), value))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(RuleRowValues::new(Vec::new(), new))
        };
        match rule.mode {
            DmlRuleMode::Rows => return rule_values(&source)?.rows_over(source),
            DmlRuleMode::Unclaimed(conditions) => {
                let values = rule_values(&source)?;
                source = self.keep_unclaimed_rows(
                    source,
                    conditions,
                    &values,
                    &mut planner_context,
                )?;
            }
            DmlRuleMode::Write => {}
        }

        let mut target_read_columns = Vec::new();
        let insert_op = match (overwrite, replace_into, conflict) {
            (false, false, None) => InsertOp::Append,
            (true, false, None) => InsertOp::Overwrite,
            (false, true, None) => InsertOp::Replace,
            // The hint's index arbitrates alone, and the row it holds a key
            // for is skipped: the statement reads no target row of its own.
            (false, false, Some(InsertConflict::IgnoreOnIndex(indexes))) => {
                InsertOp::WithConflictClause(OnConflict::new(
                    Some(ConflictTarget::Indexes(vec![
                        crate::dml_front::dupkey_hint_arbiter(
                            indexes,
                            table_source.unique_index_arbiters(),
                        )?,
                    ])),
                    OnConflictAction::DoNothing,
                ))
            }
            (false, false, Some(InsertConflict::Clause(conflict))) => {
                // Convert sqlparser's OnConflict to DataFusion's OnConflict
                let (planned_conflict, widened_source) = self.plan_on_conflict(
                    conflict,
                    &table_name,
                    table_alias,
                    &table_source,
                    &table_schema,
                    generated_columns.as_ref(),
                    view_column_defaults,
                    source,
                    outer_planner_context,
                    &mut target_read_columns,
                )?;
                source = widened_source;
                InsertOp::WithConflictClause(planned_conflict)
            }
            (true, _, Some(_)) => {
                refusal_err!("0A000", "ON CONFLICT clause cannot be used with INSERT OVERWRITE")?
            }
            (_, true, Some(_)) => {
                refusal_err!("0A000", "ON CONFLICT clause cannot be used with REPLACE INTO")?
            }
            (true, true, None) => plan_err!(
                "Conflicting insert operations: `overwrite` and `replace_into` cannot both be true"
            )?,
        };
        let mut target_select_rights = match &insert_op {
            // An arbiter the statement infers reads the target's rows to find
            // a conflict, and DO UPDATE reads the conflicting row. Oracle's
            // hint asks for no privilege beyond INSERT.
            InsertOp::WithConflictClause(planned)
                if matches!(conflict, Some(InsertConflict::Clause(_)))
                    && (planned.conflict_target.is_some()
                        || matches!(planned.action, OnConflictAction::DoUpdate(_))) =>
            {
                TargetSelectRights::Required
            }
            _ => TargetSelectRights::NotRequired,
        };

        let mut returning_exprs = None;
        let mut returning_col_names = None;
        let mut returning_output_schema = None;
        let mut returning_context = None;
        if let Some(returning) = returning {
            // RETURNING reads the inserted row under the target's name: its
            // alias, which hides the relation's own name, or through a view
            // the view's row.
            let target_width = table_schema.fields().len();
            let row_relation = match (view_target, table_alias) {
                (_, Some(alias)) => {
                    TableReference::bare(self.ident_normalizer.normalize(alias.clone()))
                }
                (Some(target), None) => TableReference::bare(target.view_name.clone()),
                (None, None) => table_name.clone(),
            };
            let binding = match view_target {
                Some(target) => view_expression_scope_under(
                    &source,
                    target_width,
                    target,
                    &row_relation,
                )?,
                None => LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(DFSchema::try_from_qualified_schema(
                        row_relation.clone(),
                        &table_source.schema(),
                    )?),
                }),
            };
            let scope = ReturningScope {
                binding: &binding,
                target: row_relation.clone(),
                target_width: view_target
                    .map_or(target_width, |target| target.read_expressions.len()),
                statement: ReturningStatement::Insert,
            };
            let bound = self.bind_returning(&scope, returning, outer_planner_context)?;
            target_select_rights = target_select_rights
                .and(bound.record_target_reads(&row_relation, &mut target_read_columns)?);
            let written_row =
                written_row_schema(source.schema(), table_source.schema().as_ref())?;
            let labels = bound.labels;
            let (exprs, schema) = match view_target {
                Some(target) if !bound.dual_image => {
                    let exprs = substitute_bound_view_returning(
                        bound.exprs,
                        &binding,
                        target,
                        &row_relation,
                        source.schema(),
                        target_width,
                    )?;
                    returning_output(
                        exprs,
                        &labels,
                        &written_row,
                        source.schema().metadata().clone(),
                    )?
                }
                _ => {
                    let view_reads = view_target
                        .map(|target| {
                            view_row_reads(target, source.schema(), target_width)
                        })
                        .transpose()?;
                    let mut reads = ReturningReads::new(
                        &scope,
                        &bound.rows,
                        bound.dual_image,
                        &table_schema,
                        Some(&written_row),
                        view_reads,
                        None,
                        0,
                    )?;
                    let exprs = bound
                        .exprs
                        .into_iter()
                        .map(|expr| reads.read_item(expr))
                        .collect::<Result<Vec<_>>>()?;
                    if bound.dual_image {
                        let context = reads.dml_context(source.schema(), target_width)?;
                        let output = returning_output(
                            exprs,
                            &labels,
                            context.eval_schema(),
                            source.schema().metadata().clone(),
                        )?;
                        returning_context = Some(context);
                        output
                    } else {
                        returning_output(
                            exprs,
                            &labels,
                            &written_row,
                            source.schema().metadata().clone(),
                        )?
                    }
                }
            };
            returning_col_names = Some(labels);
            returning_exprs = Some(exprs);
            returning_output_schema = Some(schema);
        }

        let mut dml = DmlStatement::new(
            table_name,
            Arc::clone(&table_source),
            WriteOp::Insert(insert_op),
            Arc::new(source),
            target_select_rights,
        );
        dml.target_read_columns = Some(target_read_columns);
        if records_target_columns {
            dml = dml.with_target_columns(target_col_names);
        }
        if let Some(ret_cols) = returning_col_names {
            dml = dml.with_returning_columns(ret_cols);
        }
        if let Some(ret_exprs) = returning_exprs {
            dml = dml.with_returning_exprs(ret_exprs);
        }
        if let Some(context) = returning_context {
            dml = dml.with_returning_context(context);
        }
        if let Some(output_schema) = returning_output_schema {
            dml = dml.with_output_schema(output_schema);
        }
        let plan = LogicalPlan::Dml(dml);
        Ok(plan)
    }

    /// Converts a sqlparser OnConflict clause to a DataFusion OnConflict.
    ///
    /// For DO UPDATE SET expressions, we need to plan them in a context that includes
    /// both the target table columns and the EXCLUDED pseudo-table (which contains
    /// the values that would have been inserted).
    /// Plan an `ON CONFLICT` clause against the INSERT `source`. A DO UPDATE
    /// sub-select is computed on the source, which comes back widened by one
    /// column per sub-select. `view_column_defaults` are those of the view
    /// the INSERT writes, keyed by base column.
    #[expect(clippy::too_many_arguments)]
    fn plan_on_conflict(
        &self,
        conflict: &SqlOnConflict,
        table_name: &TableReference,
        table_alias: Option<&Ident>,
        table_source: &Arc<dyn TableSource>,
        table_schema: &DFSchema,
        generated_columns: Option<&DmlGeneratedColumns>,
        view_column_defaults: &[(String, BoundSqlExpression)],
        source: LogicalPlan,
        planner_context: &mut PlannerContext,
        target_read_columns: &mut Vec<String>,
    ) -> Result<(OnConflict, LogicalPlan)> {
        let mut source = source;
        // Plan the action
        let action = match &conflict.action {
            SqlOnConflictAction::DoNothing => OnConflictAction::DoNothing,
            SqlOnConflictAction::DoUpdate(do_update) => {
                // Create qualified schemas for both the target table and EXCLUDED pseudo-table.
                // The EXCLUDED table has the same columns as the target table and represents
                // the row that would have been inserted.

                // Qualify the target row with the name the conflict clause
                // sees it under. `INSERT INTO t AS alias` renames the target
                // for the whole statement, so `alias.column` resolves and
                // `t.column` deliberately does not.
                let table_ref = match table_alias {
                    Some(alias) => TableReference::bare(
                        self.ident_normalizer.normalize(alias.clone()),
                    ),
                    None => TableReference::bare(table_name.table()),
                };
                let mut record_target_read = |expr: &Expr| -> Result<()> {
                    TargetSelectRights::reading_columns_and_recording(
                        [expr],
                        |column| {
                            column.relation.as_ref().is_none_or(|relation| {
                                relation.resolved_eq(&table_ref)
                                    || relation.table() == EXCLUDED
                            })
                        },
                        target_read_columns,
                    )?;
                    Ok(())
                };
                let qualified_table_schema = DFSchema::try_from_qualified_schema(
                    table_ref.clone(),
                    &table_schema.as_arrow().clone(),
                )?;

                // The proposed row is no stored row: it has no system
                // columns.
                let excluded_schema = DFSchema::try_from_qualified_schema(
                    TableReference::bare(EXCLUDED),
                    &Schema::new(
                        table_schema
                            .fields()
                            .iter()
                            .filter(|field| !is_system_column(field))
                            .cloned()
                            .collect::<Vec<_>>(),
                    ),
                )?;

                // Build a combined schema for expression planning:
                // target table columns + EXCLUDED columns
                let combined_schema = qualified_table_schema.join(&excluded_schema)?;

                // A dotted target names the column first, as in UPDATE:
                // `SET c.f = ..` writes field `f` of column `c`. A leading
                // name that is not a column is a qualifier instead.
                let split_column_target =
                    |name: &ObjectName| -> Result<(String, Vec<AccessExpr>)> {
                        let idents = name
                            .0
                            .iter()
                            .map(|part| {
                                part.as_ident().cloned().ok_or_else(|| {
                                    refusal_datafusion_err!("42601",
                                        "ON CONFLICT assignment target is not a column: {name}"
                                    )
                                })
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let (Some(first), Some(last)) = (idents.first(), idents.last())
                        else {
                            return plan_err!("Empty column id");
                        };
                        let first_name = self.ident_normalizer.normalize(first.clone());
                        if idents.len() > 1
                            && table_schema
                                .field_with_unqualified_name(&first_name)
                                .is_ok()
                        {
                            let fields = idents[1..]
                                .iter()
                                .map(|ident| {
                                    AccessExpr::Dot(SQLExpr::Identifier(ident.clone()))
                                })
                                .collect();
                            return Ok((first_name, fields));
                        }
                        Ok((self.ident_normalizer.normalize(last.clone()), Vec::new()))
                    };

                // A column takes either one whole-value assignment or any
                // number of assignments through a field or subscript path,
                // which apply in statement order.
                let mut target_order: Vec<String> = Vec::new();
                let mut assign_map: HashMap<String, Cow<'_, SQLExpr>> = HashMap::new();
                let mut path_assign_map: HashMap<
                    String,
                    Vec<(Vec<AccessExpr>, Cow<'_, SQLExpr>)>,
                > = HashMap::new();
                for assignment in &do_update.assignments {
                    let targets = match &assignment.target {
                        AssignmentTarget::Row(_) => return set_row_outside_plsql(),
                        AssignmentTarget::Indirection(target) => {
                            let (column, mut path) = split_column_target(&target.column)?;
                            path.extend(target.indirection.iter().cloned());
                            vec![(
                                &target.column,
                                (column, path),
                                Cow::Borrowed(&assignment.value),
                            )]
                        }
                        AssignmentTarget::ColumnName(name) => {
                            vec![(
                                name,
                                split_column_target(name)?,
                                Cow::Borrowed(&assignment.value),
                            )]
                        }
                        AssignmentTarget::Tuple(targets) => {
                            let mut value = &assignment.value;
                            while let SQLExpr::Nested(inner, _) = value {
                                value = inner;
                            }
                            let values: Vec<Cow<'_, SQLExpr>> = match value {
                                SQLExpr::Tuple(values, _) => {
                                    values.iter().map(Cow::Borrowed).collect()
                                }
                                SQLExpr::Subquery(query, _) => {
                                    tuple_subquery_column_values(query, targets.len())?
                                }
                                _ => {
                                    return refusal_err!(
                                        "0A000",
                                        "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
                                    );
                                }
                            };
                            if targets.len() != values.len() {
                                return refusal_err!(
                                    "42601",
                                    "number of columns does not match number of values"
                                );
                            }
                            targets
                                .iter()
                                .zip(values)
                                .map(|(target, value)| {
                                    Ok((target, split_column_target(target)?, value))
                                })
                                .collect::<Result<Vec<_>>>()?
                        }
                    };
                    for (written, (column, path), value) in targets {
                        let field = table_schema.field_with_unqualified_name(&column).map_err(
                            |_| {
                                unknown_target_column(
                                    &column,
                                    table_name,
                                    Self::reference_start_span(written),
                                )
                            },
                        )?;
                        if is_system_column(field) {
                            return Err(sqlstate_datafusion_err(
                                "0A000",
                                format!("cannot assign to system column \"{column}\""),
                            ));
                        }
                        if path.is_empty() {
                            if assign_map.contains_key(&column)
                                || path_assign_map.contains_key(&column)
                            {
                                return multiple_assignments_err(&column);
                            }
                            target_order.push(column.clone());
                            assign_map.insert(column, value);
                        } else {
                            if assign_map.contains_key(&column) {
                                return multiple_assignments_err(&column);
                            }
                            if !path_assign_map.contains_key(&column) {
                                target_order.push(column.clone());
                            }
                            path_assign_map
                                .entry(column)
                                .or_default()
                                .push((path, value));
                        }
                    }
                }

                // Plan the assignments
                let mut assignments = Vec::with_capacity(target_order.len());
                for target in target_order {
                    let generated = generated_columns.is_some_and(|generated| {
                        generated
                            .columns
                            .iter()
                            .any(|column| *column == target)
                    });
                    let field = table_schema.field_with_unqualified_name(&target)?;
                    if let Some(path_assignments) = path_assign_map.remove(&target) {
                        check_updated_column(
                            self.context_provider,
                            generated_columns,
                            &target,
                            false,
                        )?;
                        // Each path assignment writes into the value the ones
                        // before it left, starting from the stored row's.
                        let mut value = Expr::Column(Column::new(
                            Some(table_ref.clone()),
                            target.clone(),
                        ));
                        for (path, sql_value) in path_assignments {
                            let assigned = self.sql_to_expr_ref(
                                sql_value.as_ref(),
                                &combined_schema,
                                planner_context,
                            )?;
                            record_target_read(&assigned)?;
                            let mut record_selector = |expr: Expr| {
                                record_target_read(&expr)?;
                                Ok(expr)
                            };
                            value = self.plan_assignment_target_with_reads(
                                value,
                                Arc::clone(field),
                                &path,
                                assigned,
                                &combined_schema,
                                &combined_schema,
                                planner_context,
                                Some(&mut record_selector),
                            )?;
                        }
                        let mut using_columns = HashSet::new();
                        expr_to_columns(&value, &mut using_columns)?;
                        let value = normalize_col_with_schemas_and_ambiguity_check(
                            value,
                            &[&[&combined_schema]],
                            &[using_columns.into()],
                        )?;
                        let value =
                            self.assign_to_column(value, field, &combined_schema)?;
                        assignments.push(ConflictAssignment { target, value });
                        continue;
                    }
                    let Some(sql_value) = assign_map.remove(&target) else {
                        return internal_err!(
                            "ON CONFLICT assignment to {target} was not collected"
                        );
                    };
                    let is_default = is_default_identifier_expr(&sql_value);
                    check_updated_column(
                        self.context_provider,
                        generated_columns,
                        &target,
                        is_default,
                    )?;
                    if generated {
                        // DEFAULT on a generated column writes its
                        // expression's value: the assignment below
                        // computes it when the action reaches it, and
                        // otherwise the stored value stands.
                        continue;
                    }
                    let value = if is_default {
                        let view_default = view_column_defaults
                            .iter()
                            .find(|(column, _)| *column == target)
                            .map(|(_, expression)| expression.expression().clone());
                        self.updated_column_default(
                            &target,
                            view_default,
                            generated_columns,
                            table_source.as_ref(),
                        )?
                    } else {
                        self.sql_to_expr_ref(
                            sql_value.as_ref(),
                            &combined_schema,
                            planner_context,
                        )?
                    };
                    // Normalize column references
                    let mut using_columns = HashSet::new();
                    expr_to_columns(&value, &mut using_columns)?;
                    let value = normalize_col_with_schemas_and_ambiguity_check(
                        value,
                        &[&[&combined_schema]],
                        &[using_columns.into()],
                    )?;
                    if !is_default {
                        record_target_read(&value)?;
                    }
                    // The value reaches the column by assignment, exactly as an
                    // UPDATE's does.
                    let value = self.assign_to_column(value, field, &combined_schema)?;
                    assignments.push(ConflictAssignment { target, value });
                }

                if let Some(generated) = generated_columns
                    && !generated.generated_expressions.is_empty()
                {
                    let assigned = assignments
                        .iter()
                        .map(|assignment| {
                            (assignment.target.clone(), assignment.value.clone())
                        })
                        .collect::<HashMap<_, _>>();
                    // A generated column never reads another, so the
                    // `SET g = DEFAULT` targets the loop above leaves out
                    // reach no generated column.
                    let assigned_columns = assigned.keys().cloned().collect::<Vec<_>>();
                    let row_values = table_schema
                        .fields()
                        .iter()
                        .map(|field| {
                            let value = assigned
                                .get(field.name())
                                .cloned()
                                .unwrap_or_else(|| {
                                    Expr::Column(Column::new(
                                        Some(table_ref.clone()),
                                        field.name(),
                                    ))
                                });
                            (field.name().clone(), value)
                        })
                        .collect::<HashMap<_, _>>();
                    for (column, expression) in &generated.generated_expressions {
                        let field = table_schema
                            .field_with_unqualified_name(column)
                            .map_err(|_| {
                                plan_datafusion_err!(
                                    "stored generated expression targets unknown column {column}"
                                )
                            })?;
                        if !generated.update_computes(
                            column,
                            expression,
                            &assigned_columns,
                        ) {
                            continue;
                        }
                        let value =
                            substitute_bound_row_columns(expression, &row_values)?;
                        let value =
                            self.assign_to_column(value, field, &combined_schema)?;
                        assignments.push(ConflictAssignment {
                            target: column.clone(),
                            value,
                        });
                    }
                }

                // Plan the optional WHERE clause
                let selection = if let Some(selection) = &do_update.selection {
                    let expr = self.sql_to_expr_ref(
                        selection,
                        &combined_schema,
                        planner_context,
                    )?;
                    let expr =
                        self.plan_condition_expr(expr, "WHERE", &combined_schema)?;
                    record_target_read(&expr)?;
                    let mut using_columns = HashSet::new();
                    expr_to_columns(&expr, &mut using_columns)?;
                    Some(normalize_col_with_schemas_and_ambiguity_check(
                        expr,
                        &[&[&combined_schema]],
                        &[using_columns.into()],
                    )?)
                } else {
                    None
                };

                // A sub-select is computed on the INSERT source and read back
                // as a column of EXCLUDED.
                let excluded_ref = TableReference::bare(EXCLUDED);
                let mut hoisted = Vec::new();
                let assignments = assignments
                    .into_iter()
                    .map(|assignment| {
                        Ok(ConflictAssignment {
                            target: assignment.target,
                            value: hoist_conflict_subqueries(
                                assignment.value,
                                &table_ref,
                                &excluded_ref,
                                &mut hoisted,
                            )?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let selection = selection
                    .map(|selection| {
                        hoist_conflict_subqueries(
                            selection,
                            &table_ref,
                            &excluded_ref,
                            &mut hoisted,
                        )
                    })
                    .transpose()?;
                if !hoisted.is_empty() {
                    let mut exprs: Vec<Expr> = source
                        .schema()
                        .iter()
                        .map(|(qualifier, field)| {
                            Expr::Column(Column::from((qualifier, field)))
                        })
                        .collect();
                    exprs.extend(hoisted);
                    source = project(source, exprs)?;
                }

                // The alias named the target row while the clause was being
                // read; downstream consumers know the row by the relation it
                // belongs to, so restate the planned references under that name.
                let assignments = assignments
                    .into_iter()
                    .map(|assignment| {
                        Ok(ConflictAssignment {
                            target: assignment.target,
                            value: rename_column_qualifier(
                                assignment.value,
                                &table_ref,
                                table_name.table(),
                            )?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let selection = selection
                    .map(|selection| {
                        rename_column_qualifier(selection, &table_ref, table_name.table())
                    })
                    .transpose()?;

                OnConflictAction::DoUpdate(DoUpdateAction::new(assignments, selection))
            }
        };

        let conflict_target = match conflict.conflict_target.as_ref() {
            None => None,
            Some(ast::ConflictTarget::Columns(idents)) => Some(self.infer_arbiters(
                idents.iter().cloned().map(SQLExpr::Identifier).collect(),
                None,
                table_source.as_ref(),
                planner_context,
                target_read_columns,
            )?),
            Some(ast::ConflictTarget::OnConstraint(name)) => {
                // PostgreSQL's grammar takes a bare `name` here, so a qualified
                // name is a syntax error. The target is the constraint's catalog
                // spelling, never the quoted display of the name.
                let Some(ident) = (match name.0.as_slice() {
                    [part] => part.as_ident(),
                    _ => None,
                }) else {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        format!(
                            "ON CONFLICT ON CONSTRAINT takes an unqualified constraint name, not {name}"
                        ),
                    ));
                };
                Some(ConflictTarget::OnConstraint(ident.value.clone()))
            }
            Some(ast::ConflictTarget::Inference(inference)) => Some(self.infer_arbiters(
                inference
                    .elements
                    .iter()
                    .map(|element| element.expr.clone())
                    .collect(),
                inference.predicate.as_ref(),
                table_source.as_ref(),
                planner_context,
                target_read_columns,
            )?),
        };

        Ok((OnConflict::new(conflict_target, action), source))
    }

    /// The unique indexes of `table_source` that an inference clause of
    /// `elements` and `predicate` matches.
    ///
    /// The elements and the predicate are planned over the table's own
    /// columns, the way the table source planned the keys of its unique
    /// indexes, and an index matches when its keys are the same set. A
    /// partial index matches only when the clause names its predicate. Both
    /// sides are compared by the provider's inference key, which is one for
    /// expressions that compute the same thing however each was written and
    /// bound.
    fn infer_arbiters(
        &self,
        elements: Vec<SQLExpr>,
        predicate: Option<&SQLExpr>,
        table_source: &dyn TableSource,
        planner_context: &mut PlannerContext,
        target_read_columns: &mut Vec<String>,
    ) -> Result<ConflictTarget> {
        let schema = DFSchema::try_from(table_source.schema())?;
        let inference_key = |expr: &Expr| {
            self.context_provider
                .conflict_inference_key(expr, &schema)
        };
        let mut written_key = |written: &SQLExpr| -> Result<String> {
            let planned = self.sql_to_expr_ref(written, &schema, planner_context)?;
            // The clause reads the columns it names.
            target_read_columns.extend(
                planned
                    .column_refs()
                    .into_iter()
                    .map(|column| column.name.clone()),
            );
            inference_key(&planned)
        };
        let elements = elements
            .iter()
            .map(&mut written_key)
            .collect::<Result<HashSet<_>>>()?;
        let predicate = predicate.map(&mut written_key).transpose()?;

        let mut arbiters = Vec::new();
        for candidate in table_source.unique_index_arbiters() {
            if candidate.key_exprs.len() < elements.len() {
                continue;
            }
            let keys = candidate
                .key_exprs
                .iter()
                .map(inference_key)
                .collect::<Result<HashSet<_>>>()?;
            if keys != elements {
                continue;
            }
            let index_predicate =
                candidate.predicate.as_ref().map(inference_key).transpose()?;
            if index_predicate.is_none() || index_predicate == predicate {
                arbiters.push(candidate.id);
            }
        }
        if arbiters.is_empty() {
            return refusal_err!("42P10",
                "there is no unique or exclusion constraint matching the ON CONFLICT specification"
            );
        }
        Ok(ConflictTarget::Indexes(arbiters))
    }

    #[expect(clippy::too_many_arguments)]
    fn insert_default_values_to_plan(
        &self,
        table_name: ObjectName,
        columns: &[Ident],
        overwrite: bool,
        replace_into: bool,
        conflict: Option<InsertConflict<'_>>,
        returning: Option<ReturningList<'_>>,
        table_alias: Option<&Ident>,
        rule: DmlRulePlanning<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // Do a table lookup to verify the table exists
        let table_name = self.object_name_to_table_reference(table_name)?;
        let table_source = self.context_provider.get_table_source(table_name.clone())?;
        let table_schema = DFSchema::try_from(table_source.schema())?;

        // For INSERT DEFAULT VALUES, we create a synthetic VALUES clause with DEFAULT for each column
        let fields = if columns.is_empty() {
            table_schema
                .fields()
                .iter()
                .filter(|field| !is_system_column(field))
                .cloned()
                .collect()
        } else {
            let fields: Vec<FieldRef> = columns
                .iter()
                .map(|written| {
                    let c = self.ident_normalizer.normalize(written.clone());
                    let column_index = table_schema
                        .index_of_column_by_name(None, &c)
                        .filter(|&index| !is_system_column(table_schema.field(index)))
                        .ok_or_else(|| {
                            unknown_target_column(
                                &c,
                                &table_name,
                                convert_parser_span(written.span),
                            )
                        })?;
                    Ok(Arc::clone(table_schema.field(column_index)))
                })
                .collect::<Result<Vec<_>>>()?;
            Fields::from(fields)
        };

        // Create a VALUES clause with one DEFAULT identifier for each field
        let default_row: Vec<SQLExpr> = fields
            .iter()
            .map(|_| SQLExpr::Identifier(Ident::new("DEFAULT")))
            .collect();

        let source = Box::new(Query {
            with: None,
            body: SQLBox::new(SetExpr::Values(ast::Values {
                explicit_row: false,
                rows: vec![default_row],
                value_keyword: false,
            })),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: vec![],
            for_clause: None,
        });

        // Convert TableReference back to ObjectName. Its parts are already
        // normalized, so they are quoted to pass through normalization again
        // unchanged.
        let mut parts = vec![];
        if let Some(catalog_name) = table_name.catalog() {
            parts.push(Ident::with_quote('"', catalog_name));
        }
        if let Some(schema_name) = table_name.schema() {
            parts.push(Ident::with_quote('"', schema_name));
        }
        parts.push(Ident::with_quote('"', table_name.table()));
        let object_name = ObjectName::from(parts);

        self.insert_to_plan_ref(
            &object_name,
            columns,
            None,
            InsertSource::Query(source.as_ref()),
            overwrite,
            replace_into,
            conflict,
            returning,
            table_alias,
            None,
            &[],
            None,
            rule,
            planner_context,
        )
    }

    fn show_columns_to_plan(
        &self,
        extended: bool,
        full: bool,
        sql_table_name: ObjectName,
    ) -> Result<LogicalPlan> {
        // Figure out the where clause
        let where_clause = object_name_to_qualifier(
            &sql_table_name,
            self.options.enable_ident_normalization,
        )?;

        if !self.has_table("information_schema", "columns") {
            return refusal_err!("0A000",
                "SHOW COLUMNS is not supported unless information_schema is enabled"
            );
        }

        // Do a table lookup to verify the table exists
        let table_ref = self.object_name_to_table_reference(sql_table_name)?;
        let _ = self.context_provider.get_table_source(table_ref)?;

        // Treat both FULL and EXTENDED as the same
        let select_list = if full || extended {
            "*"
        } else {
            "table_catalog, table_schema, table_name, column_name, data_type, is_nullable"
        };

        let query = format!(
            "SELECT {select_list} FROM information_schema.columns WHERE {where_clause}"
        );

        let mut rewrite = DFParser::parse_sql(&query)?;
        assert_eq!(rewrite.len(), 1);
        self.statement_to_plan(rewrite.pop_front().unwrap()) // length of rewrite is 1
    }

    /// Rewrite `SHOW FUNCTIONS` to another SQL query
    /// The query is based on the `information_schema.routines` and `information_schema.parameters` tables
    ///
    /// The output columns:
    /// - function_name: The name of function
    /// - return_type: The return type of the function
    /// - parameters: The name of parameters (ordered by the ordinal position)
    /// - parameter_types: The type of parameters (ordered by the ordinal position)
    /// - description: The description of the function (the description defined in the document)
    /// - syntax_example: The syntax_example of the function (the syntax_example defined in the document)
    fn show_functions_to_plan(
        &self,
        filter: Option<ShowStatementFilter>,
    ) -> Result<LogicalPlan> {
        let where_clause = if let Some(filter) = filter {
            match filter {
                ShowStatementFilter::Like(like) => {
                    format!("WHERE p.function_name like '{like}'")
                }
                _ => return refusal_err!("0A000", "Unsupported SHOW FUNCTIONS filter"),
            }
        } else {
            "".to_string()
        };

        let query = format!(
            r#"
SELECT DISTINCT
    p.*,
    r.function_type function_type,
    r.description description,
    r.syntax_example syntax_example
FROM
    (
        SELECT
            i.specific_name function_name,
            o.data_type return_type,
            array_agg(i.parameter_name ORDER BY i.ordinal_position ASC) parameters,
            array_agg(i.data_type ORDER BY i.ordinal_position ASC) parameter_types
        FROM (
                 SELECT
                     specific_catalog,
                     specific_schema,
                     specific_name,
                     ordinal_position,
                     parameter_name,
                     data_type,
                     rid
                 FROM
                     information_schema.parameters
                 WHERE
                     parameter_mode = 'IN'
             ) i
                 JOIN
             (
                 SELECT
                     specific_catalog,
                     specific_schema,
                     specific_name,
                     ordinal_position,
                     parameter_name,
                     data_type,
                     rid
                 FROM
                     information_schema.parameters
                 WHERE
                     parameter_mode = 'OUT'
             ) o
             ON i.specific_catalog = o.specific_catalog
                 AND i.specific_schema = o.specific_schema
                 AND i.specific_name = o.specific_name
                 AND i.rid = o.rid
        GROUP BY 1, 2, i.rid
    ) as p
JOIN information_schema.routines r
ON p.function_name = r.routine_name
{where_clause}
            "#
        );
        let mut rewrite = DFParser::parse_sql(&query)?;
        assert_eq!(rewrite.len(), 1);
        self.statement_to_plan(rewrite.pop_front().unwrap()) // length of rewrite is 1
    }

    fn show_create_table_to_plan(
        &self,
        sql_table_name: ObjectName,
    ) -> Result<LogicalPlan> {
        if !self.has_table("information_schema", "tables") {
            return refusal_err!("0A000",
                "SHOW CREATE TABLE is not supported unless information_schema is enabled"
            );
        }
        // Figure out the where clause
        let where_clause = object_name_to_qualifier(
            &sql_table_name,
            self.options.enable_ident_normalization,
        )?;

        // Do a table lookup to verify the table exists
        let table_ref = self.object_name_to_table_reference(sql_table_name)?;
        let _ = self.context_provider.get_table_source(table_ref)?;

        let query = format!(
            "SELECT table_catalog, table_schema, table_name, definition FROM information_schema.views WHERE {where_clause}"
        );

        let mut rewrite = DFParser::parse_sql(&query)?;
        assert_eq!(rewrite.len(), 1);
        self.statement_to_plan(rewrite.pop_front().unwrap()) // length of rewrite is 1
    }

    /// Return true if there is a table provider available for "schema.table"
    fn has_table(&self, schema: &str, table: &str) -> bool {
        let tables_reference = TableReference::Partial {
            schema: schema.into(),
            table: table.into(),
        };
        self.context_provider
            .get_table_source(tables_reference)
            .is_ok()
    }
}

/// PostgreSQL's refusal of an INSERT or UPDATE target column `column` that
/// `table` does not have (`checkInsertTargets`, `transformUpdateTargetList`),
/// reported at `reference_span`, where the target is written; a system
/// column is none an INSERT can name.
fn unknown_target_column(
    column: &str,
    table: &TableReference,
    reference_span: Option<Span>,
) -> DataFusionError {
    let message = format!(
        "column \"{column}\" of relation \"{}\" does not exist",
        table.table()
    );
    let diagnostic = Diagnostic::new_error(message.clone(), reference_span);
    sqlstate_datafusion_err("42703", message).with_diagnostic(diagnostic)
}

/// PostgreSQL's refusal of a target column an INSERT lists again
/// (`checkInsertTargets`), reported where it is repeated.
fn repeated_target_column(column: &str, reference_span: Option<Span>) -> DataFusionError {
    let message = format!("column \"{column}\" specified more than once");
    let diagnostic = Diagnostic::new_error(message.clone(), reference_span);
    sqlstate_datafusion_err("42701", message).with_diagnostic(diagnostic)
}

/// The refusal of an INSERT whose source row, `source_width` wide, does not
/// pair with its `target_width` target columns, as the host reports it.
fn check_insert_width(
    provider: &dyn ContextProvider,
    source_width: usize,
    target_width: usize,
) -> Result<()> {
    if source_width == target_width {
        return Ok(());
    }
    Err(provider.insert_width_error(source_width, target_width))
}

/// `(a, b) = (SELECT x, y ...)` assigns one scalar sub-select per target
/// column: the `idx`-th value is the original query narrowed to its `idx`-th
/// projection item, so `a = (SELECT x ...)` and `b = (SELECT y ...)`.
/// A sub-select in a DO UPDATE assignment or WHERE is computed on the INSERT
/// source, where it plans like any other sub-select: it becomes a column of
/// the source row after the table's own, and the conflict clause reads it
/// back as a column of `EXCLUDED`. Its references to `EXCLUDED` are the
/// source row's columns. A reference to the conflicting target row cannot be
/// computed before the conflict is found and is refused.
fn hoist_conflict_subqueries(
    expr: Expr,
    target: &TableReference,
    excluded: &TableReference,
    hoisted: &mut Vec<Expr>,
) -> Result<Expr> {
    expr.transform_down(|node| {
        if node.subquery().is_none() {
            return Ok(Transformed::no(node));
        }
        let name = format!("{CONFLICT_SOURCE_COLUMN_PREFIX}{}", hoisted.len());
        let computed = excluded_refs_to_source(node, target, excluded)?;
        hoisted.push(computed.alias(&name));
        Ok(Transformed::new(
            Expr::Column(Column::new(Some(excluded.clone()), name)),
            true,
            TreeNodeRecursion::Jump,
        ))
    })
    .map(|transformed| transformed.data)
}

fn excluded_refs_to_source(
    expr: Expr,
    target: &TableReference,
    excluded: &TableReference,
) -> Result<Expr> {
    expr.transform_down(|node| {
        Ok(match node {
            Expr::Column(column) => Transformed::yes(Expr::Column(source_row_column(
                column, target, excluded,
            )?)),
            Expr::ScalarSubquery(subquery) => Transformed::yes(Expr::ScalarSubquery(
                subquery_refs_to_source(subquery, target, excluded)?,
            )),
            Expr::Exists(exists) => Transformed::yes(Expr::Exists(Exists {
                subquery: subquery_refs_to_source(exists.subquery, target, excluded)?,
                negated: exists.negated,
            })),
            Expr::InSubquery(in_subquery) => {
                Transformed::yes(Expr::InSubquery(InSubquery {
                    expr: in_subquery.expr,
                    subquery: subquery_refs_to_source(
                        in_subquery.subquery,
                        target,
                        excluded,
                    )?,
                    negated: in_subquery.negated,
                }))
            }
            Expr::AnyExpr(AnyExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(subquery),
            }) => Transformed::yes(Expr::AnyExpr(AnyExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(subquery_refs_to_source(
                    subquery, target, excluded,
                )?),
            })),
            Expr::AllExpr(AllExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(subquery),
            }) => Transformed::yes(Expr::AllExpr(AllExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(subquery_refs_to_source(
                    subquery, target, excluded,
                )?),
            })),
            other => Transformed::no(other),
        })
    })
    .map(|transformed| transformed.data)
}

fn source_row_column(
    column: Column,
    target: &TableReference,
    excluded: &TableReference,
) -> Result<Column> {
    match &column.relation {
        Some(relation) if relation.resolved_eq(excluded) => {
            Ok(Column::from_name(column.name))
        }
        Some(relation) if relation.resolved_eq(target) => not_impl_err!(
            "ON CONFLICT DO UPDATE sub-select referencing the conflicting row is not supported"
        ),
        _ => Ok(column),
    }
}

fn subquery_refs_to_source(
    subquery: Subquery,
    target: &TableReference,
    excluded: &TableReference,
) -> Result<Subquery> {
    let outer_ref_columns = subquery
        .outer_ref_columns
        .into_iter()
        .map(|expr| match expr {
            Expr::OuterReferenceColumn(field, column) => Ok(Expr::OuterReferenceColumn(
                field,
                source_row_column(column, target, excluded)?,
            )),
            other => Ok(other),
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = Arc::unwrap_or_clone(subquery.subquery)
        .transform_down_with_subqueries(|plan| {
            plan.map_expressions(|expr| {
                expr.transform(|expr| {
                    Ok(match expr {
                        Expr::OuterReferenceColumn(field, column) => {
                            Transformed::yes(Expr::OuterReferenceColumn(
                                field,
                                source_row_column(column, target, excluded)?,
                            ))
                        }
                        other => Transformed::no(other),
                    })
                })
            })
        })?
        .data;
    Ok(Subquery {
        subquery: Arc::new(plan),
        outer_ref_columns,
        spans: subquery.spans,
    })
}

fn tuple_subquery_column_values(
    query: &Query,
    column_count: usize,
) -> Result<Vec<Cow<'static, SQLExpr>>> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return refusal_err!(
            "0A000",
            "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
        );
    };
    if select.projection.len() != column_count {
        return refusal_err!(
            "42601",
            "number of columns does not match number of values"
        );
    }
    Ok((0..column_count)
        .map(|idx| {
            let mut column_query = query.clone();
            if let SetExpr::Select(column_select) = column_query.body.as_mut() {
                column_select.projection = vec![select.projection[idx].clone()];
            }
            Cow::Owned(SQLExpr::Subquery(
                SQLBox::new(column_query),
                ast::AttachedToken::empty(),
            ))
        })
        .collect())
}
