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

//! [`SqlToRel`]: SQL Query Planner (produces [`LogicalPlan`] from SQL AST)
use sqlparser::ast::{
    GeneratedAs, GeneratedExpressionMode, IdentityPropertyFormatKind,
    IdentityPropertyKind,
};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::vec;

pub use crate::planner_extension::*;
use crate::relation::model::ModelScope;
use crate::utils::make_decimal_type;
use crate::with_items::WithItems;
use arrow::datatypes::*;
use datafusion_common::TableReference;
use datafusion_common::{refusal_datafusion_err, refusal_err};
use datafusion_common::config::SqlParserOptions;
use datafusion_common::datatype::{DataTypeExt, FieldExt};
use datafusion_common::error::{add_possible_columns_to_diag, sqlstate_datafusion_err};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, not_impl_err, plan_err,
};
use datafusion_common::{
    DFSchemaRef, Diagnostic, SchemaError, field_not_found, internal_err,
    };
use datafusion_expr::Expr;
use datafusion_expr::bound_row::{hidden_column, read_hidden_columns};
use datafusion_expr::logical_plan::builder::projection_output_name;
use datafusion_expr::logical_plan::{LogicalPlan, LogicalPlanBuilder};
use datafusion_expr::utils::find_column_exprs;
use sqlparser::ast::{AccessExpr, ArrayElemTypeDef, ExactNumberInfo, TimezoneInfo};
use sqlparser::ast::{ColumnDef as SQLColumnDef, ColumnOption, ColumnOptionDef};
use sqlparser::ast::{
    DataType as SQLDataType, Ident, ObjectName, TableAlias, WindowSpec,
};
use sqlparser::ast::{Expr as SQLExpr, Query, SelectItem, SetExpr};

/// SQL parser options
#[derive(Debug, Clone, Copy)]
pub struct ParserOptions {
    /// Whether to parse float as decimal.
    pub parse_float_as_decimal: bool,
    /// Whether to normalize identifiers.
    pub enable_ident_normalization: bool,
    /// Whether to support varchar with length.
    pub support_varchar_with_length: bool,
    /// Whether to normalize options value.
    pub enable_options_value_normalization: bool,
    /// Whether to collect spans
    pub collect_spans: bool,
    /// Whether string types (VARCHAR, CHAR, Text, and String) are mapped to `Utf8View` during SQL planning.
    pub map_string_types_to_utf8view: bool,
    /// Default null ordering for sorting expressions.
    pub default_null_ordering: NullOrdering,
}

impl ParserOptions {
    /// Creates a new `ParserOptions` instance with default values.
    ///
    /// # Examples
    ///
    /// ```
    /// use datafusion_sql::planner::ParserOptions;
    /// let opts = ParserOptions::new();
    /// assert_eq!(opts.parse_float_as_decimal, false);
    /// assert_eq!(opts.enable_ident_normalization, true);
    /// ```
    pub fn new() -> Self {
        Self {
            parse_float_as_decimal: false,
            enable_ident_normalization: true,
            support_varchar_with_length: true,
            map_string_types_to_utf8view: true,
            enable_options_value_normalization: false,
            collect_spans: false,
            // By default, `nulls_max` is used to follow Postgres's behavior.
            // postgres rule: https://www.postgresql.org/docs/current/queries-order.html
            default_null_ordering: NullOrdering::NullsMax,
        }
    }

    /// Sets the `parse_float_as_decimal` option.
    ///
    /// # Examples
    ///
    /// ```
    /// use datafusion_sql::planner::ParserOptions;
    /// let opts = ParserOptions::new().with_parse_float_as_decimal(true);
    /// assert_eq!(opts.parse_float_as_decimal, true);
    /// ```
    pub fn with_parse_float_as_decimal(mut self, value: bool) -> Self {
        self.parse_float_as_decimal = value;
        self
    }

    /// Sets the `enable_ident_normalization` option.
    ///
    /// # Examples
    ///
    /// ```
    /// use datafusion_sql::planner::ParserOptions;
    /// let opts = ParserOptions::new().with_enable_ident_normalization(false);
    /// assert_eq!(opts.enable_ident_normalization, false);
    /// ```
    pub fn with_enable_ident_normalization(mut self, value: bool) -> Self {
        self.enable_ident_normalization = value;
        self
    }

    /// Sets the `support_varchar_with_length` option.
    pub fn with_support_varchar_with_length(mut self, value: bool) -> Self {
        self.support_varchar_with_length = value;
        self
    }

    /// Sets the `map_string_types_to_utf8view` option.
    pub fn with_map_string_types_to_utf8view(mut self, value: bool) -> Self {
        self.map_string_types_to_utf8view = value;
        self
    }

    /// Sets the `enable_options_value_normalization` option.
    pub fn with_enable_options_value_normalization(mut self, value: bool) -> Self {
        self.enable_options_value_normalization = value;
        self
    }

    /// Sets the `collect_spans` option.
    pub fn with_collect_spans(mut self, value: bool) -> Self {
        self.collect_spans = value;
        self
    }

    /// Sets the `default_null_ordering` option.
    pub fn with_default_null_ordering(mut self, value: NullOrdering) -> Self {
        self.default_null_ordering = value;
        self
    }
}

impl Default for ParserOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl From<&SqlParserOptions> for ParserOptions {
    fn from(options: &SqlParserOptions) -> Self {
        Self {
            parse_float_as_decimal: options.parse_float_as_decimal,
            enable_ident_normalization: options.enable_ident_normalization,
            support_varchar_with_length: options.support_varchar_with_length,
            map_string_types_to_utf8view: options.map_string_types_to_utf8view,
            enable_options_value_normalization: options
                .enable_options_value_normalization,
            collect_spans: options.collect_spans,
            default_null_ordering: options.default_null_ordering.as_str().into(),
        }
    }
}

/// Represents the null ordering for sorting expressions.
#[derive(Debug, Clone, Copy)]
pub enum NullOrdering {
    /// Nulls appear last in ascending order.
    NullsMax,
    /// Nulls appear first in descending order.
    NullsMin,
    /// Nulls appear first.
    NullsFirst,
    /// Nulls appear last.
    NullsLast,
}

impl NullOrdering {
    /// Evaluates the null ordering based on the given ascending flag.
    ///
    /// # Returns
    /// * `true` if nulls should appear first.
    /// * `false` if nulls should appear last.
    pub fn nulls_first(&self, asc: bool) -> bool {
        match self {
            Self::NullsMax => !asc,
            Self::NullsMin => asc,
            Self::NullsFirst => true,
            Self::NullsLast => false,
        }
    }
}

impl FromStr for NullOrdering {
    type Err = DataFusionError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "nulls_max" => Ok(Self::NullsMax),
            "nulls_min" => Ok(Self::NullsMin),
            "nulls_first" => Ok(Self::NullsFirst),
            "nulls_last" => Ok(Self::NullsLast),
            _ => plan_err!(
                "Unknown null ordering: Expected one of 'nulls_first', 'nulls_last', 'nulls_min' or 'nulls_max'. Got {s}"
            ),
        }
    }
}

impl From<&str> for NullOrdering {
    fn from(s: &str) -> Self {
        Self::from_str(s).unwrap_or(Self::NullsMax)
    }
}

/// Ident Normalizer
#[derive(Debug)]
pub struct IdentNormalizer {
    normalize: bool,
}

impl Default for IdentNormalizer {
    fn default() -> Self {
        Self { normalize: true }
    }
}

impl IdentNormalizer {
    pub fn new(normalize: bool) -> Self {
        Self { normalize }
    }

    pub fn normalize(&self, ident: Ident) -> String {
        if self.normalize {
            crate::utils::normalize_ident(ident)
        } else {
            ident.value
        }
    }
}

/// What the `DEFAULT` keyword resolves to in one slot of an INSERT's values
/// list.
#[derive(Debug, Clone)]
pub enum ValuesDefault {
    /// The written column's declared default, or NULL when it has none.
    Column(Option<Expr>),
    /// The slot writes below a column — an array element, a field of a
    /// composite — which has no default of its own. Carries the message for
    /// the part that was written.
    Refused(&'static str),
}

/// INSERT-owned default semantics for a VALUES relation.
#[derive(Debug, Clone)]
pub struct ValuesDefaults {
    /// Default expression for each declared target slot.
    pub slots: Vec<ValuesDefault>,
    /// The column each value of a row is assigned to, under the column's own
    /// name. The relation the list produces names its columns by position, so
    /// its schema cannot name the column an assignment is refused for.
    pub targets: Fields,
}

/// How an INSERT's values list assembles the target table's rows when a
/// target is written below a column (`f2[1]`, `f3.if1`): each row of the list
/// is turned into one row of the table, so a slot value is typed by the part
/// it writes while it is still the written expression.
#[derive(Debug, Clone)]
pub struct ValuesAssembly {
    /// The target table's fields, one output column each.
    pub fields: Fields,
    /// Per target field, the slots writing it with the path below the column
    /// each one writes; an empty path writes the whole column.
    pub sources: Vec<Vec<(usize, Vec<AccessExpr>)>>,
    /// Per target field, its declared default for when no slot writes it.
    pub defaults: Vec<Option<Expr>>,
}

/// Struct to store the states used by the Planner. The Planner will leverage the states
/// to resolve CTEs, Views, subqueries and PREPARE statements. The states include
/// Common Table Expression (CTE) provided with WITH clause and
/// Parameter Data Types provided with PREPARE statement and the query schema of the
/// outer query plan.
///
/// # Cloning
///
/// The CTE and whole-row source bindings are cloned with the query scope.
/// This helps resolve scoping issues of CTEs.
/// By using cloning, a subquery can inherit CTEs from the outer query
/// and can also define its own private CTEs without affecting the outer query.
#[derive(Debug, Clone)]
pub struct PlannerContext {
    /// Data types for numbered parameters ($1, $2, etc), if supplied
    /// in `PREPARE` statement
    prepare_param_data_types: Arc<Vec<FieldRef>>,
    /// Whether `prepare_param_data_types` is the statement's complete
    /// parameter list rather than the types some parameters were given.
    parameter_list_fixed: bool,
    forbidden_subquery_position: Option<&'static str>,
    /// The WITH items in scope.
    ctes: WithItems,
    /// The range variables an outer join can null-extend that a query reads
    /// as a whole row; each carries a hidden row-presence column.
    null_extended_whole_rows: HashSet<String>,
    /// What the FROM clauses planned so far record of their range variables.
    range_variables: Arc<RangeVariables>,
    /// The function relations that return a scalar, by the SELECT whose
    /// FROM clause wrote them.
    scalar_function_relations: ScalarFunctionRelations,
    /// The USING and NATURAL joins of the FROM clause being planned.
    using_joins: UsingJoins,
    /// Stack of outer query schemas for resolving columns in nested subqueries.
    /// The last element is the immediate outer query's schema.
    /// Earlier elements are schemas from further ancestor queries.
    /// This enables multi-level correlation where a deeply nested subquery
    /// can reference columns from any ancestor query.
    outer_query_schema_stack: Vec<DFSchemaRef>,
    /// What is recorded of the range variables of each schema of
    /// `outer_query_schema_stack`, at its place. A nearer query can have a
    /// range variable of the same name, of which it records something else.
    outer_range_variables: Vec<Arc<RangeVariables>>,
    /// The levels of `outer_query_schema_stack` a query was found to read a
    /// column of under a name that a query nearer to it has too
    /// ([`hidden_column`]).
    hidden_reads: RefCell<BTreeSet<usize>>,
    /// The joined schemas of all FROM clauses planned so far. When planning LATERAL
    /// FROM clauses, this should become a suffix of the `outer_query_schema`.
    outer_from_schema: Option<DFSchemaRef>,
    /// The query schema defined by the table
    create_table_schema: Option<DFSchemaRef>,
    /// Default expressions for VALUES planning (e.g. INSERT ... VALUES DEFAULT)
    values_defaults: Option<ValuesDefaults>,
    /// Row assembly for VALUES planning under indirect INSERT targets.
    values_assembly: Option<ValuesAssembly>,
    /// Counter for generating unique IDs for anonymous placeholders (?)
    /// Each ? is converted to $1, $2, etc.
    next_anonymous_placeholder: Cell<usize>,
    /// The columns of the relation it names that a statement planned as its
    /// rules' rows reads.
    fired_target_reads: Vec<String>,
    /// Aggregates a subquery handed to an enclosing query, keyed by that
    /// query's depth (its `outer_query_schema_stack` length while it plans
    /// its own expressions). The enclosing query evaluates them alongside
    /// its own aggregates; the subquery reads each as an outer reference.
    outer_level_aggregates: Vec<(usize, Expr)>,
    /// Whether a row compared with a sub-select is planned as the call that
    /// stands for it until its query level is complete
    /// ([`crate::row_sublink`]), rather than as its subquery.
    keeps_row_sublinks: bool,
    /// Whether such a call was planned since the statement began.
    kept_row_sublink: bool,
    /// Whether the planner is inside a GRAPH_TABLE's MATCH or COLUMNS
    /// clause, where the graph functions (`MATCHNUM`, `ELEMENT_NUMBER`) are
    /// in scope.
    in_graph_table: bool,
    /// Whether the planner is inside a MATCH_RECOGNIZE clause's DEFINE or
    /// MEASURES, where the row pattern operations (`PREV`, `NEXT`, `FIRST`,
    /// `LAST`, `CLASSIFIER`, `MATCH_NUMBER`) are in scope.
    in_row_pattern: bool,
    /// The MODEL clause whose rules are being planned, where cell
    /// references, `CV`, `PRESENTV`, `PRESENTNNV`, `PREVIOUS` and
    /// `ITERATION_NUMBER` are in scope.
    model_scope: Option<ModelScope>,
    /// The range variables of the FROM items of the MODEL query block whose
    /// select list and ORDER BY are being planned at this level, which those
    /// clauses cannot name: they read the model's columns only. Empty at a
    /// level without a MODEL clause, including every query nested in one.
    model_block_relations: Arc<[TableReference]>,
    /// The windows the WINDOW clause of the query level being planned
    /// defines, in order. Empty at a level without a WINDOW clause,
    /// including every query nested in one that has one.
    window_clause: Arc<[WindowClauseEntry]>,
    /// The select list, each item standing for its own output column, whose
    /// positions the elements of the GROUP BY being planned name. Empty
    /// outside a GROUP BY.
    grouping_outputs: Arc<[Expr]>,
    /// Whether the query about to be planned at this level resolves the
    /// untyped values of its select list, as PostgreSQL's
    /// `resolveTargetListUnknowns` does. Every query does except an input of
    /// a set operation, the source of INSERT ... SELECT, and a list an engine
    /// plans for a consumer of its own
    /// ([`Self::leaving_unknowns_to_consumer`]), whose untyped values take
    /// the type their consumer gives them.
    resolve_unknowns: bool,
    /// The columns the WHERE conjunct being planned marks with Oracle's
    /// outer-join operator `(+)`, in the order they are planned. `None`
    /// wherever the operator is not allowed.
    outer_join_marks: Option<Vec<Expr>>,
    /// The WITH list the statement being planned carries itself: the one
    /// list whose items may be data-modifying statements.
    statement_with: Option<crate::cte::StatementWith>,
    /// The hierarchy of the query level being planned, when the level has
    /// START WITH / CONNECT BY: what its hierarchical operators and
    /// pseudocolumns plan as in the clause being planned.
    pub(crate) hierarchy: Option<Box<crate::select::connect_by::HierarchyScope>>,
}

/// What is recorded of the range variables in scope beside the columns each
/// has. A query is planned over a copy of what the query around it recorded,
/// in which its own range variables take the place of those of their names.
#[derive(Debug, Clone, Default)]
pub(crate) struct RangeVariables {
    /// What gives each range variable its row type. None marks an explicitly
    /// anonymous source that shadows an outer name.
    whole_row_sources: HashMap<TableReference, Option<WholeRowSource>>,
    /// The range variables of base relations that their FROM item names by
    /// an alias, which hides the relation's own name.
    aliased_relations: HashSet<TableReference>,
    /// For each range variable whose FROM item (a derived table or a common
    /// table expression) gives several columns one name, those names: a
    /// reference to one is ambiguous (42702).
    ambiguous_columns: HashMap<TableReference, Vec<String>>,
    /// For each column a USING or NATURAL join merged, the columns of that
    /// name of the joined items, which the merged one stands for wherever a
    /// name is written without a relation.
    merged_copies: HashMap<Column, HashSet<Column>>,
    /// The names of the columns without a relation that a FROM item gives
    /// which has no name itself, a derived table without an alias.
    unnamed_columns: HashSet<String>,
}

impl RangeVariables {
    pub(super) fn whole_row_source(
        &self,
        relation: &TableReference,
    ) -> Option<&WholeRowSource> {
        self.whole_row_sources
            .get(relation)
            .and_then(Option::as_ref)
    }

    /// Whether `relation`, a range variable of the query these are of, is a
    /// relation's own name rather than an alias, a CTE's name or a derived
    /// table's: only such a range variable answers to a schema-qualified
    /// reference (`schema.table.column`), as in PostgreSQL. A range variable
    /// nothing is recorded about is taken as a relation's name.
    pub(crate) fn names_relation_by_its_name(&self, relation: &TableReference) -> bool {
        !self.aliased_relations.contains(relation)
            && match self.whole_row_sources.get(relation) {
                None => true,
                Some(Some(
                    WholeRowSource::Relation(named) | WholeRowSource::RowOf(named),
                )) => named.table() == relation.table(),
                Some(_) => false,
            }
    }

    /// Whether the FROM clause wrote `relation` as an alias of a base relation.
    pub(crate) fn is_relation_alias(&self, relation: &TableReference) -> bool {
        self.aliased_relations.contains(relation)
    }

    /// Whether `name` is one of the column names the FROM item whose range
    /// variable is `relation` gives more than one column.
    pub(crate) fn names_ambiguous_column(
        &self,
        relation: &TableReference,
        name: &str,
    ) -> bool {
        self.ambiguous_columns
            .get(relation)
            .is_some_and(|names| names.iter().any(|ambiguous| ambiguous == name))
    }
}

/// The rows of one query, in which a name is looked up.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NameScope<'a> {
    pub(crate) schema: &'a DFSchema,
    pub(crate) range_variables: &'a RangeVariables,
    /// The place of an enclosing query among those around the one being
    /// planned, the outermost first; `None` for the one being planned.
    pub(crate) level: Option<usize>,
}

/// A column of a schema and the relation it is of.
pub(crate) type ScopeColumn<'a> = (Option<&'a TableReference>, &'a FieldRef);

impl<'a> NameScope<'a> {
    /// The copies among `columns`' rows of the columns joins merged that are
    /// among `columns`.
    fn copies_merged_into(
        &self,
        columns: impl IntoIterator<Item = ScopeColumn<'a>>,
    ) -> HashSet<&'a Column> {
        let range_variables = self.range_variables;
        columns
            .into_iter()
            .filter(|(relation, _)| relation.is_some_and(TableReference::is_join))
            .filter_map(|column| range_variables.merged_copies.get(&Column::from(column)))
            .flatten()
            .collect()
    }

    /// The columns of these rows that neither `*` lists nor a name written
    /// without a relation means: the copies a merged column stands for.
    pub(crate) fn hidden_columns(&self) -> HashSet<&'a Column> {
        self.copies_merged_into(self.schema.iter())
    }

    /// The column of these rows the name `name`, written without a relation,
    /// means: the one column it is of, that of a join standing for its copies.
    /// `None` when there is none.
    ///
    /// Rows of no FROM clause, as those a row pattern's variables or a MODEL
    /// clause's rules read, can give a column without a relation the name of
    /// others; the name then means that one. The text of a definition release
    /// 0.9.8 stored (`reads_stored_text`) names a column a join merged, or one
    /// without a relation, by its name alone whatever else has the name.
    ///
    /// # Errors
    /// The columns the name is of, when they are several.
    pub(crate) fn column_named(
        &self,
        name: &str,
        reads_stored_text: impl FnOnce() -> bool,
    ) -> Result<Option<ScopeColumn<'a>>, Vec<Column>> {
        let mut columns = self.schema.qualified_fields_with_unqualified_name(name);
        if columns.len() > 1 {
            let hidden = self.copies_merged_into(columns.iter().copied());
            columns.retain(|column| !hidden.contains(&Column::from(*column)));
        }
        if columns.len() <= 1 {
            return Ok(columns.pop());
        }
        // The one column without a relation, or of a relation `beside` admits.
        let only = |beside: fn(&TableReference) -> bool| {
            let mut preferred = columns
                .iter()
                .filter(|(relation, _)| relation.is_none_or(beside));
            preferred.next().filter(|_| preferred.next().is_none())
        };
        let meant = if !self.range_variables.unnamed_columns.contains(name) {
            only(|_| false)
        } else {
            None
        };
        let meant = if meant.is_none() && reads_stored_text() {
            only(TableReference::is_join)
        } else {
            meant
        };
        match meant {
            Some(column) => Ok(Some(*column)),
            None => Err(columns.into_iter().map(Column::from).collect()),
        }
    }
}

/// One window a query level's WINDOW clause defines.
#[derive(Debug, Clone)]
pub(crate) struct WindowClauseEntry {
    /// The window's name, normalized.
    pub(crate) name: String,
    /// The specification as the clause wrote it: `w2 AS (w ORDER BY x)`
    /// writes the window name `w` and the ORDER BY. `None` for `w2 AS w`,
    /// which names another window instead of writing a specification.
    pub(crate) written: Option<WindowSpec>,
    /// The window itself, with what it copies from the window it names
    /// filled in.
    pub(crate) window: WindowSpec,
}

/// The function relations that return a scalar, each by its range variable
/// and the name of its one column. PostgreSQL reads such a relation whole as
/// that column's value rather than as a record. A relation belongs to the
/// SELECT whose FROM clause wrote it, so a derived table of the same name in
/// another query level is not mistaken for it.
#[derive(Debug, Clone, Default)]
pub(super) struct ScalarFunctionRelations {
    /// Written by the FROM clause of the SELECT being planned.
    written: HashSet<(TableReference, String)>,
    /// Written by the FROM clauses of the enclosing SELECTs.
    enclosing: HashSet<(TableReference, String)>,
}

/// The USING and NATURAL joins a FROM clause wrote so far, each of which
/// names the columns it merges by its number and how deep in the statement
/// its query is ([`TableReference::join`]): no two joins whose columns one
/// query reads have one name, and a query written twice names them alike.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct UsingJoins {
    /// The number of SELECTs around the FROM clause.
    level: usize,
    /// The number of joins it wrote.
    written: usize,
}

/// What the enclosing SELECT's FROM clause recorded
/// ([`PlannerContext::enter_select_scope`]).
#[derive(Debug)]
pub(super) struct SelectScope {
    scalar_function_relations: ScalarFunctionRelations,
    using_joins: UsingJoins,
    unnamed_columns: HashSet<String>,
}

impl Default for PlannerContext {
    fn default() -> Self {
        Self::new()
    }
}

/// The columns a reference may name when it reads `nearer` first and then
/// `farther`: every column of `nearer`, and each column of `farther` that
/// `nearer` does not hide. A relation of `nearer` hides every column of a
/// relation of the same name in `farther`, and a column without a relation is
/// hidden by any column of its name, so a column of both is one column, read
/// as `nearer` has it.
pub(crate) fn columns_in_reach(
    nearer: &DFSchema,
    farther: &DFSchema,
) -> Result<DFSchema> {
    let reached = farther
        .iter()
        .filter(|(qualifier, field)| match qualifier {
            Some(relation) => !nearer.iter().any(|(known, _)| known == Some(*relation)),
            None => !nearer.iter().any(|(_, known)| known.name() == field.name()),
        })
        .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
        .collect::<Vec<_>>();
    let reached = DFSchema::new_with_metadata(reached, farther.metadata().clone())?;
    let mut columns = nearer.clone();
    columns.merge(&reached);
    Ok(columns)
}

impl PlannerContext {
    /// Create an empty PlannerContext
    pub fn new() -> Self {
        Self {
            prepare_param_data_types: Arc::new(vec![]),
            parameter_list_fixed: false,
            forbidden_subquery_position: None,
            ctes: WithItems::default(),
            null_extended_whole_rows: HashSet::new(),
            range_variables: Arc::default(),
            scalar_function_relations: ScalarFunctionRelations::default(),
            using_joins: UsingJoins::default(),
            outer_query_schema_stack: Vec::new(),
            outer_range_variables: Vec::new(),
            hidden_reads: RefCell::default(),
            outer_from_schema: None,
            create_table_schema: None,
            values_defaults: None,
            values_assembly: None,
            next_anonymous_placeholder: Cell::new(1),
            fired_target_reads: Vec::new(),
            outer_level_aggregates: Vec::new(),
            keeps_row_sublinks: false,
            kept_row_sublink: false,
            in_graph_table: false,
            in_row_pattern: false,
            model_scope: None,
            model_block_relations: Arc::from([]),
            window_clause: Arc::from([]),
            grouping_outputs: Arc::from([]),
            resolve_unknowns: true,
            outer_join_marks: None,
            statement_with: None,
            hierarchy: None,
        }
    }

    /// Plan a statement carrying the WITH list `with` itself (or none),
    /// returning what the enclosing statement carried.
    pub(crate) fn replace_statement_with(
        &mut self,
        with: Option<crate::cte::StatementWith>,
    ) -> Option<crate::cte::StatementWith> {
        std::mem::replace(&mut self.statement_with, with)
    }

    /// Record that a statement planned as its rules' rows reads `columns` of
    /// the relation it names.
    pub(crate) fn set_fired_target_reads(&mut self, columns: Vec<String>) {
        self.fired_target_reads = columns;
    }

    pub(crate) fn take_fired_target_reads(&mut self) -> Vec<String> {
        std::mem::take(&mut self.fired_target_reads)
    }

    /// The WITH list the statement being planned carries itself.
    pub(crate) fn statement_with(&self) -> Option<crate::cte::StatementWith> {
        self.statement_with
    }

    /// Start (`Some`) or stop (`None`) collecting the columns `(+)` marks,
    /// returning what was collected before.
    pub(crate) fn replace_outer_join_marks(
        &mut self,
        marks: Option<Vec<Expr>>,
    ) -> Option<Vec<Expr>> {
        std::mem::replace(&mut self.outer_join_marks, marks)
    }

    /// Where the columns `(+)` marks are collected; `None` where the
    /// operator is not allowed.
    pub(crate) fn outer_join_marks_mut(&mut self) -> Option<&mut Vec<Expr>> {
        self.outer_join_marks.as_mut()
    }

    /// Whether the query about to be planned resolves the untyped values of
    /// its select list. Taking the answer leaves every query planned inside
    /// that one resolving its own.
    pub(crate) fn take_resolve_unknowns(&mut self) -> bool {
        std::mem::replace(&mut self.resolve_unknowns, true)
    }

    /// Say whether the next query planned at this level resolves the untyped
    /// values of its select list.
    pub(crate) fn set_resolve_unknowns(&mut self, resolve_unknowns: bool) {
        self.resolve_unknowns = resolve_unknowns;
    }

    /// The windows the WINDOW clause of the query level being planned
    /// defines.
    pub(crate) fn window_clause(&self) -> &[WindowClauseEntry] {
        &self.window_clause
    }

    /// Enter a query level whose WINDOW clause defines `windows`, returning
    /// the enclosing level's.
    pub(crate) fn set_window_clause(
        &mut self,
        windows: Arc<[WindowClauseEntry]>,
    ) -> Arc<[WindowClauseEntry]> {
        std::mem::replace(&mut self.window_clause, windows)
    }

    /// The output columns the GROUP BY being planned names by position.
    pub(crate) fn grouping_outputs(&self) -> &[Expr] {
        &self.grouping_outputs
    }

    /// Enter a GROUP BY whose positions name `outputs`, returning the
    /// enclosing one's.
    pub(crate) fn set_grouping_outputs(&mut self, outputs: Arc<[Expr]>) -> Arc<[Expr]> {
        std::mem::replace(&mut self.grouping_outputs, outputs)
    }

    /// Whether the graph functions of a GRAPH_TABLE are in scope.
    pub fn in_graph_table(&self) -> bool {
        self.in_graph_table
    }

    /// Enter or leave a GRAPH_TABLE's MATCH and COLUMNS clauses, returning
    /// the previous scope.
    pub fn set_in_graph_table(&mut self, in_graph_table: bool) -> bool {
        std::mem::replace(&mut self.in_graph_table, in_graph_table)
    }

    /// Whether the row pattern operations of a MATCH_RECOGNIZE clause are in
    /// scope.
    pub fn in_row_pattern(&self) -> bool {
        self.in_row_pattern
    }

    /// Enter or leave a MATCH_RECOGNIZE clause's DEFINE and MEASURES,
    /// returning the previous scope.
    pub fn set_in_row_pattern(&mut self, in_row_pattern: bool) -> bool {
        std::mem::replace(&mut self.in_row_pattern, in_row_pattern)
    }

    /// The MODEL clause whose rules are being planned.
    pub(crate) fn model_scope(&self) -> Option<&ModelScope> {
        self.model_scope.as_ref()
    }

    /// Enter (`Some`) or leave (`None`) a MODEL clause's rules, returning
    /// the enclosing scope.
    pub(crate) fn replace_model_scope(
        &mut self,
        scope: Option<ModelScope>,
    ) -> Option<ModelScope> {
        std::mem::replace(&mut self.model_scope, scope)
    }

    /// The range variables of the FROM items of the MODEL query block whose
    /// select list and ORDER BY are being planned at this level.
    pub(crate) fn model_block_relations(&self) -> &[TableReference] {
        &self.model_block_relations
    }

    /// Plan the select list and ORDER BY of a MODEL query block whose FROM
    /// items are `relations` (empty: a level without one), returning the
    /// previous ones.
    pub(crate) fn set_model_block_relations(
        &mut self,
        relations: Arc<[TableReference]>,
    ) -> Arc<[TableReference]> {
        std::mem::replace(&mut self.model_block_relations, relations)
    }

    /// Hand an aggregate whose arguments belong to the query at `level` to
    /// that query.
    pub fn push_outer_level_aggregate(&mut self, level: usize, aggregate: Expr) {
        self.outer_level_aggregates.push((level, aggregate));
    }

    /// Take over the aggregates `nested`, the context a query inside this
    /// one was planned with, holds for the queries around that query. The
    /// nested context began as a copy of this one, so its list is this
    /// one's with the nested query's own additions. An argument of such an
    /// aggregate can hold the call a row sublink is kept as.
    pub(crate) fn adopt_outer_level_aggregates(&mut self, nested: &mut PlannerContext) {
        self.outer_level_aggregates = std::mem::take(&mut nested.outer_level_aggregates);
        self.hidden_reads.swap(&nested.hidden_reads);
        self.kept_row_sublink |= nested.kept_row_sublink;
    }

    /// Say whether a row compared with a sub-select is kept as a call
    /// ([`crate::row_sublink`]) in the expressions planned next, returning
    /// what held before. What plans them puts its subquery in the place of
    /// each call once the rows the expressions read are settled.
    pub(crate) fn set_keeps_row_sublinks(&mut self, keeps: bool) -> bool {
        std::mem::replace(&mut self.keeps_row_sublinks, keeps)
    }

    /// Whether the row sublink being planned is kept as a call.
    pub(crate) fn keep_row_sublink(&mut self) -> bool {
        self.kept_row_sublink |= self.keeps_row_sublinks;
        self.keeps_row_sublinks
    }

    /// Whether an expression planned so far can hold the call of a row
    /// sublink.
    pub(crate) fn kept_row_sublink(&self) -> bool {
        self.kept_row_sublink
    }

    /// The aggregates handed to the query at `level`, in order of appearance.
    pub fn take_outer_level_aggregates(&mut self, level: usize) -> Vec<Expr> {
        let (taken, kept): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.outer_level_aggregates)
                .into_iter()
                .partition(|(target, _)| *target == level);
        self.outer_level_aggregates = kept;
        taken.into_iter().map(|(_, aggregate)| aggregate).collect()
    }

    /// Say that `range_variable` qualifies the columns of one row of
    /// `relation`, which no FROM clause gives
    /// ([`WholeRowSource::RowOf`]): the row, read as a value, is of the
    /// relation's row type.
    pub fn with_row_of(
        mut self,
        range_variable: TableReference,
        relation: TableReference,
    ) -> Self {
        self.set_whole_row_source(
            range_variable,
            Some(WholeRowSource::RowOf(relation)),
        );
        self
    }

    pub(super) fn set_whole_row_source(
        &mut self,
        relation: TableReference,
        source: Option<WholeRowSource>,
    ) {
        Arc::make_mut(&mut self.range_variables)
            .whole_row_sources
            .insert(relation, source);
    }

    /// Record `range_variable`, the name by which a FROM item or the target of
    /// a write goes, as that of the base relation `relation`, `aliased` where
    /// the statement gives it as an alias.
    pub(super) fn set_base_relation(
        &mut self,
        range_variable: TableReference,
        relation: TableReference,
        aliased: bool,
    ) {
        self.set_relation_alias(range_variable.clone(), aliased);
        self.set_whole_row_source(
            range_variable,
            Some(WholeRowSource::Relation(relation)),
        );
    }

    /// Record that the FROM clause being planned wrote `relation`, a
    /// function relation that returns a scalar as its one column `column`.
    pub(super) fn set_scalar_function_relation(
        &mut self,
        relation: TableReference,
        column: String,
    ) {
        self.scalar_function_relations
            .written
            .insert((relation, column));
    }

    /// Whether `relation`, whose one column is `column`, is a function
    /// relation that returns a scalar: one this SELECT's FROM clause wrote,
    /// or with `outer`, where the relation was found in an outer schema, one
    /// any FROM clause in scope wrote. The items of a FROM clause reach the
    /// items before them as outer relations.
    pub(super) fn is_scalar_function_relation(
        &self,
        relation: &TableReference,
        column: &str,
        outer: bool,
    ) -> bool {
        let names = |relations: &HashSet<(TableReference, String)>| {
            relations
                .iter()
                .any(|(scalar, name)| scalar == relation && name == column)
        };
        names(&self.scalar_function_relations.written)
            || (outer && names(&self.scalar_function_relations.enclosing))
    }

    /// Enter a SELECT: its FROM clause has written no relation yet, and the
    /// function relations in scope so far belong to enclosing queries.
    /// Returns the scope to restore with [`Self::leave_select_scope`].
    pub(super) fn enter_select_scope(&mut self) -> SelectScope {
        let enclosing = SelectScope {
            scalar_function_relations: self.scalar_function_relations.clone(),
            using_joins: self.using_joins,
            unnamed_columns: self.replace_unnamed_columns(HashSet::new()),
        };
        let written = std::mem::take(&mut self.scalar_function_relations.written);
        self.scalar_function_relations.enclosing.extend(written);
        self.using_joins = UsingJoins {
            level: enclosing.using_joins.level + 1,
            written: 0,
        };
        enclosing
    }

    /// Leave the SELECT entered with [`Self::enter_select_scope`].
    pub(super) fn leave_select_scope(&mut self, enclosing: SelectScope) {
        self.scalar_function_relations = enclosing.scalar_function_relations;
        self.using_joins = enclosing.using_joins;
        self.replace_unnamed_columns(enclosing.unnamed_columns);
    }

    fn replace_unnamed_columns(&mut self, columns: HashSet<String>) -> HashSet<String> {
        if self.range_variables.unnamed_columns.is_empty() && columns.is_empty() {
            return columns;
        }
        let range_variables = Arc::make_mut(&mut self.range_variables);
        std::mem::replace(&mut range_variables.unnamed_columns, columns)
    }

    /// The relation of the columns the next USING or NATURAL join of the FROM
    /// clause being planned merges.
    pub(super) fn next_using_join(&mut self) -> TableReference {
        let UsingJoins { level, written } = &mut self.using_joins;
        let join = TableReference::join(*level, *written);
        *written += 1;
        join
    }

    /// Record that `merged`, a column a join of the FROM clause being planned
    /// merged, stands for `copies`.
    pub(super) fn set_merged_copies(&mut self, merged: Column, copies: HashSet<Column>) {
        Arc::make_mut(&mut self.range_variables)
            .merged_copies
            .insert(merged, copies);
    }

    /// Record that a FROM item without a name gives the column `name`, which
    /// has no relation.
    pub(super) fn set_unnamed_column(&mut self, name: String) {
        Arc::make_mut(&mut self.range_variables)
            .unnamed_columns
            .insert(name);
    }

    /// Record range variables that an outer join can null-extend and that a
    /// query reads as a whole row. A relation of one of these names carries
    /// a hidden row-presence column wherever it is planned from here on; the
    /// column changes no result where nothing reads it.
    pub(super) fn read_null_extended_whole_rows(
        &mut self,
        relations: impl IntoIterator<Item = String>,
    ) {
        self.null_extended_whole_rows.extend(relations);
    }

    /// Whether a relation named `relation` carries a row-presence column.
    pub(super) fn reads_null_extended_whole_row(&self, relation: &str) -> bool {
        self.null_extended_whole_rows.contains(relation)
    }

    /// What the query being planned records of its range variables.
    pub(crate) fn range_variables(&self) -> &RangeVariables {
        &self.range_variables
    }

    /// The queries a name is looked up in: the one being planned, whose rows
    /// are of `schema`, then those around it, the nearest first.
    pub(crate) fn name_scopes<'a>(
        &'a self,
        schema: &'a DFSchema,
    ) -> impl Iterator<Item = NameScope<'a>> {
        let own = NameScope {
            schema,
            range_variables: &self.range_variables,
            level: None,
        };
        std::iter::once(own).chain(self.enclosing_name_scopes())
    }

    /// The queries around the one being planned, the nearest first.
    pub(crate) fn enclosing_name_scopes(&self) -> impl Iterator<Item = NameScope<'_>> {
        self.outer_query_schema_stack
            .iter()
            .zip(&self.outer_range_variables)
            .enumerate()
            .rev()
            .map(|(level, (schema, range_variables))| NameScope {
                schema,
                range_variables,
                level: Some(level),
            })
    }

    /// The column `field` of the FROM item `qualifier` of `scope`, as the
    /// query being planned reads it: a column of its own rows, or an outer
    /// reference. An outer reference is to the nearest enclosing query that
    /// has the column so named, so one a nearer query has too is told apart
    /// ([`hidden_column`]) until [`Self::read_hidden_columns`].
    pub(crate) fn column_of_scope(
        &self,
        scope: &NameScope<'_>,
        qualifier: Option<&TableReference>,
        field: &FieldRef,
    ) -> Expr {
        let column = Column::from((qualifier, field));
        let Some(level) = scope.level else {
            return Expr::Column(column);
        };
        let hidden = self
            .outer_query_schema_stack
            .iter()
            .skip(level + 1)
            .any(|nearer| nearer.has_column(&column));
        let column = if hidden {
            self.hidden_reads.borrow_mut().insert(level);
            hidden_column(level, &column)
        } else {
            column
        };
        Expr::OuterReferenceColumn(Arc::clone(field), column)
    }

    /// `plan`, the complete query that the nearest query around it reads, with
    /// the columns of that query which [`Self::column_of_scope`] told apart
    /// under their own names.
    pub(crate) fn read_hidden_columns(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        match self.outer_query_schema_stack.len().checked_sub(1) {
            Some(level) if self.hidden_reads.borrow_mut().remove(&level) => {
                read_hidden_columns(plan, level)
            }
            _ => Ok(plan),
        }
    }

    /// Record whether the FROM item whose range variable is `relation`, a
    /// base relation, names it by an alias the FROM clause wrote.
    pub(super) fn set_relation_alias(&mut self, relation: TableReference, aliased: bool) {
        let range_variables = Arc::make_mut(&mut self.range_variables);
        if aliased {
            range_variables.aliased_relations.insert(relation);
        } else {
            range_variables.aliased_relations.remove(&relation);
        }
    }

    /// Record the column names the FROM item whose range variable is
    /// `relation` gives more than one column, none for most items. It
    /// replaces what an enclosing query recorded for a relation of that
    /// name, which the item hides.
    pub(super) fn set_ambiguous_columns(
        &mut self,
        relation: TableReference,
        names: Vec<String>,
    ) {
        let range_variables = Arc::make_mut(&mut self.range_variables);
        if names.is_empty() {
            range_variables.ambiguous_columns.remove(&relation);
        } else {
            range_variables.ambiguous_columns.insert(relation, names);
        }
    }

    /// Update the PlannerContext with provided prepare_param_data_types
    pub fn with_prepare_param_data_types(
        mut self,
        prepare_param_data_types: Vec<FieldRef>,
    ) -> Self {
        self.prepare_param_data_types = prepare_param_data_types.into();
        self
    }

    /// Declare the statement's complete parameter list, as PostgreSQL's fixed
    /// parameters do. `$n` names the n-th field, a field of type `Null` is a
    /// parameter whose type the context it appears in settles, and a
    /// placeholder numbered beyond the list fails as "there is no parameter".
    /// Nothing in planning replaces or extends the list.
    pub fn with_fixed_parameter_list(mut self, parameters: Vec<FieldRef>) -> Self {
        self.prepare_param_data_types = parameters.into();
        self.parameter_list_fixed = true;
        self
    }

    /// Leave the untyped values of the select list planned next as they are
    /// written, for the consumer of its values to give them a type: a value
    /// assigned to a column or a variable is read by that target's input.
    pub fn leaving_unknowns_to_consumer(mut self) -> Self {
        self.resolve_unknowns = false;
        self
    }

    /// A context for text that takes no parameters, such as an object
    /// definition: any placeholder in it names no parameter.
    pub fn without_parameters() -> Self {
        Self::new().with_fixed_parameter_list(Vec::new())
    }

    /// A position that forbids subqueries refuses the sublink before
    /// resolving any names or types inside its query.
    pub fn with_forbidden_subquery_position(mut self, position: Option<&'static str>) -> Self {
        self.forbidden_subquery_position = position;
        self
    }

    pub(crate) fn check_subquery_allowed(&self) -> Result<()> {
        if let Some(position) = self.forbidden_subquery_position {
            return Err(sqlstate_datafusion_err(
                "0A000",
                format!("cannot use subquery in {position}"),
            ));
        }
        Ok(())
    }

    /// Restricted definition expressions have no later query clause that
    /// can resolve a name (such as a SELECT-list alias in ORDER BY).
    pub(crate) fn has_closed_expression_scope(&self) -> bool {
        self.forbidden_subquery_position.is_some()
    }

    /// Whether the parameter list is the statement's complete one.
    pub fn parameter_list_is_fixed(&self) -> bool {
        self.parameter_list_fixed
    }

    /// Return a reference to the immediate outer query's schema (if any).
    /// This is the last element in the outer query schema stack.
    pub fn outer_query_schema(&self) -> Option<&DFSchema> {
        self.outer_query_schema_stack.last().map(|s| s.as_ref())
    }

    /// Return the full stack of outer query schemas for multi-level correlation.
    /// The last element is the immediate outer query's schema.
    /// Earlier elements are schemas from further ancestor queries.
    pub fn outer_query_schema_stack(&self) -> &[DFSchemaRef] {
        &self.outer_query_schema_stack
    }

    /// Pushes a new outer query schema onto the stack for subquery planning.
    /// Returns the previous stack length so that `pop_outer_query_schema` can
    /// restore the stack to its previous state.
    ///
    /// When entering a subquery, the current query's schema should be pushed
    /// so that the subquery can reference columns from any ancestor query.
    pub fn push_outer_query_schema(&mut self, schema: DFSchemaRef) -> usize {
        let prev_len = self.outer_query_schema_stack.len();
        self.outer_query_schema_stack.push(schema);
        self.outer_range_variables
            .push(Arc::clone(&self.range_variables));
        prev_len
    }

    /// Pops outer query schemas from the stack back to the given length.
    /// This is used to restore the stack after subquery planning.
    pub fn pop_outer_query_schema(&mut self, target_len: usize) {
        self.outer_query_schema_stack.truncate(target_len);
        self.outer_range_variables.truncate(target_len);
    }

    pub fn set_table_schema(
        &mut self,
        mut schema: Option<DFSchemaRef>,
    ) -> Option<DFSchemaRef> {
        std::mem::swap(&mut self.create_table_schema, &mut schema);
        schema
    }

    pub fn table_schema(&self) -> Option<DFSchemaRef> {
        self.create_table_schema.clone()
    }

    /// Sets default expressions for VALUES planning, returning the previous value if any.
    pub fn set_values_defaults(
        &mut self,
        mut defaults: Option<ValuesDefaults>,
    ) -> Option<ValuesDefaults> {
        std::mem::swap(&mut self.values_defaults, &mut defaults);
        defaults
    }

    /// Consume defaults for VALUES planning (one-shot).
    pub fn take_values_defaults(&mut self) -> Option<ValuesDefaults> {
        self.values_defaults.take()
    }

    /// Sets the row assembly for VALUES planning, returning the previous one.
    pub fn set_values_assembly(
        &mut self,
        mut assembly: Option<ValuesAssembly>,
    ) -> Option<ValuesAssembly> {
        std::mem::swap(&mut self.values_assembly, &mut assembly);
        assembly
    }

    /// Consume the row assembly for VALUES planning (one-shot).
    pub fn take_values_assembly(&mut self) -> Option<ValuesAssembly> {
        self.values_assembly.take()
    }

    // Return a clone of the outer FROM schema
    pub fn outer_from_schema(&self) -> Option<Arc<DFSchema>> {
        self.outer_from_schema.clone()
    }

    /// Sets the outer FROM schema, returning the existing one, if any
    pub fn set_outer_from_schema(
        &mut self,
        mut schema: Option<DFSchemaRef>,
    ) -> Option<DFSchemaRef> {
        std::mem::swap(&mut self.outer_from_schema, &mut schema);
        schema
    }

    /// Extends the FROM schema with the columns of `schema`, the FROM items
    /// joined so far. A relation of `schema` replaces what the FROM schema
    /// held of it: an outer join between the two readings makes its columns
    /// nullable and leaves them the same columns.
    pub fn extend_outer_from_schema(&mut self, schema: &DFSchemaRef) -> Result<()> {
        self.outer_from_schema = Some(match self.outer_from_schema.take() {
            Some(from_schema) => Arc::new(columns_in_reach(schema, &from_schema)?),
            None => Arc::clone(schema),
        });
        Ok(())
    }

    /// Return the types of parameters (`$1`, `$2`, etc) if known
    pub fn prepare_param_data_types(&self) -> &[FieldRef] {
        &self.prepare_param_data_types
    }

    /// Returns true if there is a Common Table Expression (CTE) /
    /// Subquery for the specified name
    pub fn contains_cte(&self, cte_name: &str) -> bool {
        self.ctes.get(cte_name).is_some()
    }

    /// Inserts a LogicalPlan for the Common Table Expression (CTE) /
    /// Subquery for the specified name
    ///
    /// # Errors
    ///
    /// When the plan, with those of the CTEs it reads, is nested too deeply.
    pub fn insert_cte(
        &mut self,
        cte_name: impl Into<String>,
        plan: LogicalPlan,
    ) -> Result<()> {
        self.ctes.insert(cte_name.into(), plan)
    }

    /// Return a plan for the Common Table Expression (CTE) / Subquery for the
    /// specified name
    pub fn get_cte(&self, cte_name: &str) -> Option<&LogicalPlan> {
        self.ctes.get(cte_name)
    }

    /// Remove the plan of CTE / Subquery for the specified name
    pub(super) fn remove_cte(&mut self, cte_name: &str) {
        self.ctes.remove(cte_name);
    }

    /// Get the next anonymous placeholder number and increment the counter.
    /// Used to convert `?` placeholders to unique `$N` format.
    pub fn next_anonymous_placeholder_number(&self) -> usize {
        let current = self.next_anonymous_placeholder.get();
        self.next_anonymous_placeholder.set(current + 1);
        current
    }
}

/// SQL query planner and binder
///
/// This struct is used to convert a SQL AST into a [`LogicalPlan`].
///
/// You can control the behavior of the planner by providing [`ParserOptions`].
///
/// It performs the following tasks:
///
/// 1. Name and type resolution (called "binding" in other systems). This
///    phase looks up table and column names using the [`ContextProvider`].
/// 2. Mechanical translation of the AST into a [`LogicalPlan`].
///
/// It does not perform type coercion, or perform optimization, which are done
/// by subsequent passes.
///
/// Key interfaces are:
/// * [`Self::sql_statement_to_plan`]: Convert a statement
///   (e.g. `SELECT ...`) into a [`LogicalPlan`]
/// * [`Self::sql_to_expr`]: Convert an expression (e.g. `1 + 2`) into an [`Expr`]
pub struct SqlToRel<'a> {
    pub(crate) context_provider: &'a dyn ContextProvider,
    column_default_provider: Option<&'a dyn ContextProvider>,
    pub(crate) options: ParserOptions,
    pub(crate) ident_normalizer: IdentNormalizer,
}

impl<'a> SqlToRel<'a> {
    /// Create a new query planner.
    ///
    /// The query planner derives the parser options from the context provider.
    pub fn new(context_provider: &'a dyn ContextProvider) -> Self {
        let parser_options = ParserOptions::from(&context_provider.options().sql_parser);
        Self::new_with_options(context_provider, parser_options)
    }

    /// Create a new query planner with the given parser options.
    ///
    /// The query planner ignores the parser options from the context provider
    /// and uses the given parser options instead.
    pub fn new_with_options(
        context_provider: &'a dyn ContextProvider,
        options: ParserOptions,
    ) -> Self {
        let ident_normalize = options.enable_ident_normalization;

        SqlToRel {
            context_provider,
            column_default_provider: None,
            options,
            ident_normalizer: IdentNormalizer::new(ident_normalize),
        }
    }

    /// Use the definition's namespace only for declared column defaults.
    /// Types, constraints and the source of a CTAS retain the statement's
    /// context.
    pub fn with_column_default_provider(mut self, provider: &'a dyn ContextProvider) -> Self {
        self.column_default_provider = Some(provider);
        self
    }

    /// The row type `columns` declare. A column declared without a type,
    /// whose generation expression determines it (Oracle's virtual column
    /// `c AS (expr)`), takes the field
    /// [`ContextProvider::generation_expression_field`] gives that
    /// expression bound over the columns that declare their types, qualified
    /// by `table`, the relation the columns are created in: the expression
    /// may name a column as `table.column`, as it may once the table exists.
    pub fn build_schema(
        &self,
        columns: &[SQLColumnDef],
        table: &TableReference,
    ) -> Result<Schema> {
        let mut fields = Vec::with_capacity(columns.len());
        let mut derived = Vec::new();
        for (position, column) in columns.iter().enumerate() {
            if column.data_type.is_derived_from_generation_expression() {
                derived.push(position);
                continue;
            }
            let data_type = self.convert_data_type_to_field(&column.data_type)?;
            let type_not_null = !data_type.is_nullable();
            fields.push((position, self.column_field(column, &data_type, type_not_null)));
        }
        if !derived.is_empty() {
            let declared = fields
                .iter()
                .map(|(_, field)| field.clone())
                .collect::<Vec<_>>();
            let scope = DFSchema::try_from_qualified_schema(
                table.clone(),
                &Schema::new(declared.clone()),
            )?;
            for position in derived {
                let column = &columns[position];
                let expression = self.bind_type_determining_expression(
                    column, columns, &declared, table,
                )?;
                let data_type = self
                    .context_provider
                    .generation_expression_field(&expression, &scope)?;
                // What the expression computes may be null or not; the
                // column is NOT NULL only where its options declare it.
                fields.push((position, self.column_field(column, &data_type, false)));
            }
            fields.sort_by_key(|(position, _)| *position);
        }
        Ok(Schema::new(
            fields.into_iter().map(|(_, field)| field).collect::<Vec<_>>(),
        ))
    }

    /// `column`'s field of type `data_type`: named as the column, NOT NULL
    /// when the column or its type (`type_not_null`) declares it, with the
    /// identity the column declares. An Oracle `DEFAULT ON NULL` column is
    /// NOT NULL: its default takes the place of every NULL a write stores.
    fn column_field(
        &self,
        column: &SQLColumnDef,
        data_type: &FieldRef,
        type_not_null: bool,
    ) -> Field {
        let not_nullable = type_not_null
            || column.options.iter().any(|x| {
                matches!(
                    x.option,
                    ColumnOption::NotNull
                        | ColumnOption::NotNullNoInherit
                        | ColumnOption::DefaultOnNull(_)
                )
            });
        let mut field = data_type
            .as_ref()
            .clone()
            .with_name(self.ident_normalizer.normalize(column.name.clone()))
            .with_nullable(!not_nullable);
        let identity_meta = extract_identity_metadata(&column.options, &column.data_type);
        if !identity_meta.is_empty() {
            let mut metadata = field.metadata().clone();
            metadata.extend(identity_meta);
            field = field.with_metadata(metadata);
        }
        field
    }

    /// The generation expression of `column`, one of `columns` that declares
    /// no type, bound over the fields of the columns that declare theirs
    /// (`declared`), qualified by `table`, the relation being created. A
    /// generation expression cannot read a generated column, so an
    /// expression that fails to bind because it reads a column whose type is
    /// itself still to be derived -- another such column or itself -- is
    /// refused as reading a generated column, not as reading a missing one.
    fn bind_type_determining_expression(
        &self,
        column: &SQLColumnDef,
        columns: &[SQLColumnDef],
        declared: &[Field],
        table: &TableReference,
    ) -> Result<Expr> {
        let Some(expression) = column.options.iter().find_map(|option| match &option
            .option
        {
            ColumnOption::Generated {
                generation_expr: Some(expression),
                ..
            } => Some(expression),
            _ => None,
        }) else {
            return internal_err!(
                "column \"{}\" declares neither a type nor a generation expression",
                column.name.value
            );
        };
        let error = match self.sql_expr_to_logical_expr(
            expression,
            &DFSchema::try_from_qualified_schema(
                table.clone(),
                &Schema::new(declared.to_vec()),
            )?,
            &mut PlannerContext::without_parameters(),
        ) {
            Ok(bound) => return Ok(bound),
            Err(error) => error,
        };
        // The undetermined columns in scope, of no type, show whether the
        // expression reads one of them.
        let undetermined = columns
            .iter()
            .filter(|column| column.data_type.is_derived_from_generation_expression())
            .map(|column| self.ident_normalizer.normalize(column.name.clone()))
            .collect::<Vec<_>>();
        let mut scope = declared.to_vec();
        scope.extend(
            undetermined
                .iter()
                .map(|name| Field::new(name, DataType::Null, true)),
        );
        let Ok(read) = DFSchema::try_from_qualified_schema(
            table.clone(),
            &Schema::new(scope),
        )
        .and_then(|scope| {
            self.sql_expr_to_logical_expr(
                expression,
                &scope,
                &mut PlannerContext::without_parameters(),
            )
        }) else {
            return Err(error);
        };
        match read
            .column_refs()
            .into_iter()
            .find(|reference| undetermined.contains(&reference.name))
        {
            Some(reference) => {
                Err(datafusion_common::error::sqlstate_datafusion_err_with_detail(
                    "42P17",
                    format!(
                        "cannot use generated column \"{}\" in column generation expression",
                        reference.name
                    ),
                    "A generated column cannot reference another generated column.",
                ))
            }
            None => Err(error),
        }
    }

    /// The DEFAULT each of `columns`, a column's name and its options,
    /// declares (`DEFAULT <expr>` or Oracle `DEFAULT ON NULL <expr>`), bound
    /// with no columns in scope, as (column_name, default_expr) pairs.
    pub(super) fn build_column_defaults<'c>(
        &self,
        columns: impl IntoIterator<Item = (&'c Ident, &'c [ColumnOptionDef])>,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<(String, Expr)>> {
        let mut column_defaults = vec![];
        // Default expressions are restricted, column references are not allowed
        let empty_schema = DFSchema::empty();
        let error_desc = |e: DataFusionError| match e {
            DataFusionError::SchemaError(ref err, _)
                if matches!(**err, SchemaError::FieldNotFound { .. }) =>
            {
                refusal_datafusion_err!(
                    "0A000",
                    "cannot use column reference in DEFAULT expression"
                )
            }
            _ => e,
        };

        let default_planner = self.column_default_provider
            .map(|provider| Self::new_with_options(provider, self.options));
        let planner = default_planner.as_ref().unwrap_or(self);
        for (name, options) in columns {
            if let Some((default_sql_expr, _)) =
                options.iter().find_map(|o| o.option.default_value())
            {
                let default_expr = planner
                    .sql_to_expr(default_sql_expr.clone(), &empty_schema, planner_context)
                    .map_err(error_desc)?;
                column_defaults
                    .push((self.ident_normalizer.normalize(name.clone()), default_expr));
            }
        }
        Ok(column_defaults)
    }

    /// Apply the given TableAlias to the input plan
    pub(crate) fn apply_table_alias(
        &self,
        plan: LogicalPlan,
        alias: TableAlias,
    ) -> Result<LogicalPlan> {
        let idents: Vec<Ident> = alias.columns.into_iter().map(|c| c.name).collect();
        let plan = self.apply_expr_alias(plan, &idents)?;

        LogicalPlanBuilder::from(plan)
            .alias(TableReference::bare(
                self.ident_normalizer.normalize(alias.name),
            ))?
            .build()
    }

    pub(crate) fn apply_expr_alias(
        &self,
        plan: LogicalPlan,
        idents: &[Ident],
    ) -> Result<LogicalPlan> {
        // A hidden system column is no column of the relation: it takes no
        // name from the list and counts toward no position.
        let visible_fields = plan
            .schema()
            .fields()
            .iter()
            .filter(|field| !datafusion_expr::utils::is_system_column(field))
            .count();
        if idents.is_empty() {
            Ok(plan)
        } else if idents.len() > visible_fields {
            Err(sqlstate_datafusion_err(
                "42P10",
                format!(
                    "Source table contains {} columns but {} names given as column alias",
                    visible_fields,
                    idents.len()
                ),
            ))
        } else {
            // SQL:2016 E051-09: Allow partial column aliasing
            // If fewer aliases than columns, only rename the first N columns
            let schema = Arc::clone(plan.schema());
            let num_fields = schema.fields().len();

            // Collect the new column names for the renamed columns
            let mut new_names: HashSet<String> = idents
                .iter()
                .map(|id| self.ident_normalizer.normalize(id.clone()))
                .collect();

            // Each column is named by position, through its own qualifier: a
            // join subtree may carry the same column name on both sides. The
            // projection is not validated so the columns stay as written and
            // SubqueryAlias applies the new qualifier on top.
            let mut exprs: Vec<_> = Vec::with_capacity(num_fields);
            let mut position = 0;
            for i in 0..num_fields {
                let (qualifier, field) = schema.qualified_field(i);
                let col_expr = Expr::Column(Column::from((qualifier, field)));
                if datafusion_expr::utils::is_system_column(field) {
                    exprs.push((col_expr, false));
                    continue;
                }
                let named = position;
                position += 1;
                let expr = if named < idents.len() {
                    // Rename this column
                    col_expr
                        .alias(self.ident_normalizer.normalize(idents[named].clone()))
                } else {
                    // Keep original name, but check for conflicts with renamed columns
                    let original_name = field.name();
                    if new_names.contains(original_name) {
                        // Conflict detected: this column's original name matches a renamed column
                        // Rename it to avoid ambiguity by adding a unique suffix
                        let mut unique_name = format!("{original_name}_1");
                        let mut counter = 2;
                        while new_names.contains(&unique_name) {
                            unique_name = format!("{original_name}_{counter}");
                            counter += 1;
                        }
                        new_names.insert(unique_name.clone());
                        col_expr.alias(unique_name)
                    } else {
                        new_names.insert(original_name.to_string());
                        col_expr
                    }
                };
                // Don't validate/normalize to keep columns unqualified
                exprs.push((expr, false));
            }
            LogicalPlanBuilder::from(plan)
                .project_with_validation(exprs)?
                .build()
        }
    }

    /// Name the columns of a relation a statement creates from a query: a
    /// view, or a table created `AS` a query. The `declared` names come first.
    /// Each remaining column keeps its alias or the name of the column it
    /// references, and an unaliased expression takes the name the provider's
    /// dialect gives it; `items` is the select list naming the columns,
    /// `None` when it is not one item per column.
    /// A relation cannot have two columns of one name.
    pub(crate) fn name_created_relation_columns(
        &self,
        plan: LogicalPlan,
        items: Option<&[SelectItem]>,
        declared: &[Ident],
    ) -> Result<LogicalPlan> {
        let schema = Arc::clone(plan.schema());
        let num_fields = schema.fields().len();
        if declared.len() > num_fields {
            return Err(sqlstate_datafusion_err(
                "42P10",
                format!(
                    "Source table contains {num_fields} columns but {} names given as column alias",
                    declared.len()
                ),
            ));
        }
        let items = items.filter(|items| {
            items.len() == num_fields
                && items.iter().all(|item| {
                    matches!(
                        item,
                        SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
                    )
                })
        });
        let implicit_name = |index: usize| match items.map(|items| &items[index]) {
            Some(SelectItem::UnnamedExpr(
                SQLExpr::Identifier(_) | SQLExpr::CompoundIdentifier(_),
            ))
            | None => None,
            Some(SelectItem::UnnamedExpr(expr)) => {
                self.context_provider.implicit_output_column_name(expr)
            }
            Some(_) => None,
        };
        let names = (0..num_fields)
            .map(|index| match declared.get(index) {
                Some(ident) => self.ident_normalizer.normalize(ident.clone()),
                None => implicit_name(index)
                    .unwrap_or_else(|| projection_output_name(schema.field(index)).to_owned()),
            })
            .collect::<Vec<_>>();
        let mut seen = HashSet::with_capacity(num_fields);
        if let Some(duplicate) = names.iter().find(|name| !seen.insert(name.as_str())) {
            return Err(sqlstate_datafusion_err(
                "42701",
                format!("column \"{duplicate}\" specified more than once"),
            ));
        }
        if names
            .iter()
            .zip(schema.fields())
            .all(|(name, field)| name == field.name())
        {
            return Ok(plan);
        }
        let exprs = names
            .into_iter()
            .enumerate()
            .map(|(index, name)| {
                let (qualifier, field) = schema.qualified_field(index);
                let column = Expr::Column(Column::from((qualifier, field)));
                let expr = if &name == field.name() {
                    column
                } else {
                    column.alias(name)
                };
                (expr, false)
            })
            .collect::<Vec<_>>();
        LogicalPlanBuilder::from(plan)
            .project_with_validation(exprs)?
            .build()
    }

    /// The select list that names a query's columns: its own, or a set
    /// operation's leftmost branch's.
    pub(crate) fn naming_select_items(query: &Query) -> Option<&[SelectItem]> {
        let mut body = query.body.as_ref();
        loop {
            match body {
                SetExpr::Select(select) => return Some(&select.projection),
                SetExpr::Query(query) => body = query.body.as_ref(),
                SetExpr::SetOperation { left, .. } => body = left.as_ref(),
                _ => return None,
            }
        }
    }

    /// Validate the schema provides all of the columns referenced in the expressions.
    pub(crate) fn validate_schema_satisfies_exprs(
        &self,
        schema: &DFSchema,
        exprs: &[Expr],
    ) -> Result<()> {
        find_column_exprs(exprs)
            .iter()
            .try_for_each(|col| match col {
                Expr::Column(col) => match &col.relation {
                    Some(r) => schema.field_with_qualified_name(r, &col.name).map(|_| ()),
                    None => {
                        if !schema.fields_with_unqualified_name(&col.name).is_empty() {
                            Ok(())
                        } else {
                            Err(field_not_found(
                                col.relation.clone(),
                                col.name.as_str(),
                                schema,
                            ))
                        }
                    }
                }
                .map_err(|err: DataFusionError| match &err {
                    DataFusionError::SchemaError(inner, _)
                        if matches!(
                            inner.as_ref(),
                            SchemaError::FieldNotFound { .. }
                        ) =>
                    {
                        let SchemaError::FieldNotFound {
                            field,
                            valid_fields,
                        } = inner.as_ref()
                        else {
                            unreachable!()
                        };
                        let mut diagnostic = if let Some(relation) = &col.relation {
                            Diagnostic::new_error(
                                format!(
                                    "column '{}' not found in '{}'",
                                    col.name, relation
                                ),
                                col.spans().first(),
                            )
                        } else {
                            Diagnostic::new_error(
                                format!("column '{}' not found", col.name),
                                col.spans().first(),
                            )
                        };
                        add_possible_columns_to_diag(
                            &mut diagnostic,
                            field,
                            valid_fields,
                        );
                        err.with_diagnostic(diagnostic)
                    }
                    _ => err,
                }),
                _ => internal_err!("Not a column"),
            })
    }

    /// Lower SQL type syntax into a semantic Arrow field using the configured
    /// provider type planner. Catalog-backed frontend extensions use this at
    /// the same AST-to-logical-plan boundary as ordinary column definitions.
    ///
    /// # Errors
    /// A type the provider's type planner refuses or does not know. The
    /// default conversion is only for a provider that has no type planner.
    pub fn convert_data_type_to_field(&self, sql_type: &SQLDataType) -> Result<FieldRef> {
        if let Some(type_planner) = self.context_provider.get_type_planner() {
            let Some(data_type) = type_planner.plan_type(sql_type)? else {
                return not_impl_err!("Unsupported SQL type {sql_type}");
            };
            let nullable = type_planner.plan_field_nullable(sql_type)?.unwrap_or(true);
            let field = Field::new("", data_type, nullable);
            let field =
                if let Some(metadata) = type_planner.plan_field_metadata(sql_type)? {
                    field.with_metadata(metadata)
                } else {
                    field
                };
            return Ok(Arc::new(field));
        }

        match sql_type {
            SQLDataType::Array(ArrayElemTypeDef::AngleBracket(inner_sql_type)) => {
                // Arrays may be multi-dimensional.
                Ok(self.convert_data_type_to_field(inner_sql_type)?.into_list())
            }
            SQLDataType::Array(ArrayElemTypeDef::SquareBracket(
                inner_sql_type,
                maybe_array_size,
            )) => {
                let inner_field = self.convert_data_type_to_field(inner_sql_type)?;
                if let Some(array_size) = maybe_array_size {
                    let array_size: i32 = (*array_size).try_into().map_err(|_| {
                        refusal_datafusion_err!("42601",
                            "Array size must be a positive 32 bit integer, got {array_size}"
                        )
                    })?;
                    Ok(inner_field.into_fixed_size_list(array_size))
                } else {
                    Ok(inner_field.into_list())
                }
            }
            SQLDataType::Array(ArrayElemTypeDef::None) => {
                not_impl_err!("Arrays with unspecified type is not supported")
            }
            other => Ok(self
                .convert_simple_data_type(other)?
                .into_nullable_field_ref()),
        }
    }

    fn convert_simple_data_type(&self, sql_type: &SQLDataType) -> Result<DataType> {
        let custom_type_name = |name: &ObjectName| -> Option<String> {
            if name.0.len() != 1 {
                return None;
            }
            name.0[0]
                .as_ident()
                .map(|ident| ident.value.to_ascii_uppercase())
        };

        match sql_type {
            SQLDataType::Boolean | SQLDataType::Bool => Ok(DataType::Boolean),
            SQLDataType::TinyInt(_) => Ok(DataType::Int8),
            SQLDataType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && matches!(custom_type_name(name).as_deref(), Some("SMALLSERIAL")) =>
            {
                Ok(DataType::Int16)
            }
            SQLDataType::SmallInt(_) | SQLDataType::Int2(_) | SQLDataType::SmallSerial => {
                Ok(DataType::Int16)
            }
            SQLDataType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && matches!(custom_type_name(name).as_deref(), Some("SERIAL")) =>
            {
                Ok(DataType::Int32)
            }
            SQLDataType::Int(_) | SQLDataType::Integer(_) | SQLDataType::Int4(_)
            | SQLDataType::Serial => Ok(DataType::Int32),
            SQLDataType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && matches!(custom_type_name(name).as_deref(), Some("BIGSERIAL")) =>
            {
                Ok(DataType::Int64)
            }
            SQLDataType::BigInt(_) | SQLDataType::Int8(_) | SQLDataType::BigSerial => {
                Ok(DataType::Int64)
            }
            SQLDataType::TinyIntUnsigned(_) => Ok(DataType::UInt8),
            SQLDataType::SmallIntUnsigned(_) | SQLDataType::Int2Unsigned(_) => {
                Ok(DataType::UInt16)
            }
            SQLDataType::IntUnsigned(_)
            | SQLDataType::IntegerUnsigned(_)
            | SQLDataType::Int4Unsigned(_) => Ok(DataType::UInt32),
            SQLDataType::Varchar(length)
            | SQLDataType::CharacterVarying(length)
            | SQLDataType::CharVarying(length)
            | SQLDataType::Varchar2(length)
            | SQLDataType::Nvarchar2(length) => {
                match (length, self.options.support_varchar_with_length) {
                    (Some(_), false) => refusal_err!("0A000",
                        "does not support Varchar with length, \
                    please set `support_varchar_with_length` to be true"
                    ),
                    _ => {
                        if self.options.map_string_types_to_utf8view {
                            Ok(DataType::Utf8View)
                        } else {
                            Ok(DataType::Utf8)
                        }
                    }
                }
            }
            SQLDataType::BigIntUnsigned(_) | SQLDataType::Int8Unsigned(_) => {
                Ok(DataType::UInt64)
            }
            SQLDataType::Float(_) => Ok(DataType::Float32),
            SQLDataType::Real | SQLDataType::Float4 => Ok(DataType::Float32),
            SQLDataType::Double(ExactNumberInfo::None)
            | SQLDataType::DoublePrecision
            | SQLDataType::Float8 => Ok(DataType::Float64),
            SQLDataType::Double(
                ExactNumberInfo::Precision(_) | ExactNumberInfo::PrecisionAndScale(_, _),
            ) => {
                not_impl_err!(
                    "Unsupported SQL type (precision/scale not supported) {sql_type}"
                )
            }
            SQLDataType::Char(_)
            | SQLDataType::Nchar(_)
            | SQLDataType::Character(_)
            | SQLDataType::Text
            | SQLDataType::Nclob(_)
            | SQLDataType::String(_) => {
                if self.options.map_string_types_to_utf8view {
                    Ok(DataType::Utf8View)
                } else {
                    Ok(DataType::Utf8)
                }
            }
            SQLDataType::Timestamp(precision, tz_info)
                if precision.is_none() || [0, 3, 6, 9].contains(&precision.unwrap()) =>
            {
                let tz = if matches!(
                    tz_info,
                    TimezoneInfo::Tz
                        | TimezoneInfo::WithTimeZone
                        | TimezoneInfo::WithLocalTimeZone
                ) {
                    // Timestamp With Time Zone
                    // INPUT : [SQLDataType]   TimestampTz + [Config] Time Zone
                    // OUTPUT: [ArrowDataType] Timestamp<TimeUnit, Some(Time Zone)>
                    self.context_provider.options().execution.time_zone.clone()
                } else {
                    // Timestamp Without Time zone
                    None
                };
                let precision = match precision {
                    Some(0) => TimeUnit::Second,
                    Some(3) => TimeUnit::Millisecond,
                    Some(6) => TimeUnit::Microsecond,
                    None | Some(9) => TimeUnit::Nanosecond,
                    _ => unreachable!(),
                };
                Ok(DataType::Timestamp(precision, tz.map(Into::into)))
            }
            SQLDataType::Date => Ok(DataType::Date32),
            SQLDataType::Time(precision, tz_info) => {
                // Arrow has no native TIME WITH TIME ZONE type.
                // Keep TIME [WITHOUT TIME ZONE] as Time64 and represent TIMETZ as Utf8.
                // Precision mapping for Time64:
                // - None or >= 3: Microsecond
                // - 0-2: Millisecond
                let time_unit = match precision {
                    None => TimeUnit::Microsecond,
                    Some(p) if *p >= 6 => TimeUnit::Microsecond,
                    Some(p) if *p >= 3 => TimeUnit::Microsecond,
                    Some(_) => TimeUnit::Millisecond,
                };
                match tz_info {
                    TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => {
                        Ok(DataType::Time64(time_unit))
                    }
                    TimezoneInfo::WithTimeZone
                    | TimezoneInfo::WithLocalTimeZone
                    | TimezoneInfo::Tz => {
                        if self.options.map_string_types_to_utf8view {
                            Ok(DataType::Utf8View)
                        } else {
                            Ok(DataType::Utf8)
                        }
                    }
                }
            }
            SQLDataType::Numeric(exact_number_info)
            | SQLDataType::Decimal(exact_number_info)
            | SQLDataType::Dec(exact_number_info) => {
                let (precision, scale) = match *exact_number_info {
                    ExactNumberInfo::None => (None, None),
                    ExactNumberInfo::Precision(precision) => (Some(precision), None),
                    ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                        (Some(precision), Some(scale))
                    }
                };
                make_decimal_type(precision, scale)
            }
            SQLDataType::Bytea
            | SQLDataType::Raw(_)
            | SQLDataType::LongRaw
            | SQLDataType::Bfile => Ok(DataType::Binary),
            SQLDataType::Interval { fields, precision: _ } => {
                // Map SQL interval field types to Arrow interval types
                // MonthDayNano is the most flexible and can represent all SQL interval types
                match fields {
                    None => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
                    Some(sqlparser::ast::IntervalFields::Year) | Some(sqlparser::ast::IntervalFields::Month) | Some(sqlparser::ast::IntervalFields::YearToMonth) => {
                        // Year-month intervals use YearMonth for efficiency, or MonthDayNano for flexibility
                        Ok(DataType::Interval(IntervalUnit::MonthDayNano))
                    }
                    Some(sqlparser::ast::IntervalFields::Day) | Some(sqlparser::ast::IntervalFields::Hour) | Some(sqlparser::ast::IntervalFields::Minute) | Some(sqlparser::ast::IntervalFields::Second)
                    | Some(sqlparser::ast::IntervalFields::DayToHour) | Some(sqlparser::ast::IntervalFields::DayToMinute) | Some(sqlparser::ast::IntervalFields::DayToSecond)
                    | Some(sqlparser::ast::IntervalFields::HourToMinute) | Some(sqlparser::ast::IntervalFields::HourToSecond) | Some(sqlparser::ast::IntervalFields::MinuteToSecond) => {
                        // Day-time intervals use MonthDayNano for flexibility
                        Ok(DataType::Interval(IntervalUnit::MonthDayNano))
                    }
                }
            }
            SQLDataType::OracleInterval { .. } => {
                Ok(DataType::Interval(IntervalUnit::MonthDayNano))
            }
            SQLDataType::Struct(fields, _) => {
                let fields = fields
                    .iter()
                    .enumerate()
                    .map(|(idx, sql_struct_field)| {
                        let field = self.convert_data_type_to_field(&sql_struct_field.field_type)?;
                        let field_name = match &sql_struct_field.field_name {
                            Some(ident) => ident.clone(),
                            None => Ident::new(format!("c{idx}")),
                        };
                        Ok(field.as_ref().clone().with_name(self.ident_normalizer.normalize(field_name)))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(DataType::Struct(Fields::from(fields)))
            }
            // Handle ROW type as STRUCT (SQL:2016 T051)
            // ROW types are parsed as Custom types by sqlparser
            SQLDataType::Custom(name, modifiers)
                if name.0.len() == 1
                    && name.0[0].as_ident().is_some_and(|i| i.value.to_uppercase() == "ROW") =>
            {
                // Parse modifiers as field name/type pairs: [name1, type1, name2, type2, ...]
                let mut fields = Vec::new();
                let mut iter = modifiers.iter();
                let mut idx = 0;
                while let Some(field_name) = iter.next() {
                    if let Some(field_type_str) = iter.next() {
                        // Try to parse the type string
                        let data_type = match field_type_str.to_uppercase().as_str() {
                            "INT" | "INTEGER" => DataType::Int32,
                            "BIGINT" | "INT8" => DataType::Int64,
                            "SMALLINT" | "INT2" => DataType::Int16,
                            "TINYINT" => DataType::Int8,
                            "FLOAT" | "REAL" => DataType::Float32,
                            "DOUBLE" | "FLOAT8" => DataType::Float64,
                            "VARCHAR" | "STRING" | "TEXT" => DataType::Utf8,
                            "BOOLEAN" | "BOOL" => DataType::Boolean,
                            "DATE" => DataType::Date32,
                            _ => return refusal_err!("42704", "type \"{}\" does not exist", field_type_str)
                        };
                        fields.push(Field::new(field_name, data_type, true));
                    } else {
                        // No type specified, use default
                        fields.push(Field::new(format!("c{idx}"), DataType::Utf8, true));
                    }
                    idx += 1;
                }
                if fields.is_empty() {
                    // Empty ROW type - create with no fields
                    Ok(DataType::Struct(Fields::empty()))
                } else {
                    Ok(DataType::Struct(Fields::from(fields)))
                }
            }
            SQLDataType::JSON => Ok(DataType::BinaryView),
            SQLDataType::JSONB => Ok(DataType::BinaryView),
            SQLDataType::Uuid => {
                if self.options.map_string_types_to_utf8view {
                    Ok(DataType::Utf8View)
                } else {
                    Ok(DataType::Utf8)
                }
            }
            SQLDataType::Array(elem_type) => {
                match elem_type {
                    ArrayElemTypeDef::SquareBracket(inner_type, _)
                    | ArrayElemTypeDef::Parenthesis(inner_type)
                    | ArrayElemTypeDef::AngleBracket(inner_type) => {
                        let inner = self.convert_simple_data_type(inner_type)?;
                        Ok(DataType::List(Arc::new(Field::new("item", inner, true))))
                    }
                    ArrayElemTypeDef::None => {
                        Ok(DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))))
                    }
                }
            }
            SQLDataType::Nvarchar(_)
            | SQLDataType::Long
            | SQLDataType::Binary(_)
            | SQLDataType::Varbinary(_)
            | SQLDataType::Blob(_)
            | SQLDataType::Datetime(_)
            | SQLDataType::Regclass
            | SQLDataType::Enum(_, _)
            | SQLDataType::Set(_)
            | SQLDataType::MediumInt(_)
            | SQLDataType::MediumIntUnsigned(_)
            | SQLDataType::CharacterLargeObject(_)
            | SQLDataType::CharLargeObject(_)
            | SQLDataType::Timestamp(_, _)
            | SQLDataType::Clob(_)
            | SQLDataType::Trigger
            | SQLDataType::TinyBlob
            | SQLDataType::MediumBlob
            | SQLDataType::LongBlob
            | SQLDataType::TinyText
            | SQLDataType::MediumText
            | SQLDataType::LongText
            | SQLDataType::Bit(_)
            | SQLDataType::BitVarying(_)
            | SQLDataType::Signed
            | SQLDataType::SignedInteger
            | SQLDataType::Unsigned
            | SQLDataType::UnsignedInteger
            | SQLDataType::Table(_)
            | SQLDataType::VarBit(_)
            | SQLDataType::TimestampNtz(_)
            | SQLDataType::NamedTable { .. }
            | SQLDataType::TsVector
            | SQLDataType::TsQuery
            | SQLDataType::GeometricType(_)
            | SQLDataType::DecimalUnsigned(_) // deprecated mysql type
            | SQLDataType::FloatUnsigned(_) // deprecated mysql type
            | SQLDataType::RealUnsigned // deprecated mysql type
            | SQLDataType::DecUnsigned(_) // deprecated mysql type
            | SQLDataType::DoubleUnsigned(_) // deprecated mysql type
            | SQLDataType::DoublePrecisionUnsigned // deprecated mysql type
            | SQLDataType::MdArray(_) // multi-dimensional array type
            | SQLDataType::Money
            | SQLDataType::Inet
            | SQLDataType::Cidr
            | SQLDataType::MacAddr
            | SQLDataType::MacAddr8
            | SQLDataType::SetOf(_)
            | SQLDataType::TypeOf(_)
            | SQLDataType::Ref(_)
            => {
                not_impl_err!("Unsupported SQL type {sql_type}")
            }
            SQLDataType::Custom(name, _) => {
                let type_name = name.0.last()
                    .map(|id| id.as_ident().map(|i| i.value.to_lowercase()).unwrap_or_default())
                    .unwrap_or_default();
                match type_name.as_str() {
                    "oid" | "xid" | "cid" => Ok(DataType::Int32),
                    _ => Ok(DataType::Utf8),
                }
            }
        }
    }

    /// The relation `object_name` names, its schema as the catalog resolves
    /// a schema alias ([`ContextProvider::resolve_schema_alias`]).
    pub(crate) fn object_name_to_table_reference(
        &self,
        object_name: ObjectName,
    ) -> Result<TableReference> {
        let reference = object_name_to_table_reference(
            object_name,
            self.options.enable_ident_normalization,
        )?;
        let Some(schema) = reference
            .schema()
            .and_then(|schema| self.context_provider.resolve_schema_alias(schema))
        else {
            return Ok(reference);
        };
        Ok(match reference {
            TableReference::Full { catalog, table, .. } => {
                TableReference::full(catalog, schema, table)
            }
            TableReference::Partial { table, .. } | TableReference::Bare { table } => {
                TableReference::partial(schema, table)
            }
        })
    }
}

/// Create a [`TableReference`] after normalizing the specified ObjectName
///
/// Examples
/// ```text
/// ['foo']          -> Bare { table: "foo" }
/// ['"foo.bar"]]    -> Bare { table: "foo.bar" }
/// ['foo', 'Bar']   -> Partial { schema: "foo", table: "bar" } <-- note lower case "bar"
/// ['foo', 'bar']   -> Partial { schema: "foo", table: "bar" }
/// ['foo', '"Bar"'] -> Partial { schema: "foo", table: "Bar" }
/// ```
pub fn object_name_to_table_reference(
    object_name: ObjectName,
    enable_normalization: bool,
) -> Result<TableReference> {
    // Use destructure to make it clear no fields on ObjectName are ignored
    let ObjectName(object_name_parts) = object_name;
    let idents = object_name_parts
        .into_iter()
        .map(|object_name_part| {
            object_name_part.as_ident().cloned().ok_or_else(|| {
                refusal_datafusion_err!("42601",
                    "Expected identifier, but found: {:?}",
                    object_name_part
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    idents_to_table_reference(idents, enable_normalization)
}

struct IdentTaker {
    normalizer: IdentNormalizer,
    idents: Vec<Ident>,
}

/// Take the next identifier from the back of idents, panic'ing if
/// there are none left
impl IdentTaker {
    fn new(idents: Vec<Ident>, enable_normalization: bool) -> Self {
        Self {
            normalizer: IdentNormalizer::new(enable_normalization),
            idents,
        }
    }

    fn take(&mut self) -> String {
        let ident = self.idents.pop().expect("no more identifiers");
        self.normalizer.normalize(ident)
    }

    /// Returns the number of remaining identifiers
    fn len(&self) -> usize {
        self.idents.len()
    }
}

// impl Display for a nicer error message
impl std::fmt::Display for IdentTaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut first = true;
        for ident in self.idents.iter() {
            if !first {
                write!(f, ".")?;
            }
            write!(f, "{ident}")?;
            first = false;
        }

        Ok(())
    }
}

/// Create a [`TableReference`] after normalizing the specified identifier
pub(crate) fn idents_to_table_reference(
    idents: Vec<Ident>,
    enable_normalization: bool,
) -> Result<TableReference> {
    let mut taker = IdentTaker::new(idents, enable_normalization);

    match taker.len() {
        1 => {
            let table = taker.take();
            Ok(TableReference::bare(table))
        }
        2 => {
            let table = taker.take();
            let schema = taker.take();
            Ok(TableReference::partial(schema, table))
        }
        3 => {
            let table = taker.take();
            let schema = taker.take();
            let catalog = taker.take();
            Ok(TableReference::full(catalog, schema, table))
        }
        _ => refusal_err!(
            "42601",
            "improper qualified name (too many dotted names): {}",
            taker
        ),
    }
}

/// Construct a WHERE qualifier suitable for e.g. information_schema filtering
/// from the provided object identifiers (catalog, schema and table names).
pub fn object_name_to_qualifier(
    sql_table_name: &ObjectName,
    enable_normalization: bool,
) -> Result<String> {
    let columns = vec!["table_name", "table_schema", "table_catalog"].into_iter();
    let normalizer = IdentNormalizer::new(enable_normalization);
    sql_table_name
        .0
        .iter()
        .rev()
        .zip(columns)
        .map(|(object_name_part, column_name)| {
            object_name_part
                .as_ident()
                .map(|ident| {
                    format!(
                        r#"{} = '{}'"#,
                        column_name,
                        normalizer.normalize(ident.clone())
                    )
                })
                .ok_or_else(|| {
                    refusal_datafusion_err!("42601",
                        "Expected identifier, but found: {:?}",
                        object_name_part
                    )
                })
        })
        .collect::<Result<Vec<_>>>()
        .map(|parts| parts.join(" AND "))
}

fn extract_identity_metadata(
    options: &[ColumnOptionDef],
    data_type: &SQLDataType,
) -> HashMap<String, String> {
    let mut meta = HashMap::new();

    // SERIAL / SMALLSERIAL / BIGSERIAL detection
    if let SQLDataType::Custom(name, modifiers) = data_type
        && modifiers.is_empty()
        && name.0.len() == 1
        && let Some(ident) = name.0[0].as_ident()
    {
        let normalized = ident.value.to_ascii_uppercase();
        if matches!(normalized.as_str(), "SERIAL" | "SMALLSERIAL" | "BIGSERIAL") {
            meta.insert("identity_start".to_string(), "1".to_string());
            meta.insert("identity_increment".to_string(), "1".to_string());
            return meta;
        }
    }

    for opt in options {
        match &opt.option {
            ColumnOption::Generated {
                generated_as,
                sequence_options,
                generation_expr,
                ..
            } if generation_expr.is_none()
                && matches!(
                    generated_as,
                    GeneratedAs::Always
                        | GeneratedAs::ByDefault
                        | GeneratedAs::ByDefaultOnNull
                ) =>
            {
                let (start, increment) =
                    parse_sequence_options(sequence_options.as_deref());
                meta.insert("identity_start".to_string(), start.to_string());
                meta.insert("identity_increment".to_string(), increment.to_string());
                // `BY DEFAULT ON NULL` is a BY DEFAULT identity; the value a
                // written NULL draws is the host's column metadata.
                let gen_kind = match generated_as {
                    GeneratedAs::Always => "ALWAYS",
                    _ => "BY_DEFAULT",
                };
                meta.insert("identity_generation".to_string(), gen_kind.to_string());
                return meta;
            }
            ColumnOption::Identity(identity_kind) => {
                let property = match identity_kind {
                    IdentityPropertyKind::Identity(p)
                    | IdentityPropertyKind::Autoincrement(p) => p,
                };
                let (start, increment) = match &property.parameters {
                    Some(
                        IdentityPropertyFormatKind::FunctionCall(params)
                        | IdentityPropertyFormatKind::StartAndIncrement(params),
                    ) => (
                        expr_to_i64_string(&params.seed),
                        expr_to_i64_string(&params.increment),
                    ),
                    None => ("1".to_string(), "1".to_string()),
                };
                meta.insert("identity_start".to_string(), start);
                meta.insert("identity_increment".to_string(), increment);
                return meta;
            }
            ColumnOption::Generated {
                generation_expr: Some(expr),
                generated_as: GeneratedAs::ExpStored,
                ..
            } => {
                meta.insert("generated_stored_expr".to_string(), expr.to_string());
                return meta;
            }
            ColumnOption::Generated {
                generation_expr: Some(expr),
                generation_expr_mode: Some(GeneratedExpressionMode::Stored),
                ..
            } => {
                meta.insert("generated_stored_expr".to_string(), expr.to_string());
                return meta;
            }
            ColumnOption::Generated {
                generation_expr: Some(expr),
                generation_expr_mode: Some(GeneratedExpressionMode::Virtual),
                ..
            } => {
                meta.insert("generated_virtual_expr".to_string(), expr.to_string());
                return meta;
            }
            _ => {}
        }
    }

    meta
}

fn parse_sequence_options(
    options: Option<&[sqlparser::ast::SequenceOptions]>,
) -> (i64, i64) {
    let mut start = 1i64;
    let mut increment = 1i64;
    if let Some(options) = options {
        for option in options {
            match option {
                sqlparser::ast::SequenceOptions::StartWith(expr, _) => {
                    if let Ok(val) = expr_to_i64(expr) {
                        start = val;
                    }
                }
                sqlparser::ast::SequenceOptions::IncrementBy(expr, _) => {
                    if let Ok(val) = expr_to_i64(expr) {
                        increment = val;
                    }
                }
                _ => {}
            }
        }
    }
    (start, increment)
}

fn expr_to_i64(expr: &sqlparser::ast::Expr) -> Result<i64> {
    match expr {
        sqlparser::ast::Expr::Value(sqlparser::ast::ValueWithSpan {
            value: sqlparser::ast::Value::Number(n, _),
            ..
        }) => n
            .parse::<i64>()
            .map_err(|e| refusal_datafusion_err!("22003", "Invalid identity value: {e}")),
        sqlparser::ast::Expr::Value(_) => refusal_err!("42601", "Expected numeric identity value"),
        sqlparser::ast::Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr,
            ..
        } => Ok(-expr_to_i64(expr)?),
        _ => refusal_err!("42601", "Expected numeric identity value"),
    }
}

fn expr_to_i64_string(expr: &sqlparser::ast::Expr) -> String {
    expr_to_i64(expr).map_or_else(|_| "1".to_string(), |v| v.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(schema: &DFSchema) -> Vec<(String, bool)> {
        schema
            .iter()
            .map(|(qualifier, field)| {
                let relation = qualifier.map_or(String::new(), |name| format!("{name}."));
                (format!("{relation}{}", field.name()), field.is_nullable())
            })
            .collect()
    }

    fn relation(name: &str, fields: Vec<Field>) -> Result<DFSchema> {
        DFSchema::try_from_qualified_schema(name, &Schema::new(fields))
    }

    /// A `LATERAL` item written after `t1 FULL JOIN t2` reads `t1` as the
    /// join leaves it. What was reached of `t1` before the join is the same
    /// relation, so its columns are reached once, nullable.
    #[test]
    fn a_relation_joined_since_is_reached_as_the_join_leaves_it() -> Result<()> {
        let before = relation("t1", vec![Field::new("id", DataType::Int32, false)])?;
        let mut after = relation("t1", vec![Field::new("id", DataType::Int32, true)])?;
        after.merge(&relation(
            "t2",
            vec![Field::new("id", DataType::Int32, true)],
        )?);
        let reached = columns_in_reach(&after, &before)?;
        assert_eq!(
            columns(&reached),
            vec![("t1.id".to_string(), true), ("t2.id".to_string(), true)]
        );
        Ok(())
    }

    /// A relation of a nearer level hides every column of one of the same
    /// name farther out, the ones it has no column of that name for included.
    #[test]
    fn a_nearer_relation_hides_a_farther_one_of_its_name() -> Result<()> {
        let nearer = relation("t1", vec![Field::new("a", DataType::Int32, true)])?;
        let mut farther = relation(
            "t1",
            vec![
                Field::new("a", DataType::Utf8, false),
                Field::new("b", DataType::Int32, false),
            ],
        )?;
        farther.merge(&relation(
            "t3",
            vec![Field::new("a", DataType::Int32, false)],
        )?);
        let reached = columns_in_reach(&nearer, &farther)?;
        assert_eq!(
            columns(&reached),
            vec![("t1.a".to_string(), true), ("t3.a".to_string(), false)]
        );
        Ok(())
    }
}
