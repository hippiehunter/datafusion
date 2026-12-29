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

//! Extension APIs for customizing SQL AST to logical-plan lowering.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};
use datafusion_common::datatype::DataTypeExt;
use datafusion_common::error::{
    FunctionCallFailure, FunctionCallFailureKind, function_call_err,
    sqlstate_datafusion_err, sqlstate_datafusion_err_with_detail,
};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{
    Constraints, DFSchema, DataFusionError, Result, ScalarValue, Span, TableReference,
    config::ConfigOptions, file_options::file_type::FileType, not_impl_err, refusal_err,
};
use datafusion_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion_expr::expr::{
    InList, InSubquery, NullTreatment, Placeholder, QuantifiedSource, SortComparison,
    WindowReference,
};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::expr_schema::is_type_only_cast_target;
use datafusion_expr::logical_plan::xml_table::XmlTable;
use datafusion_expr::logical_plan::{
    GraphPattern, GraphTable, LogicalPlan, RowLimiting, TableScanStaleness,
};
use datafusion_expr::utils::COUNT_STAR_EXPANSION;
use datafusion_expr::{
    AggregateUDF, BoundSqlExpression, Cast, DmlCheckOption, Expr, ExprSchemable,
    GetFieldAccess, RoutineMark, ScalarUDF, SortExpr, TableSource, TryCast, WindowFrame,
    WindowFunctionDefinition, WindowUDF,
};

use sqlparser::ast::{
    BinaryOperator, Expr as SQLExpr, Function as SQLFunction, Ident, ObjectName,
    Query as SQLQuery, SetOperator, TableAlias, TableFactor, TablePartition,
    UnaryOperator, Value,
};

use crate::definition_plan::FunctionRelationCall;
use crate::planner::{PlannerContext, SqlToRel};

/// Field metadata key on the single column of a function in FROM whose
/// result is one scalar value rather than a row: a function with a single
/// OUT parameter, or one returning `TABLE` of one column. The alias of such
/// a FROM item, read as a value, is that column.
pub const FUNCTION_SCALAR_COLUMN_METADATA_KEY: &str = "pg_function_scalar_column";

/// Field metadata key on the first column of a function in FROM that returns
/// a declared composite type: the identity of that type, as the embedding
/// writes it. The columns are the type's attributes, and the range variable of
/// the FROM item, read as a value, is of the type. A provider that returns the
/// function's rows as a list states the type by an alias of the list
/// ([`SetReturningColumns::Rows`]).
pub const FUNCTION_ROW_TYPE_METADATA_KEY: &str = "pg_function_row_type";

/// What gives a range variable, read as a value, its row type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WholeRowSource {
    /// The bound base relation the range variable reads.
    Relation(TableReference),
    /// The relation the range variable is one row of, where no FROM clause
    /// gives the row: an expression stored for the relation's rows, or a
    /// trigger's condition over the images of one. The row has the columns of
    /// the schema the expression is planned over, which a statement altering
    /// the relation gives before its catalog has them.
    RowOf(TableReference),
    /// The composite type the function it reads returns, by the identity
    /// [`FUNCTION_ROW_TYPE_METADATA_KEY`] states.
    FunctionResult(String),
}

/// What a routine call is, as [`ContextProvider::bind_routine_call`] bound it.
#[derive(Debug, Clone)]
pub enum BoundCall {
    /// A call of a scalar function. The arguments have the types of the
    /// parameters they bind, in the parameters' order.
    Function {
        function: Arc<ScalarUDF>,
        args: Vec<Expr>,
        /// For a call that names arguments, the parameter position and
        /// written name of each argument, in written order.
        written: Option<Vec<(usize, Option<String>)>>,
        /// A function of one argument the call's value goes through: the
        /// conversion of the function's result to the carrier the database
        /// gives the result's type.
        result: Option<Arc<ScalarUDF>>,
    },
    /// A call of a set-returning function, which
    /// [`ContextProvider::plan_set_returning_function`] expands, with the
    /// catalog routine it calls.
    SetReturning(RoutineMark),
    /// A call of an aggregate.
    Aggregate(Arc<AggregateUDF>),
    /// A call of a window function.
    Window(Arc<WindowUDF>),
    /// `type_name(value)` read as the cast of the value to the type, planned
    /// as `CAST(value AS type)` is.
    Cast {
        value: Expr,
        target: sqlparser::ast::DataType,
    },
    /// `type_name(value)` whose value already has the type, or is a constant
    /// the type's input function read.
    Value(Expr),
}

/// Row expansion supplied by an embedding. List columns zip by position;
/// a list of records evaluates a multi-column function and its arguments once.
#[derive(Debug, Clone)]
pub enum SetReturningColumns {
    /// One list expression per named output column. Short lists pad with NULL.
    Lists(Vec<(String, Expr)>),
    /// One list expression whose element is a Struct with named output fields.
    /// Where the function returns a declared composite type, an alias of the
    /// list carries [`FUNCTION_ROW_TYPE_METADATA_KEY`].
    Rows(Expr),
}

/// A scalar function the SQL/JSON grammar is planned as. These forms are
/// grammar, not calls: PostgreSQL has no function `json_array`,
/// `json_scalar`, `json_serialize`, `json_value`, `json_query` or
/// `json_exists` (`pg_catalog.json_array(1)` and `"json_array"(1)` are
/// 42883), so the planner reaches each implementation
/// through [`ContextProvider::get_sql_json_function`], never by a name an
/// ordinary call could also resolve.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlJsonFunction {
    /// `JSON(value [WITH UNIQUE KEYS])`: the value, whether keys must be
    /// unique, whether the value was written with an encoding.
    Document,
    /// `JSON_SCALAR(value)`: the value.
    Scalar,
    /// `JSON_SERIALIZE(value [RETURNING type])`: the value, the written
    /// type name or a NULL text.
    Serialize,
    /// `JSON_OBJECT(k : v, ...)`: absent on null, unique keys, then each
    /// key and its rendered member value.
    Object,
    /// `JSON_ARRAY(v, ...)`: absent on null, then each rendered member value.
    Array,
    /// The JSON text one member value contributes to a constructor or an
    /// aggregate, by its declared type.
    MemberValue,
    /// The quoted key text one `JSON_OBJECTAGG` member contributes.
    MemberKey,
    /// [`Self::MemberKey`] of a `JSON_OBJECTAGG` that builds a `jsonb`
    /// document, which refuses a NULL key as `jsonb_object_agg` does.
    JsonbMemberKey,
    /// `JSON_VALUE(context, path ...)`: the context item, the path, the
    /// `PASSING` object, the `RETURNING` type, then the `ON EMPTY` and
    /// `ON ERROR` behaviours with their defaults.
    Value,
    /// `JSON_QUERY(context, path ...)`: as [`Self::Value`], with the wrapper
    /// and quotes behaviours after the `RETURNING` type.
    Query,
    /// `JSON_EXISTS(context, path ...)`: the context item, the path, the
    /// `PASSING` object and the `ON ERROR` behaviour.
    Exists,
    /// The `PASSING v AS n, ...` object a query form's path variables are
    /// read from: each name followed by its value.
    Passing,
    /// A constructed document as `RETURNING bytea` gives it: the document's
    /// text, then the encoding name.
    ToBytea,
    /// The text a `bytea` member written `FORMAT JSON [ENCODING UTF8]`
    /// spells: the bytes, then the encoding name.
    FromBytea,
    /// The `JSON_EQUAL(a, b [... ON ERROR])` condition: the two documents,
    /// then the `ON ERROR` behaviour when one is written. An embedding with
    /// no such condition (PostgreSQL) answers `None`, and the call is then
    /// an ordinary one.
    Equal,
}

/// The item type an `IS JSON` predicate tests for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlJsonItemType {
    /// `IS JSON` with no item type.
    Any,
    /// `IS JSON VALUE`.
    Value,
    /// `IS JSON OBJECT`.
    Object,
    /// `IS JSON ARRAY`.
    Array,
    /// `IS JSON SCALAR`.
    Scalar,
}

/// A SQL/JSON keyword that, written as an unquoted and unqualified function
/// name, is a grammar form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlJsonKeyword {
    Json,
    JsonScalar,
    JsonSerialize,
    JsonObject,
    JsonArray,
    JsonArrayAgg,
    JsonObjectAgg,
    JsonValue,
    JsonQuery,
    JsonExists,
    JsonEqual,
}

impl SqlJsonKeyword {
    /// The keyword a function name spells, case-insensitively.
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "json" => Self::Json,
            "json_scalar" => Self::JsonScalar,
            "json_serialize" => Self::JsonSerialize,
            "json_object" => Self::JsonObject,
            "json_array" => Self::JsonArray,
            "json_arrayagg" => Self::JsonArrayAgg,
            "json_objectagg" => Self::JsonObjectAgg,
            "json_value" => Self::JsonValue,
            "json_query" => Self::JsonQuery,
            "json_exists" => Self::JsonExists,
            "json_equal" => Self::JsonEqual,
            _ => return None,
        })
    }

    /// The keyword's spelling, in lower case.
    pub fn name(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::JsonScalar => "json_scalar",
            Self::JsonSerialize => "json_serialize",
            Self::JsonObject => "json_object",
            Self::JsonArray => "json_array",
            Self::JsonArrayAgg => "json_arrayagg",
            Self::JsonObjectAgg => "json_objectagg",
            Self::JsonValue => "json_value",
            Self::JsonQuery => "json_query",
            Self::JsonExists => "json_exists",
            Self::JsonEqual => "json_equal",
        }
    }
}

/// How a call spelling a SQL/JSON keyword as its unqualified name is read
/// where the spelling is no grammar form: written quoted, or (for
/// `json_object(...)` without SQL/JSON clauses) unquoted
/// ([`ContextProvider::sql_json_keyword_call`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlJsonKeywordCall {
    /// An ordinary call of whatever function the name resolves to.
    Call,
    /// The grammar form itself, with the call's arguments as the form's.
    Form,
    /// A call of the function of the keyword's name in this schema, whatever
    /// else the search path holds: PostgreSQL's grammar names unquoted
    /// `json_object(...)` `pg_catalog.json_object`.
    SchemaCall(&'static str),
}

/// An aggregate the SQL/JSON grammar is planned as: `JSON_ARRAYAGG` (and
/// `JSON_ARRAY(query)`) and `JSON_OBJECTAGG`. PostgreSQL has no function
/// `json_arrayagg` or `json_objectagg`: `pg_catalog.json_arrayagg(v)` and
/// `"json_arrayagg"(v)` are 42883 while the unquoted grammar form is the
/// aggregate even beside a user function of that name. The planner reaches it through
/// [`ContextProvider::get_sql_json_aggregate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlJsonAggregate {
    /// `JSON_ARRAYAGG(value)`: the rendered member value, absent on null.
    ArrayAgg,
    /// `JSON_OBJECTAGG(key : value)`: the rendered key, the rendered value,
    /// unique keys, absent on null.
    ObjectAgg,
}

/// PostgreSQL's report of a call written `name_parts` that no function
/// answers to: 42883, `function name(type, ...) does not exist` naming each
/// of `args` by its type over `schema`, with PostgreSQL's hint, carrying the
/// call ([`FunctionCallFailureKind::Undefined`]) for an embedder to word it
/// otherwise. [`ContextProvider::undefined_function_error`] reports this
/// unless its provider words its own.
pub fn undefined_function_error(
    name_parts: &[String],
    args: &[Expr],
    schema: &DFSchema,
) -> Result<DataFusionError> {
    let argument_types = args
        .iter()
        .map(|argument| argument.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    Ok(function_call_err(FunctionCallFailure::new(
        name_parts.to_vec(),
        argument_types,
        FunctionCallFailureKind::Undefined,
    )))
}

/// The bound of a row-limiting clause a written count is the value of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowLimitingBound {
    /// `OFFSET n [ROWS]`: the rows skipped, the value a Limit skips.
    Offset,
    /// `LIMIT n` or `FETCH FIRST n ROWS ONLY`: the rows kept, the value a
    /// Limit fetches.
    Rows,
    /// `FETCH FIRST n ROWS WITH TIES` under
    /// [`RowLimitingTies::RankWithinBound`]: the value added to the offset
    /// to bound the RANK of the rows kept.
    TiedRows,
}

/// How a dialect's `FETCH FIRST n ROWS WITH TIES` keeps rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowLimitingTies {
    /// PostgreSQL: the `n` rows after the offset and every following row
    /// that ties with the last of them. The clause needs an ORDER BY
    /// (42601).
    LastKeptRow,
    /// Oracle: the rows after the offset whose RANK in the ordered result is
    /// at most the offset plus `n`, so the rest of a tie group the offset
    /// splits is kept even for an `n` of zero. Without an ORDER BY the clause
    /// is `ROWS ONLY`.
    RankWithinBound,
}

/// How a name that both a column in scope and a PL variable answer to is
/// read in a statement of a PL unit ([`ContextProvider::pl_variable`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PlVariablePrecedence {
    /// As the column: Oracle, a PostgreSQL `LANGUAGE sql` function, and
    /// PL/pgSQL under `#variable_conflict use_column`. The variable answers
    /// only a name that no column, output alias or relation of any query
    /// level in scope answers to.
    Column,
    /// As the variable: PL/pgSQL under `#variable_conflict use_variable`.
    Variable,
    /// Refused: PL/pgSQL's default `variable_conflict = error` reports
    /// 42702 `column reference "x" is ambiguous`.
    Ambiguous,
}

/// A variable of a PL unit that a name in one of its statements denotes:
/// the typed bind the name plans as, and how the name ranks against a column
/// of the same name.
#[derive(Debug, Clone, PartialEq)]
pub struct PlVariable {
    /// The bind: an [`Expr::Placeholder`] whose field is the variable's
    /// declared SQL type. Every execution of the statement supplies its value.
    pub value: Expr,
    /// How the name ranks against a column of the same name.
    pub precedence: PlVariablePrecedence,
}

/// Physical sampling strategy requested by a SQL `TABLESAMPLE` clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum TableSampleMethod {
    Bernoulli,
    System,
}

/// Properties requested by one `CREATE TABLE ... LIKE` clause.
///
/// The SQL planner owns the clause syntax and collapses its ordered
/// `INCLUDING` / `EXCLUDING` items into this semantic request before asking
/// the provider for a source shape.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct CreateTableLikeOptions {
    pub defaults: bool,
    pub constraints: bool,
    pub indexes: bool,
    pub identity: bool,
    pub generated: bool,
    pub comments: bool,
    pub storage: bool,
    pub compression: bool,
    pub statistics: bool,
}

/// What makes an operator an ordering operator for a sort key: the btree
/// strategy it has in an operator family over the key's type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OrderingOperator {
    /// The operator is its family's less-than (btree strategy 1) rather than
    /// its greater-than (strategy 5), so the sort it names is ascending.
    pub ascending: bool,
    /// The operator is the `<` or `>` of the type's default btree operator
    /// class, which a sort names by ASC or DESC alone.
    pub default_for_type: bool,
    /// Catalog identity for an operator whose name may change.
    pub operator_oid: Option<i32>,
    /// The comparison implementation this sort requires.
    pub comparison: SortComparison,
}

/// Provider-resolved input for one `CREATE TABLE ... LIKE` clause.
///
/// This deliberately contains only DataFusion and Arrow semantic values. An
/// embedding catalog can retain richer, engine-specific column properties in
/// Arrow field metadata without making either the SQL or expression crate
/// depend on the embedding engine's types.
#[derive(Debug, Clone)]
pub struct CreateTableLikeSource {
    /// Ordered columns contributed by the source relation or composite type.
    pub schema: SchemaRef,
    /// Included keys and checks, expressed against `schema`.
    pub constraints: Constraints,
    /// Included, already-planned defaults keyed by column name.
    pub column_defaults: Vec<(String, Expr)>,
    /// Included generated-column expressions, already bound against
    /// `schema`, keyed by their copied column name.
    pub generated_expressions: Vec<(String, BoundSqlExpression)>,
}

/// How a locking clause's `OF` names resolve.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LockOfNames {
    /// A FROM item's reference name, as PostgreSQL resolves it.
    #[default]
    Relations,
    /// A name that names no FROM item of the clause's level is a column,
    /// and the clause locks every relation of the level, as the clause
    /// without `OF` does (Trifox's xfODBC client).
    ColumnsLockLevel,
    /// Oracle's `[[schema.]item.]column`: the clause locks the FROM item
    /// of its level whose column the name is.
    Columns,
}

/// The recursive term of a recursive query, beside the work table it reads
/// ([`ContextProvider::plan_recursive_union`]).
pub enum RecursiveUnion {
    /// The recursive term, which returns the work table's columns.
    Settled(LogicalPlan),
    /// The non-recursive term in the columns the query has. The work table
    /// takes them, and the recursive term is planned again over it.
    Widened(LogicalPlan),
}

/// Provides the `SQL` query planner meta-data about tables and
/// functions referenced in SQL statements, without a direct dependency on the
/// `datafusion` Catalog structures such as [`TableProvider`]
///
/// [`TableProvider`]: https://docs.rs/datafusion/latest/datafusion/catalog/trait.TableProvider.html
pub trait ContextProvider {
    /// Attach embedding-owned literal metadata while its original parser span
    /// is available. The default preserves the ordinary literal expression.
    /// Metadata can carry source provenance independently of its carrier type.
    fn plan_literal(
        &self,
        expr: Expr,
        _span: sqlparser::tokenizer::Span,
    ) -> Result<Expr> {
        Ok(expr)
    }

    /// Lower a numeric literal as the dialect types it. The planner calls this
    /// for every numeric literal: an OraDB numeral is a NUMBER, and a
    /// PostgreSQL literal no native carrier holds exactly (a decimal whose
    /// digits exceed Decimal256 or whose exponent leaves Decimal's scale
    /// range, a radix integer wider than i128) is `numeric`.
    /// `unsigned_number` is the text as written, without its sign. `Ok(None)`
    /// keeps the default lowering.
    fn plan_number_literal(
        &self,
        _unsigned_number: &str,
        _negative: bool,
    ) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// Plan `expr::type`, the `::` cast of `expr`, a value already planned, to
    /// `data_type`, the type it names. `field` is the cast's target field as
    /// the expression planners receive it ([`RawCastExpr::field`]): the field
    /// the written type declares, with the type planner's reading of it. A
    /// dialect whose `::` reads a value through the type's text input while
    /// its CAST converts by other rules plans that input here: OraDB's CAST
    /// of a string to a datetime reads it under the session's NLS settings,
    /// and its `::` (a PostgreSQL client's typed literal) through the type's
    /// input. `Ok(None)`, the default, plans the `::` as the CAST it spells.
    fn plan_double_colon_cast(
        &self,
        _expr: Expr,
        _data_type: &DataType,
        _field: Option<FieldRef>,
    ) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// Attach embedding-owned identity to an explicit whole-row reference.
    /// `relation` is its range-table qualifier and `source` is what the range
    /// variable reads, before aliasing: a bound base relation, or a function
    /// that returns a declared composite type. Derived queries, CTEs, other
    /// functions and joined aliases have none. The columns of a FROM item of
    /// several functions, or with an ordinality column, are more than the
    /// type's attributes. Explicit ROW constructors do not call this
    /// hook, even when their fields match a relation's row shape.
    fn plan_whole_row_reference(
        &self,
        _relation: &TableReference,
        _source: Option<&WholeRowSource>,
        record: Expr,
        _schema: &DFSchema,
    ) -> Result<Expr> {
        Ok(record)
    }

    /// Compile a GRAPH_TABLE into the relational plan that computes it. The
    /// embedding knows the property graph's element tables, so it can type
    /// the COLUMNS clause and resolve those tables like any other relation
    /// of the statement. The default leaves the GraphTable node for a later
    /// rewrite.
    fn plan_graph_table(&self, graph_table: GraphTable) -> Result<LogicalPlan> {
        Ok(LogicalPlan::GraphTable(graph_table))
    }

    /// The row source of an XMLTABLE: one row for each item the row
    /// expression yields, holding each FOR ORDINALITY column's number and
    /// each other column's `value` (its conversion of the path result the
    /// source supplies as the text column `XmlTable::raw_column` names), the
    /// columns named and ordered as `table` declares them. The expressions
    /// read the FROM items before the XMLTABLE as outer references;
    /// `schema` holds those items. The embedding evaluates paths, so it
    /// decides what a path may say and how the context item, variables and
    /// path results are typed, and whether its dialect takes a DEFAULT
    /// namespace, `RETURNING SEQUENCE BY REF` and a clause without columns.
    fn plan_xml_table(
        &self,
        _table: XmlTable,
        _schema: &DFSchema,
    ) -> Result<LogicalPlan> {
        not_impl_err!("XMLTABLE needs an embedding that evaluates XML paths")
    }

    /// The schema a GRAPH_TABLE's WHERE and COLUMNS clauses are planned in:
    /// one qualifier per element variable of `patterns` (and per iterator
    /// variable of `row_limiting`), holding the properties that variable
    /// can read with their types. `None` plans the clauses untyped.
    fn graph_table_scope(
        &self,
        _graph_name: &TableReference,
        _patterns: &[GraphPattern],
        _row_limiting: Option<&RowLimiting>,
    ) -> Result<Option<DFSchema>> {
        Ok(None)
    }

    /// Resolve the durable identity of a relation before the planner records
    /// it in a [`TableScan`]. Most providers use the SQL-written reference
    /// verbatim. Providers that plan stored objects can qualify a bare name
    /// under the stored object's namespace so later optimizer/executor phases
    /// do not accidentally re-resolve it under the caller's namespace.
    fn resolve_table_reference(&self, name: TableReference) -> Result<TableReference> {
        Ok(name)
    }

    /// Gantry: the schema a schema name written to qualify a relation names,
    /// when the catalog reads the name as an alias. PostgreSQL's `pg_temp`
    /// names the session's own temporary schema (`LookupExplicitNamespace`),
    /// whatever `search_path` holds. `None`, the default, is the schema of the
    /// name as written, and so is the alias in a session with no temporary
    /// schema, where the relation it qualifies is missing.
    fn resolve_schema_alias(&self, _schema: &str) -> Option<String> {
        None
    }

    /// Gantry: the schema of the relation that `relation`, a name without one,
    /// names in a FROM clause or as the target of a write. A column reference
    /// that names a schema reads such a relation of that schema alone, as
    /// PostgreSQL's `refnameNamespaceItem` finds it. `None`, the default, is a
    /// relation whose schema the provider does not tell, which any schema
    /// names.
    fn relation_schema(&self, _relation: &TableReference) -> Result<Option<String>> {
        Ok(None)
    }

    /// Gantry: the session's temporary schema when a view is temporary,
    /// which a view whose name names no schema is created in. PostgreSQL's
    /// view is temporary when its statement declares it TEMPORARY
    /// (`declared_temporary`) or when `query`, its planned defining query,
    /// reads a temporary relation (`isQueryUsingTempRelation`). `None`, the
    /// default, is a permanent view.
    fn temporary_view_schema(
        &self,
        _declared_temporary: bool,
        _query: &LogicalPlan,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    /// Gantry: whether an item of a `WITH` list written without `RECURSIVE`
    /// is recursive when its query reads its own name, as Oracle's recursive
    /// subquery factoring is. Such a list keeps the plain list's scope: an
    /// item reads the items before it and, when it is recursive, itself.
    /// `false`, the default, is PostgreSQL's: only `WITH RECURSIVE` makes a
    /// list's items recursive.
    fn with_items_recurse_by_self_reference(&self) -> bool {
        false
    }

    /// Gantry: whether a call drops `argument`, a positional argument the
    /// planner planned from a bare parameter, from its argument list before
    /// the function is resolved. PostgreSQL drops a parameter of type `void`
    /// (`ParseFuncOrColumn`), which is how a driver binds the OUT placeholders
    /// of a call it cannot tell from IN ones; a named argument and the direct
    /// arguments of an ordered-set aggregate keep theirs. `false`, the
    /// default, keeps every argument.
    fn call_discards_argument(&self, _argument: &Expr) -> bool {
        false
    }

    /// Whether the planner plans a query to print it back as SQL rather than
    /// to execute it. Such a plan keeps each `WITH` list as written, as the
    /// nodes of [`crate::definition_plan`], instead of inlining its items
    /// into their references.
    fn plans_definitions_as_written(&self) -> bool {
        false
    }

    /// Gantry: whether the text being planned is a stored definition's rather
    /// than a statement's. Release 0.9.8 stored definitions that name a column
    /// a USING join merged by its name alone beside other columns of the name,
    /// which is ambiguous in a statement; the name means the merged column
    /// there. `false`, the default, plans every text as a statement's.
    fn reads_stored_text(&self) -> bool {
        false
    }

    /// How a locking clause's `OF` names resolve ([`LockOfNames`]).
    fn lock_of_names(&self) -> LockOfNames {
        LockOfNames::Relations
    }

    /// Returns a table by reference, if it exists
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>>;

    /// The source of a table read under `TABLESAMPLE`: its schema carries
    /// the row identity the predicate of [`Self::plan_table_sample`] reads.
    fn get_sampled_table_source(
        &self,
        name: TableReference,
    ) -> Result<Arc<dyn TableSource>> {
        self.get_table_source(name)
    }

    /// Refuse to read the relation `name`, whose source is `source`,
    /// `AS OF SYSTEM TIME`, unless it keeps the rows it had.
    fn check_historical_read(
        &self,
        name: &TableReference,
        _source: &dyn TableSource,
    ) -> Result<()> {
        refusal_err!(
            "0A000",
            "AS OF SYSTEM TIME is not supported for \"{}\"",
            name.table()
        )
    }

    /// How stale the statement lets the relation `name`, whose source is
    /// `source`, be: the meaning of the hints of its `WITH (hints)` clause.
    /// The default knows none that changes what a scan reads.
    fn plan_table_staleness(
        &self,
        _name: &TableReference,
        _source: &dyn TableSource,
        _hints: &[SQLExpr],
    ) -> Result<Option<TableScanStaleness>> {
        Ok(None)
    }

    /// Resolve the semantic row shape and selected properties copied by one
    /// `CREATE TABLE ... LIKE` clause.
    ///
    /// Keeping this at the provider boundary lets the SQL planner combine the
    /// returned fields with user-authored columns before it resolves table
    /// constraints, without reconstructing catalog state as parser AST.
    fn get_create_table_like_source(
        &self,
        _name: TableReference,
        _options: CreateTableLikeOptions,
    ) -> Result<CreateTableLikeSource> {
        not_impl_err!("CREATE TABLE LIKE is not supported by this table provider")
    }

    /// The query of the prepared statement `name` that
    /// `CREATE TABLE ... AS EXECUTE name(...)` creates its table from, as that
    /// statement was written. The planner plans it as the statement's
    /// defining query, in the statement's planner context, whose parameters
    /// are the prepared statement's: the embedding evaluates each `EXECUTE`
    /// argument and binds its value to its parameter, as `EXECUTE` does.
    /// PostgreSQL refuses a prepared statement that is not a query (42809).
    /// `None` when the statement creates no table: under `IF NOT EXISTS` it
    /// names an existing table, which PostgreSQL answers with a notice
    /// without looking the prepared statement up, and the statement plans as
    /// a CREATE TABLE with no defining query.
    fn get_create_table_as_execute_query(
        &self,
        _name: &Ident,
    ) -> Result<Option<Arc<SQLQuery>>> {
        not_impl_err!("CREATE TABLE ... AS EXECUTE is not supported")
    }

    /// The type of a column declared without one, which its generation
    /// expression determines (Oracle's virtual column `c [GENERATED ALWAYS]
    /// AS (expr)`): `expression` is that expression bound over the table's
    /// columns that declare their types, `schema`. The default is the
    /// expression's own field; a database gives the column the declaration
    /// its dialect derives for the expression.
    fn generation_expression_field(
        &self,
        expression: &Expr,
        schema: &DFSchema,
    ) -> Result<FieldRef> {
        expression.to_field(schema).map(|(_, field)| field)
    }

    /// The refusal a statement reports when binding a generation expression
    /// over its table's columns, `schema`, failed with `error`: a database
    /// whose relations carry system columns the row does not expose refuses
    /// a reference to one with an error of its own. The default is the
    /// binder's refusal.
    fn generation_reference_refusal(
        &self,
        error: DataFusionError,
        _schema: &DFSchema,
    ) -> DataFusionError {
        error
    }

    /// Map a failed partition-key column lookup to the embedding database's
    /// diagnostic. A named key and a reference inside an expression can
    /// have distinct diagnostics.
    fn partition_key_reference_refusal(
        &self,
        _error: &DataFusionError,
        _schema: &DFSchema,
        _named_column: bool,
    ) -> Option<DataFusionError> {
        None
    }

    /// Validate a bound partition value before the embedding engine
    /// evaluates it. The binding may report an unresolved reference.
    fn validate_partition_bound_expression(
        &self,
        expression: Result<Expr>,
        _schema: &DFSchema,
    ) -> Result<Expr> {
        expression
    }

    /// Build the engine-owned predicate for a physical table sample, over the
    /// scan of the source [`Self::get_sampled_table_source`] returned. The SQL
    /// planner owns clause parsing and expression typing; the table provider
    /// owns stable row identity and the sampling algorithm. A plan made to
    /// be printed ([`Self::plans_definitions_as_written`]) keeps the clause
    /// as a [`crate::definition_plan::SampledRelation`] instead.
    fn plan_table_sample(
        &self,
        _name: &TableReference,
        _method: TableSampleMethod,
        _percentage: Expr,
        _repeatable: Option<Expr>,
    ) -> Result<Expr> {
        not_impl_err!("TABLESAMPLE is not supported by this table provider")
    }

    /// A `TABLESAMPLE` argument coerced to `target` (`Float32` for the
    /// percentage, `Float64` for the seed), as PostgreSQL's parse analysis
    /// coerces it by assignment. An untyped constant takes the target type,
    /// read through that type's input while the clause is planned. A
    /// provider refuses an argument whose type has no such coercion; the
    /// default casts.
    fn plan_table_sample_argument(&self, value: Expr, target: &DataType) -> Result<Expr> {
        value.cast_to(target, &DFSchema::empty())
    }

    /// A window frame offset written as a parameter of unspecified type,
    /// typed `field`, the type its frame measures by
    /// ([`datafusion_expr::WindowFrameUnits::computed_offset_field`]), as
    /// PostgreSQL's `transformFrameOffset` coerces it. A provider that
    /// records the statement's parameter types records this one; the default
    /// types the placeholder alone.
    fn plan_untyped_frame_offset(
        &self,
        placeholder: &Placeholder,
        field: FieldRef,
    ) -> Result<Expr> {
        let mut typed = placeholder.clone();
        typed.field = Some(field);
        Ok(Expr::Placeholder(typed))
    }

    /// Error identity for attaching `TABLESAMPLE` to a CTE or another
    /// non-physical relation.
    fn table_sample_source_error(&self, name: &TableReference) -> DataFusionError {
        sqlstate_datafusion_err(
            "42809",
            format!(
                "TABLESAMPLE clause can only be applied to tables and materialized views, not \"{name}\""
            ),
        )
    }

    /// Resolve an unquoted SQL column identifier against a provider-owned
    /// schema when its physical field spelling is not the dialect's canonical
    /// spelling.
    ///
    /// The default preserves DataFusion's exact identifier semantics. Catalog
    /// providers can opt in for narrowly scoped virtual schemas whose field
    /// names are fixed by another database surface. A dialect's pseudocolumn
    /// carried by a relation's system column (Oracle's ROWID, the row's
    /// identity) answers here too, quoted or not, as the dialect folds it:
    /// it is asked only once no column of the written name is in scope.
    fn resolve_unquoted_column_name(
        &self,
        _identifier: &Ident,
        _schema: &DFSchema,
    ) -> Option<String> {
        None
    }

    /// Gantry: the SQL value function a bare name calls where no column,
    /// relation or variable in scope answers to it, when the dialect reads
    /// one there (an Oracle-compatible session reads PostgreSQL's
    /// `CURRENT_CATALOG`, which its parser does not reserve). The function
    /// takes no argument. `None`, the default, leaves the name an unresolved
    /// column, refused where it is bound.
    fn bare_name_value_function(&self, _name: &Ident) -> Option<Arc<ScalarUDF>> {
        None
    }

    /// Gantry: the function a qualified name written without parentheses
    /// calls where no column, PL variable or sequence pseudo-column answers
    /// to it, when the dialect calls one there (Oracle calls a function that
    /// takes no argument by `dbms_random.value` or `app.pkg.f`). `name` is
    /// the written parts, normalized as identifiers are and joined with `.`.
    /// The function takes no argument. `None`, the default, leaves the name
    /// an unresolved column, refused where it is bound.
    fn qualified_name_value_function(&self, _name: &str) -> Option<Arc<ScalarUDF>> {
        None
    }

    /// Gantry: the result column name an unaliased select-list item that
    /// reads the system column `field_name` takes, when that column carries a
    /// pseudocolumn of the dialect (Oracle's ROWID is a result column `ROWID`
    /// whichever system column carries the row's identity). `None`, the
    /// default, keeps the column's own name.
    fn system_column_output_name(&self, _field_name: &str) -> Option<String> {
        None
    }

    /// The output column name an unaliased select-list expression takes, when
    /// the dialect names one (PostgreSQL's `FigureColname`: `n::text` is `n`,
    /// `abs(x)` is `abs`). A bare name in ORDER BY or DISTINCT ON reads the
    /// output column it names before any input column, and GROUP BY reads it
    /// when no input column has the name, so these names take part in name
    /// resolution, not only in the result's column labels.
    ///
    /// The default names no unaliased expression: only aliases and column
    /// references name output columns.
    fn implicit_output_column_name(&self, _expr: &SQLExpr) -> Option<String> {
        None
    }

    /// Return the type of a file based on its extension (e.g. `.parquet`)
    ///
    /// This is used to plan `COPY` statements
    fn get_file_type(&self, _ext: &str) -> Result<Arc<dyn FileType>> {
        not_impl_err!("Registered file types are not supported")
    }

    /// Getter for a table function whose anonymous record shape is supplied
    /// by the call site's `AS (name type, ...)` column definition list.
    /// `variadic` says the call writes its last argument `VARIADIC`.
    /// `name_parts` are the parts of the written name, each as the dialect
    /// folds it, a quoted part whole: a part may itself contain a `.`.
    /// In a stored definition, record the selected SQL name, overload and
    /// coerced arguments in `definition`. The name of the FROM item itself
    /// remains the written function name.
    fn get_table_function_source_with_columns(
        &self,
        _name_parts: &[String],
        _args: Vec<Expr>,
        _variadic: bool,
        _argument_schema: &DFSchema,
        _column_definitions: &[FieldRef],
        _definition: Option<&mut FunctionRelationCall>,
    ) -> Result<Arc<dyn TableSource>> {
        not_impl_err!("Table Functions are not supported")
    }

    /// Whether the function written `name_parts` is a set-returning function:
    /// a call that produces rows rather than one value, wherever it is
    /// written. The planner asks by name alone, before any argument is
    /// planned.
    fn is_set_returning_function(&self, _name_parts: &[String]) -> bool {
        false
    }

    /// Whether the call of the function written `name_parts` with `args`,
    /// planned against `schema`, is a call of the set-returning function
    /// [`Self::is_set_returning_function`] answered for. A name can also be a
    /// function the arguments select in its place, which the call then plans
    /// as.
    fn set_returning_function_takes(
        &self,
        _name_parts: &[String],
        _args: &[Expr],
        _schema: &DFSchema,
    ) -> Result<bool> {
        Ok(true)
    }

    /// The row expansion of a set-returning function call, when the function
    /// expands as lists. The arguments were planned against `schema`, and
    /// `variadic` says the last one is written `VARIADIC`.
    /// `column_definitions` is the call's `AS (name type, ...)` list — `Some`
    /// (possibly empty) for a FROM item, `None` for a call in expression
    /// position, where no such list can be written. `Ok(None)` leaves the
    /// call to [`Self::get_table_function_source_with_columns`].
    /// For a FROM call retained in a definition, record the SQL binding
    /// in `definition` before expanding it into execution expressions.
    /// `name_parts` are the parts of the written name, as for
    /// [`Self::get_table_function_source_with_columns`].
    fn plan_set_returning_function(
        &self,
        _name_parts: &[String],
        _args: &[Expr],
        _variadic: bool,
        _schema: &DFSchema,
        _column_definitions: Option<&[FieldRef]>,
        _definition: Option<&mut FunctionRelationCall>,
    ) -> Result<Option<SetReturningColumns>> {
        Ok(None)
    }

    /// Gantry: the rows of Oracle's table collection expression
    /// `TABLE(collection)` over an operand that is no function call (a column
    /// of a FROM item before it, a bind, a subquery): the collection's
    /// elements, as lists the planner unnests. `collection` was planned with
    /// the FROM items before it as outer references, which `schema` holds.
    /// The default refuses the operand.
    fn plan_table_collection(
        &self,
        collection: Expr,
        _schema: &DFSchema,
    ) -> Result<SetReturningColumns> {
        not_impl_err!("TABLE() over the expression {collection} is not supported")
    }

    /// Gantry: the non-recursive term of a recursive query with the SQL
    /// output types it gives the work table, before a recursive term is
    /// planned over that.
    fn plan_recursive_seed(&self, seed: LogicalPlan) -> Result<LogicalPlan> {
        Ok(seed)
    }

    /// Gantry: the columns of the recursive query `name` as the UNION of its
    /// non-recursive term `seed` and its recursive term `term` resolves
    /// them. The dialect says whether they have to be the seed's, and
    /// refuses the query where they are not.
    fn plan_recursive_union(
        &self,
        _name: &str,
        _seed: &LogicalPlan,
        term: LogicalPlan,
    ) -> Result<RecursiveUnion> {
        Ok(RecursiveUnion::Settled(term))
    }

    /// Provides an intermediate table that is used to store the results of a CTE during execution
    ///
    /// CTE stands for "Common Table Expression"
    ///
    /// # Notes
    /// We don't directly implement this in [`SqlToRel`] as implementing this function
    /// often requires access to a table that contains
    /// execution-related types that can't be a direct dependency
    /// of the sql crate (for example [`CteWorkTable`]).
    ///
    /// The [`ContextProvider`] provides a way to "hide" this dependency.
    ///
    /// [`SqlToRel`]: https://docs.rs/datafusion/latest/datafusion/sql/planner/struct.SqlToRel.html
    /// [`CteWorkTable`]: https://docs.rs/datafusion/latest/datafusion/datasource/cte_worktable/struct.CteWorkTable.html
    fn create_cte_work_table(
        &self,
        _name: &str,
        _schema: SchemaRef,
    ) -> Result<Arc<dyn TableSource>> {
        not_impl_err!("Recursive CTE is not implemented")
    }

    /// Return [`ExprPlanner`] extensions for planning expressions
    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        &[]
    }

    /// Return [`RelationPlanner`] extensions for planning table factors
    fn get_relation_planners(&self) -> &[Arc<dyn RelationPlanner>] {
        &[]
    }

    /// Gantry: resolve a DML statement's target when it names an
    /// automatically updatable view whose write retargets onto its base
    /// relation. `Ok(None)` when the target is not such a view — including
    /// when an INSTEAD OF trigger or an INSTEAD rule owns the write, in
    /// which case the view stays the target. For a MERGE the view stays the
    /// target when a trigger owns every row action the arms declare. `Err`
    /// when the target is a view that cannot carry the write at all; the
    /// provider owns that error's identity. `written_columns` are the view
    /// columns the statement writes, as it names them: an UPDATE's SET
    /// columns, an INSERT's column list or, for an INSERT without one, every
    /// column of the view; a DELETE and a MERGE name none. The write is
    /// passed on through a view beneath the named one until it reaches a
    /// table or a view whose own triggers or rules take it. `rule_relation`
    /// is the catalog key of a relation on that way whose rules read the rows
    /// the statement writes: the target is then that relation, and `Ok(None)`
    /// when the statement names it.
    fn resolve_dml_view_target(
        &self,
        _table: &ObjectName,
        _event: DmlViewEvent,
        _written_columns: &[Ident],
        _rule_relation: Option<&str>,
    ) -> Result<Option<ViewDmlTarget>> {
        Ok(None)
    }

    /// Gantry: the partition `partition` of the table `table`, both as the
    /// statement names them after each other. `values` are those of a
    /// `PARTITION FOR (value, ...)`, planned over no row, or why they do not
    /// plan. The one place that says what such a pair names, and refuses one
    /// that names no partition.
    fn resolve_table_partition(
        &self,
        _table: &ObjectName,
        _partition: &TablePartition,
        _values: Result<Vec<Expr>>,
    ) -> Result<NamedTablePartition> {
        refusal_err!("0A000", "naming a partition of a table is not supported")
    }

    /// Gantry: how an INSERT into the partition
    /// [`Self::resolve_table_partition`] finds writes it: the partition is the
    /// relation written, so that a row its own bounds do not admit is refused,
    /// and the table is what the statement's names and the rights it needs are
    /// of.
    fn resolve_insert_partition(
        &self,
        _table: &ObjectName,
        _partition: &TablePartition,
        _values: Result<Vec<Expr>>,
    ) -> Result<ViewDmlTarget> {
        refusal_err!(
            "0A000",
            "INSERT into a partition of a table is not supported"
        )
    }

    /// Gantry: the columns of `relation`, the source of the relation a
    /// statement writes, that have a default of their own, where it is a view
    /// that takes the write itself: its triggers or its rules then read the
    /// default as the value of a column the statement leaves to it. Empty for
    /// any other relation, whose source has its defaults
    /// ([`TableSource::get_column_default`]), and for a view the write passes
    /// through ([`ViewDmlTarget::defaults`]).
    fn dml_view_defaults(
        &self,
        _relation: &dyn TableSource,
    ) -> Result<Vec<(String, BoundSqlExpression)>> {
        Ok(Vec::new())
    }

    /// Whether a view remains the DML target because an INSTEAD OF ROW
    /// trigger owns the event. UPDATE planning preserves the original row
    /// beside the projected NEW row when this is true.
    fn dml_view_uses_instead_of_trigger(
        &self,
        _table: &ObjectName,
        _event: DmlViewEvent,
    ) -> bool {
        false
    }

    /// Gantry: the generated columns of a DML target relation, or `None`
    /// when it has none. Drives write rejection and UPDATE-time
    /// recomputation in DML planning.
    fn dml_generated_columns(
        &self,
        _table: &ObjectName,
    ) -> Result<Option<DmlGeneratedColumns>> {
        Ok(None)
    }

    /// Gantry: the condition `WHERE CURRENT OF cursor` stands for in an
    /// UPDATE or DELETE of the table `table`, whose rows the statement reads
    /// under the relation name `relation`: the row identity of `table`
    /// (its primary key, or its hidden row id) equal to that of the row the
    /// cursor stands on, or the refusal of a cursor that stands on no row of
    /// `table`. The default knows no cursor.
    fn plan_current_of(
        &self,
        cursor: &Ident,
        _table: &TableReference,
        _relation: &TableReference,
    ) -> Result<Expr> {
        not_impl_err!("WHERE CURRENT OF {cursor} names no cursor this planner knows")
    }

    /// What the rewrite rules on the relation `statement` (an `INSERT`,
    /// `UPDATE` or `DELETE`) writes make of it; `None` when no rule fires.
    /// The planner applies them to a write a WITH query holds
    /// (`SqlToRel::plan_write_under_with`).
    fn dml_rules(
        &self,
        _statement: &sqlparser::ast::Statement,
    ) -> Result<Option<crate::rule_action::DmlRules>> {
        Ok(None)
    }

    /// The planner starts to bind text of a stored rewrite rule, its
    /// qualification or an action, within the statement that fires the rule.
    /// The provider reads names and constants as a stored definition's until
    /// the matching [`Self::leave_rule_text`]. The two nest.
    fn enter_rule_text(&self) {}

    /// The end of the rule text [`Self::enter_rule_text`] started.
    fn leave_rule_text(&self) {}

    /// `action`, the plan of an action of a rule on `relation`, reading and
    /// writing with the privileges of the rule's owner. `target_reads` are
    /// the columns of the relation it names that the statement that fired the
    /// rule reads.
    fn plan_rule_action_reads(
        &self,
        _relation: &str,
        _target_reads: &[String],
        action: LogicalPlan,
    ) -> Result<LogicalPlan> {
        Ok(action)
    }

    /// The key inference compares `expr`, planned over `schema`, the row of
    /// the target of an `INSERT ... ON CONFLICT`, by: a clause's element
    /// matches a unique index's key when their inference keys are equal,
    /// so two expressions that compute the same thing,
    /// however each was written and bound, must have one key. The default is
    /// the planned expression's whole structure.
    fn conflict_inference_key(&self, expr: &Expr, _schema: &DFSchema) -> Result<String> {
        Ok(format!("{expr:?}"))
    }

    /// Whether the inference clause admits only rows of a partial unique
    /// index. Providers with an implication proof can admit a stronger
    /// clause; by default only the same predicate is known to suffice.
    fn conflict_predicate_implies(
        &self,
        clause: &Expr,
        index: &Expr,
        schema: &DFSchema,
    ) -> Result<bool> {
        Ok(self.conflict_inference_key(clause, schema)?
            == self.conflict_inference_key(index, schema)?)
    }

    /// Provider-owned assignment coercion for semantic SQL types whose Arrow
    /// carrier alone cannot identify the conversion (for example a user
    /// `CREATE CAST ... AS ASSIGNMENT` into an enum). `Ok(None)` asks the SQL
    /// planner to use its ordinary Arrow coercion.
    fn plan_assignment_coercion(
        &self,
        _expr: &Expr,
        _target: &FieldRef,
        _schema: &DFSchema,
    ) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// Resolve provider-owned semantic types across a non-relational VALUES
    /// list before the Arrow carrier types establish its schema. An embedding
    /// can coerce unknown literals to a nominal type carried by another row.
    /// The default preserves ordinary DataFusion VALUES inference.
    fn plan_values_coercion(&self, rows: Vec<Vec<Expr>>) -> Result<Vec<Vec<Expr>>> {
        Ok(rows)
    }

    /// The left and right values of the column a USING or NATURAL join
    /// merges, `columns` over the join's `schema`, each converted to the type
    /// the merged column has. A value that needs no conversion is returned as
    /// it stands, which an inner join reads in preference to a converted one.
    /// `None` leaves the type to DataFusion's comparison coercion.
    fn plan_using_column_values(
        &self,
        _columns: [Expr; 2],
        _schema: &DFSchema,
    ) -> Result<Option<[Expr; 2]>> {
        Ok(None)
    }

    /// The select list of one query level, over `schema`, before its
    /// projection is built. `resolve_unknowns` says whether the level gives
    /// its untyped values a type of their own, as PostgreSQL's
    /// `resolveTargetListUnknowns` does: every level does except an input
    /// of a set operation and the source of INSERT ... SELECT, whose untyped
    /// values take the type their consumer gives them. Each returned item
    /// keeps the output name of the item it replaces. The default keeps the
    /// list.
    fn plan_target_list(
        &self,
        select_exprs: Vec<Expr>,
        _schema: &DFSchema,
        _resolve_unknowns: bool,
    ) -> Result<Vec<Expr>> {
        Ok(select_exprs)
    }

    /// The btree strategy that makes `operator` an ordering operator for
    /// `operand`, a sort key planned against `schema`, as PostgreSQL reads
    /// `ORDER BY operand USING operator`. `None` when the operator is no
    /// less-than or greater-than member of a btree operator family over the
    /// key's type. The default knows only the type's own `<` and `>`.
    fn ordering_operator(
        &self,
        operator: &str,
        _operand: &Expr,
        _schema: &DFSchema,
    ) -> Result<Option<OrderingOperator>> {
        Ok(match operator {
            "<" => Some(OrderingOperator {
                ascending: true,
                default_for_type: true,
                operator_oid: None,
                comparison: SortComparison::Native,
            }),
            ">" => Some(OrderingOperator {
                ascending: false,
                default_for_type: true,
                operator_oid: None,
                comparison: SortComparison::Native,
            }),
            _ => None,
        })
    }

    /// Bind an embedding's operator for `left op ANY/ALL (source)` before
    /// the native operator is chosen. The source is already planned.
    fn plan_quantified_operator(
        &self,
        _operator: &BinaryOperator,
        left: Expr,
        source: QuantifiedSource,
        _all: bool,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<(Expr, QuantifiedSource)>> {
        Ok(PlannerResult::Original((left, source)))
    }

    /// Gantry: `needle [NOT] IN (members)`, its values planned. It compares
    /// the needle with each member by `=` (by `<>`) without writing the
    /// operator, which an embedding looks up for it as PostgreSQL does. The
    /// list as it comes back is one whose own node makes the comparisons.
    fn plan_in_list(
        &self,
        list: InList,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<InList>> {
        Ok(PlannerResult::Original(list))
    }

    /// Gantry: `needle [NOT] IN (subquery)`, which is `needle = ANY
    /// (subquery)`, as [`Self::plan_in_list`] is asked of a list.
    fn plan_in_subquery(
        &self,
        membership: InSubquery,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<InSubquery>> {
        Ok(PlannerResult::Original(membership))
    }

    /// Gantry: `left IS [NOT] DISTINCT FROM right`, which compares by `=`,
    /// before the expression planners plan it over the operands that come
    /// back.
    fn plan_distinct_comparison(
        &self,
        comparison: RawDistinctFromExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawDistinctFromExpr>> {
        Ok(PlannerResult::Original(comparison))
    }

    /// Gantry: `CASE operand WHEN value THEN ...`, which compares the operand
    /// with each value by `=`, before the expression planners plan it over
    /// the operand and the values that come back. A searched CASE compares
    /// nothing and is not asked about.
    fn plan_simple_case(
        &self,
        case: RawCaseExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawCaseExpr>> {
        Ok(PlannerResult::Original(case))
    }

    /// Gantry: a call of `function`, its arguments planned, where the
    /// function compares them by `=`, as `NULLIF` does.
    fn plan_comparing_call(
        &self,
        _function: &Arc<ScalarUDF>,
        args: Vec<Expr>,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Gantry: whether two rows meet in a USING or NATURAL join exactly when
    /// their values of `columns`, in the type of the column the join merges
    /// them in, are equal. Where `=` between the two columns decides otherwise,
    /// it is the join's condition instead of a pair of its keys.
    fn using_keys_decide(
        &self,
        _columns: [&Expr; 2],
        _schema: &DFSchema,
    ) -> Result<bool> {
        Ok(true)
    }

    /// Resolve provider-owned semantic types across the two inputs of a set
    /// operation (UNION, INTERSECT, EXCEPT, a recursive CTE's terms) before
    /// the Arrow carrier types establish its schema. An embedding can cast a
    /// column to the type PostgreSQL's common-type rules pick for it, or read
    /// an untyped literal in it. `op` names the operation, as PostgreSQL's
    /// "UNION types integer and text cannot be matched" does. The default
    /// keeps both inputs.
    fn plan_set_operation_inputs(
        &self,
        _op: SetOperator,
        left: LogicalPlan,
        right: LogicalPlan,
    ) -> Result<(LogicalPlan, LogicalPlan)> {
        Ok((left, right))
    }

    /// Gantry: whether an INSERT (or a MERGE's INSERT) written without a
    /// column list targets every column of its relation whatever its
    /// source's width, as Oracle's does: a narrower source row is then
    /// refused ([`Self::insert_width_error`]). `false` lets a narrower row
    /// write the leading columns and leave the rest their defaults, as
    /// PostgreSQL's does.
    fn insert_targets_every_column(&self) -> bool {
        false
    }

    /// Gantry: the refusal of an assignment to the part of `column` that `path`
    /// leads to, which no planner took, where the types of the column have no
    /// such part.
    fn missing_part_refusal(
        &self,
        _column: &Field,
        _path: &[AssignmentStep],
    ) -> Option<DataFusionError> {
        None
    }

    /// Gantry: the refusal of a dotted name of a `SET` list, `name` being its
    /// names as the dialect reads them, that reaches no field of a column,
    /// where the dialect words it by the whole name written and reaches a
    /// field only through an alias of the target, as Oracle does (ORA-00904).
    /// `None` reads the field, as PostgreSQL does.
    fn unresolved_set_target_refusal(&self, _name: &[String]) -> Option<DataFusionError> {
        None
    }

    /// Gantry: the refusal of a name in the one row of an INSERT's VALUES that
    /// names no value, where the dialect words it apart from an unknown name
    /// elsewhere, as Oracle does (ORA-00984). `None` refuses it as an unknown
    /// column.
    fn inserted_name_refusal(&self) -> Option<DataFusionError> {
        None
    }

    /// Gantry: the refusal of a column list of an INSERT that names a field of
    /// a column, where the dialect takes only column names there.
    fn inserted_part_refusal(&self) -> Option<DataFusionError> {
        None
    }

    /// Gantry: the refusal of a `SET` list that assigns a column, or a field
    /// of one, twice, where the dialect words it itself. `None` refuses a
    /// column assigned twice as PostgreSQL does, and lets the values of its
    /// parts apply in turn.
    fn repeated_assignment_refusal(&self) -> Option<DataFusionError> {
        None
    }

    /// Gantry: the refusal of a `DEFAULT` that a statement writes for a column
    /// of `table`, the relation it names, where that relation takes none, as
    /// Oracle's views. `None` where the column's default is written.
    fn explicit_default_refusal(
        &self,
        _table: &ObjectName,
    ) -> Result<Option<DataFusionError>> {
        Ok(None)
    }

    /// Gantry: whether a cast of a value of the field `from` to the type of
    /// the field `to` is the value itself, since both are of one type, as
    /// PostgreSQL drops such a cast where it reads the statement.
    fn cast_keeps_type(&self, from: &Field, to: &Field) -> bool {
        from.data_type() == to.data_type() && from.metadata() == to.metadata()
    }

    /// Gantry: whether a dotted name of a `SET` list, whose first name is
    /// both the name of the statement's target and of a column of it, names a
    /// column of the target, as Oracle reads it (`UPDATE t d SET d.v = 1`
    /// writes `v` also where `t` has a column `d`). `false` reads a field of
    /// the column, as PostgreSQL does.
    fn set_target_name_before_column(&self) -> bool {
        false
    }

    /// Gantry: the identifier an argument of Oracle's
    /// `IGNORE_ROW_ON_DUPKEY_INDEX` hint names, `text` folded as the dialect
    /// folds an identifier written that way (`quoted` when it is written in
    /// double quotes), when the dialect gives the hint its meaning: an INSERT
    /// naming it skips each row whose key the hint's unique index already
    /// holds. `None`, the default, for a dialect in which the hint is a
    /// comment.
    fn dupkey_hint_identifier(&self, _text: &str, _quoted: bool) -> Option<String> {
        None
    }

    /// Bind catalog names that a column default resolves in its consuming
    /// statement. Looking up the table or a supplied column is not a use.
    fn bind_column_default(&self, expression: Expr) -> Result<Expr> {
        Ok(expression)
    }

    /// Gantry: the sequence `expr` draws the next value of, when the dialect
    /// draws a sequence once per row of a statement, every NEXTVAL of one
    /// sequence in one row being one value, as Oracle does. The planner then
    /// draws each such sequence once per source row of a MERGE or a
    /// multitable INSERT, whose rows are their source's, whatever the row's
    /// action. `None`, the default, for a dialect whose sequence function
    /// draws at each call (PostgreSQL's `nextval`), and for any expression
    /// that draws no sequence.
    fn row_sequence_draw(&self, _expr: &Expr) -> Option<String> {
        None
    }

    /// Gantry: whether window frame offsets are Oracle's: an offset may read
    /// columns of the row, each row then framed by its own offset value, and
    /// an offset of any type that converts to a number is one. `false` reads
    /// them as PostgreSQL does: an offset that reads a column of the row is
    /// SQLSTATE 42P10, and a text offset of a ROWS or GROUPS frame 42804.
    fn frame_offsets_read_rows(&self) -> bool {
        false
    }

    /// Gantry: whether constant ORDER BY and GROUP BY items name select-list
    /// positions as Oracle reads them: an ORDER BY numeric literal, also in
    /// parentheses or under unary plus, names the position its value
    /// truncates to (ORA-01785 when it names none), and no GROUP BY item is a
    /// position. `false` reads them as PostgreSQL does
    /// (`findTargetlistEntrySQL92`).
    fn oracle_select_list_positions(&self) -> bool {
        false
    }

    /// Gantry: whether a function written without parentheses (`USER`,
    /// `SYSDATE`) gives way to a PL variable of that name. Oracle reads the
    /// variable; PostgreSQL reads the function.
    fn niladic_functions_yield_to_pl_variables(&self) -> bool {
        false
    }

    /// Gantry: the counter column of Oracle's ROWNUM pseudocolumn, when the
    /// dialect has it. A query block that writes an unquoted, unqualified
    /// identifier normalizing to this field's name, and whose FROM clause
    /// provides no column of that name, numbers its rows as they pass its
    /// WHERE clause: the rows go through a row counter
    /// ([`RowCounter`](datafusion_expr::logical_plan::row_counter::RowCounter))
    /// whose counter column is this field, and the block's other clauses
    /// read it as a column. The field's type is the number's type (Oracle's
    /// NUMBER). `None`, the default, for
    /// a dialect without the pseudocolumn.
    fn query_block_row_number_field(&self) -> Option<FieldRef> {
        None
    }

    /// Gantry: the type of the numbers Oracle's hierarchical query gives a
    /// row (LEVEL, CONNECT_BY_ISLEAF, CONNECT_BY_ISCYCLE: Oracle's NUMBER),
    /// when the dialect has
    /// hierarchical queries. A query block with START WITH / CONNECT BY
    /// connects its rows through a
    /// [`ConnectBy`](datafusion_expr::logical_plan::connect_by::ConnectBy).
    /// `None`, the default, for a dialect without them, which refuses the
    /// clauses.
    fn hierarchical_number_field(&self) -> Option<FieldRef> {
        None
    }

    /// Gantry: whether a call of the function named `name` (each part as
    /// the dialect folds it) is Oracle's `SYS_CONNECT_BY_PATH`, the path
    /// operation of a hierarchical query, as the dialect's catalog resolves
    /// the name. `false`, the default, for a dialect without it.
    fn names_hierarchical_path_function(&self, _name: &[String]) -> bool {
        false
    }

    /// Gantry: whether HAVING reads the select list's output names (Oracle,
    /// and DataFusion, the default) or only the FROM clause's columns
    /// (PostgreSQL, where an output alias in HAVING names no column and a
    /// PL variable of that name is read instead).
    fn having_reads_output_names(&self) -> bool {
        true
    }

    /// Gantry: whether a qualified column name also reads the fields of a
    /// column: `column.field`, `relation.column.field`, as DataFusion (the
    /// default) reads a struct column's fields and Oracle an object column's
    /// attributes. `false` reads a name as PostgreSQL's `transformColumnRef`
    /// does: two to four parts are only `[[catalog.]schema.]relation.column`,
    /// more are refused, and a column's field is written `(column).field`.
    fn qualified_names_read_fields(&self) -> bool {
        true
    }

    /// Gantry: whether `catalog`, written as the first part of a four-part
    /// column reference, names the database the statement runs in.
    /// PostgreSQL checks it before it looks for the relation, and refuses
    /// another database's name ("cross-database references are not
    /// implemented", 0A000). The default admits any name.
    fn names_current_catalog(&self, _catalog: &str) -> bool {
        true
    }

    /// Gantry: the collation a `COLLATE collation` clause names, applied to
    /// a value of `operand`'s type, as the dialect's catalog resolves it:
    /// `Some` is the constant naming the collation's identity (with whatever
    /// metadata identifies the catalog object), which the planned clause
    /// carries in place of the name; `None` keeps the name as written. A
    /// refusal (a type without collations, a name that resolves to no
    /// collation) is located at the name. The default resolves nothing.
    fn resolve_collation(
        &self,
        collation: &ObjectName,
        operand: &Field,
    ) -> Result<Option<Expr>> {
        let _ = (collation, operand);
        Ok(None)
    }

    /// Gantry: the count `count` a row-limiting clause writes for `bound`,
    /// as the dialect reads it. The plan holds the result, which is
    /// evaluated once per execution of the query, whatever `count` reads (a
    /// literal, a bind parameter, an expression or a scalar subquery). The
    /// default keeps the count as written, for the Limit's own typing:
    /// PostgreSQL's, which assigns it to bigint (rounding a fraction),
    /// refuses a negative count and bounds nothing for NULL. Oracle reads a
    /// count as a NUMBER and `FLOOR`s it: an
    /// [`RowLimitingBound::Offset`] is `max(FLOOR(n), 0)` and a NULL one
    /// skips every row; a [`RowLimitingBound::Rows`] count is
    /// `max(FLOOR(n), 0)` and a NULL one keeps no row; a
    /// [`RowLimitingBound::TiedRows`] count is `FLOOR(n)`, negative or NULL
    /// as it is. A `FETCH FIRST n PERCENT` percentage is not a count and is
    /// not passed here.
    fn plan_row_limiting_count(
        &self,
        count: Expr,
        _bound: RowLimitingBound,
    ) -> Result<Expr> {
        Ok(count)
    }

    /// Gantry: how `FETCH FIRST n ROWS WITH TIES` keeps rows.
    fn row_limiting_ties(&self) -> RowLimitingTies {
        RowLimitingTies::LastKeptRow
    }

    /// Gantry: the refusal of an INSERT whose source rows are `source_width`
    /// values wide for its `target_width` target columns.
    fn insert_width_error(
        &self,
        source_width: usize,
        target_width: usize,
    ) -> DataFusionError {
        sqlstate_datafusion_err(
            "42601",
            if source_width > target_width {
                "INSERT has more expressions than target columns"
            } else {
                "INSERT has more target columns than expressions"
            },
        )
    }

    /// Gantry: construct the host's error for a statement that inserts a
    /// non-DEFAULT value into a generated column (`insert`), or updates one to
    /// anything but DEFAULT (`!insert`).
    fn generated_column_write_error(
        &self,
        column: &str,
        insert: bool,
    ) -> DataFusionError {
        sqlstate_datafusion_err_with_detail(
            "428C9",
            if insert {
                format!("cannot insert a non-DEFAULT value into column \"{column}\"")
            } else {
                format!("column \"{column}\" can only be updated to DEFAULT")
            },
            format!("Column \"{column}\" is a generated column."),
        )
    }

    /// Gantry: construct the host's error for a statement that writes a
    /// non-DEFAULT value to a `GENERATED ALWAYS AS IDENTITY` column without
    /// `OVERRIDING SYSTEM VALUE` (`insert`), or updates one to anything but
    /// DEFAULT (`!insert`).
    fn identity_column_write_error(
        &self,
        _table_name: &str,
        column: &str,
        insert: bool,
    ) -> DataFusionError {
        sqlstate_datafusion_err_with_detail(
            "428C9",
            if insert {
                format!("cannot insert a non-DEFAULT value into column \"{column}\"")
            } else {
                format!("column \"{column}\" can only be updated to DEFAULT")
            },
            format!(
                "Column \"{column}\" is an identity column defined as GENERATED ALWAYS."
            ),
        )
    }

    /// Gantry: the attribute names of the object type of `value`, in order,
    /// when the INSERT target whose schema is `table_schema` is an object
    /// table of that type. A VALUES row of one such value then supplies the
    /// whole row, each attribute writing the column of its name. `None` when
    /// the target is no object table of the value's type.
    fn object_table_row_attributes(
        &self,
        _table_schema: &Schema,
        _value: &DataType,
    ) -> Option<Vec<String>> {
        None
    }

    /// Gantry: construct the host's error for a view-write failure the SQL
    /// planner detects while retargeting a statement onto the view's base
    /// relation.
    fn dml_view_error(&self, error: ViewDmlError<'_>) -> DataFusionError {
        match error {
            ViewDmlError::ColumnNotUpdatable {
                verb,
                view_name,
                column,
            } => sqlstate_datafusion_err(
                "0A000",
                format!("cannot {verb} column \"{column}\" of view \"{view_name}\""),
            ),
        }
    }

    /// Return [`TypePlanner`] extensions for planning data types
    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        None
    }

    /// Lower a literal with an embedding-owned type or execution carrier.
    /// The parser has already decoded the value; `None` keeps the ordinary
    /// SQL planner lowering, including its unsupported-literal diagnostics.
    fn plan_literal_value(&self, _value: &Value) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// Lower a typed literal before the default value-and-cast conversion.
    /// Unlike an explicit CAST, the original literal retains its source type
    /// and provenance. Returning `None` preserves ordinary typed literals,
    /// including typed parameter placeholders.
    fn plan_typed_literal(
        &self,
        _literal: &sqlparser::ast::TypedString,
    ) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// Return the scalar function with a given name, if any
    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>>;

    /// Plan Oracle's conversion with a lazy DEFAULT. Only CAST has a written
    /// target; the other conversions take their types from the named routine.
    fn plan_conversion_default(
        &self,
        _name: &str,
        _target: Option<FieldRef>,
        _args: Vec<Expr>,
        _default: Expr,
        _schema: &DFSchema,
    ) -> Result<Expr> {
        not_impl_err!("DEFAULT ON CONVERSION ERROR requires an Oracle conversion planner")
    }

    /// Bind embedding-owned member call syntax before ordinary overload,
    /// named-argument and default resolution. An explicit receiver is supplied
    /// for a method step in a compound expression, otherwise it is absent.
    fn rewrite_function_call(
        &self,
        _function: &SQLFunction,
        _receiver: Option<&SQLExpr>,
        _schema: &DFSchema,
        _resolve: &mut dyn FnMut(&SQLExpr) -> Result<Expr>,
    ) -> Result<Option<SQLFunction>> {
        Ok(None)
    }

    /// Preserve a single-evaluation null-matching selection when an embedding's
    /// nominal values require a prepared comparison rather than scalar equality.
    fn plan_null_matching_case(
        &self,
        _subject: &Expr,
        _pairs: &[(Expr, Expr)],
        _otherwise: Option<&Expr>,
        _schema: &DFSchema,
    ) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// The name [`Self::get_function_meta`], [`Self::get_aggregate_meta`] and
    /// [`Self::get_window_meta`] are asked for a call written with the name
    /// `name_parts` (each part as the identifier folding read it). A part can
    /// hold a dot, so a registry that joins them decides how.
    fn function_key(&self, name_parts: &[String]) -> String {
        name_parts.join(".")
    }

    /// Whether a call written with the name `name_parts` (each part as the
    /// identifier folding read it, a quoted part as written) may resolve to
    /// a function at all. A dialect whose object names are not the engine's
    /// registry keys says no for a name that names no object there (OraDB:
    /// a quoted `"substr"` names no built-in), and the call is then the
    /// undefined function [`Self::undefined_function_error`] reports, before
    /// any function family or name-dispatched form reads it.
    fn function_name_may_resolve(&self, _name_parts: &[String]) -> bool {
        true
    }

    /// Shape a missing-function error after scalar, aggregate, window and
    /// set-returning resolution have failed. Arguments retain their written
    /// types and unknown-literal identities; they are lowered only when the
    /// error reads them. `name_parts` are the parts of the call's name as the
    /// identifier folding read them, a quoted part as written. The default,
    /// and the report a `None` leaves in place, is
    /// [`undefined_function_error`].
    fn undefined_function_error(
        &self,
        name_parts: &[String],
        args: &mut dyn FnMut() -> Result<Vec<Expr>>,
        schema: &DFSchema,
    ) -> Result<Option<DataFusionError>> {
        undefined_function_error(name_parts, &args()?, schema).map(Some)
    }

    /// Word the refusal of a call written `name_parts` that `function`, the
    /// function the name resolved to, does not take: `failure` is what its
    /// signature matching or its own coercion raised, `args` the call's
    /// positional arguments. The default is the failure as raised, named by
    /// the written name.
    fn function_call_error(
        &self,
        name_parts: &[String],
        failure: &FunctionCallFailure,
        _function: &ScalarUDF,
        _args: &[Expr],
        _schema: &DFSchema,
    ) -> Result<DataFusionError> {
        Ok(function_call_err(FunctionCallFailure {
            name_parts: name_parts.to_vec(),
            ..failure.clone()
        }))
    }

    /// Shape the error of a call of `name` that names its arguments where
    /// the function declares no parameter names for them to match. `args` are
    /// the call's lowered arguments and `argument_names` the name each was
    /// written with. `None` keeps the ordinary diagnostic.
    fn undeclared_argument_names_error(
        &self,
        _name: &str,
        _args: &[Expr],
        _argument_names: &[Option<String>],
        _schema: &DFSchema,
    ) -> Result<Option<DataFusionError>> {
        Ok(None)
    }

    /// Bind a call to the routine it runs, over every kind of routine the
    /// database's catalog holds under the name: the schemas the name is
    /// looked up in, the arguments' types and the names they are written
    /// with choose one, as PostgreSQL's `ParseFuncOrColumn` does.
    /// `name_parts` are the parts of the name as the identifier folding read
    /// them, `call` holds the arguments, planned against `schema`, and
    /// `argument_names` the name each is written with.
    ///
    /// A bound call takes what it needs out of `call.args`; one that
    /// [`BoundCall`] gives no arguments leaves them there. The error is the
    /// refusal of a call no routine takes, or of a clause the routine's kind
    /// does not take. `None` is a name the catalog holds no routine of, or a
    /// call with an argument `schema` cannot type: the lookups by name below
    /// plan it.
    fn bind_routine_call(
        &self,
        _name_parts: &[String],
        _call: &mut RawCallForm,
        _argument_names: &[Option<String>],
        _schema: &DFSchema,
    ) -> Result<Option<BoundCall>> {
        Ok(None)
    }

    /// Resolve a named call when overloads have distinct parameter lists.
    /// Arguments have already been lowered against `schema`; the provider may
    /// select a concrete overload and return its positional arguments. `None`
    /// retains the ordinary signature-based named-argument resolution.
    fn plan_named_scalar_function(
        &self,
        _function: &Arc<ScalarUDF>,
        _args: &[Expr],
        _argument_names: &[Option<String>],
        _schema: &DFSchema,
    ) -> Result<Option<(Arc<ScalarUDF>, Vec<Expr>)>> {
        Ok(None)
    }

    /// Return the aggregate function with a given name, if any
    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>>;

    /// The implementation of a SQL/JSON grammar form planned as a scalar
    /// call ([`SqlJsonFunction`]). It is no function an ordinary call
    /// resolves: `None` means the embedding does not implement the form.
    fn get_sql_json_function(
        &self,
        _function: SqlJsonFunction,
    ) -> Option<Arc<ScalarUDF>> {
        None
    }

    /// The implementation of the `IS JSON [item type] [WITH UNIQUE KEYS]`
    /// predicate over the tested value. It is no function an ordinary call
    /// resolves: `None` means the embedding does not implement the predicate.
    fn get_sql_json_predicate(
        &self,
        _item_type: SqlJsonItemType,
        _unique_keys: bool,
    ) -> Option<Arc<ScalarUDF>> {
        None
    }

    /// How a call naming `keyword` unqualified is read where the spelling is
    /// no grammar form: `quoted` is the identifier as written when the name
    /// is quoted (which quoted identifiers name the keyword is the dialect's
    /// case rule), `None` for the unquoted `json_object(...)` without
    /// SQL/JSON clauses. A dialect's data, which the embedding owns; an error
    /// refuses the spelling. By default the call is an ordinary one.
    fn sql_json_keyword_call(
        &self,
        _keyword: SqlJsonKeyword,
        _quoted: Option<&str>,
    ) -> Result<SqlJsonKeywordCall> {
        Ok(SqlJsonKeywordCall::Call)
    }

    /// The implementation of a SQL/JSON aggregate form
    /// ([`SqlJsonAggregate`]). It is no function an ordinary call resolves:
    /// `None` means the embedding does not implement the form.
    fn get_sql_json_aggregate(
        &self,
        _aggregate: SqlJsonAggregate,
    ) -> Option<Arc<AggregateUDF>> {
        None
    }

    /// Return the window function with a given name, if any
    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>>;

    /// Return the system/user-defined variable type, if any
    ///
    /// A user defined variable is typically accessed via `@var_name`
    fn get_variable_type(&self, variable_names: &[String]) -> Option<DataType>;

    /// Return metadata about a system/user-defined variable, if any.
    ///
    /// By default, this wraps [`Self::get_variable_type`] in an Arrow [`Field`]
    /// with nullable set to `true` and no metadata. Implementations that can
    /// provide richer information (such as nullability or extension metadata)
    /// should override this method.
    fn get_variable_field(&self, variable_names: &[String]) -> Option<FieldRef> {
        self.get_variable_type(variable_names)
            .map(|data_type| data_type.into_nullable_field_ref())
    }

    /// Gantry: the variable of the PL unit whose statement is being planned
    /// that the name `parts` denotes: a bare name, or a name qualified by a
    /// block label or by the routine's name (`blk.v`, `proc.p`). The planner
    /// asks for every name it resolves as a column reference and reads the
    /// answer against the columns in scope by its [`PlVariablePrecedence`].
    /// The default answers no name: a statement outside a PL unit has no
    /// variables.
    fn pl_variable(&self, _parts: &[Ident]) -> Result<Option<PlVariable>> {
        Ok(None)
    }

    /// Gantry: the fields a statement reads of a variable ([`Self::pl_variable`])
    /// of the type `declared` under the variable's name (`rec.f`, `rec.*`), in
    /// their order; `None` for a variable that is no record. The default knows
    /// the records whose carrier is the struct of their fields.
    fn pl_record_fields(&self, declared: &Field) -> Option<Fields> {
        match declared.data_type() {
            DataType::Struct(members) => Some(members.clone()),
            _ => None,
        }
    }

    /// Gantry: the typed bind of `expr` when it is one of the expressions
    /// of the PL unit whose statement is being planned: an element of the
    /// unit's collection (`v(i)`, `v(i).f`, `v(i)(j)`), or an identifier or
    /// attribute the unit supplies. PL/SQL evaluates such an expression itself
    /// before the statement runs and the statement reads it as one bind, so
    /// the unit answers by where `expr` is written, never by what its names
    /// would denote in SQL. The planner asks before planning any expression
    /// as SQL. The default answers no expression: a statement outside a PL
    /// unit has none.
    fn pl_unit_expression(&self, _expr: &SQLExpr) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// Gantry: the sequence pseudo-column the qualified name `ids` denotes,
    /// asked only once no column of a query level in scope and no PL variable
    /// answers to the name: Oracle's `seq.NEXTVAL` and `schema.seq.CURRVAL`,
    /// where the qualifier names a sequence or a synonym of one. An error for
    /// a pseudo-column whose qualifier names no sequence. The default answers
    /// no name: a dialect without sequence pseudo-columns.
    fn sequence_pseudo_column(&self, _ids: &[Ident]) -> Result<Option<Expr>> {
        Ok(None)
    }

    /// Return overall configuration options
    fn options(&self) -> &ConfigOptions;

    /// Return all scalar function names
    fn udf_names(&self) -> Vec<String>;

    /// Return all aggregate function names
    fn udaf_names(&self) -> Vec<String>;

    /// Return all window function names
    fn udwf_names(&self) -> Vec<String>;
}

/// Customize planning of SQL AST expressions to [`Expr`]s
pub trait ExprPlanner: Debug + Send + Sync {
    /// Plan the binary operation between two expressions, returns original
    /// BinaryExpr if not possible
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Resolve a prefix operator over its operand: type an untyped operand,
    /// take a value of a type derived from the operator's operand type (a
    /// domain) as that type, and refuse a type that declares no such
    /// operator (PostgreSQL 42883 "operator does not exist: <op> <type>").
    ///
    /// `Planned` supplies the whole expression, including when a declared
    /// operator shares its symbol with a built-in one. `Original` passes
    /// the operand to the remaining planners and the default operator.
    /// `#`, `@-@`, `?-`, `?|` and `!!` have no default implementation.
    fn plan_prefix_operand(
        &self,
        _op: &UnaryOperator,
        operand: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(operand))
    }

    /// Plan `operand IS NULL` (`negated` false) or `operand IS NOT NULL`
    /// (`negated` true) over the planned operand, which the result must
    /// evaluate once. An embedding whose row values test their fields (SQL's
    /// row null test: `IS NULL` when the value or every field is NULL,
    /// `IS NOT NULL` when the value and every field are not) plans the test
    /// of a row-typed operand here. The default keeps the operand for the
    /// test of the value itself ([`Expr::IsNull`], [`Expr::IsNotNull`]).
    fn plan_null_test(
        &self,
        operand: Expr,
        _negated: bool,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(operand))
    }

    /// Gantry: the elements Oracle's `element MEMBER OF collection` compares
    /// `element` with, as a list expression over the planned `collection`:
    /// the condition is `element = ANY` over that list, so a NULL list makes
    /// it NULL and an empty one FALSE. A planner refuses an operand that is
    /// no collection the condition takes. The default plans nothing; with no
    /// planner the condition is refused.
    fn plan_collection_elements(
        &self,
        collection: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(collection))
    }

    /// Gantry: plan Oracle's `operand IS DANGLING` over the planned operand,
    /// which the result must evaluate once: whether the object a REF
    /// addresses no longer exists, NULL for a NULL REF. `IS NOT DANGLING` is
    /// the negation of the planned test. A planner refuses an operand that is
    /// no REF. The default plans nothing; with no planner the predicate is
    /// refused.
    fn plan_dangling_test(
        &self,
        operand: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(operand))
    }

    /// Gantry: plan `timestamp AT TIME ZONE zone` over the planned operands,
    /// when the dialect gives the operator a meaning of its own for the
    /// operand's type (Oracle's moves a TIMESTAMP or TIMESTAMP WITH TIME ZONE
    /// to the zone and refuses a DATE). Each operand is evaluated once. The
    /// default returns the operands, which are then planned as PostgreSQL's
    /// `timezone(zone, timestamp)` when the catalog provides that function.
    fn plan_at_time_zone(
        &self,
        timestamp: Expr,
        zone: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<(Expr, Expr)>> {
        Ok(PlannerResult::Original((timestamp, zone)))
    }

    /// Plan the field access expression, such as `foo.bar`
    ///
    /// returns original [`RawFieldAccessExpr`] if not possible
    fn plan_field_access(
        &self,
        expr: RawFieldAccessExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawFieldAccessExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plan a run of subscripts written together on one value, such as
    /// `a[1][2]` or `a[1:2][3]`. PostgreSQL applies such a run to the value at
    /// once, not one subscript to the result of the one before: `a[1][2]`
    /// reads the element at `(1, 2)` of a two-dimensional value, and a slice
    /// anywhere in the run makes the whole run one slice.
    ///
    /// Returns the original run if not possible; each subscript is then
    /// planned on its own by [`Self::plan_field_access`].
    fn plan_subscripts(
        &self,
        expr: RawSubscriptExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawSubscriptExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plan an array literal, such as `[1, 2, 3]`
    ///
    /// Returns original expression arguments if not possible
    fn plan_array_literal(
        &self,
        exprs: Vec<Expr>,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(exprs))
    }

    /// Plan `expr`, a value over `schema`, as an element of the array an
    /// `ARRAY[...]` or `ARRAY(SELECT ...)` constructor makes of it. The type
    /// of the array follows the planned element.
    ///
    /// Returns the original expression where an array holds the value as it is.
    fn plan_array_element(
        &self,
        expr: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plan a `POSITION` expression, such as `POSITION(<expr> in <expr>)`
    ///
    /// Returns original expression arguments if not possible
    fn plan_position(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Plan a dictionary literal, such as `{ key: value, ...}`
    ///
    /// Returns original expression arguments if not possible
    fn plan_dictionary_literal(
        &self,
        expr: RawDictionaryExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawDictionaryExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plan an extract expression, such as`EXTRACT(month FROM foo)`
    ///
    /// Returns original expression arguments if not possible
    fn plan_extract(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Plan an substring expression, such as `SUBSTRING(<expr> [FROM <expr>] [FOR <expr>])`
    ///
    /// Returns original expression arguments if not possible
    fn plan_substring(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Plan the arguments of a call to the scalar function `function`, after
    /// named arguments are resolved to positions and before the call is built.
    /// `call_name` is the function name as the call wrote it and `call_span`
    /// where it was written, for errors that name the call as written.
    ///
    /// Returns the original arguments if not possible; a `Planned` expression
    /// replaces the whole call.
    fn plan_function_arguments(
        &self,
        _function: &Arc<ScalarUDF>,
        _call_name: &ObjectName,
        _call_span: Option<Span>,
        args: Vec<Expr>,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Plan a scalar function call the SQL wrote with named arguments, once it
    /// is planned in positional form. `written` lists the arguments in the
    /// order the SQL wrote them: the parameter position each is bound to, and
    /// the name it was written with (`None` for a positional argument).
    ///
    /// Returns the original call if not possible.
    fn plan_named_call(
        &self,
        call: Expr,
        _written: &[(usize, Option<String>)],
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(call))
    }

    /// Plan an expression standing where the SQL requires a boolean — a
    /// `WHERE`, `HAVING` or join `ON` condition, a `FILTER` clause, the
    /// argument of `IS [NOT] TRUE/FALSE/UNKNOWN`, a MERGE `WHEN ... AND`
    /// condition, a stored CHECK, policy or index predicate — before it is
    /// used. `construct` names the position as PostgreSQL's diagnostics do
    /// (`WHERE`, `HAVING`, `JOIN/ON`, `FILTER`, `IS TRUE`, `WHEN`, `CHECK`,
    /// `POLICY`).
    ///
    /// Returns the original expression if not possible
    fn plan_condition(
        &self,
        expr: Expr,
        _construct: &str,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plans a struct literal, such as  `{'field1' : expr1, 'field2' : expr2, ...}`
    ///
    /// This function takes a vector of expressions and a boolean flag
    /// indicating whether the struct uses the optional name
    ///
    /// Returns the original input expressions if planning is not possible.
    fn plan_struct_literal(
        &self,
        args: Vec<Expr>,
        _is_named_struct: bool,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Plans an overlay expression, such as `overlay(str PLACING substr FROM pos [FOR count])`
    ///
    /// Returns original expression arguments if not possible
    fn plan_overlay(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Marks `planned`, the expression a call written in SQL syntax was
    /// planned as. PostgreSQL plans `POSITION(a IN b)`, `EXTRACT(f FROM x)`,
    /// `x AT TIME ZONE z` and the other forms of [`SqlSyntaxCall`] as calls
    /// of ordinary functions, and prints each back in the syntax it was
    /// written in, where the same function called by name prints as a call.
    ///
    /// Returns the expression unchanged if not marked
    fn plan_sql_syntax_call(
        &self,
        syntax: SqlSyntaxCall,
        planned: Expr,
    ) -> Result<PlannerResult<Expr>> {
        let _ = syntax;
        Ok(PlannerResult::Original(planned))
    }

    /// Plans a `make_map` expression, such as `make_map(key1, value1, key2, value2, ...)`
    ///
    /// Returns original expression arguments if not possible
    fn plan_make_map(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(args))
    }

    /// Plan a cast expression, such as `CAST(expr AS type)` or `expr::type`
    ///
    /// Returns original cast payload if not possible
    fn plan_cast(
        &self,
        expr: RawCastExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawCastExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Preserve the provenance of a written cast already lowered by the
    /// SQL planner itself, rather than claimed through [`Self::plan_cast`].
    /// A planner that reads the cast's operand while the statement is
    /// planned refuses the cast here with the operand's error.
    fn mark_planned_cast(&self, planned: Expr) -> Result<Expr> {
        Ok(planned)
    }

    /// Plan an `INTERVAL` literal or expression, such as
    /// `INTERVAL '1 2:03' DAY TO SECOND(2)`; returns the original
    /// expression if not possible.
    fn plan_interval(
        &self,
        expr: RawIntervalExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawIntervalExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plans compound identifier such as `db.schema.table` for non-empty nested names
    ///
    /// # Note:
    /// Currently compound identifier for outer query schema is not supported.
    ///
    /// Returns original expression if not possible
    fn plan_compound_identifier(
        &self,
        _field: &Field,
        _qualifier: Option<&TableReference>,
        _nested_names: &[String],
    ) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Original(Vec::new()))
    }

    /// Plans `ANY` expression, such as `expr = ANY(array_expr)`
    ///
    /// Returns origin binary expression if not possible
    fn plan_any(&self, expr: RawBinaryExpr) -> Result<PlannerResult<RawBinaryExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plans `left IS [NOT] DISTINCT FROM right`, whose operands may be of
    /// types the null-safe comparison operator does not compare, such as row
    /// values.
    ///
    /// Returns the original operands if not possible
    fn plan_distinct_from(
        &self,
        expr: RawDistinctFromExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawDistinctFromExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plan `expr [NOT] [I]LIKE pattern [ESCAPE c]` once its operands are
    /// planned: claim it, or return it, its operands possibly converted, for
    /// the next planner and the default `Expr::Like`.
    fn plan_like(
        &self,
        expr: RawLikeExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawLikeExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Read a select item of a grouped query that is neither grouped nor
    /// aggregated, `item` as the query bound it over the aggregation's
    /// `input`, through an aggregate: the aggregate call the item is read as,
    /// or the item, which the query then refuses with PostgreSQL's grouping
    /// error (42803).
    fn plan_ungrouped_select_item(
        &self,
        item: Expr,
        _input: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(item))
    }

    /// Plans a `CASE` expression once its operand, conditions and results are
    /// planned, so a planner can give the result branches one common type
    /// before the expression is built.
    ///
    /// Returns the original parts if not possible
    fn plan_case(
        &self,
        expr: RawCaseExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawCaseExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plans the group of comparisons a `BETWEEN` is transformed into, once
    /// its comparisons are planned: `x BETWEEN a AND b` is `x >= a AND x <= b`,
    /// `NOT BETWEEN` is `x < a OR x > b`, and `SYMMETRIC` combines both orders
    /// of the bounds. The group is a node of its own, unlike a chain of `AND`s
    /// written out, which the grammar flattens into one, so a planner that
    /// renders expressions back to SQL marks it here.
    ///
    /// Returns the original group if not possible
    fn plan_between(&self, group: Expr) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(group))
    }

    /// Plans the conditions an `AND` or `OR` has on its right in parentheses,
    /// joined by the same operator: `b AND c` of `a AND (b AND c)`, once they
    /// are planned. The parser gives a long chain written without parentheses
    /// a tree of the same shape, so a planner that renders expressions back to
    /// SQL marks the group here.
    ///
    /// Returns the original group if not possible
    fn plan_condition_group(&self, group: Expr) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(group))
    }

    /// Plans the comparison group implementing a period OVERLAPS operator.
    /// Catalog printers can retain its SQL provenance before it is expanded.
    fn plan_overlaps(&self, group: Expr) -> Result<PlannerResult<Expr>> {
        Ok(PlannerResult::Original(group))
    }

    /// Plans an assignment through a subscript or field path of a column:
    /// `UPDATE ... SET col[i] = v`, `SET col.f = v`, `INSERT (col[lo:hi])
    /// VALUES (v)`. The result is the column's whole new value.
    ///
    /// Returns the original target if not possible
    fn plan_assignment_target(
        &self,
        target: RawAssignmentTarget,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawAssignmentTarget>> {
        Ok(PlannerResult::Original(target))
    }

    /// Plans `(expr).*`: the fields of a row-valued expression as separate
    /// projection entries.
    ///
    /// Returns `None` when the expression is not a row value this planner
    /// understands.
    fn plan_row_wildcard(
        &self,
        _expr: &Expr,
        _schema: &DFSchema,
    ) -> Result<Option<Vec<Expr>>> {
        Ok(None)
    }

    /// Plans aggregate functions, such as `COUNT(<expr>)`, whose arguments
    /// are expressions over `schema`
    ///
    /// Returns original expression arguments if not possible
    fn plan_aggregate(
        &self,
        expr: RawAggregateExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawAggregateExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Plans window functions, such as `COUNT(<expr>) OVER ()`, whose
    /// arguments are expressions over `schema`
    ///
    /// Returns original expression arguments if not possible
    fn plan_window(
        &self,
        expr: RawWindowExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawWindowExpr>> {
        Ok(PlannerResult::Original(expr))
    }

    /// Check the written form of a call [`ContextProvider::bind_routine_call`]
    /// left to the lookups by name, before it is planned: a call that writes
    /// `WITHIN GROUP`, a scalar function call that writes `OVER`, `FILTER`,
    /// `DISTINCT` or an argument `ORDER BY`, and a window function call
    /// without `OVER`. Returns the error the call is refused with; `Ok`
    /// leaves the call to the default planning.
    fn check_call_form(&self, _call: &RawCallForm, _schema: &DFSchema) -> Result<()> {
        Ok(())
    }
}

/// The kind of routine the engine resolved a call's name to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutineCallKind {
    Scalar,
    Window,
}

/// A routine call as written, for [`ContextProvider::bind_routine_call`] and
/// [`ExprPlanner::check_call_form`].
#[derive(Debug, Clone)]
pub struct RawCallForm {
    /// The routine name as the call wrote it, folded and joined as
    /// [`RawAggregateExpr::name`] is.
    pub name: String,
    /// Where the written name starts in the statement.
    pub name_span: Option<Span>,
    /// The arguments a routine lookup takes the call to have: the written
    /// arguments, then the `WITHIN GROUP` sort keys. A bare `*` argument
    /// (`count(*)`) is no argument.
    pub args: Vec<Expr>,
    /// Where each of `args` is written; empty for a call the grammar makes
    /// of other syntax.
    pub arg_spans: Vec<Option<Span>>,
    /// How many of `args`, at their end, are `WITHIN GROUP` sort keys.
    pub within_group: usize,
    /// Whether the call wrote a bare `*` argument.
    pub star: bool,
    /// Whether the last argument is written `VARIADIC`.
    pub variadic: bool,
    pub distinct: bool,
    /// Whether the argument list has an `ORDER BY` clause.
    pub order_by: bool,
    pub filter: bool,
    pub over: bool,
    /// What the engine resolved the name to, when the check runs after
    /// that resolution.
    pub resolved: Option<RoutineCallKind>,
}

/// Standard SQL lowering for aggregate-call syntax that is not representable
/// as an ordinary argument list, such as `COUNT(*)` and `COUNT()`.
#[derive(Debug)]
pub struct AggregateFunctionPlanner;

impl ExprPlanner for AggregateFunctionPlanner {
    fn plan_aggregate(
        &self,
        raw_expr: RawAggregateExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawAggregateExpr>> {
        let RawAggregateExpr {
            name,
            name_span,
            func,
            args,
            distinct,
            filter,
            order_by,
            within_group,
            null_treatment,
        } = raw_expr;

        let origin_expr = Expr::AggregateFunction(AggregateFunction {
            func,
            params: AggregateFunctionParams {
                args,
                distinct,
                filter,
                order_by,
                null_treatment,
            },
        });
        let saved_name = NamePreserver::new_for_projection().save(&origin_expr);

        let Expr::AggregateFunction(AggregateFunction {
            func,
            params:
                AggregateFunctionParams {
                    args,
                    distinct,
                    filter,
                    order_by,
                    null_treatment,
                },
        }) = origin_expr
        else {
            unreachable!()
        };
        let raw_expr = RawAggregateExpr {
            name,
            name_span,
            func,
            args,
            distinct,
            filter,
            order_by,
            within_group,
            null_treatment,
        };

        #[expect(deprecated)]
        if raw_expr.func.name() == "count"
            && (raw_expr.args.len() == 1
                && matches!(raw_expr.args[0], Expr::Wildcard { .. })
                || raw_expr.args.is_empty())
        {
            let RawAggregateExpr {
                name: _,
                name_span: _,
                func,
                args: _,
                distinct,
                filter,
                order_by,
                within_group: _,
                null_treatment,
            } = raw_expr;
            let new_expr = Expr::AggregateFunction(AggregateFunction::new_udf(
                func,
                vec![Expr::Literal(COUNT_STAR_EXPANSION, None)],
                distinct,
                filter,
                order_by,
                null_treatment,
            ));
            return Ok(PlannerResult::Planned(saved_name.restore(new_expr)));
        }

        Ok(PlannerResult::Original(raw_expr))
    }
}

/// A call written in SQL syntax rather than as a function call, which
/// PostgreSQL keeps as a call with `COERCE_SQL_SYNTAX` and prints back in
/// that syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlSyntaxCall {
    /// `POSITION(substring IN string)`
    Position,
    /// `SUBSTRING(string FROM start [FOR count])`
    Substring,
    /// `TRIM([BOTH | LEADING | TRAILING] [characters] FROM string)`
    Trim(TrimSide),
    /// `OVERLAY(string PLACING replacement FROM start [FOR count])`
    Overlay,
    /// `EXTRACT(field FROM source)`
    Extract,
    /// `value AT TIME ZONE zone`
    AtTimeZone,
    /// `value AT LOCAL`
    AtLocal,
    /// `value IS [form] NORMALIZED`
    IsNormalized,
    /// `COLLATION FOR (value)`
    CollationFor,
}

/// The side a `TRIM` removes characters from. A `TRIM` that names none
/// trims both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrimSide {
    Both,
    Leading,
    Trailing,
}

/// An operator with two arguments to plan
///
/// Note `left` and `right` are DataFusion [`Expr`]s but the `op` is the SQL AST
/// operator.
///
/// This structure is used by [`ExprPlanner`] to plan operators with
/// custom expressions.
#[derive(Debug, Clone)]
pub struct RawBinaryExpr {
    pub op: BinaryOperator,
    pub left: Expr,
    pub right: Expr,
}

/// The operands of `left IS [NOT] DISTINCT FROM right` to plan.
///
/// This structure is used by [`ExprPlanner::plan_distinct_from`].
#[derive(Debug, Clone)]
pub struct RawDistinctFromExpr {
    pub left: Expr,
    pub right: Expr,
    /// `IS NOT DISTINCT FROM`.
    pub negated: bool,
}

/// The planned operands of `expr [NOT] [I]LIKE pattern [ESCAPE c]` to plan.
///
/// This structure is used by [`ExprPlanner::plan_like`].
#[derive(Debug, Clone)]
pub struct RawLikeExpr {
    pub negated: bool,
    pub expr: Expr,
    pub pattern: Expr,
    pub escape_char: Option<char>,
    /// ILIKE.
    pub case_insensitive: bool,
}

/// The planned parts of a `CASE` expression to plan.
///
/// This structure is used by [`ExprPlanner::plan_case`].
#[derive(Debug, Clone)]
pub struct RawCaseExpr {
    /// The operand of `CASE operand WHEN value THEN ..`, absent in the
    /// searched form `CASE WHEN condition THEN ..`.
    pub expr: Option<Box<Expr>>,
    /// Each `WHEN` condition (or comparison value) with its `THEN` result.
    pub when_then_expr: Vec<(Box<Expr>, Box<Expr>)>,
    /// The `ELSE` result.
    pub else_expr: Option<Box<Expr>>,
}

/// An expression with GetFieldAccess to plan
///
/// This structure is used by [`ExprPlanner`] to plan operators with
/// custom expressions.
#[derive(Debug, Clone)]
pub struct RawFieldAccessExpr {
    pub field_access: GetFieldAccess,
    pub expr: Expr,
    /// Where the accessed value was written, which an error about the
    /// access points at; `None` for an access the SQL did not write.
    pub span: Option<Span>,
}

/// One subscript of a run written together on one value: `[i]`, or
/// `[lo:hi]` with either bound possibly omitted.
#[derive(Debug, Clone)]
pub enum SubscriptStep {
    Index(Expr),
    Slice {
        lower: Option<Expr>,
        upper: Option<Expr>,
    },
}

/// A run of subscripts written together on one value, `a[i][j:k]`, to plan.
///
/// This structure is used by [`ExprPlanner::plan_subscripts`].
#[derive(Debug, Clone)]
pub struct RawSubscriptExpr {
    pub expr: Expr,
    pub subscripts: Vec<SubscriptStep>,
    /// Where the subscripted value was written, which an error about the
    /// subscripts points at; `None` for subscripts the SQL did not write.
    pub span: Option<Span>,
}

/// One step of an assignment target's path below its column: `col[i]`,
/// `col[lo:hi]`, `col.field`.
#[derive(Debug, Clone)]
pub enum AssignmentStep {
    Index(Expr),
    Slice {
        lower: Option<Expr>,
        upper: Option<Expr>,
    },
    Field(String),
}

/// An assignment through a subscript or field path to plan
///
/// This structure is used by [`ExprPlanner`] to plan `SET col[i] = v`-style
/// assignments, whose result is the column's whole new value.
#[derive(Debug, Clone)]
pub struct RawAssignmentTarget {
    /// The column's value before this assignment: the stored column, a NULL
    /// of the column's type for an INSERT, or the result of an earlier
    /// assignment to the same column in the same statement.
    pub base: Expr,
    /// The target column, with its declared type and metadata.
    pub column: FieldRef,
    pub path: Vec<AssignmentStep>,
    pub value: Expr,
}

/// A cast expression to plan
///
/// This structure is used by [`ExprPlanner`] to plan casts with
/// custom expressions.
#[derive(Debug, Clone)]
pub struct RawCastExpr {
    pub cast_kind: sqlparser::ast::CastKind,
    pub expr: Expr,
    /// The field the written type declares, which the cast yields: its
    /// metadata replaces whatever the source carried. It is the cast's only
    /// description of its target: the type planner records in it every part
    /// of the declaration a planner decides by (the type's identity, its
    /// modifiers, its array dimensions, the domain or enum it names).
    pub field: FieldRef,
    pub format: Option<sqlparser::ast::CastFormat>,
}

impl RawCastExpr {
    /// The cast no planner claimed: an integer cast to a timestamp counts
    /// seconds, `FORMAT` is not supported, and the result yields the written
    /// target field.
    pub fn into_unclaimed_cast(self, schema: &DFSchema) -> Result<Expr> {
        let RawCastExpr {
            cast_kind,
            expr,
            field,
            format,
            ..
        } = self;
        if let Some(format) = format {
            return not_impl_err!("CAST with format is not supported: {format}");
        }
        // numeric constants are treated as seconds (rather as nanoseconds)
        // to align with postgres / duckdb semantics
        let expr = match field.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, tz)
                if expr.get_type(schema)? == DataType::Int64 =>
            {
                Expr::Cast(Cast::new(
                    Box::new(expr),
                    DataType::Timestamp(TimeUnit::Second, tz.clone()),
                ))
            }
            _ => expr,
        };
        Ok(match cast_kind {
            sqlparser::ast::CastKind::TryCast => {
                Expr::TryCast(TryCast::new_from_field(Box::new(expr), field))
            }
            sqlparser::ast::CastKind::Cast | sqlparser::ast::CastKind::DoubleColon => {
                Expr::Cast(Cast::new_from_field(Box::new(expr), field))
            }
        })
    }
}

/// The result of a cast a planner claimed, yielding the written target
/// field's metadata whenever the planned value is of the target's type: the
/// written type names the cast's result, whatever the planner built it from.
/// A constant takes the metadata itself, a bare-type cast takes the target
/// field, and any other expression is cast to the target field.
///
/// An alias over a non-constant value that already yields the target
/// annotates that value and is not a second value to cast: it is returned as
/// it is, however many aliases annotate it (a planner's own over its value,
/// and a mark over the planner's). A constant keeps the cast that names its
/// type.
pub fn claimed_cast(planned: Expr, target: &FieldRef, schema: &DFSchema) -> Result<Expr> {
    if let Expr::Alias(alias) = &planned {
        let mut annotated = alias.expr.as_ref();
        while let Expr::Alias(inner) = annotated {
            annotated = inner.expr.as_ref();
        }
        let mut base = annotated;
        loop {
            match base {
                Expr::Alias(inner) => base = inner.expr.as_ref(),
                Expr::Cast(inner) => base = inner.expr.as_ref(),
                _ => break,
            }
        }
        if !matches!(base, Expr::Literal(..)) {
            let (_, inner) = annotated.to_field(schema)?;
            if inner.data_type() == target.data_type()
                && inner.metadata() == target.metadata()
            {
                return Ok(planned);
            }
        }
    }
    let (_, planned_field) = planned.to_field(schema)?;
    if planned_field.data_type() != target.data_type()
        || planned_field.metadata() == target.metadata()
    {
        return Ok(planned);
    }
    Ok(match planned {
        Expr::Literal(value, _) => {
            let metadata = (!target.metadata().is_empty())
                .then(|| FieldMetadata::from(target.metadata()));
            Expr::Literal(value, metadata)
        }
        Expr::Cast(cast) if is_type_only_cast_target(&cast.field) => {
            Expr::Cast(Cast::new_from_field(cast.expr, Arc::clone(target)))
        }
        other => Expr::Cast(Cast::new_from_field(Box::new(other), Arc::clone(target))),
    })
}

/// An `INTERVAL` expression to plan: the value (a text or numeric literal,
/// or any expression), the SQL field qualifier and precisions, and whether
/// the literal was negated.
///
/// This structure is used by [`ExprPlanner`] to plan intervals with
/// custom semantics.
#[derive(Debug, Clone)]
pub struct RawIntervalExpr {
    pub value: Expr,
    pub leading_field: Option<sqlparser::ast::DateTimeField>,
    pub last_field: Option<sqlparser::ast::DateTimeField>,
    pub leading_precision: Option<u64>,
    pub fractional_seconds_precision: Option<u64>,
    pub negative: bool,
}

/// A Dictionary literal expression `{ key: value, ...}`
///
/// This structure is used by [`ExprPlanner`] to plan operators with
/// custom expressions.
#[derive(Debug, Clone)]
pub struct RawDictionaryExpr {
    pub keys: Vec<Expr>,
    pub values: Vec<Expr>,
}

/// This structure is used by `AggregateFunctionPlanner` to plan operators with
/// custom expressions.
#[derive(Debug, Clone)]
pub struct RawAggregateExpr {
    /// The routine name as the call wrote it, each part folded as an
    /// identifier and the parts joined with `.`: `pg_catalog.stddev_samp`
    /// for a call that `func` serves under its canonical name `stddev`.
    pub name: String,
    /// Where the written name starts in the statement: the position
    /// PostgreSQL reports a failed lookup of the call at.
    pub name_span: Option<Span>,
    pub func: Arc<AggregateUDF>,
    pub args: Vec<Expr>,
    pub distinct: bool,
    pub filter: Option<Box<Expr>>,
    /// Whether the call wrote WITHIN GROUP, independently of family capability.
    pub within_group: bool,
    /// The written ordering. With `within_group`, the sort keys are also the
    /// first `order_by.len()` arguments; ordinary ORDER BY adds no arguments.
    pub order_by: Vec<SortExpr>,
    pub null_treatment: Option<NullTreatment>,
}

/// This structure is used by `WindowFunctionPlanner` to plan operators with
/// custom expressions.
#[derive(Debug, Clone)]
pub struct RawWindowExpr {
    /// The routine name as the call wrote it, folded and joined as
    /// [`RawAggregateExpr::name`] is.
    pub name: String,
    /// Where the written name starts in the statement.
    pub name_span: Option<Span>,
    pub func_def: WindowFunctionDefinition,
    pub args: Vec<Expr>,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<SortExpr>,
    pub window_frame: WindowFrame,
    pub filter: Option<Box<Expr>>,
    pub null_treatment: Option<NullTreatment>,
    pub distinct: bool,
    /// The WINDOW clause entry the OVER clause named, whose definition
    /// `partition_by`, `order_by` and `window_frame` already hold.
    pub window_reference: Option<WindowReference>,
}

/// Result of planning a raw expr with [`ExprPlanner`]
#[derive(Debug, Clone)]
pub enum PlannerResult<T> {
    /// The raw expression was successfully planned as a new [`Expr`]
    Planned(Expr),
    /// The raw expression could not be planned, and is returned unmodified
    Original(T),
}

/// The DML statement kind a view-write resolution is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmlViewEvent {
    /// `INSERT INTO view ...`
    Insert,
    /// `UPDATE view SET ...`
    Update,
    /// `DELETE FROM view ...`
    Delete,
    /// `MERGE INTO view ...` with the row actions its WHEN arms declare.
    Merge(MergeRowActions),
}

/// One row action a MERGE arm can take. `DO NOTHING` arms take none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeRowAction {
    Insert,
    Update,
    Delete,
}

/// The row actions a MERGE statement's WHEN arms declare, in arm order. A
/// view carries the statement only when a trigger owns every one of them, so
/// the set is what the view-write resolution is asked about, and the first
/// action names the statement when the view cannot carry it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MergeRowActions {
    /// The action of the first arm that writes a row.
    pub first: Option<MergeRowAction>,
    pub insert: bool,
    pub update: bool,
    pub delete: bool,
}

impl MergeRowActions {
    /// Record one arm's action in statement order.
    pub fn declare(&mut self, action: MergeRowAction) {
        if self.first.is_none() {
            self.first = Some(action);
        }
        match action {
            MergeRowAction::Insert => self.insert = true,
            MergeRowAction::Update => self.update = true,
            MergeRowAction::Delete => self.delete = true,
        }
    }

    /// Whether any arm writes a row.
    pub fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    /// The declared actions, in `INSERT`, `UPDATE`, `DELETE` order.
    pub fn iter(&self) -> impl Iterator<Item = MergeRowAction> {
        [
            (self.insert, MergeRowAction::Insert),
            (self.update, MergeRowAction::Update),
            (self.delete, MergeRowAction::Delete),
        ]
        .into_iter()
        .filter_map(|(declared, action)| declared.then_some(action))
    }
}

/// A partition a statement names after its table
/// ([`ContextProvider::resolve_table_partition`]).
#[derive(Debug, Clone)]
pub struct NamedTablePartition {
    /// The table, where the statement names a synonym of it.
    pub table: Option<ObjectName>,
    /// The condition over a row of the table that the partition holds it.
    pub holds: Expr,
}

/// How a write against an automatically updatable view retargets onto the
/// view's base relation. Produced by
/// [`ContextProvider::resolve_dml_view_target`]; consumed by the SQL
/// planner's DML planning, which performs the retarget in place of any
/// post-planning rewrite. An INSERT into a partition of a table retargets onto
/// the partition in the same way
/// ([`ContextProvider::resolve_insert_partition`]).
#[derive(Debug, Clone)]
pub struct ViewDmlTarget {
    /// The base relation the write lands on: a table, or a view beneath the
    /// one the statement names whose own triggers or rules take it.
    pub base_relation: ObjectName,
    /// Per view output column in order, the base column backing it. `None`
    /// marks a computed column, which is readable but not writable.
    pub columns: Vec<(String, Option<String>)>,
    /// Every view output expressed over the final base relation. Unlike the
    /// write mapping, this includes computed columns and is consumed after
    /// SQL name binding when DML expressions read the view row.
    pub read_expressions: Vec<(String, BoundSqlExpression)>,
    /// The join view's public columns followed by the chosen occurrence's
    /// row identity, and the base column to compare that identity against.
    pub join_rows: Option<(Arc<LogicalPlan>, String)>,
    /// The view stack's row restrictions, written against the base
    /// relation's namespace, outermost first. These expressions were bound
    /// when the view definition entered the catalog; an UPDATE or DELETE
    /// through the view may only touch rows the view shows.
    pub row_restrictions: Vec<BoundSqlExpression>,
    /// The `row_restrictions` a check option holds the written rows to, each
    /// with the view whose condition it is, the innermost view's first. They
    /// are already bound semantic values over the final base relation; the
    /// SQL planner only records them on the DML plan node.
    pub check_options: Vec<DmlCheckOption>,
    /// The schema of the view, which a reference to a column of it may name.
    /// `None` where the host tells none, and any schema names the view.
    pub view_schema: Option<String>,
    /// The view's bare name, kept reachable as a qualifier where the
    /// statement uses it and named in errors.
    pub view_name: String,
    /// The columns of a PostgreSQL view that have a default of their own, of
    /// each view the write passes through, the one the statement names first.
    /// A column an INSERT leaves to its default takes that of the outermost
    /// of these views that has one for it, else the base relation's. `SET
    /// column = DEFAULT` stores the default of the view the statement names,
    /// or NULL, and never one of a relation beneath it. `None` where the
    /// target's columns have no default but the base relation's, which every
    /// write then takes: those of an OraDB view or synonym.
    pub defaults: Option<Vec<ViewDefaults>>,
    /// How the host marks the source of the base relation as reached through
    /// the view: the retargeted write's target, and the scan of the rows it
    /// acts on, are planned over the source this returns. `None` plans them
    /// over the base relation's own source.
    pub base_source: Option<Arc<dyn ViewBaseSource>>,
}

/// The columns of one view that have a default of their own: one `ALTER VIEW
/// ... ALTER COLUMN ... SET DEFAULT` gave the column, or that of its domain.
#[derive(Debug, Clone)]
pub struct ViewDefaults {
    /// The view's bare name.
    pub view_name: String,
    pub columns: Vec<ViewColumnDefault>,
}

/// A column of a view and its default, whose semantics the host returns
/// already bound.
#[derive(Debug, Clone)]
pub struct ViewColumnDefault {
    pub column: String,
    /// The base column that stores the view's column, `None` for a computed
    /// one: an INSERT that leaves it to its default writes a column it cannot.
    pub base_column: Option<String>,
    pub default: BoundSqlExpression,
}

/// The host's record of how a write through a view reaches the view's base
/// relation, such as the principal the view's definition accesses it as. The
/// SQL planner hands it the table source of the base relation where the
/// retargeted statement writes it and takes back the source to plan over.
pub trait ViewBaseSource: Debug + Send + Sync {
    /// `source`, the base relation's table source, as the write reaches it.
    fn stamp(&self, source: Arc<dyn TableSource>) -> Result<Arc<dyn TableSource>>;
}

impl ViewDmlTarget {
    /// The base column backing a view column: outer `None` when the name is
    /// not a view column at all, `Some(None)` when the column is computed.
    pub fn base_column(&self, view_column: &str) -> Option<Option<&str>> {
        self.columns
            .iter()
            .find(|(name, _)| name == view_column)
            .map(|(_, base)| base.as_deref())
    }

    /// The view, by its schema where the host tells it.
    pub(crate) fn view(&self) -> TableReference {
        match &self.view_schema {
            Some(schema) => {
                TableReference::partial(schema.as_str(), self.view_name.as_str())
            }
            None => TableReference::bare(self.view_name.as_str()),
        }
    }

    /// What `SET column = DEFAULT` stores through a view whose columns have
    /// defaults of their own: that of `column`, a column of the view the
    /// statement names, or NULL. `None` where the base relation's default is
    /// stored ([`Self::defaults`]).
    pub(crate) fn updated_default(&self, column: &str) -> Option<Expr> {
        let default = self.defaults.as_ref()?.first().and_then(|view| {
            view.columns
                .iter()
                .find(|defaulted| defaulted.column == column)
        });
        Some(match default {
            Some(defaulted) => defaulted.default.expression().clone(),
            None => Expr::Literal(ScalarValue::Null, None),
        })
    }
}

/// A DML target relation's generated columns, resolved by
/// [`ContextProvider::dml_generated_columns`]. A generated column's value is
/// its generation expression's, so a statement supplying any other value is
/// refused, and an UPDATE recomputes, as part of the statement, every stored
/// generated column whose expression reads a column the statement assigns,
/// and every virtual one the host computes on write.
#[derive(Debug, Clone)]
pub struct DmlGeneratedColumns {
    /// Every generated column name; writing one with a non-DEFAULT value is
    /// refused.
    pub columns: Vec<String>,
    /// Each generated column's write expression over the new row. For a
    /// virtual column whose value the write does not need this is a typed
    /// NULL, not a read of the old row.
    pub generated_expressions: Vec<(String, BoundSqlExpression)>,
    /// Every virtual column, including those whose write expression is NULL.
    /// Unlike a stored value, a virtual slot cannot be kept by reading it
    /// from the old row: every UPDATE uses the supplied write expression.
    pub virtual_columns: Vec<String>,
    /// The relation's full positional column list, for rejecting a
    /// positional VALUES row that reaches a generated column.
    pub positional_columns: Vec<String>,
    /// The relation's bare name, for error labels.
    pub table_name: String,
    /// `GENERATED ALWAYS AS IDENTITY` columns: they take only DEFAULT unless
    /// the statement says `OVERRIDING ... VALUE` (PostgreSQL 428C9).
    pub identity_always: Vec<String>,
    /// Every identity column; `OVERRIDING USER VALUE` discards what the
    /// statement wrote for these in favor of the sequence's value.
    pub identity: Vec<String>,
    /// For an explicit `DEFAULT` on a sequence-backed column, the
    /// already-bound expression that draws the sequence — the resolution the
    /// column's absent planner default cannot supply. The host fills an
    /// omitted sequence-backed column itself, so the planner default stays
    /// absent; a `DEFAULT` written where the statement still provides the
    /// column (`SET col = DEFAULT`, an `ON CONFLICT` assignment, or a VALUES
    /// slot of a column other rows write) draws the sequence through this.
    /// A MERGE INSERT row, which its arm writes as planned, draws it for an
    /// omitted column and under `OVERRIDING USER VALUE` as well.
    pub explicit_default_overrides: Vec<(String, BoundSqlExpression)>,
    /// The Oracle `DEFAULT ON NULL` columns: each stores its default where a
    /// write stores NULL.
    pub on_null_defaults: Vec<OnNullDefault>,
}

/// An Oracle `DEFAULT ON NULL` column of a DML target: an INSERT (a MERGE
/// INSERT and a multitable INSERT included) that stores NULL in `column`
/// stores `default` instead, and so does an UPDATE (a MERGE UPDATE included)
/// when `on_update` is set (`FOR INSERT AND UPDATE`).
#[derive(Debug, Clone)]
pub struct OnNullDefault {
    /// The column's name.
    pub column: String,
    /// The column's default, bound with no columns in scope.
    pub default: BoundSqlExpression,
    /// Whether an UPDATE's NULL is replaced too.
    pub on_update: bool,
}

impl DmlGeneratedColumns {
    /// The default that replaces a NULL a write stores in `column`, if the
    /// column is declared `DEFAULT ON NULL` for that write: an INSERT's when
    /// `update` is false, an UPDATE's when the column replaces an UPDATE's
    /// NULL too.
    pub fn on_null_default(&self, column: &str, update: bool) -> Option<Expr> {
        self.on_null_defaults
            .iter()
            .find(|default| default.column == column && (!update || default.on_update))
            .map(|default| default.default.expression().clone())
    }

    /// The value an explicit `DEFAULT` written to `column` takes in place of
    /// the column's planner default, if the column is sequence-backed.
    pub fn explicit_default(&self, column: &str) -> Option<Expr> {
        self.explicit_default_overrides
            .iter()
            .find(|(name, _)| name == column)
            .map(|(_, expression)| expression.expression().clone())
    }

    /// Whether an UPDATE that assigns `assigned` computes the generated
    /// `column` again through `expression`: a virtual column always, a
    /// stored one when its expression reads an assigned column. A stored
    /// column the statement does not reach keeps its value, `SET g =
    /// DEFAULT` included, as PostgreSQL prepares the statement.
    pub fn update_computes(
        &self,
        column: &str,
        expression: &BoundSqlExpression,
        assigned: &[String],
    ) -> bool {
        self.virtual_columns.iter().any(|name| name == column)
            || expression
                .expression()
                .column_refs()
                .into_iter()
                .any(|read| assigned.iter().any(|assigned| *assigned == read.name))
    }
}

/// A view-write failure the SQL planner detects while retargeting; handed to
/// [`ContextProvider::dml_view_error`] so the host owns the error identity.
#[derive(Debug, Clone, Copy)]
pub enum ViewDmlError<'a> {
    /// The statement writes a view column no base column backs.
    ColumnNotUpdatable {
        /// The verb to name in the error, e.g. `"insert into"`.
        verb: &'a str,
        /// The view's bare name.
        view_name: &'a str,
        /// The column the statement writes.
        column: &'a str,
    },
}

/// Result of planning a relation with [`RelationPlanner`]

#[derive(Debug, Clone)]
pub struct PlannedRelation {
    /// The logical plan for the relation
    pub plan: LogicalPlan,
    /// Optional table alias for the relation
    pub alias: Option<TableAlias>,
}

impl PlannedRelation {
    /// Create a new `PlannedRelation` with the given plan and alias
    pub fn new(plan: LogicalPlan, alias: Option<TableAlias>) -> Self {
        Self { plan, alias }
    }
}

/// Result of attempting to plan a relation with extension planners

#[derive(Debug)]
pub enum RelationPlanning {
    /// The relation was successfully planned by an extension planner
    Planned(Box<PlannedRelation>),
    /// No extension planner handled the relation, return it for default processing
    Original(Box<TableFactor>),
}

/// Customize planning SQL table factors to [`LogicalPlan`]s.
pub trait RelationPlanner: Debug + Send + Sync {
    /// Plan a table factor into a [`LogicalPlan`].
    ///
    /// Returning [`RelationPlanning::Planned`] short-circuits further planning and uses the
    /// provided plan. Returning [`RelationPlanning::Original`] allows the next registered planner,
    /// or DataFusion's default logic, to handle the relation.
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning>;
}

/// Provides utilities for relation planners to interact with DataFusion's SQL
/// planner.
///
/// This trait provides SQL planning utilities specific to relation planning,
/// such as converting SQL expressions to logical expressions and normalizing
/// identifiers. It uses composition to provide access to session context via
/// [`ContextProvider`].
pub trait RelationPlannerContext {
    /// Provides access to the underlying context provider for reading session
    /// configuration, accessing tables, functions, and other metadata.
    fn context_provider(&self) -> &dyn ContextProvider;

    /// Plans the specified relation through the full planner pipeline, starting
    /// from the first registered relation planner.
    fn plan(&mut self, relation: TableFactor) -> Result<LogicalPlan>;

    /// Converts a SQL expression into a logical expression using the current
    /// planner context.
    fn sql_to_expr(&mut self, expr: SQLExpr, schema: &DFSchema) -> Result<Expr>;

    /// Converts a SQL expression into a logical expression without DataFusion
    /// rewrites.
    fn sql_expr_to_logical_expr(
        &mut self,
        expr: SQLExpr,
        schema: &DFSchema,
    ) -> Result<Expr>;

    /// Normalizes an identifier according to session settings.
    fn normalize_ident(&self, ident: Ident) -> String;

    /// Normalizes a SQL object name into a [`TableReference`].
    fn object_name_to_table_reference(&self, name: ObjectName) -> Result<TableReference>;
}

/// Customize planning SQL types to DataFusion (Arrow) types.
pub trait TypePlanner: Debug + Send + Sync {
    /// Plan SQL [`sqlparser::ast::DataType`] to DataFusion [`DataType`]
    ///
    /// `None` is a type the planner does not know, which the SQL planner
    /// refuses.
    fn plan_type(
        &self,
        _sql_type: &sqlparser::ast::DataType,
    ) -> Result<Option<DataType>> {
        Ok(None)
    }

    /// Return additional metadata to attach to the Arrow [`Field`] for
    /// the given SQL type. Returns `None` when no extra metadata is needed.
    fn plan_field_metadata(
        &self,
        _sql_type: &sqlparser::ast::DataType,
    ) -> Result<Option<HashMap<String, String>>> {
        Ok(None)
    }

    /// Return the type declaration's default nullability, when it carries one.
    /// Column constraints are applied on top of this value by the SQL planner.
    /// Most SQL types have no declaration-level nullability and therefore use
    /// the default nullable behavior.
    fn plan_field_nullable(
        &self,
        _sql_type: &sqlparser::ast::DataType,
    ) -> Result<Option<bool>> {
        Ok(None)
    }

    /// The spelling the grammar gives a type written some other way, when
    /// the two denote the same type (a built-in type written by its catalog
    /// name, say). Expression planners see a cast's target in this spelling.
    /// Returns `None` when the type is already in its canonical spelling.
    fn canonical_type_spelling(
        &self,
        _sql_type: &sqlparser::ast::DataType,
    ) -> Result<Option<sqlparser::ast::DataType>> {
        Ok(None)
    }

    /// Whether `target`, a type as a written cast to it declares it, is a
    /// domain whose base type declares a type modifier (a domain over
    /// `varbit(3)`, say). A value such a type takes other than by a written
    /// cast is held to that modifier as an assignment holds it, where a
    /// written cast to the domain cuts a longer string short. `false` for
    /// any other type.
    fn domain_base_declares_modifier(&self, _target: &Field) -> Result<bool> {
        Ok(false)
    }

    /// The field a written cast of `source` (typed over `schema`) to the
    /// declared field `target` yields. A type whose values carry more than
    /// the declaration states (the collation a character value carries
    /// through a coercion, say) takes it from the source here, so every
    /// planner the cast reaches, and the cast no planner claims, yield one
    /// field. Returns `target` unchanged by default.
    fn cast_target_field(
        &self,
        _source: &Expr,
        _schema: &DFSchema,
        target: FieldRef,
    ) -> Result<FieldRef> {
        Ok(target)
    }
}

impl SqlToRel<'_> {
    /// `operand IS NULL` (`negated` false) or `operand IS NOT NULL`
    /// (`negated` true), its operand planned once and the test planned by the
    /// first expression planner that plans it
    /// ([`ExprPlanner::plan_null_test`]), else as the test of the value. A
    /// definition bound to be printed, never evaluated, keeps the test as
    /// written.
    pub(crate) fn sql_null_test_to_expr(
        &self,
        operand: &SQLExpr,
        negated: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut operand =
            self.sql_expr_to_logical_expr(operand, schema, planner_context)?;
        if !self.context_provider.plans_definitions_as_written() {
            for planner in self.context_provider.get_expr_planners() {
                match planner.plan_null_test(operand, negated, schema)? {
                    PlannerResult::Planned(test) => return Ok(test),
                    PlannerResult::Original(original) => operand = original,
                }
            }
        }
        Ok(if negated {
            Expr::IsNotNull(Box::new(operand))
        } else {
            Expr::IsNull(Box::new(operand))
        })
    }
}
