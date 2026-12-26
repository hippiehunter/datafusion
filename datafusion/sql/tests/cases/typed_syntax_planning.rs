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

//! The planner plans the syntax nodes the parser gives Oracle's and
//! PostgreSQL's own grammar with their types: binary float constants, the
//! vector distance operators and keyword arguments, `FETCH APPROX`,
//! quantified comparisons with an expression list, hierarchical operators
//! outside a hierarchical query, MINUS and Oracle's set-operator
//! associativity, `INTERVAL(p) 'v'`, and the scope rules of qualified
//! column references.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow::datatypes::{DataType, Field};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DFSchema, DataFusionError, DataFusionSqlStateError, MissingFromEntryReference, Result,
    ScalarValue, TableReference, internal_err,
};
use datafusion_expr::expr::{
    AllExpr, AnyExpr, QUANTIFIED_OPERAND_NAME, QuantifiedSource, ScalarFunction,
};
use datafusion_expr::utils::{
    ORACLE_VECTOR_DIMENSION_COUNT, ORACLE_VECTOR_ELEMENT_FORMAT, ORACLE_VECTOR_METRIC,
    ORACLE_VECTOR_STORAGE, oracle_vector_keyword,
};
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, Limit, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, col,
};
use datafusion_functions_aggregate::array_agg::array_agg_udaf;
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{
    ExprPlanner, ParserOptions, PlannerResult, RawBinaryExpr, RawCastExpr, SqlToRel,
};
use sqlparser::dialect::{Dialect, OracleDialect, PostgreSqlDialect};

use crate::{MockContextProvider, MockSessionState};

/// A function the planner binds and never runs.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PlannedFunction {
    name: &'static str,
    signature: Signature,
    returns: DataType,
}

fn function(name: &'static str, signature: Signature, returns: DataType) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(PlannedFunction {
        name,
        signature,
        returns,
    }))
}

impl ScalarUDFImpl for PlannedFunction {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.returns.clone())
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("{} is only planned in these tests", self.name)
    }
}

fn any_arguments() -> Signature {
    Signature::variadic_any(Volatility::Immutable)
}

/// Array literals as calls of `make_array`, rows as calls of `row`.
#[derive(Debug)]
struct ArrayLiterals;

impl ExprPlanner for ArrayLiterals {
    fn plan_struct_literal(
        &self,
        args: Vec<Expr>,
        _is_named_struct: bool,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        let row = function(
            "row",
            any_arguments(),
            DataType::Struct(
                vec![
                    Field::new("c0", DataType::Int64, true),
                    Field::new("c1", DataType::Int64, true),
                ]
                .into(),
            ),
        );
        Ok(PlannerResult::Planned(Expr::ScalarFunction(
            ScalarFunction::new_udf(row, args),
        )))
    }

    fn plan_array_literal(
        &self,
        exprs: Vec<Expr>,
        _: &DFSchema,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        let make_array = function(
            "make_array",
            any_arguments(),
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
        );
        Ok(PlannerResult::Planned(Expr::ScalarFunction(
            ScalarFunction::new_udf(make_array, exprs),
        )))
    }
}

/// Plans an element of an array as a call of `element` over it.
#[derive(Debug)]
struct Elements;

impl ExprPlanner for Elements {
    fn plan_array_element(
        &self,
        expr: Expr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        let element = function("element", any_arguments(), expr.get_type(schema)?);
        Ok(PlannerResult::Planned(Expr::ScalarFunction(
            ScalarFunction::new_udf(element, vec![expr]),
        )))
    }
}

/// Records the target each cast the SQL writes is planned with: the declared
/// field's carrier and type metadata.
#[derive(Debug, Default)]
struct CastTargets(Mutex<Vec<(DataType, HashMap<String, String>)>>);

impl ExprPlanner for CastTargets {
    fn plan_cast(
        &self,
        expr: RawCastExpr,
        _: &DFSchema,
    ) -> Result<PlannerResult<RawCastExpr>> {
        self.0
            .lock()
            .expect("cast recorder")
            .push((expr.field.data_type().clone(), expr.field.metadata().clone()));
        Ok(PlannerResult::Original(expr))
    }
}

fn session() -> MockSessionState {
    MockSessionState::default()
        .with_scalar_function(function(
            "vector_distance",
            any_arguments(),
            DataType::Float64,
        ))
        .with_scalar_function(function("to_vector", any_arguments(), DataType::Binary))
        .with_scalar_function(function(
            "random",
            Signature::exact(vec![], Volatility::Volatile),
            DataType::Float64,
        ))
        .with_expr_planner(Arc::new(ArrayLiterals))
}

fn plan_in(sql: &str, dialect: &dyn Dialect, state: MockSessionState) -> Result<LogicalPlan> {
    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(&context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, dialect)?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
}

fn oracle(sql: &str) -> Result<LogicalPlan> {
    plan_in(sql, &OracleDialect {}, session())
}

fn postgres(sql: &str) -> Result<LogicalPlan> {
    plan_in(sql, &PostgreSqlDialect {}, session())
}

fn planned(result: Result<LogicalPlan>, sql: &str) -> LogicalPlan {
    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The SQLSTATE, message, DETAIL and HINT a refusal carries.
fn refusal(error: &DataFusionError) -> Option<DataFusionSqlStateError> {
    match error.find_root() {
        DataFusionError::External(external) => {
            external.downcast_ref::<DataFusionSqlStateError>().cloned()
        }
        _ => None,
    }
}

fn refused(result: Result<LogicalPlan>, sql: &str) -> DataFusionSqlStateError {
    let error = result.expect_err(sql);
    refusal(&error).unwrap_or_else(|| panic!("{sql}: no SQLSTATE in {error}"))
}

/// The select list of the plan's outermost projection, without aliases.
fn select_list(plan: &LogicalPlan) -> Vec<Expr> {
    let mut found = None;
    plan.apply(|node| {
        if let LogicalPlan::Projection(projection) = node {
            found = Some(
                projection
                    .expr
                    .iter()
                    .map(|expr| expr.clone().unalias())
                    .collect(),
            );
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found.expect("a projection")
}

/// The predicate of the plan's outermost filter.
fn predicate(plan: &LogicalPlan) -> Expr {
    let mut found = None;
    plan.apply(|node| {
        if let LogicalPlan::Filter(filter) = node {
            found = Some(filter.predicate.clone());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found.expect("a filter")
}

fn limits(plan: &LogicalPlan) -> Vec<Limit> {
    let mut found = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Limit(limit) = node {
            found.push(limit.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

fn call(expr: &Expr) -> &ScalarFunction {
    match expr {
        Expr::ScalarFunction(call) => call,
        // The label of a repeated select-list name.
        Expr::Alias(alias) => call(&alias.expr),
        other => panic!("not a function call: {other}"),
    }
}

// ----------------------------------------------------------------------------
// Binary float constants
// ----------------------------------------------------------------------------

#[test]
fn oracle_binary_float_constants_are_float_literals() {
    let sql = "SELECT binary_double_nan, binary_float_infinity, 1.25f, 6.022d, \
               binary_float_nan, binary_double_infinity FROM person";
    let list = select_list(&planned(oracle(sql), sql));
    let value = |expr: &Expr| match expr {
        Expr::Literal(value, _) => value.clone(),
        other => panic!("{sql}: not a literal: {other}"),
    };
    assert!(matches!(value(&list[0]), ScalarValue::Float64(Some(v)) if v.is_nan()));
    assert_eq!(value(&list[1]), ScalarValue::Float32(Some(f32::INFINITY)));
    assert_eq!(value(&list[2]), ScalarValue::Float32(Some(1.25)));
    assert_eq!(value(&list[3]), ScalarValue::Float64(Some(6.022)));
    assert!(matches!(value(&list[4]), ScalarValue::Float32(Some(v)) if v.is_nan()));
    assert_eq!(value(&list[5]), ScalarValue::Float64(Some(f64::INFINITY)));
}

#[test]
fn unqualified_binary_constant_beats_a_column_and_a_qualified_one_is_the_column() {
    // The unqualified word is the constant even where a column of
    // that name is in scope.
    let sql = "SELECT binary_double_nan FROM (SELECT 1 binary_double_nan FROM person) t";
    let list = select_list(&planned(oracle(sql), sql));
    assert!(
        matches!(&list[0], Expr::Literal(ScalarValue::Float64(Some(v)), _) if v.is_nan()),
        "{sql}: {}",
        list[0]
    );
    // A qualified name is the column.
    let sql = "SELECT t.binary_double_nan FROM (SELECT 1 binary_double_nan FROM person) t";
    let list = select_list(&planned(oracle(sql), sql));
    assert_eq!(list[0], col("t.binary_double_nan"), "{sql}");
}

// ----------------------------------------------------------------------------
// Functions written without parentheses
// ----------------------------------------------------------------------------

fn niladic(names: &[&'static str]) -> MockSessionState {
    names.iter().fold(session(), |state, name| {
        state.with_scalar_function(function(
            *name,
            Signature::exact(vec![], Volatility::Stable),
            DataType::Utf8,
        ))
    })
}

/// SYSDATE, USER and the other Oracle built-ins written without parentheses
/// call the function the context provider resolves, with no arguments, even
/// where a column of the same name is in scope; the quoted or qualified
/// spelling is the column. PostgreSQL's CURRENT_DATE and LOCALTIMESTAMP call
/// theirs alike.
#[test]
fn niladic_builtins_are_calls_and_the_quoted_name_is_the_column() {
    let names = [
        "sysdate",
        "systimestamp",
        "sessiontimezone",
        "dbtimezone",
        "user",
        "uid",
    ];
    let sql = "SELECT SYSDATE, SYSTIMESTAMP, SESSIONTIMEZONE, DBTIMEZONE, USER, UID, \
               t.\"SYSDATE\" FROM (SELECT 1 \"SYSDATE\" FROM person) t";
    let list = select_list(&planned(plan_in(sql, &OracleDialect {}, niladic(&names)), sql));
    for (expr, name) in list.iter().zip(names) {
        let call = call(expr);
        assert_eq!(call.func.name(), name, "{sql}");
        assert!(call.args.is_empty(), "{sql}");
    }
    assert_eq!(
        list[6],
        Expr::Column(datafusion_common::Column::new(Some("t"), "SYSDATE")),
        "{sql}"
    );
    let sql = "SELECT CURRENT_DATE, LOCALTIMESTAMP FROM person";
    let state = niladic(&["current_date", "localtimestamp"]);
    let list = select_list(&planned(plan_in(sql, &PostgreSqlDialect {}, state), sql));
    assert_eq!(call(&list[0]).func.name(), "current_date", "{sql}");
    assert_eq!(call(&list[1]).func.name(), "localtimestamp", "{sql}");
}

// ----------------------------------------------------------------------------
// Vector distance operators and keyword arguments
// ----------------------------------------------------------------------------

fn assert_distance(expr: &Expr, metric: &str, context: &str) {
    let call = call(expr);
    assert_eq!(call.func.name(), "vector_distance", "{context}");
    assert_eq!(call.args.len(), 3, "{context}");
    assert_eq!(
        oracle_vector_keyword(&call.args[2]),
        Some((ORACLE_VECTOR_METRIC, metric)),
        "{context}: {}",
        call.args[2]
    );
}

#[test]
fn distance_operators_are_vector_distance_with_their_metric() {
    let sql = "SELECT first_name <-> last_name, first_name <=> last_name, \
               first_name <#> last_name FROM person";
    let list = select_list(&planned(oracle(sql), sql));
    for (expr, metric) in list.iter().zip(["EUCLIDEAN", "COSINE", "DOT"]) {
        assert_distance(expr, metric, sql);
        assert_eq!(call(expr).args[0], col("person.first_name"));
        assert_eq!(call(expr).args[1], col("person.last_name"));
    }
}

#[test]
fn distance_operator_and_metric_keyword_plan_the_same_call() {
    for (operator, metric) in [("<->", "EUCLIDEAN"), ("<=>", "COSINE"), ("<#>", "DOT")] {
        let by_operator = format!("SELECT first_name {operator} last_name FROM person");
        let by_keyword =
            format!("SELECT VECTOR_DISTANCE(first_name, last_name, {metric}) FROM person");
        let lower =
            format!("SELECT vector_distance(first_name, last_name, {}) FROM person", metric.to_lowercase());
        let operator_plan = select_list(&planned(oracle(&by_operator), &by_operator));
        for sql in [by_keyword, lower] {
            assert_eq!(select_list(&planned(oracle(&sql), &sql)), operator_plan, "{sql}");
        }
    }
}

#[test]
fn every_metric_keyword_reaches_the_binding_typed() {
    for metric in [
        "COSINE",
        "DOT",
        "EUCLIDEAN",
        "EUCLIDEAN_SQUARED",
        "L2_SQUARED",
        "MANHATTAN",
        "HAMMING",
        "JACCARD",
    ] {
        let sql = format!("SELECT VECTOR_DISTANCE(first_name, last_name, {metric}) FROM person");
        assert_distance(&select_list(&planned(oracle(&sql), &sql))[0], metric, &sql);
    }
    let sql = "SELECT VECTOR_DISTANCE(first_name, last_name) FROM person";
    let list = select_list(&planned(oracle(sql), sql));
    assert_eq!(call(&list[0]).args.len(), 2, "{sql}: no metric, no third argument");
}

/// A metric keyword is the keyword even where a column of its name is
/// in scope; the operator form plans the same through a CTE and a derived
/// table.
#[test]
fn metric_keyword_is_never_a_column_and_wrapping_keeps_it() {
    for sql in [
        "SELECT vector_distance(first_name, last_name, cosine) \
         FROM (SELECT first_name, last_name, 1 cosine FROM person) t",
        "WITH w AS (SELECT first_name, last_name, 2 cosine FROM person) \
         SELECT first_name <=> last_name FROM w",
        "SELECT d FROM (SELECT first_name <=> last_name d FROM person) t",
    ] {
        let plan = planned(oracle(sql), sql);
        let mut found = false;
        plan.apply(|node| {
            for expr in node.expressions() {
                expr.apply(|expr| {
                    if let Expr::ScalarFunction(call) = expr
                        && call.func.name() == "vector_distance"
                    {
                        assert_distance(expr, "COSINE", sql);
                        found = true;
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk the plan");
        assert!(found, "{sql}");
    }
}

#[test]
fn distance_operator_needs_the_distance_function() {
    let sql = "SELECT first_name <-> last_name FROM person";
    assert!(plan_in(sql, &OracleDialect {}, MockSessionState::default()).is_err());
}

/// TO_VECTOR's element format and storage keywords reach the
/// binding as typed keyword arguments, columns of their names
/// notwithstanding.
#[test]
fn to_vector_keyword_arguments_are_typed() {
    for sql in [
        "SELECT TO_VECTOR(first_name, 2, FLOAT32, DENSE) FROM person",
        "SELECT to_vector(first_name, 2, float32, dense) \
         FROM (SELECT first_name, 7 float32, 8 dense FROM person) t",
    ] {
        let list = select_list(&planned(oracle(sql), sql));
        let call = call(&list[0]);
        assert_eq!(call.func.name(), "to_vector", "{sql}");
        assert_eq!(
            oracle_vector_keyword(&call.args[2]),
            Some((ORACLE_VECTOR_ELEMENT_FORMAT, "FLOAT32")),
            "{sql}"
        );
        assert_eq!(
            oracle_vector_keyword(&call.args[3]),
            Some((ORACLE_VECTOR_STORAGE, "DENSE")),
            "{sql}"
        );
    }
    let sql = "SELECT TO_VECTOR(first_name, 8, BINARY, SPARSE) FROM person";
    let list = select_list(&planned(oracle(sql), sql));
    assert_eq!(
        oracle_vector_keyword(&call(&list[0]).args[2]),
        Some((ORACLE_VECTOR_ELEMENT_FORMAT, "BINARY"))
    );
    assert_eq!(
        oracle_vector_keyword(&call(&list[0]).args[3]),
        Some((ORACLE_VECTOR_STORAGE, "SPARSE"))
    );
}

/// TO_VECTOR's `*` reaches the binding as the keyword of the
/// position it is written in, never as the wildcard of `COUNT(*)`.
#[test]
fn to_vector_star_is_typed_by_position() {
    let sql = "SELECT TO_VECTOR(first_name, *, *) FROM person";
    let list = select_list(&planned(oracle(sql), sql));
    let args = &call(&list[0]).args;
    assert_eq!(
        oracle_vector_keyword(&args[1]),
        Some((ORACLE_VECTOR_DIMENSION_COUNT, "*"))
    );
    assert_eq!(
        oracle_vector_keyword(&args[2]),
        Some((ORACLE_VECTOR_ELEMENT_FORMAT, "*"))
    );
    let sql = "SELECT TO_VECTOR(first_name, 3, *, DENSE), TO_VECTOR(last_name, *, FLOAT32) \
               FROM person";
    let list = select_list(&planned(oracle(sql), sql));
    let first = &call(&list[0]).args;
    assert!(oracle_vector_keyword(&first[1]).is_none(), "{sql}");
    assert_eq!(
        oracle_vector_keyword(&first[2]),
        Some((ORACLE_VECTOR_ELEMENT_FORMAT, "*"))
    );
    assert_eq!(
        oracle_vector_keyword(&first[3]),
        Some((ORACLE_VECTOR_STORAGE, "DENSE"))
    );
    let second = &call(&list[1]).args;
    assert_eq!(
        oracle_vector_keyword(&second[1]),
        Some((ORACLE_VECTOR_DIMENSION_COUNT, "*"))
    );
    assert_eq!(
        oracle_vector_keyword(&second[2]),
        Some((ORACLE_VECTOR_ELEMENT_FORMAT, "FLOAT32"))
    );
    // `*` as the storage is the storage keyword of the default storage.
    let sql = "SELECT TO_VECTOR(first_name, *, *, *) FROM person";
    let list = select_list(&planned(oracle(sql), sql));
    let args = &call(&list[0]).args;
    assert_eq!(
        oracle_vector_keyword(&args[3]),
        Some((ORACLE_VECTOR_STORAGE, "*"))
    );
}

// ----------------------------------------------------------------------------
// FETCH APPROX: the row limit says it may be approximate
// ----------------------------------------------------------------------------

#[test]
fn fetch_approx_marks_the_limit_over_the_distance_ordering() {
    for sql in [
        "SELECT id FROM person ORDER BY first_name <-> last_name FETCH APPROX FIRST 3 ROWS ONLY",
        "SELECT id FROM person ORDER BY VECTOR_DISTANCE(first_name, last_name, EUCLIDEAN) \
         FETCH APPROXIMATE FIRST 3 ROWS ONLY",
        "SELECT * FROM (SELECT id FROM person ORDER BY first_name <-> last_name \
         FETCH APPROX FIRST 3 ROWS ONLY) t",
    ] {
        let plan = planned(oracle(sql), sql);
        let limits = limits(&plan);
        assert_eq!(limits.len(), 1, "{sql}");
        assert!(limits[0].approximate, "{sql}");
        assert!(plan.display_indent().to_string().contains("approximate=true"), "{sql}");
        let mut ordered_by_distance = false;
        limits[0]
            .input
            .apply(|node| {
                if let LogicalPlan::Sort(sort) = node {
                    assert_distance(&sort.expr[0].expr, "EUCLIDEAN", sql);
                    ordered_by_distance = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walk the plan");
        assert!(ordered_by_distance, "{sql}");
    }
    let sql = "SELECT id FROM person ORDER BY first_name <-> last_name FETCH FIRST 3 ROWS ONLY";
    let plan = planned(oracle(sql), sql);
    assert!(limits(&plan).iter().all(|limit| !limit.approximate), "{sql}");
}

// ----------------------------------------------------------------------------
// Quantified comparison with an expression list
// ----------------------------------------------------------------------------

/// Records the operand types of every comparison the expression planners
/// are asked to plan, and whether its left side is a quantified operand.
#[derive(Debug, Default)]
struct ComparisonPairs(Mutex<Vec<(bool, DataType, DataType)>>);

impl ExprPlanner for ComparisonPairs {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        self.0.lock().expect("comparison recorder").push((
            matches!(expr.left, Expr::QuantifiedOperand(_)),
            expr.left.get_type(schema)?,
            expr.right.get_type(schema)?,
        ));
        Ok(PlannerResult::Original(expr))
    }
}

/// How often `needle` occurs in `haystack`.
fn occurrences(haystack: &Expr, needle: &Expr) -> usize {
    let mut count = 0;
    haystack
        .apply(|expr| {
            if expr == needle {
                count += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk the expression");
    count
}

/// The parts of a quantified list comparison: whether it is ANY, its
/// operand, its operator and its comparisons.
fn quantified_list(expr: &Expr) -> (bool, &Expr, Operator, &[Expr]) {
    match expr {
        Expr::AnyExpr(AnyExpr {
            expr,
            op,
            source: QuantifiedSource::Comparisons(comparisons),
        }) => (true, expr, *op, comparisons),
        Expr::AllExpr(AllExpr {
            expr,
            op,
            source: QuantifiedSource::Comparisons(comparisons),
        }) => (false, expr, *op, comparisons),
        other => panic!("not a quantified list comparison: {other}"),
    }
}

/// The quantified list the plan's filter tests, through a NOT.
fn filtered_list(sql: &str) -> Expr {
    match predicate(&planned(oracle(sql), sql)) {
        Expr::Not(inner) => *inner,
        other => other,
    }
}

/// Every left operand, whatever its kind, is the quantified comparison's
/// operand, written once in the plan; each comparison compares the
/// operand's slot, typed as the operand, with one element, in order.
#[test]
fn quantified_list_evaluates_its_left_operand_once_whatever_it_is() {
    for (sql, operand) in [
        ("SELECT id FROM person WHERE age > ANY (1, 2)", col("person.age")),
        (
            "SELECT id FROM person WHERE age + 1 > ANY (1, 2)",
            col("person.age") + Expr::Literal(ScalarValue::Int32(Some(1)), None),
        ),
        (
            "SELECT id FROM person WHERE random() > ANY (1, 2)",
            Expr::ScalarFunction(ScalarFunction::new_udf(
                function("random", Signature::exact(vec![], Volatility::Volatile), DataType::Float64),
                vec![],
            )),
        ),
        (
            "SELECT id FROM person WHERE :low > ANY (1, 2)",
            Expr::Placeholder(datafusion_expr::expr::Placeholder::new_with_field(
                ":low".to_string(),
                Some(Arc::new(Field::new("Int32(1)", DataType::Int32, false))),
            )),
        ),
    ] {
        let predicate = filtered_list(sql);
        let (any, planned_operand, op, comparisons) = quantified_list(&predicate);
        assert!(any, "{sql}");
        assert_eq!(op, Operator::Gt, "{sql}");
        assert_eq!(comparisons.len(), 2, "{sql}");
        if !matches!(operand, Expr::Placeholder(_)) {
            assert_eq!(planned_operand, &operand, "{sql}");
            assert_eq!(occurrences(&predicate, &operand), 1, "{sql}: {predicate}");
        }
        for (comparison, element) in comparisons.iter().zip([1_i32, 2]) {
            let Expr::BinaryExpr(datafusion_expr::BinaryExpr { left, op, right }) =
                comparison
            else {
                panic!("{sql}: {comparison}");
            };
            assert!(matches!(left.as_ref(), Expr::QuantifiedOperand(_)), "{sql}");
            assert_eq!(*op, Operator::Gt, "{sql}");
            assert_eq!(
                right.as_ref(),
                &Expr::Literal(ScalarValue::Int32(Some(element)), None),
                "{sql}"
            );
        }
    }
    // A scalar subquery as the operand is one subquery of the plan.
    let sql = "SELECT id FROM person WHERE (SELECT age FROM person WHERE id = 1) >= ALL (1, 2)";
    let predicate = filtered_list(sql);
    let (any, operand, _, _) = quantified_list(&predicate);
    assert!(!any, "{sql}");
    assert!(matches!(operand, Expr::ScalarSubquery(_)), "{sql}");
    let mut subqueries = 0;
    predicate
        .apply(|expr| {
            if matches!(expr, Expr::ScalarSubquery(_)) {
                subqueries += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk the predicate");
    assert_eq!(subqueries, 1, "{sql}: {predicate}");
    // A row operand alike, compared with each row.
    let sql = "SELECT id FROM person WHERE (age, id) = ANY ((1, 2), (3, 4))";
    let predicate = filtered_list(sql);
    let (_, operand, op, comparisons) = quantified_list(&predicate);
    assert_eq!(op, Operator::Eq, "{sql}");
    assert_eq!(comparisons.len(), 2, "{sql}");
    assert_eq!(occurrences(&predicate, operand), 1, "{sql}: {predicate}");
}

/// A one-element list is a list, NULL and bind
/// elements are elements, a scalar subquery element is one subquery, and
/// the comparison's NOT keeps the quantified form.
#[test]
fn quantified_list_elements_of_every_kind() {
    for (sql, elements) in [
        ("SELECT id FROM person WHERE age = ANY (1 + 2)", 1),
        ("SELECT id FROM person WHERE 3 > ALL (age)", 1),
        ("SELECT id FROM person WHERE age > ALL (1, NULL)", 2),
        ("SELECT id FROM person WHERE age >= ALL (:low, :high)", 2),
        ("SELECT id FROM person WHERE age = ANY ((SELECT 3), 4)", 2),
        ("SELECT id FROM person WHERE NOT (age <> ALL (1, 2, 3))", 3),
        ("SELECT id FROM person WHERE age = SOME (1, 2)", 2),
    ] {
        let predicate = filtered_list(sql);
        let (_, _, _, comparisons) = quantified_list(&predicate);
        assert_eq!(comparisons.len(), elements, "{sql}");
    }
    let sql = "SELECT id FROM person WHERE NOT (age <> ALL (1, 2, 3))";
    assert!(
        matches!(predicate(&planned(oracle(sql), sql)), Expr::Not(_)),
        "{sql}"
    );
}

/// Each element is compared with the operand by the comparison's own
/// typing: the expression planners see `operand op element` for every
/// element, with the operand's type on the left, exactly the pair the same
/// comparison written alone gives them.
#[test]
fn quantified_list_elements_are_typed_as_written_comparisons() {
    let pairs = |sql: &str| {
        let recorder = Arc::new(ComparisonPairs::default());
        let state =
            session().with_expr_planner(Arc::clone(&recorder) as Arc<dyn ExprPlanner>);
        planned(plan_in(sql, &OracleDialect {}, state), sql);
        recorder.0.lock().expect("comparison recorder").clone()
    };
    let list = pairs("SELECT id FROM person WHERE age > ANY (1, 2.5)");
    assert_eq!(
        list,
        vec![
            (true, DataType::Int32, DataType::Int32),
            (true, DataType::Int32, DataType::Float64),
        ]
    );
    let alone: Vec<_> = pairs("SELECT id FROM person WHERE age > 1 OR age > 2.5")
        .into_iter()
        .filter(|(_, _, right)| right != &DataType::Boolean)
        .map(|(_, left, right)| (true, left, right))
        .collect();
    assert_eq!(list, alone[..2].to_vec());
}

/// The slot carries the operand's type, nullability and metadata under one
/// fixed name: the operand's own name is no part of a comparison, so the
/// same list over a renamed operand plans the same comparisons.
#[test]
fn quantified_operand_slot_is_named_for_the_slot_not_the_operand() {
    let comparisons = |sql: &str| {
        let predicate = filtered_list(sql);
        let (_, _, _, comparisons) = quantified_list(&predicate);
        comparisons.to_vec()
    };
    let written = comparisons("SELECT id FROM person WHERE age > ANY (1, 2)");
    for sql in [
        "SELECT id FROM (SELECT id, age AS years FROM person) p WHERE years > ANY (1, 2)",
        "SELECT id FROM (SELECT id, age AS \"Age\" FROM person) p WHERE \"Age\" > ANY (1, 2)",
    ] {
        assert_eq!(comparisons(sql), written, "{sql}");
    }
    for comparison in &written {
        comparison
            .apply(|expr| {
                if let Expr::QuantifiedOperand(slot) = expr {
                    assert_eq!(slot.name(), QUANTIFIED_OPERAND_NAME);
                    assert_eq!(slot.data_type(), &DataType::Int32);
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walk the comparison");
    }
}

/// A comparison list whose slots no longer have its operand's type was not
/// planned for the pair it compares: typing it refuses it, as the query and
/// its condition are typed, rather than run conversions chosen for the old
/// pair.
#[test]
fn a_slot_of_another_type_than_its_operand_is_refused() {
    let schema = DFSchema::try_from_qualified_schema(
        "person",
        &arrow::datatypes::Schema::new(vec![Field::new("age", DataType::Int32, true)]),
    )
    .expect("schema");
    let list = |slot_type: DataType| {
        let slot = Expr::quantified_operand(&Field::new("age", slot_type, true));
        let comparisons = vec![
            slot.clone().gt(Expr::Literal(ScalarValue::Int32(Some(1)), None)),
            slot.gt(Expr::Literal(ScalarValue::Int32(Some(2)), None)),
        ];
        Expr::AnyExpr(AnyExpr::new(
            Box::new(col("person.age")),
            Operator::Gt,
            QuantifiedSource::Comparisons(comparisons),
        ))
    };
    assert_eq!(list(DataType::Int32).get_type(&schema).expect("typed"), DataType::Boolean);
    list(DataType::Int32).to_field(&schema).expect("typed");
    let stale = list(DataType::Utf8);
    assert!(stale.get_type(&schema).is_err());
    assert!(stale.to_field(&schema).is_err());
    // A list nested in an element reads its own operand's slots.
    let nested = Expr::AnyExpr(AnyExpr::new(
        Box::new(Expr::Literal(ScalarValue::Boolean(Some(true)), None)),
        Operator::Eq,
        QuantifiedSource::Comparisons(vec![
            Expr::quantified_operand(&Field::new("", DataType::Boolean, true))
                .eq(list(DataType::Int32)),
        ]),
    ));
    assert_eq!(nested.get_type(&schema).expect("typed"), DataType::Boolean);
}

/// The same form wherever a condition is planned.
#[test]
fn quantified_list_in_every_clause() {
    for sql in [
        "SELECT CASE WHEN age > ANY (1, 2) THEN 1 ELSE 0 END FROM person",
        "SELECT age FROM person GROUP BY age HAVING age > ANY (1, 2)",
        "SELECT p.id FROM person p JOIN orders o ON o.qty > ANY (p.age, 1)",
        "SELECT age > ANY (1, 2) FROM person",
    ] {
        let plan = planned(oracle(sql), sql);
        let mut found = 0;
        plan.apply(|node| {
            for expr in node.expressions() {
                expr.apply(|expr| {
                    if matches!(
                        expr,
                        Expr::AnyExpr(AnyExpr {
                            source: QuantifiedSource::Comparisons(_),
                            ..
                        })
                    ) {
                        found += 1;
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk the plan");
        assert!(found >= 1, "{sql}");
    }
    // An expression planned on its own against a table's columns, as a
    // CHECK constraint is.
    let context = MockContextProvider { state: session() };
    let planner = SqlToRel::new_with_options(&context, ParserOptions::default());
    let schema = DFSchema::try_from_qualified_schema(
        "person",
        &arrow::datatypes::Schema::new(vec![Field::new("age", DataType::Int32, true)]),
    )
    .expect("schema");
    let mut statements =
        DFParser::parse_sql_with_dialect("SELECT age < ALL (100, 200)", &OracleDialect {})
            .expect("parse");
    let statement = statements.pop_front().expect("one statement");
    let datafusion_sql::parser::Statement::Statement(statement) = &statement else {
        panic!("a statement");
    };
    let sqlparser::ast::Statement::Query(query) = statement.as_ref() else {
        panic!("a query");
    };
    let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("a select");
    };
    let sqlparser::ast::SelectItem::UnnamedExpr(condition) = &select.projection[0] else {
        panic!("an expression");
    };
    let planned = planner
        .sql_to_expr_ref(condition, &schema, &mut datafusion_sql::planner::PlannerContext::new())
        .expect("plan the condition");
    let (any, operand, _, comparisons) = quantified_list(&planned);
    assert!(!any);
    assert_eq!(operand, &col("person.age"));
    assert_eq!(comparisons.len(), 2);
}

/// A row operand compares with `=` and `<>` only.
#[test]
fn row_operand_takes_no_ordering_quantified_comparison() {
    for sql in [
        "SELECT id FROM person WHERE (age, id) < ANY ((1, 3))",
        "SELECT id FROM person WHERE (age, id) >= ALL ((1, 3), (2, 2))",
    ] {
        let refusal = refused(oracle(sql), sql);
        assert!(refusal.message.starts_with("ORA-01796"), "{sql}: {}", refusal.message);
    }
}

// ----------------------------------------------------------------------------
// Hierarchical operators outside a hierarchical query
// ----------------------------------------------------------------------------

#[test]
fn hierarchical_operators_need_a_connect_by_clause() {
    for sql in [
        "SELECT LEVEL FROM person",
        "SELECT id FROM person WHERE level = 1",
        "SELECT id FROM person ORDER BY level",
        "SELECT level + 1 x FROM person",
        "SELECT CONNECT_BY_ISLEAF FROM person",
        "SELECT connect_by_iscycle FROM person",
        "SELECT connect_by_isleaf FROM (SELECT 7 connect_by_isleaf FROM person)",
        "SELECT PRIOR first_name FROM person",
        "SELECT CONNECT_BY_ROOT first_name FROM person",
        "SELECT (SELECT level FROM person) l FROM person",
        "SELECT x FROM (SELECT level x FROM person) t",
    ] {
        let refusal = refused(oracle(sql), sql);
        assert_eq!(
            refusal.message, "ORA-01788: CONNECT BY clause required in this query block",
            "{sql}"
        );
    }
    // A quoted or qualified spelling is a column.
    for sql in [
        "SELECT \"LEVEL\" FROM (SELECT 7 \"LEVEL\" FROM person) t",
        "SELECT t.connect_by_isleaf FROM (SELECT 7 connect_by_isleaf FROM person) t",
    ] {
        planned(oracle(sql), sql);
    }
}

#[test]
fn a_hierarchical_query_block_is_not_planned_without_its_hierarchy() {
    let sql = "SELECT id FROM person START WITH age = 1 CONNECT BY PRIOR id = age";
    assert!(oracle(sql).is_err(), "{sql}");
}

// ----------------------------------------------------------------------------
// MINUS and Oracle's set-operator associativity
// ----------------------------------------------------------------------------

#[test]
fn minus_is_except() {
    for (minus, except) in [
        (
            "SELECT id FROM person MINUS SELECT id FROM person WHERE age > 1",
            "SELECT id FROM person EXCEPT SELECT id FROM person WHERE age > 1",
        ),
        (
            "SELECT id FROM person UNION SELECT id FROM person WHERE age = 2 \
             MINUS SELECT id FROM person WHERE age = 3",
            "SELECT id FROM person UNION SELECT id FROM person WHERE age = 2 \
             EXCEPT SELECT id FROM person WHERE age = 3",
        ),
    ] {
        assert_eq!(
            planned(oracle(minus), minus).display_indent().to_string(),
            planned(oracle(except), except).display_indent().to_string(),
            "{minus}"
        );
    }
}

/// Oracle evaluates every set operator left to right with equal
/// precedence, so `a UNION b INTERSECT c` is `(a UNION b) INTERSECT c`;
/// parentheses override.
#[test]
fn oracle_set_operators_associate_left_to_right() {
    for (written, grouped) in [
        (
            "SELECT id FROM person UNION SELECT id FROM person WHERE age = 1 \
             INTERSECT SELECT id FROM person WHERE age = 2",
            "(SELECT id FROM person UNION SELECT id FROM person WHERE age = 1) \
             INTERSECT SELECT id FROM person WHERE age = 2",
        ),
        (
            "SELECT id FROM person UNION ALL SELECT id FROM person WHERE age = 1 \
             MINUS SELECT id FROM person WHERE age = 2 INTERSECT SELECT id FROM person WHERE age = 3",
            "((SELECT id FROM person UNION ALL SELECT id FROM person WHERE age = 1) \
             MINUS SELECT id FROM person WHERE age = 2) INTERSECT SELECT id FROM person WHERE age = 3",
        ),
    ] {
        assert_eq!(
            planned(oracle(written), written).display_indent().to_string(),
            planned(oracle(grouped), grouped).display_indent().to_string(),
            "{written}"
        );
    }
    let left_deep = "SELECT id FROM person UNION SELECT id FROM person WHERE age = 1 \
                     INTERSECT SELECT id FROM person WHERE age = 2";
    let right_grouped = "SELECT id FROM person UNION (SELECT id FROM person WHERE age = 1 \
                         INTERSECT SELECT id FROM person WHERE age = 2)";
    assert_ne!(
        planned(oracle(left_deep), left_deep).display_indent().to_string(),
        planned(oracle(right_grouped), right_grouped)
            .display_indent()
            .to_string(),
    );
}

/// A parenthesized operand with its own ORDER BY and row limit keeps them.
#[test]
fn parenthesized_set_operand_keeps_its_row_limit() {
    let sql = "(SELECT id FROM person ORDER BY id FETCH FIRST 1 ROWS ONLY) \
               UNION ALL SELECT id FROM person";
    for plan in [oracle(sql), postgres(sql)] {
        let plan = planned(plan, sql);
        let LogicalPlan::Union(union) = &plan else {
            panic!("{sql}: {plan}");
        };
        assert_eq!(limits(&union.inputs[0]).len(), 1, "{sql}");
        assert!(limits(&union.inputs[1]).is_empty(), "{sql}");
    }
}

// ----------------------------------------------------------------------------
// INTERVAL(p) 'v' is a literal of the type INTERVAL(p)
// ----------------------------------------------------------------------------

#[test]
fn prefix_interval_precision_reaches_the_cast_as_cast_writes_it() {
    let targets = |sql: &str| {
        let recorder = Arc::new(CastTargets::default());
        let state = MockSessionState::default()
            .with_expr_planner(Arc::clone(&recorder) as Arc<dyn ExprPlanner>);
        planned(plan_in(sql, &PostgreSqlDialect {}, state), sql);
        recorder.0.lock().expect("cast recorder").clone()
    };
    for precision in [0_u64, 2, 6, 7] {
        let literal = format!("SELECT INTERVAL({precision}) '1.23456789 seconds'");
        let cast = format!("SELECT CAST('1.23456789 seconds' AS INTERVAL({precision}))");
        let literal_targets = targets(&literal);
        assert_eq!(literal_targets.len(), 1, "{literal}");
        assert!(
            matches!(literal_targets[0].0, DataType::Interval(_)),
            "{literal}"
        );
        assert_eq!(literal_targets, targets(&cast), "{literal}");
    }
}

// ----------------------------------------------------------------------------
// Qualified column references name only the FROM items they may
// ----------------------------------------------------------------------------

fn assert_invalid_reference(sql: &str, table: &str, hint: Option<&str>, detail: Option<&str>) {
    let refusal = refused(postgres(sql), sql);
    assert_eq!(refusal.sqlstate, "42P01", "{sql}");
    assert_eq!(
        refusal.message,
        format!("invalid reference to FROM-clause entry for table \"{table}\""),
        "{sql}"
    );
    assert_eq!(
        refusal.hint.as_deref(),
        hint.map(|alias| format!("Perhaps you meant to reference the table alias \"{alias}\"."))
            .as_deref(),
        "{sql}"
    );
    assert_eq!(
        refusal.detail.as_deref(),
        detail
            .map(|entry| format!(
                "There is an entry for table \"{entry}\", but it cannot be referenced from this part of the query."
            ))
            .as_deref(),
        "{sql}"
    );
}

#[test]
fn an_alias_hides_its_relations_name_from_a_qualified_reference() {
    // The relation is in the FROM clause under an alias.
    for sql in [
        "SELECT public.person.id FROM public.person e",
        "SELECT e.id FROM public.person e WHERE public.person.id = 7",
        "SELECT public.person.* FROM public.person e",
    ] {
        assert_invalid_reference(sql, "person", Some("e"), None);
    }
    // An entry of the name the reference cannot reach.
    for sql in [
        "SELECT other.person.id FROM public.person",
        "SELECT public.person.order_id FROM orders AS person",
        "SELECT public.person.* FROM orders AS person",
        "SELECT (SELECT public.person.order_id FROM orders AS person) FROM person e",
        "WITH person AS (SELECT 1 AS id) SELECT public.person.id FROM person",
        "SELECT public.person.id FROM (SELECT 1 AS id) person",
    ] {
        assert_invalid_reference(sql, "person", None, Some("person"));
    }
    // A bare name behind an alias names no entry: a missing one.
    let sql = "SELECT person.id FROM public.person e";
    let error = postgres(sql).expect_err(sql);
    assert!(
        refusal(&error).is_none_or(|refusal| refusal.message.starts_with("missing")),
        "{sql}: {error}"
    );
}

/// The refusal carries the reference it refuses, so an embedder names the
/// condition by it rather than by its message (Oracle: ORA-00904).
#[test]
fn a_refused_qualified_reference_carries_the_reference() {
    for (sql, qualifier, column) in [
        (
            "SELECT public.person.id FROM public.person e",
            TableReference::partial("public", "person"),
            Some("id"),
        ),
        (
            "SELECT other.person.id FROM public.person",
            TableReference::partial("other", "person"),
            Some("id"),
        ),
        (
            "SELECT public.person.* FROM public.person e",
            TableReference::partial("public", "person"),
            None,
        ),
    ] {
        let refusal = refused(postgres(sql), sql);
        assert_eq!(
            refusal.missing_from_entry.as_deref(),
            Some(&MissingFromEntryReference {
                qualifier,
                column: column.map(str::to_owned),
            }),
            "{sql}"
        );
    }
}

/// A select-list wildcard whose qualifier no FROM item answers to is
/// PostgreSQL's "missing FROM-clause entry",
/// carried as the reference with no column, as the refusal of a hidden entry
/// is: a client names the condition by it (Oracle: a
/// schema-qualified wildcard is ORA-00964, a bare one ORA-00904),
/// whatever the item is wrapped in.
#[test]
fn a_wildcard_whose_qualifier_names_no_entry_carries_the_reference() {
    for (sql, qualifier, message) in [
        (
            "SELECT x.* FROM person e",
            TableReference::bare("x"),
            "missing FROM-clause entry for table \"x\"",
        ),
        (
            "SELECT (x.*) FROM person e",
            TableReference::bare("x"),
            "missing FROM-clause entry for table \"x\"",
        ),
        (
            "SELECT 1, other.person.* FROM orders",
            TableReference::partial("other", "person"),
            "missing FROM-clause entry for table \"person\"",
        ),
        (
            "SELECT public.person.* FROM public.person e",
            TableReference::partial("public", "person"),
            "invalid reference to FROM-clause entry for table \"person\"",
        ),
        (
            "SELECT (SELECT public.person.* FROM orders AS person) FROM person e",
            TableReference::partial("public", "person"),
            "invalid reference to FROM-clause entry for table \"person\"",
        ),
    ] {
        let refusal = refused(postgres(sql), sql);
        assert_eq!(refusal.sqlstate, "42P01", "{sql}");
        assert_eq!(refusal.message, message, "{sql}");
        assert_eq!(
            refusal.missing_from_entry.as_deref(),
            Some(&MissingFromEntryReference {
                qualifier,
                column: None,
            }),
            "{sql}"
        );
    }
    for sql in [
        "SELECT e.* FROM person e",
        "SELECT (e.*) FROM person e",
        "SELECT person.* FROM public.person",
        "SELECT public.person.*, e.* FROM public.person, person e",
    ] {
        planned(postgres(sql), sql);
    }
}

#[test]
fn an_unaliased_relation_answers_to_its_qualified_name() {
    for sql in [
        "SELECT public.person.id FROM public.person",
        "SELECT person.id FROM public.person",
        "SELECT public.person.id FROM public.person WHERE public.person.id = 7 \
         GROUP BY public.person.id ORDER BY public.person.id",
        "SELECT e.id FROM public.person e",
        "SELECT (SELECT public.person.id) FROM public.person",
        "WITH w AS (SELECT public.person.id FROM public.person) SELECT id FROM w",
        "SELECT public.person.* FROM public.person",
        "SELECT public.person.id FROM person",
    ] {
        planned(postgres(sql), sql);
    }
}

/// A name with its schema passes by an alias, a derived table and a common
/// table expression of the relation's name, and names the relation of a query
/// further out, whose columns the bare name qualifies too.
#[test]
fn a_qualified_name_finds_its_relation_past_an_alias_of_the_name() {
    for sql in [
        "SELECT 1 FROM person WHERE EXISTS \
         (SELECT 1 FROM orders AS person WHERE person.order_id = public.person.id)",
        "SELECT 1 FROM person WHERE EXISTS \
         (WITH person AS (SELECT 1 AS id) SELECT 1 FROM person WHERE person.id = public.person.id)",
        "SELECT 1 FROM person WHERE EXISTS \
         (SELECT 1 FROM (SELECT 1 AS id) person WHERE person.id = public.person.id)",
        "SELECT 1 FROM person WHERE EXISTS \
         (SELECT 1 FROM orders AS person, LATERAL (SELECT public.person.id) q)",
    ] {
        let plan = planned(postgres(sql), sql).display_indent().to_string();
        assert!(plan.contains("outer_ref(person.id)"), "{sql}: {plan}");
    }
    // A write joins its target's rows with what the sub-select reads.
    for sql in [
        "UPDATE person SET age = 1 WHERE EXISTS \
         (SELECT 1 FROM orders AS person WHERE person.order_id = public.person.id)",
        "DELETE FROM person WHERE EXISTS \
         (SELECT 1 FROM orders AS person WHERE person.order_id = public.person.id)",
    ] {
        let plan = planned(postgres(sql), sql).display_indent().to_string();
        assert!(
            plan.contains("Filter: __carried_semi_0.__c0 = person.id"),
            "{sql}: {plan}"
        );
    }
    // The wildcard of a relation of the query around is that relation's
    // columns.
    let sql = "SELECT 1 FROM j1 WHERE EXISTS (SELECT public.j1.* FROM orders AS j1)";
    let plan = planned(postgres(sql), sql).display_indent().to_string();
    assert!(plan.contains("outer_ref(j1.j1_string)"), "{sql}: {plan}");
    // Of a query between the two the reference would read, the relation gives
    // up the name.
    let sql = "SELECT 1 FROM person WHERE EXISTS \
               (SELECT 1 FROM (SELECT order_id AS id FROM orders) AS person \
               WHERE EXISTS (SELECT 1 FROM j1 WHERE j1_id = public.person.id \
               AND j1_id = person.id))";
    let plan = planned(postgres(sql), sql).display_indent().to_string();
    assert!(plan.contains("outer_ref(person.id)"), "{sql}: {plan}");
    assert!(plan.contains("outer_ref(inner\0person.id)"), "{sql}: {plan}");
}

/// The items to the left of a LATERAL one are nearer than the queries around
/// its own: a name both have is that of the item.
#[test]
fn a_lateral_item_reads_its_siblings_before_the_queries_around() {
    let sql = "SELECT (SELECT q.k FROM j1, LATERAL (SELECT j1_id AS k) q) FROM j1 AS o";
    let plan = planned(postgres(sql), sql).display_indent().to_string();
    assert!(plan.contains("outer_ref(j1.j1_id)"), "{plan}");
    assert!(!plan.contains("outer_ref(o.j1_id)"), "{plan}");
}

/// An earlier item of a comma list is not in scope of a later JOIN's ON
/// clause; the WHERE clause sees it.
#[test]
fn comma_item_is_not_in_scope_of_a_later_join_condition() {
    for sql in [
        "SELECT * FROM j1, j2 JOIN j3 ON j3.j3_id = j1.j1_id",
        "SELECT * FROM j1, j2 JOIN j3 ON j3.j3_id = j2.j2_id JOIN person ON person.id = j1.j1_id",
    ] {
        assert_invalid_reference(sql, "j1", None, Some("j1"));
    }
    for sql in [
        "SELECT * FROM j1, j2 JOIN j3 ON j3.j3_id = j2.j2_id WHERE j1.j1_id = j2.j2_id",
        "SELECT * FROM j1, LATERAL (SELECT j1.j1_id) s",
        "SELECT * FROM j1 JOIN j2 ON j2.j2_id = j1.j1_id JOIN j3 ON j3.j3_id = j1.j1_id",
    ] {
        planned(postgres(sql), sql);
    }
}

/// Both array constructors make the array of the elements the planners give:
/// `ARRAY[...]` of its expressions, `ARRAY(SELECT ...)` of its query's rows.
#[test]
fn an_array_holds_its_elements_as_they_are_planned() {
    for (sql, elements) in [
        (
            "SELECT ARRAY[id, age] FROM person",
            vec!["person.id", "person.age"],
        ),
        ("SELECT ARRAY(SELECT id FROM person)", vec!["person.id"]),
        ("SELECT id FROM person", vec![]),
    ] {
        let state = session()
            .with_aggregate_function(array_agg_udaf())
            .with_expr_planner(Arc::new(Elements));
        let mut found = Vec::new();
        planned(plan_in(sql, &PostgreSqlDialect {}, state), sql)
            .apply_with_subqueries(|node| {
                node.apply_expressions(|expr| {
                    expr.apply(|expr| {
                        if let Expr::ScalarFunction(call) = expr
                            && call.func.name() == "element"
                        {
                            found.push(call.args[0].to_string());
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                })
            })
            .expect("walk the plan");
        assert_eq!(found, elements, "{sql}");
    }
}
