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
use std::sync::Arc;

use crate::ScalarFunctionExpr;
use crate::{
    PhysicalExpr,
    expressions::{
        self, Column, Literal, QUANTIFIED_OPERAND_COLUMN, QuantifiedListExpr,
        QuantifiedOperandExpr, binary, like, similar_to,
    },
};

use std::sync::LazyLock;

use arrow::datatypes::{Field, Schema};
use datafusion_common::config::ConfigOptions;
use datafusion_common::refusal_err;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{
    DFSchema, Result, ScalarValue, ToDFSchema, not_impl_err, plan_err,
};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::expr::{
    Alias, AllExpr, AnyExpr, Cast, InList, Placeholder, QuantifiedSource, ScalarFunction,
};
use datafusion_expr::var_provider::VarType;
use datafusion_expr::var_provider::is_system_variables;
use datafusion_expr::{
    Between, BinaryExpr, Expr, Like, Operator, TryCast, binary_expr, lit,
};

/// The options a scalar function is planned with when the [ExecutionProps] carry
/// none. They are the defaults and nothing mutates them, so every function node
/// shares one value: `ConfigOptions::default()` is not free, and a caller that
/// plans an expression per statement or per row would otherwise build one for
/// each function node.
fn default_config_options() -> Arc<ConfigOptions> {
    static DEFAULT: LazyLock<Arc<ConfigOptions>> =
        LazyLock::new(|| Arc::new(ConfigOptions::default()));
    Arc::clone(&DEFAULT)
}

/// [PhysicalExpr] evaluate DataFusion expressions such as `A + 1`, or `CAST(c1
/// AS int)`.
///
/// [PhysicalExpr] are the physical counterpart to [Expr] used in logical
/// planning, and can be evaluated directly on a [RecordBatch]. They are
/// normally created from [Expr] by a [PhysicalPlanner] and can be created
/// directly using [create_physical_expr].
///
/// A Physical expression knows its type, nullability and how to evaluate itself.
///
/// [PhysicalPlanner]: https://docs.rs/datafusion/latest/datafusion/physical_planner/trait.PhysicalPlanner.html
/// [RecordBatch]: https://docs.rs/arrow/latest/arrow/record_batch/struct.RecordBatch.html
///
/// # Example: Create `PhysicalExpr` from `Expr`
/// ```
/// # use arrow::datatypes::{DataType, Field, Schema};
/// # use datafusion_common::DFSchema;
/// # use datafusion_expr::{Expr, col, lit};
/// # use datafusion_physical_expr::create_physical_expr;
/// # use datafusion_expr::execution_props::ExecutionProps;
/// // For a logical expression `a = 1`, we can create a physical expression
/// let expr = col("a").eq(lit(1));
/// // To create a PhysicalExpr we need 1. a schema
/// let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
/// let df_schema = DFSchema::try_from(schema).unwrap();
/// // 2. ExecutionProps
/// let props = ExecutionProps::new();
/// // We can now create a PhysicalExpr:
/// let physical_expr = create_physical_expr(&expr, &df_schema, &props).unwrap();
/// ```
///
/// # Example: Executing a PhysicalExpr to obtain [ColumnarValue]
/// ```
/// # use std::sync::Arc;
/// # use arrow::array::{cast::AsArray, BooleanArray, Int32Array, RecordBatch};
/// # use arrow::datatypes::{DataType, Field, Schema};
/// # use datafusion_common::{assert_batches_eq, DFSchema};
/// # use datafusion_expr::{Expr, col, lit, ColumnarValue};
/// # use datafusion_physical_expr::create_physical_expr;
/// # use datafusion_expr::execution_props::ExecutionProps;
/// # let expr = col("a").eq(lit(1));
/// # let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
/// # let df_schema = DFSchema::try_from(schema.clone()).unwrap();
/// # let props = ExecutionProps::new();
/// // Given a PhysicalExpr, for `a = 1` we can evaluate it against a RecordBatch like this:
/// let physical_expr = create_physical_expr(&expr, &df_schema, &props).unwrap();
/// // Input of [1,2,3]
/// let input_batch = RecordBatch::try_from_iter(vec![
///   ("a", Arc::new(Int32Array::from(vec![1, 2, 3])) as _)
/// ]).unwrap();
/// // The result is a ColumnarValue (either an Array or a Scalar)
/// let result = physical_expr.evaluate(&input_batch).unwrap();
/// // In this case, a BooleanArray with the result of the comparison
/// let ColumnarValue::Array(arr) = result else {
///  panic!("Expected an array")
/// };
/// assert_eq!(arr.as_boolean(), &BooleanArray::from(vec![true, false, false]));
/// ```
///
/// [ColumnarValue]: datafusion_expr::ColumnarValue
///
/// Create a physical expression from a logical expression ([Expr]).
///
/// # Arguments
///
/// * `e` - The logical expression
/// * `input_dfschema` - The DataFusion schema for the input, used to resolve `Column` references
///   to qualified or unqualified fields by name.
pub fn create_physical_expr(
    e: &Expr,
    input_dfschema: &DFSchema,
    execution_props: &ExecutionProps,
) -> Result<Arc<dyn PhysicalExpr>> {
    let input_schema = input_dfschema.as_arrow();

    match e {
        Expr::Alias(Alias { expr, metadata, .. }) => {
            if let Expr::Literal(v, prior_metadata) = expr.as_ref() {
                let new_metadata = FieldMetadata::merge_options(
                    prior_metadata.as_ref(),
                    metadata.as_ref(),
                );
                Ok(Arc::new(Literal::new_with_metadata(
                    v.clone(),
                    new_metadata,
                )))
            } else {
                Ok(create_physical_expr(expr, input_dfschema, execution_props)?)
            }
        }
        Expr::Column(c) => {
            let idx = input_dfschema.index_of_column(c)?;
            Ok(Arc::new(Column::new(&c.name, idx)))
        }
        Expr::Literal(value, metadata) => Ok(Arc::new(Literal::new_with_metadata(
            value.clone(),
            metadata.clone(),
        ))),
        Expr::ScalarVariable(_, variable_names) => {
            if is_system_variables(variable_names) {
                match execution_props.get_var_provider(VarType::System) {
                    Some(provider) => {
                        let scalar_value = provider.get_value(variable_names.clone())?;
                        Ok(Arc::new(Literal::new(scalar_value)))
                    }
                    _ => plan_err!("No system variable provider found"),
                }
            } else {
                match execution_props.get_var_provider(VarType::UserDefined) {
                    Some(provider) => {
                        let scalar_value = provider.get_value(variable_names.clone())?;
                        Ok(Arc::new(Literal::new(scalar_value)))
                    }
                    _ => plan_err!("No user defined variable provider found"),
                }
            }
        }
        Expr::IsTrue(expr) => {
            let binary_op = binary_expr(
                expr.as_ref().clone(),
                Operator::IsNotDistinctFrom,
                lit(true),
            );
            create_physical_expr(&binary_op, input_dfschema, execution_props)
        }
        Expr::IsNotTrue(expr) => {
            let binary_op =
                binary_expr(expr.as_ref().clone(), Operator::IsDistinctFrom, lit(true));
            create_physical_expr(&binary_op, input_dfschema, execution_props)
        }
        Expr::IsFalse(expr) => {
            let binary_op = binary_expr(
                expr.as_ref().clone(),
                Operator::IsNotDistinctFrom,
                lit(false),
            );
            create_physical_expr(&binary_op, input_dfschema, execution_props)
        }
        Expr::IsNotFalse(expr) => {
            let binary_op =
                binary_expr(expr.as_ref().clone(), Operator::IsDistinctFrom, lit(false));
            create_physical_expr(&binary_op, input_dfschema, execution_props)
        }
        Expr::IsUnknown(expr) => {
            let binary_op = binary_expr(
                expr.as_ref().clone(),
                Operator::IsNotDistinctFrom,
                Expr::Literal(ScalarValue::Boolean(None), None),
            );
            create_physical_expr(&binary_op, input_dfschema, execution_props)
        }
        Expr::IsNotUnknown(expr) => {
            let binary_op = binary_expr(
                expr.as_ref().clone(),
                Operator::IsDistinctFrom,
                Expr::Literal(ScalarValue::Boolean(None), None),
            );
            create_physical_expr(&binary_op, input_dfschema, execution_props)
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            // Create physical expressions for left and right operands
            let lhs = create_physical_expr(left, input_dfschema, execution_props)?;
            let rhs = create_physical_expr(right, input_dfschema, execution_props)?;
            // Note that the logical planner is responsible
            // for type coercion on the arguments (e.g. if one
            // argument was originally Int32 and one was
            // Int64 they will both be coerced to Int64).
            //
            // There should be no coercion during physical
            // planning.
            binary(lhs, *op, rhs, input_schema)
        }
        Expr::Like(Like {
            negated,
            expr,
            pattern,
            escape_char,
            case_insensitive,
        }) => {
            // `\` is the implicit escape, see https://github.com/apache/datafusion/issues/13291
            if escape_char.unwrap_or('\\') != '\\' {
                return refusal_err!("0A000",
                    "LIKE does not support escape_char other than the backslash (\\)"
                );
            }
            let physical_expr =
                create_physical_expr(expr, input_dfschema, execution_props)?;
            let physical_pattern =
                create_physical_expr(pattern, input_dfschema, execution_props)?;
            like(
                *negated,
                *case_insensitive,
                physical_expr,
                physical_pattern,
                input_schema,
            )
        }
        Expr::SimilarTo(Like {
            negated,
            expr,
            pattern,
            escape_char,
            case_insensitive,
        }) => {
            if escape_char.is_some() {
                return refusal_err!("0A000", "SIMILAR TO does not support escape_char yet");
            }
            let physical_expr =
                create_physical_expr(expr, input_dfschema, execution_props)?;
            let physical_pattern =
                create_physical_expr(pattern, input_dfschema, execution_props)?;
            similar_to(*negated, *case_insensitive, physical_expr, physical_pattern)
        }
        Expr::Case(case) => {
            let expr: Option<Arc<dyn PhysicalExpr>> = if let Some(e) = &case.expr {
                Some(create_physical_expr(
                    e.as_ref(),
                    input_dfschema,
                    execution_props,
                )?)
            } else {
                None
            };
            let (when_expr, then_expr): (Vec<&Expr>, Vec<&Expr>) = case
                .when_then_expr
                .iter()
                .map(|(w, t)| (w.as_ref(), t.as_ref()))
                .unzip();
            let when_expr =
                create_physical_exprs(when_expr, input_dfschema, execution_props)?;
            let then_expr =
                create_physical_exprs(then_expr, input_dfschema, execution_props)?;
            let when_then_expr: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> =
                when_expr
                    .iter()
                    .zip(then_expr.iter())
                    .map(|(w, t)| (Arc::clone(w), Arc::clone(t)))
                    .collect();
            let else_expr: Option<Arc<dyn PhysicalExpr>> =
                if let Some(e) = &case.else_expr {
                    Some(create_physical_expr(
                        e.as_ref(),
                        input_dfschema,
                        execution_props,
                    )?)
                } else {
                    None
                };
            Ok(expressions::case(expr, when_then_expr, else_expr)?)
        }
        Expr::Cast(Cast { expr, field }) => expressions::cast_to_field(
            create_physical_expr(expr, input_dfschema, execution_props)?,
            input_schema,
            Arc::clone(field),
        ),
        Expr::TryCast(TryCast { expr, field }) => expressions::try_cast(
            create_physical_expr(expr, input_dfschema, execution_props)?,
            input_schema,
            field.data_type().clone(),
        ),
        Expr::Not(expr) => {
            expressions::not(create_physical_expr(expr, input_dfschema, execution_props)?)
        }
        Expr::Negative(expr) => expressions::negative(
            create_physical_expr(expr, input_dfschema, execution_props)?,
            input_schema,
        ),
        Expr::IsNull(expr) => expressions::is_null(create_physical_expr(
            expr,
            input_dfschema,
            execution_props,
        )?),
        Expr::IsNotNull(expr) => expressions::is_not_null(create_physical_expr(
            expr,
            input_dfschema,
            execution_props,
        )?),
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let physical_args =
                create_physical_exprs(args, input_dfschema, execution_props)?;
            let config_options = match execution_props.config_options.as_ref() {
                Some(config_options) => Arc::clone(config_options),
                None => default_config_options(),
            };

            let scalar_expr = ScalarFunctionExpr::try_new(
                Arc::clone(func),
                physical_args,
                input_schema,
                config_options,
            )?
            .with_session(execution_props.session.clone());
            Ok(Arc::new(scalar_expr))
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) => {
            let value_expr = create_physical_expr(expr, input_dfschema, execution_props)?;
            let low_expr = create_physical_expr(low, input_dfschema, execution_props)?;
            let high_expr = create_physical_expr(high, input_dfschema, execution_props)?;

            // rewrite the between into the two binary operators
            let binary_expr = binary(
                binary(
                    Arc::clone(&value_expr),
                    Operator::GtEq,
                    low_expr,
                    input_schema,
                )?,
                Operator::And,
                binary(
                    Arc::clone(&value_expr),
                    Operator::LtEq,
                    high_expr,
                    input_schema,
                )?,
                input_schema,
            );

            if *negated {
                expressions::not(binary_expr?)
            } else {
                binary_expr
            }
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => match expr.as_ref() {
            Expr::Literal(ScalarValue::Utf8(None), _) => {
                Ok(expressions::lit(ScalarValue::Boolean(None)))
            }
            _ => {
                let value_expr =
                    create_physical_expr(expr, input_dfschema, execution_props)?;

                let list_exprs =
                    create_physical_exprs(list, input_dfschema, execution_props)?;
                expressions::in_list(value_expr, list_exprs, negated, input_schema)
            }
        },
        // A placeholder's value comes from its execution, never from a value
        // it was bound to while its statement was planned
        // (`Placeholder::bound`): a physical expression built from that value
        // would be valid for that one execution only.
        Expr::Placeholder(Placeholder { id, .. }) => {
            refusal_err!("08P01", "Placeholder '{id}' was not provided a value for execution.")
        }
        Expr::AnyExpr(AnyExpr {
            expr,
            op,
            source: QuantifiedSource::Comparisons(comparisons),
        }) => quantified_list(expr, *op, true, comparisons, input_dfschema, execution_props),
        Expr::AllExpr(AllExpr {
            expr,
            op,
            source: QuantifiedSource::Comparisons(comparisons),
        }) => quantified_list(expr, *op, false, comparisons, input_dfschema, execution_props),
        Expr::QuantifiedOperand(field) => match input_dfschema.fields().last() {
            Some(last) if last.name().starts_with(QUANTIFIED_OPERAND_COLUMN) => {
                Ok(Arc::new(QuantifiedOperandExpr::new(Arc::clone(field))))
            }
            _ => plan_err!(
                "a quantified comparison operand is read outside the comparisons of its list"
            ),
        },
        other => {
            not_impl_err!("Physical plan does not support logical expression {other:?}")
        }
    }
}

/// Oracle's quantified comparison with an expression list
/// ([`QuantifiedSource::Comparisons`]): the operand is planned over the input,
/// the comparisons over the input with the operand appended as its last
/// column, which [`Expr::QuantifiedOperand`] reads ([`QuantifiedListExpr`]).
fn quantified_list(
    operand: &Expr,
    op: Operator,
    any: bool,
    comparisons: &[Expr],
    input_dfschema: &DFSchema,
    execution_props: &ExecutionProps,
) -> Result<Arc<dyn PhysicalExpr>> {
    let operand = create_physical_expr(operand, input_dfschema, execution_props)?;
    let depth = input_dfschema
        .fields()
        .iter()
        .filter(|field| field.name().starts_with(QUANTIFIED_OPERAND_COLUMN))
        .count();
    let operand_column = DFSchema::from_unqualified_fields(
        vec![Field::new(
            format!("{QUANTIFIED_OPERAND_COLUMN}{depth}"),
            operand.data_type(input_dfschema.as_arrow())?,
            true,
        )]
        .into(),
        HashMap::new(),
    )?;
    let bound = input_dfschema.join(&operand_column)?;
    let comparisons = create_physical_exprs(comparisons, &bound, execution_props)?;
    Ok(Arc::new(QuantifiedListExpr::try_new(
        operand,
        op,
        any,
        comparisons,
    )?))
}

/// Create vector of Physical Expression from a vector of logical expression
pub fn create_physical_exprs<'a, I>(
    exprs: I,
    input_dfschema: &DFSchema,
    execution_props: &ExecutionProps,
) -> Result<Vec<Arc<dyn PhysicalExpr>>>
where
    I: IntoIterator<Item = &'a Expr>,
{
    exprs
        .into_iter()
        .map(|expr| create_physical_expr(expr, input_dfschema, execution_props))
        .collect()
}

/// Convert a logical expression to a physical expression (without any simplification, etc)
pub fn logical2physical(expr: &Expr, schema: &Schema) -> Arc<dyn PhysicalExpr> {
    // TODO this makes a deep copy of the Schema. Should take SchemaRef instead and avoid deep copy
    let df_schema = schema.clone().to_dfschema().unwrap();
    let execution_props = ExecutionProps::new();
    create_physical_expr(expr, &df_schema, &execution_props).unwrap()
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field};

    use datafusion_expr::planning_values::{BoundValue, PlanningValues};
    use datafusion_expr::{col, lit};

    use super::*;

    use std::any::Any;

    use datafusion_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility,
    };

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Identity {
        signature: Signature,
    }

    impl ScalarUDFImpl for Identity {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn name(&self) -> &str {
            "identity"
        }
        fn signature(&self) -> &Signature {
            &self.signature
        }
        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            Ok(arg_types[0].clone())
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(args.args[0].clone())
        }
    }

    fn identity_of(column: &str) -> Expr {
        let udf = ScalarUDF::new_from_impl(Identity {
            signature: Signature::any(1, Volatility::Immutable),
        });
        udf.call(vec![col(column)])
    }

    fn options_of(
        physical: &Arc<dyn PhysicalExpr>,
    ) -> *const ConfigOptions {
        let function = physical
            .as_any()
            .downcast_ref::<ScalarFunctionExpr>()
            .expect("a scalar function plans to a ScalarFunctionExpr");
        function.config_options()
    }

    #[test]
    fn scalar_functions_planned_without_options_share_one_default() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let df_schema = DFSchema::try_from_qualified_schema("data", &schema)?;
        let props = ExecutionProps::new();
        let first = create_physical_expr(&identity_of("a"), &df_schema, &props)?;
        let second = create_physical_expr(&identity_of("a"), &df_schema, &props)?;
        assert!(std::ptr::eq(options_of(&first), options_of(&second)));

        // Options the caller supplies still win.
        let mut custom = ConfigOptions::default();
        custom.execution.batch_size = 123;
        let mut with_options = ExecutionProps::new();
        with_options.mark_start_execution(Arc::new(custom));
        let third = create_physical_expr(&identity_of("a"), &df_schema, &with_options)?;
        assert!(!std::ptr::eq(options_of(&first), options_of(&third)));
        let function = third
            .as_any()
            .downcast_ref::<ScalarFunctionExpr>()
            .expect("a scalar function plans to a ScalarFunctionExpr");
        assert_eq!(function.config_options().execution.batch_size, 123);
        Ok(())
    }

    #[test]
    fn a_bound_placeholder_plans_as_an_unbound_one() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let df_schema = DFSchema::try_from_qualified_schema("data", &schema)?;
        let props = ExecutionProps::new();
        let values = Arc::new(PlanningValues::new(Arc::from(vec![ScalarValue::Int64(
            Some(5),
        )])));
        let field = Arc::new(Field::new("", DataType::Int64, true));
        let bound = Expr::Placeholder(Placeholder::new_bound(
            "$1".to_string(),
            Some(Arc::clone(&field)),
            BoundValue::new(Arc::clone(&values), 0)?,
        ));
        let unbound =
            Expr::Placeholder(Placeholder::new_with_field("$1".to_string(), Some(field)));
        for (bound, unbound) in [
            (bound.clone(), unbound.clone()),
            (col("a").eq(bound.clone()), col("a").eq(unbound.clone())),
            (identity_of_expr(bound), identity_of_expr(unbound)),
        ] {
            let bound_error = create_physical_expr(&bound, &df_schema, &props)
                .expect_err("a bound placeholder has no value for execution");
            let unbound_error = create_physical_expr(&unbound, &df_schema, &props)
                .expect_err("an unbound placeholder has no value for execution");
            assert_eq!(bound_error.to_string(), unbound_error.to_string());
        }
        assert!(values.reads().is_empty());
        Ok(())
    }

    fn identity_of_expr(arg: Expr) -> Expr {
        let udf = ScalarUDF::new_from_impl(Identity {
            signature: Signature::any(1, Volatility::Immutable),
        });
        udf.call(vec![arg])
    }

    #[test]
    fn test_create_physical_expr_scalar_input_output() -> Result<()> {
        let expr = col("letter").eq(lit("A"));

        let schema = Schema::new(vec![Field::new("letter", DataType::Utf8, false)]);
        let df_schema = DFSchema::try_from_qualified_schema("data", &schema)?;
        let p = create_physical_expr(&expr, &df_schema, &ExecutionProps::new())?;

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(StringArray::from_iter_values(vec![
                "A", "B", "C", "D",
            ]))],
        )?;
        let result = p.evaluate(&batch)?;
        let result = result.into_array(4).expect("Failed to convert to array");

        assert_eq!(
            &result,
            &(Arc::new(BooleanArray::from(vec![true, false, false, false,])) as ArrayRef)
        );

        Ok(())
    }
}
