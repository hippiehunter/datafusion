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

use super::{Between, Expr, Like, predicate_bounds};
use crate::expr::{
    AggregateFunction, AggregateFunctionParams, Alias, AllExpr, AnyExpr, BinaryExpr,
    Case, Cast, InList, InSubquery, Placeholder, QuantifiedSource, ScalarFunction, TryCast,
    Unnest, WindowFunction, WindowFunctionParams,
};
use crate::type_coercion::functions::{
    data_types_with_scalar_udf, fields_with_aggregate_udf, fields_with_window_udf,
};
use crate::udf::ReturnFieldArgs;
use crate::logical_plan::builder::{DEDUPLICATED_OUTPUT_NAME_METADATA_KEY, REPEATED_RESULT_LABEL};
use crate::logical_plan::unnested_list_metadata;
use crate::{
    LogicalPlan, Operator, Projection, Signature, Subquery, WindowFunctionDefinition, utils,
};
use arrow::compute::can_cast_types;
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion_common::datatype::FieldExt;
use datafusion_common::descent::check_descent;
use datafusion_common::{refusal_datafusion_err, refusal_err};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{
    Column, DataFusionError, ExprSchema, Result, ScalarValue, Spans, TableReference,
    VALUES_PAYLOAD_PARAMETER_METADATA_KEY, is_values_payload_parameter,
};
use datafusion_expr_common::type_coercion::binary::BinaryTypeCoercer;
use datafusion_functions_window_common::field::WindowUDFFieldArgs;
use std::collections::HashMap;
use std::sync::Arc;

/// Trait to allow expr to typable with respect to a schema
pub trait ExprSchemable {
    /// Given a schema, return the type of the expr
    fn get_type(&self, schema: &dyn ExprSchema) -> Result<DataType>;

    /// Given a schema, return the nullability of the expr
    fn nullable(&self, input_schema: &dyn ExprSchema) -> Result<bool>;

    /// Given a schema, return the expr's optional metadata
    fn metadata(&self, schema: &dyn ExprSchema) -> Result<FieldMetadata>;

    /// Convert to a field with respect to a schema
    fn to_field(
        &self,
        input_schema: &dyn ExprSchema,
    ) -> Result<(Option<TableReference>, Arc<Field>)>;

    /// Cast to a type with respect to a schema
    fn cast_to(self, cast_to_type: &DataType, schema: &dyn ExprSchema) -> Result<Expr>;

    /// Given a schema, return the type and nullability of the expr
    #[deprecated(
        since = "51.0.0",
        note = "Use `to_field().1.is_nullable` and `to_field().1.data_type()` directly instead"
    )]
    fn data_type_and_nullable(&self, schema: &dyn ExprSchema)
    -> Result<(DataType, bool)>;
}

/// The field metadata keys that carry a PostgreSQL type modifier and not the
/// type: a character type's declared length and an explicit `atttypmod`.
const TYPE_MODIFIER_METADATA_KEYS: [&str; 2] = ["pg_char_len", "pg_type_modifier"];

impl ExprSchemable for Expr {
    /// Returns the [arrow::datatypes::DataType] of the expression
    /// based on [ExprSchema]
    ///
    /// Note: [`DFSchema`] implements [ExprSchema].
    ///
    /// [`DFSchema`]: datafusion_common::DFSchema
    ///
    /// # Examples
    ///
    /// Get the type of an expression that adds 2 columns. Adding an Int32
    /// and Float32 results in Float32 type
    ///
    /// ```
    /// # use arrow::datatypes::{DataType, Field};
    /// # use datafusion_common::DFSchema;
    /// # use datafusion_expr::{col, ExprSchemable};
    /// # use std::collections::HashMap;
    ///
    /// fn main() {
    ///     let expr = col("c1") + col("c2");
    ///     let schema = DFSchema::from_unqualified_fields(
    ///         vec![
    ///             Field::new("c1", DataType::Int32, true),
    ///             Field::new("c2", DataType::Float32, true),
    ///         ]
    ///         .into(),
    ///         HashMap::new(),
    ///     )
    ///     .unwrap();
    ///     assert_eq!("Float32", format!("{}", expr.get_type(&schema).unwrap()));
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// This function errors when it is not possible to compute its
    /// [arrow::datatypes::DataType].  This happens when e.g. the
    /// expression refers to a column that does not exist in the
    /// schema, or when the expression is incorrectly typed
    /// (e.g. `[utf8] + [bool]`).
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn get_type(&self, schema: &dyn ExprSchema) -> Result<DataType> {
        check_descent()?;
        match self {
            Expr::Alias(Alias { expr, name, .. }) => match &**expr {
                Expr::Placeholder(Placeholder { field, .. }) => match &field {
                    None => schema.data_type(&Column::from_name(name)).cloned(),
                    Some(field) => Ok(field.data_type().clone()),
                },
                _ => expr.get_type(schema),
            },
            Expr::Negative(expr) => expr.get_type(schema),
            Expr::Column(c) => Ok(schema.data_type(c)?.clone()),
            Expr::OuterReferenceColumn(field, _) => Ok(field.data_type().clone()),
            Expr::QuantifiedOperand(field) => Ok(field.data_type().clone()),
            Expr::ScalarVariable(field, _) => Ok(field.data_type().clone()),
            Expr::Literal(l, _) => Ok(l.data_type()),
            Expr::Case(case) => {
                for (_, then_expr) in &case.when_then_expr {
                    let then_type = then_expr.get_type(schema)?;
                    if !then_type.is_null() {
                        return Ok(then_type);
                    }
                }
                case.else_expr
                    .as_ref()
                    .map_or(Ok(DataType::Null), |e| e.get_type(schema))
            }
            Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
                Ok(field.data_type().clone())
            }
            Expr::Unnest(Unnest { expr }) => {
                let arg_data_type = expr.get_type(schema)?;
                // Unnest's output type is the inner type of the list
                match arg_data_type {
                    DataType::List(field)
                    | DataType::LargeList(field)
                    | DataType::FixedSizeList(field, _) => Ok(field.data_type().clone()),
                    DataType::Struct(_) => Ok(arg_data_type),
                    DataType::Null => Ok(DataType::Null),
                    _ => {
                        refusal_err!("42883",
                            "unnest() can only be applied to array, struct and null"
                        )
                    }
                }
            }
            Expr::ScalarFunction(_func) => {
                Ok(self.value_field(schema)?.data_type().clone())
            }
            Expr::WindowFunction(window_function) => self
                .window_function_field(schema, window_function)
                .map(|field| field.data_type().clone()),
            Expr::AggregateFunction(AggregateFunction {
                func,
                params: AggregateFunctionParams { args, .. },
            }) => {
                let fields = args
                    .iter()
                    .map(|e| e.value_field(schema))
                    .collect::<Result<Vec<_>>>()?;
                let new_fields = fields_with_aggregate_udf(&fields, func)
                    .map_err(|err| {
                        let data_types = fields
                            .iter()
                            .map(|f| f.data_type().clone())
                            .collect::<Vec<_>>();
                        coercion_error(err, func.name(), func.signature().clone(), &data_types)
                    })?
                    .into_iter()
                    .collect::<Vec<_>>();
                Ok(func.return_field(&new_fields)?.data_type().clone())
            }
            Expr::AnyExpr(AnyExpr { expr, source, .. })
            | Expr::AllExpr(AllExpr { expr, source, .. }) => {
                if let QuantifiedSource::Comparisons(comparisons) = source {
                    QuantifiedSource::check_operand_slots(
                        comparisons,
                        &expr.get_type(schema)?,
                    )?;
                }
                Ok(DataType::Boolean)
            }
            Expr::Not(_)
            | Expr::IsNull(_)
            | Expr::Exists { .. }
            | Expr::InSubquery(_)
            | Expr::Between { .. }
            | Expr::InList { .. }
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::IsNotUnknown(_) => Ok(DataType::Boolean),
            Expr::ScalarSubquery(subquery) => {
                Ok(subquery.subquery.schema().field(0).data_type().clone())
            }
            Expr::BinaryExpr(BinaryExpr { left, right, op }) => BinaryTypeCoercer::new(
                &left.get_type(schema)?,
                op,
                &right.get_type(schema)?,
            )
            .get_result_type(),
            Expr::Like { .. } | Expr::SimilarTo { .. } => Ok(DataType::Boolean),
            Expr::Placeholder(Placeholder { field, .. }) => {
                if let Some(field) = field {
                    Ok(field.data_type().clone())
                } else {
                    // If the placeholder's type hasn't been specified, treat it as
                    // null (unspecified placeholders generate an error during planning)
                    Ok(DataType::Null)
                }
            }
            #[expect(deprecated)]
            Expr::Wildcard { .. } => Ok(DataType::Null),
            Expr::GroupingSet(_) => {
                // Grouping sets do not really have a type and do not appear in projections
                Ok(DataType::Null)
            }
        }
    }

    /// Returns the nullability of the expression based on [ExprSchema].
    ///
    /// Note: [`DFSchema`] implements [ExprSchema].
    ///
    /// [`DFSchema`]: datafusion_common::DFSchema
    ///
    /// # Errors
    ///
    /// This function errors when it is not possible to compute its
    /// nullability.  This happens when the expression refers to a
    /// column that does not exist in the schema.
    fn nullable(&self, input_schema: &dyn ExprSchema) -> Result<bool> {
        check_descent()?;
        match self {
            Expr::Alias(Alias { expr, .. }) | Expr::Not(expr) | Expr::Negative(expr) => {
                expr.nullable(input_schema)
            }

            Expr::InList(InList { expr, list, .. }) => {
                // Avoid inspecting too many expressions.
                const MAX_INSPECT_LIMIT: usize = 6;
                // Stop if a nullable expression is found or an error occurs.
                let has_nullable = std::iter::once(expr.as_ref())
                    .chain(list)
                    .take(MAX_INSPECT_LIMIT)
                    .find_map(|e| {
                        e.nullable(input_schema)
                            .map(|nullable| if nullable { Some(()) } else { None })
                            .transpose()
                    })
                    .transpose()?;
                Ok(match has_nullable {
                    // If a nullable subexpression is found, the result may also be nullable.
                    Some(_) => true,
                    // If the list is too long, we assume it is nullable.
                    None if list.len() + 1 > MAX_INSPECT_LIMIT => true,
                    // All the subexpressions are non-nullable, so the result must be non-nullable.
                    _ => false,
                })
            }

            Expr::Between(Between {
                expr, low, high, ..
            }) => Ok(expr.nullable(input_schema)?
                || low.nullable(input_schema)?
                || high.nullable(input_schema)?),

            Expr::Column(c) => input_schema.nullable(c),
            Expr::OuterReferenceColumn(field, _) => Ok(field.is_nullable()),
            Expr::QuantifiedOperand(field) => Ok(field.is_nullable()),
            Expr::Literal(value, _) => Ok(value.is_null()),
            Expr::Case(case) => {
                case_nullable(case, input_schema, |_, result| result.nullable(input_schema))
            }
            Expr::Cast(Cast { expr, .. }) => expr.nullable(input_schema),
            Expr::ScalarFunction(_func) => {
                Ok(self.value_field(input_schema)?.is_nullable())
            }
            Expr::AggregateFunction(AggregateFunction { func, .. }) => {
                Ok(func.is_nullable())
            }
            Expr::WindowFunction(window_function) => self
                .window_function_field(input_schema, window_function)
                .map(|field| field.is_nullable()),
            Expr::ScalarVariable(field, _) => Ok(field.is_nullable()),
            Expr::TryCast { .. } | Expr::Unnest(_) | Expr::Placeholder(_) => Ok(true),
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::IsNotUnknown(_)
            | Expr::Exists { .. } => Ok(false),
            // Membership is three-valued: with no match it is NULL when the
            // probe is NULL or when the subquery produced a NULL.
            Expr::InSubquery(InSubquery { expr, subquery, .. }) => Ok(expr
                .nullable(input_schema)?
                || subquery.subquery.schema().field(0).is_nullable()),
            // ANY/ALL are three-valued for the same reason: an undecided
            // comparison against a NULL from either side yields NULL.
            Expr::AnyExpr(AnyExpr { expr, source, .. })
            | Expr::AllExpr(AllExpr { expr, source, .. }) => {
                if expr.nullable(input_schema)? {
                    return Ok(true);
                }
                match source {
                    QuantifiedSource::Subquery(subquery) => {
                        Ok(subquery.subquery.schema().field(0).is_nullable())
                    }
                    QuantifiedSource::Array(array) => {
                        if array.nullable(input_schema)? {
                            return Ok(true);
                        }
                        Ok(match array.get_type(input_schema)? {
                            DataType::List(element)
                            | DataType::LargeList(element)
                            | DataType::FixedSizeList(element, _) => {
                                element.is_nullable()
                            }
                            _ => true,
                        })
                    }
                    QuantifiedSource::Comparisons(comparisons) => {
                        for comparison in comparisons {
                            if comparison.nullable(input_schema)? {
                                return Ok(true);
                            }
                        }
                        Ok(false)
                    }
                }
            }
            // A scalar subquery that returns no row is NULL, whatever the
            // nullability of the column it selects: `(SELECT count(*) FROM t
            // WHERE false GROUP BY k)` is NULL though `count(*)` never is.
            Expr::ScalarSubquery(_) => Ok(true),
            Expr::BinaryExpr(BinaryExpr { left, right, .. }) => {
                Ok(left.nullable(input_schema)? || right.nullable(input_schema)?)
            }
            Expr::Like(Like { expr, pattern, .. })
            | Expr::SimilarTo(Like { expr, pattern, .. }) => {
                Ok(expr.nullable(input_schema)? || pattern.nullable(input_schema)?)
            }
            #[expect(deprecated)]
            Expr::Wildcard { .. } => Ok(false),
            Expr::GroupingSet(_) => {
                // Grouping sets do not really have the concept of nullable and do not appear
                // in projections
                Ok(true)
            }
        }
    }

    fn metadata(&self, schema: &dyn ExprSchema) -> Result<FieldMetadata> {
        self.value_field(schema)
            .map(|field| FieldMetadata::from(field.metadata()))
    }

    /// Returns the datatype and nullability of the expression based on [ExprSchema].
    ///
    /// Note: [`DFSchema`] implements [ExprSchema].
    ///
    /// [`DFSchema`]: datafusion_common::DFSchema
    ///
    /// # Errors
    ///
    /// This function errors when it is not possible to compute its
    /// datatype or nullability.
    fn data_type_and_nullable(
        &self,
        schema: &dyn ExprSchema,
    ) -> Result<(DataType, bool)> {
        let field = self.value_field(schema)?;

        Ok((field.data_type().clone(), field.is_nullable()))
    }

    /// Returns a [arrow::datatypes::Field] compatible with this expression.
    ///
    /// This function converts an expression into a field with appropriate metadata
    /// and nullability based on the expression type and context. It is the primary
    /// mechanism for determining field-level schemas.
    ///
    /// # Field Property Resolution
    ///
    /// For each expression, the following properties are determined:
    ///
    /// ## Data Type Resolution
    /// - **Column references**: Data type from input schema field
    /// - **Literals**: Data type inferred from literal value
    /// - **Aliases**: Data type inherited from the underlying expression (the aliased expression)
    /// - **Binary expressions**: Result type from type coercion rules
    /// - **Boolean expressions**: Always a boolean type
    /// - **Cast expressions**: Target data type from cast operation
    /// - **Function calls**: Return type based on function signature and argument types
    ///
    /// ## Nullability Determination
    /// - **Column references**: Inherit nullability from input schema field
    /// - **Literals**: Nullable only if literal value is NULL
    /// - **Aliases**: Inherit nullability from the underlying expression (the aliased expression)
    /// - **Binary expressions**: Nullable if either operand is nullable
    /// - **Boolean expressions**: Always non-nullable (IS NULL, EXISTS, etc.)
    /// - **Cast expressions**: determined by the input expression's nullability rules
    /// - **Function calls**: Based on function nullability rules and input nullability
    ///
    /// ## Metadata Handling
    /// - **Column references**: Preserve original field metadata from input schema
    /// - **Literals**: Use explicitly provided metadata, otherwise empty
    /// - **Aliases**: Merge underlying expr metadata with alias-specific metadata, preferring the alias metadata
    /// - **Binary expressions**: field metadata is empty
    /// - **Boolean expressions**: field metadata is empty
    /// - **Cast expressions**: determined by the input expression's field metadata handling
    /// - **Scalar functions**: Generate metadata via function's [`return_field_from_args`] method,
    ///   with the default implementation returning empty field metadata
    /// - **Aggregate functions**: Generate metadata via function's [`return_field`] method,
    ///   with the default implementation returning empty field metadata
    /// - **Window functions**: the metadata of the field the function declares
    ///   ([`return_field`] for an aggregate,
    ///   [`WindowUDF::field`](crate::WindowUDF::field) otherwise)
    ///
    /// ## Table Reference Scoping
    /// - Establishes proper qualified field references when columns belong to specific tables
    /// - Maintains table context for accurate field resolution in multi-table scenarios
    ///
    /// So for example, a projected expression `col(c1) + col(c2)` is
    /// placed in an output field **named** col("c1 + c2")
    ///
    /// [`return_field_from_args`]: crate::ScalarUDF::return_field_from_args
    /// [`return_field`]: crate::AggregateUDF::return_field
    fn to_field(
        &self,
        schema: &dyn ExprSchema,
    ) -> Result<(Option<TableReference>, Arc<Field>)> {
        let field = self.value_field(schema)?;
        let (relation, name) = self.qualified_name();
        Ok((relation, field.renamed(&name)))
    }

    /// Wraps this expression in a cast to a target [arrow::datatypes::DataType].
    ///
    /// # Errors
    ///
    /// This function errors when it is impossible to cast the
    /// expression to the target [arrow::datatypes::DataType].
    fn cast_to(self, cast_to_type: &DataType, schema: &dyn ExprSchema) -> Result<Expr> {
        let this_type = self.get_type(schema)?;
        if this_type == *cast_to_type {
            return Ok(self);
        }

        // TODO(kszucs): Most of the operations do not validate the type correctness
        // like all of the binary expressions below. Perhaps Expr should track the
        // type of the expression?

        // A value the target type's own input function reads (see
        // `value_reads_into`) is cast nominally; the dialect's analysis
        // replaces the cast with that read. An array cast between shapes
        // converts only the elements (see `array_cast_target`).
        if can_cast_types(&this_type, cast_to_type)
            || crate::logical_plan::builder::value_reads_into(&this_type, cast_to_type)
            || crate::type_coercion::binary::array_cast_target(&this_type, cast_to_type)
                .is_some()
        {
            match self {
                Expr::ScalarSubquery(subquery) => {
                    Ok(Expr::ScalarSubquery(cast_subquery(subquery, cast_to_type)?))
                }
                _ => Ok(Expr::Cast(Cast::new(Box::new(self), cast_to_type.clone()))),
            }
        } else {
            refusal_err!("42846", "Cannot automatically convert {this_type} to {cast_to_type}")
        }
    }
}

/// The name of a computed value's field, inside the expression that reads it.
/// An expression's own name is the text of all it holds, so it is made once,
/// for the field [`ExprSchemable::to_field`] returns, and not for every value
/// on the way.
const COMPUTED_VALUE_NAME: &str = "";

impl Expr {
    /// The field of this expression's value: its type, nullability and
    /// metadata. A value read from a column or a parameter has the name of
    /// that; a computed one has [`COMPUTED_VALUE_NAME`].
    #[expect(deprecated)]
    fn value_field(&self, schema: &dyn ExprSchema) -> Result<FieldRef> {
        check_descent()?;
        match self {
            Expr::Alias(Alias {
                expr,
                name: _,
                metadata,
                ..
            }) => {
                // The aliased expression's field is derived once: deriving
                // it again for its metadata doubles the work at every alias
                // of a nested expression.
                let mut field = expr.value_field(schema)?;
                // A new alias owns its result label, even an authored alias
                // spelled exactly like its input's internal disambiguator.
                if field.metadata().contains_key(DEDUPLICATED_OUTPUT_NAME_METADATA_KEY) {
                    let inherited = Arc::make_mut(&mut field).metadata_mut();
                    inherited.remove(DEDUPLICATED_OUTPUT_NAME_METADATA_KEY);
                    inherited.remove(REPEATED_RESULT_LABEL);
                }
                let mut combined_metadata = FieldMetadata::from(field.metadata());
                if let Some(metadata) = metadata {
                    combined_metadata.extend(metadata.clone());
                }

                Ok(field.with_field_metadata(&combined_metadata))
            }
            Expr::Negative(expr) => {
                expr.value_field(schema).map(computed_result_field)
            }
            Expr::Column(c) => schema.field_from_column(c).map(Arc::clone),
            Expr::OuterReferenceColumn(field, _)
            | Expr::QuantifiedOperand(field)
            | Expr::ScalarVariable(field, _) => Ok(Arc::clone(field)),
            Expr::Literal(l, metadata) => Ok(Arc::new(
                Field::new(COMPUTED_VALUE_NAME, l.data_type(), l.is_null())
                    .with_field_metadata_opt(metadata.as_ref()),
            )),
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::IsNotUnknown(_)
            | Expr::Exists { .. } => {
                Ok(Arc::new(Field::new(
                    COMPUTED_VALUE_NAME,
                    DataType::Boolean,
                    false,
                )))
            }
            // ANY/ALL return Boolean, nullable due to three-valued logic
            Expr::AnyExpr(AnyExpr { expr, source, .. })
            | Expr::AllExpr(AllExpr { expr, source, .. }) => {
                if let QuantifiedSource::Comparisons(comparisons) = source {
                    QuantifiedSource::check_operand_slots(
                        comparisons,
                        &expr.get_type(schema)?,
                    )?;
                }
                Ok(Arc::new(Field::new(
                    COMPUTED_VALUE_NAME,
                    DataType::Boolean,
                    true,
                )))
            }
            // No row is NULL here as in `nullable`.
            Expr::ScalarSubquery(subquery) => Ok(Arc::new(
                Arc::unwrap_or_clone(subquery_value_field(
                    &subquery.subquery.schema().fields()[0],
                ))
                .with_nullable(true),
            )),
            Expr::BinaryExpr(BinaryExpr { left, right, op }) => {
                let left_field = left.value_field(schema)?;
                let right_field = right.value_field(schema)?;

                let (lhs_type, lhs_nullable) =
                    (left_field.data_type(), left_field.is_nullable());
                let (rhs_type, rhs_nullable) =
                    (right_field.data_type(), right_field.is_nullable());
                let mut coercer = BinaryTypeCoercer::new(lhs_type, op, rhs_type);
                coercer.set_lhs_spans(left.spans().cloned().unwrap_or_default());
                coercer.set_rhs_spans(right.spans().cloned().unwrap_or_default());
                let field = Field::new(
                    COMPUTED_VALUE_NAME,
                    coercer.get_result_type()?,
                    lhs_nullable || rhs_nullable,
                );
                Ok(Arc::new(match op {
                    Operator::StringConcat => {
                        field.with_metadata(concatenated_text_identity(&left_field, &right_field))
                    }
                    _ => field,
                }))
            }
            // The field the function declares, its metadata included, as a
            // computed value's.
            Expr::WindowFunction(window_function) => self
                .window_function_field(schema, window_function)
                .map(computed_result_field),
            Expr::AggregateFunction(aggregate_function) => {
                let AggregateFunction {
                    func,
                    params: AggregateFunctionParams { args, .. },
                    ..
                } = aggregate_function;

                let fields = args
                    .iter()
                    .map(|e| e.value_field(schema))
                    .collect::<Result<Vec<_>>>()?;
                // Verify that function is invoked with correct number and type of arguments as defined in `TypeSignature`
                let new_fields = fields_with_aggregate_udf(&fields, func)
                    .map_err(|err| {
                        let arg_types = fields
                            .iter()
                            .map(|f| f.data_type())
                            .cloned()
                            .collect::<Vec<_>>();
                        coercion_error(err, func.name(), func.signature().clone(), &arg_types)
                    })?
                    .into_iter()
                    .collect::<Vec<_>>();

                func.return_field(&new_fields).map(computed_result_field)
            }
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                let (arg_types, fields): (Vec<DataType>, Vec<Arc<Field>>) = args
                    .iter()
                    .map(|e| e.value_field(schema))
                    .collect::<Result<Vec<_>>>()?
                    .into_iter()
                    .map(|f| (f.data_type().clone(), f))
                    .unzip();
                // Verify that function is invoked with correct number and type of arguments as defined in `TypeSignature`
                let new_data_types = data_types_with_scalar_udf(&arg_types, func)
                    .map_err(|err| {
                        coercion_error(err, func.name(), func.signature().clone(), &arg_types)
                    })?;
                let new_fields = fields
                    .into_iter()
                    .zip(new_data_types)
                    .map(|(f, d)| f.retyped(d))
                    .collect::<Vec<FieldRef>>();

                // A function may choose its result type from a constant
                // argument, so each constant argument is handed over through
                // `Expr::constant`, which records a bound placeholder's value
                // as read: the plan is then valid only for that value.
                let arguments = args.iter().map(Expr::constant).collect::<Vec<_>>();
                let args = ReturnFieldArgs {
                    arg_fields: &new_fields,
                    scalar_arguments: &arguments,
                };

                func.return_field_from_args(args)
            }
            // _ => Ok((self.get_type(schema)?, self.nullable(schema)?)),
            Expr::Cast(Cast { expr, field }) => expr
                .value_field(schema)
                .map(|source| cast_output_field(&source, field, false)),
            Expr::TryCast(TryCast { expr, field }) => expr
                .value_field(schema)
                .map(|source| cast_output_field(&source, field, true)),
            Expr::Placeholder(Placeholder {
                field: Some(field), ..
            }) => Ok(placeholder_value_field(field)),
            Expr::Case(case) => {
                // CASE unifies its branch types, and extension typing (e.g.
                // PostgreSQL's pg_type tag) rides field metadata here, so the
                // output field keeps the metadata every contributing branch
                // agrees on. Bare NULL branches adopt the unified type and
                // contribute nothing — `CASE WHEN .. THEN NULL ELSE attrs END`
                // keeps the metadata of `attrs` — unless every branch is NULL:
                // the result is then of the type its NULLs agree on. A NULL
                // has no type modifier, though, and the result has one only
                // when every branch has the same, as PostgreSQL's
                // `select_common_typmod` decides: `CASE WHEN .. THEN
                // varchar30 ELSE NULL END` is an unconstrained `varchar`. A
                // CASE without an ELSE has a NULL result as well. Whichever
                // column its results are read from, the value is the CASE's.
                // A NULL the statement cast to a type is of that type, as
                // any other typed branch is: `ELSE NULL::text` beside a
                // `varchar` branch makes the result `text`. A NULL constant is
                // bare unless it carries the metadata of the type a written
                // cast gave it. A cast is bare only when it merely puts the
                // untyped NULL constant on a carrier: a cast over a NULL
                // constant already on its carrier is one the statement wrote
                // to a type whose field names nothing, as `NULL::text` is.
                fn carries_untyped_null(expr: &Expr) -> bool {
                    match expr {
                        Expr::Literal(ScalarValue::Null, _) => true,
                        Expr::Cast(Cast { expr, field })
                        | Expr::TryCast(TryCast { expr, field }) => {
                            is_type_only_cast_target(field) && carries_untyped_null(expr)
                        }
                        _ => false,
                    }
                }
                fn is_bare_null(expr: &Expr) -> bool {
                    match expr {
                        Expr::Literal(value, metadata) => {
                            value.is_null()
                                && metadata.as_ref().is_none_or(FieldMetadata::is_empty)
                        }
                        Expr::Cast(_) | Expr::TryCast(_) => carries_untyped_null(expr),
                        _ => false,
                    }
                }
                let branches = case
                    .when_then_expr
                    .iter()
                    .map(|(_, then_expr)| then_expr.as_ref())
                    .chain(case.else_expr.as_deref());
                fn agree(
                    metadata: &mut Option<std::collections::BTreeMap<String, String>>,
                    branch: &FieldMetadata,
                ) {
                    match metadata {
                        None => *metadata = Some(branch.inner().clone()),
                        Some(existing) => {
                            // A character length states a modifier only
                            // without a -1 beside it, so the keys are not
                            // compared one by one alone.
                            if states_modifier(|key| existing.get(key))
                                != states_modifier(|key| branch.inner().get(key))
                            {
                                for key in TYPE_MODIFIER_METADATA_KEYS {
                                    existing.remove(key);
                                }
                            }
                            existing.retain(|k, v| branch.inner().get(k) == Some(v));
                        }
                    }
                }
                let mut metadata: Option<std::collections::BTreeMap<String, String>> =
                    None;
                let mut null_metadata = None;
                let mut null_branch = case.else_expr.is_none();
                let mut results = Vec::with_capacity(case.when_then_expr.len() + 1);
                for branch in branches {
                    let result = branch.value_field(schema)?;
                    let branch_metadata = FieldMetadata::from(result.metadata());
                    results.push(result);
                    if !is_bare_null(branch) {
                        agree(&mut metadata, &branch_metadata);
                    } else {
                        null_branch = true;
                        if !branch_metadata.is_empty() {
                            agree(&mut null_metadata, &branch_metadata);
                        }
                    }
                }
                if let Some(metadata) = &mut metadata {
                    for key in COLUMN_PROVENANCE_METADATA_KEYS {
                        metadata.remove(key);
                    }
                    if null_branch {
                        for key in TYPE_MODIFIER_METADATA_KEYS {
                            metadata.remove(key);
                        }
                    }
                }
                let metadata = metadata.or(null_metadata);
                // The type and the nullability that `get_type` and `nullable`
                // find, from the fields at hand: asking the branches again
                // multiplies the work at every CASE of a nested one.
                let data_type = results
                    .iter()
                    .map(|result| result.data_type())
                    .find(|data_type| !data_type.is_null())
                    .cloned()
                    .unwrap_or(DataType::Null);
                let nullable = case_nullable(case, schema, |branch, _| {
                    Ok(results[branch].is_nullable())
                })?;
                let field = Field::new(COMPUTED_VALUE_NAME, data_type, nullable);
                Ok(Arc::new(match metadata {
                    Some(metadata) if !metadata.is_empty() => {
                        field.with_field_metadata(&FieldMetadata::new(metadata))
                    }
                    _ => field,
                }))
            }
            Expr::Like(_)
            | Expr::SimilarTo(_)
            | Expr::Not(_)
            | Expr::Between(_)
            | Expr::InList(_)
            | Expr::InSubquery(_)
            | Expr::Wildcard { .. }
            | Expr::GroupingSet(_)
            | Expr::Placeholder(_) => Ok(Arc::new(Field::new(
                COMPUTED_VALUE_NAME,
                self.get_type(schema)?,
                self.nullable(schema)?,
            ))),
            // An unnested list element keeps the logical identity of the
            // list's items, as the Unnest plan node's columns do.
            Expr::Unnest(Unnest { expr }) => {
                let list = expr.value_field(schema)?;
                let field = Field::new(
                    COMPUTED_VALUE_NAME,
                    self.get_type(schema)?,
                    self.nullable(schema)?,
                );
                Ok(Arc::new(match list.data_type() {
                    DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(_, _) => {
                        field.with_metadata(unnested_list_metadata(&list, 1))
                    }
                    _ => field,
                }))
            }
        }
    }
}

/// The field of a value of the parameter declared as `declared`: the
/// declaration less the payload marker, which states how the parameter is
/// bound and is no part of the identity of the values read from it.
fn placeholder_value_field(declared: &FieldRef) -> FieldRef {
    if !is_values_payload_parameter(declared) {
        return Arc::clone(declared);
    }
    let mut metadata = declared.metadata().clone();
    metadata.remove(VALUES_PAYLOAD_PARAMETER_METADATA_KEY);
    Arc::new(declared.as_ref().clone().with_metadata(metadata))
}

/// The output field of a cast of `source_field` to `target_field`.
///
/// A type-only target (an unnamed, nullable field without metadata, as
/// [`Cast::new`] builds) keeps the source's metadata, less any Arrow extension
/// type, since the cast changes the type the extension describes. Any other
/// target states the output's metadata exactly: a cast to a type whose
/// identity the metadata carries yields that identity, whatever the source
/// carried. The output keeps the source's name and nullability; a `TryCast`
/// (`force_nullable`) is always nullable.
pub fn cast_output_field(
    source_field: &FieldRef,
    target_field: &FieldRef,
    force_nullable: bool,
) -> FieldRef {
    let metadata = if is_type_only_cast_target(target_field) {
        let mut metadata = source_field.metadata().clone();
        metadata.remove(EXTENSION_TYPE_NAME_KEY);
        metadata.remove(EXTENSION_TYPE_METADATA_KEY);
        metadata
    } else {
        target_field.metadata().clone()
    };
    let field = source_field
        .as_ref()
        .clone()
        .with_data_type(target_field.data_type().clone())
        .with_metadata(metadata);
    Arc::new(if force_nullable {
        field.with_nullable(true)
    } else {
        field
    })
}

/// Whether a cast target states only a type, leaving the output's metadata to
/// the source.
pub fn is_type_only_cast_target(target_field: &Field) -> bool {
    target_field.name().is_empty()
        && target_field.is_nullable()
        && target_field.metadata().is_empty()
}

/// The nullability of `case`. `result_nullable` answers for one of its
/// results, given with its position: the THEN results in order, then ELSE's.
fn case_nullable(
    case: &Case,
    schema: &dyn ExprSchema,
    mut result_nullable: impl FnMut(usize, &Expr) -> Result<bool>,
) -> Result<bool> {
    for (branch, (when, then)) in case.when_then_expr.iter().enumerate() {
        // Branches with a then expression that is not nullable do not impact the
        // nullability of the case expression.
        if !result_nullable(branch, then)? {
            continue;
        }
        // For case-with-expression assume all 'then' expressions are reachable
        if case.expr.is_some() {
            return Ok(true);
        }
        // For branches with a nullable 'then' expression, try to determine
        // if the 'then' expression is ever reachable in the situation where
        // it would evaluate to null. If the derived 'when' expression can
        // never evaluate to true, it is not. The most common pattern for
        // this is `WHEN x IS NOT NULL THEN x`.
        let bounds = predicate_bounds::evaluate_bounds(
            when,
            Some(unwrap_certainly_null_expr(then)),
            schema,
        )?;
        if bounds.contains_value(ScalarValue::Boolean(Some(true)))? {
            return Ok(true);
        }
    }
    match &case.else_expr {
        Some(result) => result_nullable(case.when_then_expr.len(), result),
        // CASE produces NULL if there is no `else` expr
        // (aka when none of the `when_then_exprs` match)
        None => Ok(true),
    }
}

/// Returns the innermost [Expr] that is provably null if `expr` is null.
fn unwrap_certainly_null_expr(expr: &Expr) -> &Expr {
    match expr {
        Expr::Not(e) => unwrap_certainly_null_expr(e),
        Expr::Negative(e) => unwrap_certainly_null_expr(e),
        Expr::Cast(e) => unwrap_certainly_null_expr(e.expr.as_ref()),
        _ => expr,
    }
}

impl Expr {
    /// Common method for window functions that applies type coercion
    /// to all arguments of the window function to check if it matches
    /// its signature.
    ///
    /// If successful, this method returns the field the function declares
    /// for its result (an aggregate's [`return_field`], a window function's
    /// [`field`]): its type, nullability and metadata.
    ///
    /// Otherwise, returns an error if there's a type mismatch between
    /// the window function's signature and the provided arguments.
    ///
    /// [`return_field`]: crate::AggregateUDF::return_field
    /// [`field`]: crate::WindowUDF::field
    fn window_function_field(
        &self,
        schema: &dyn ExprSchema,
        window_function: &WindowFunction,
    ) -> Result<FieldRef> {
        let WindowFunction {
            fun,
            params: WindowFunctionParams { args, .. },
            ..
        } = window_function;

        let fields = args
            .iter()
            .map(|e| e.value_field(schema))
            .collect::<Result<Vec<_>>>()?;
        match fun {
            WindowFunctionDefinition::AggregateUDF(udaf) => {
                let data_types = fields
                    .iter()
                    .map(|f| f.data_type())
                    .cloned()
                    .collect::<Vec<_>>();
                let new_fields = fields_with_aggregate_udf(&fields, udaf)
                    .map_err(|err| {
                        coercion_error(err, fun.name(), fun.signature(), &data_types)
                    })?
                    .into_iter()
                    .collect::<Vec<_>>();

                udaf.return_field(&new_fields)
            }
            WindowFunctionDefinition::WindowUDF(udwf) => {
                let data_types = fields
                    .iter()
                    .map(|f| f.data_type())
                    .cloned()
                    .collect::<Vec<_>>();
                let new_fields = fields_with_window_udf(&fields, udwf)
                    .map_err(|err| {
                        coercion_error(err, fun.name(), fun.signature(), &data_types)
                    })?
                    .into_iter()
                    .collect::<Vec<_>>();
                let (_, function_name) = self.qualified_name();
                let field_args = WindowUDFFieldArgs::new(&new_fields, &function_name);

                udwf.field(field_args)
            }
        }
    }
}

/// Cast subquery in InSubquery/ScalarSubquery to a given type.
///
/// 1. **Projection plan**: If the subquery is a projection (i.e. a SELECT statement with specific
///    columns), it casts the first expression in the projection to the target type and creates a
///    new projection with the casted expression.
/// 2. **Non-projection plan**: If the subquery isn't a projection, it adds a projection to the plan
///    with the casted first column.
pub fn cast_subquery(subquery: Subquery, cast_to_type: &DataType) -> Result<Subquery> {
    if subquery.subquery.schema().field(0).data_type() == cast_to_type {
        return Ok(subquery);
    }

    let plan = subquery.subquery.as_ref();
    let new_plan = match plan {
        LogicalPlan::Projection(projection) => {
            let cast_expr = projection.expr[0]
                .clone()
                .cast_to(cast_to_type, projection.input.schema())?;
            LogicalPlan::Projection(Projection::try_new(
                vec![cast_expr],
                Arc::clone(&projection.input),
            )?)
        }
        _ => {
            let cast_expr = Expr::Column(Column::from(plan.schema().qualified_field(0)))
                .cast_to(cast_to_type, subquery.subquery.schema())?;
            LogicalPlan::Projection(Projection::try_new(
                vec![cast_expr],
                subquery.subquery,
            )?)
        }
    };
    Ok(Subquery {
        subquery: Arc::new(new_plan),
        outer_ref_columns: subquery.outer_ref_columns,
        spans: Spans::new(),
    })
}

/// A call's argument coercion failure as the planner reports it: an error
/// the function raised itself with its own diagnostic, which travels as
/// `External`, as it is; any other with the function's signatures.
fn coercion_error(
    err: DataFusionError,
    name: &str,
    signature: Signature,
    arg_types: &[DataType],
) -> DataFusionError {
    let message = match err {
        DataFusionError::External(_) => return err,
        DataFusionError::Plan(msg) => msg,
        err => err.to_string(),
    };
    refusal_datafusion_err!("42883",
        "{} {}",
        message,
        utils::generate_signature_error_msg(name, signature, arg_types)
    )
}

/// The field metadata keys through which a PostgreSQL host names the table
/// column a value was read from: the relation's OID and the attribute
/// number.
const COLUMN_PROVENANCE_METADATA_KEYS: [&str; 2] = ["pg_table_oid", "pg_column_id"];

/// Whether `metadata` names a table column its value was read from.
fn names_a_column(metadata: &HashMap<String, String>) -> bool {
    COLUMN_PROVENANCE_METADATA_KEYS
        .iter()
        .any(|key| metadata.contains_key(*key))
}

/// Whether field metadata, read by key through `stated`, states a type
/// modifier. One stated as -1 is none, whatever character length is beside
/// it.
fn states_modifier<'a>(stated: impl Fn(&str) -> Option<&'a String>) -> bool {
    let [char_len, type_modifier] = TYPE_MODIFIER_METADATA_KEYS;
    match stated(type_modifier) {
        Some(modifier) => modifier != "-1",
        None => stated(char_len).is_some(),
    }
}

/// Make `metadata`, a field's, that of a value computed from the field's: the
/// value is no table column's, and it has no type modifier. The modifier is
/// stated as -1, which a character length beside it does not override.
pub(crate) fn describe_computed_value(metadata: &mut HashMap<String, String>) {
    for key in COLUMN_PROVENANCE_METADATA_KEYS {
        metadata.remove(key);
    }
    if states_modifier(|key| metadata.get(key)) {
        let [_, type_modifier] = TYPE_MODIFIER_METADATA_KEYS;
        metadata.insert(type_modifier.to_string(), "-1".to_string());
    }
}

/// The field of the result of a negation, an aggregate or a window function,
/// from `field`, its operand's or the one the function declares. The value is
/// no table column's, even where it is one of the argument's values, and it
/// has no type modifier, as PostgreSQL's `exprTypmod` of an `OpExpr`, an
/// `Aggref` or a `WindowFunc` is -1 (`lag` of a `varchar(5)` column is a
/// `varchar` without a length).
fn computed_result_field(field: FieldRef) -> FieldRef {
    let metadata = field.metadata();
    if !names_a_column(metadata) && !states_modifier(|key| metadata.get(key)) {
        return field;
    }
    let mut metadata = metadata.clone();
    describe_computed_value(&mut metadata);
    Arc::new(field.as_ref().clone().with_metadata(metadata))
}

/// The field of a scalar subquery's value, from `field`, its column's. As in
/// PostgreSQL the value keeps the column's type modifier and is no table
/// column's. A plan that computes the value in another form than the
/// expression describes it by this field too.
pub fn subquery_value_field(field: &FieldRef) -> FieldRef {
    if !names_a_column(field.metadata()) {
        return Arc::clone(field);
    }
    let mut metadata = field.metadata().clone();
    for key in COLUMN_PROVENANCE_METADATA_KEYS {
        metadata.remove(key);
    }
    Arc::new(field.as_ref().clone().with_metadata(metadata))
}

/// The field metadata key through which a PostgreSQL host names the
/// encoding of a character value whose carrier holds the database's own
/// bytes, a byte string, as a SQL_ASCII database keeps its text.
const PG_ENCODING_METADATA_KEY: &str = "pg_encoding";

/// The identity of `left || right` over two character strings: `text`,
/// which `||` returns whatever character types it concatenates, with no
/// modifier. On a carrier no other text shares only the encoding of the
/// bytes names it as text; on its own carrier `text` needs no identity.
fn concatenated_text_identity(
    left: &Field,
    right: &Field,
) -> HashMap<String, String> {
    match (
        left.metadata().get(PG_ENCODING_METADATA_KEY),
        right.metadata().get(PG_ENCODING_METADATA_KEY),
    ) {
        (Some(left), Some(right)) if left == right => HashMap::from([
            ("pg_type".to_string(), "text".to_string()),
            (PG_ENCODING_METADATA_KEY.to_string(), left.clone()),
        ]),
        _ => HashMap::new(),
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;

    use super::*;
    use crate::expr_fn::{in_subquery, not_in_subquery, scalar_subquery};
    use crate::logical_plan::table_scan;
    use crate::planning_values::{BoundValue, PlanningValues};
    use crate::{
        ColumnarValue, Operator, PartitionEvaluator, ScalarFunctionArgs, ScalarUDF,
        ScalarUDFImpl, Volatility, WindowUDF, WindowUDFImpl, and, col, lit, not, or,
        out_ref_col_with_metadata, when,
    };
    use datafusion_functions_window_common::partition::PartitionEvaluatorArgs;

    use arrow::datatypes::Schema;

    use datafusion_common::{DFSchema, ScalarValue, assert_or_internal_err, plan_err};

    macro_rules! test_is_expr_nullable {
        ($EXPR_TYPE:ident) => {{
            let expr = lit(ScalarValue::Null).$EXPR_TYPE();
            assert!(!expr.nullable(&MockExprSchema::new()).unwrap());
        }};
    }

    #[test]
    fn nested_aliases_derive_their_field_once_per_level() {
        // Sixty-four levels derived twice each would never finish.
        let expr = (0..64).fold(lit(1i64), |expr, level| {
            (expr + lit(1i64)).alias(format!("level_{level}"))
        });
        let (_, field) = expr.to_field(&DFSchema::empty()).unwrap();
        assert_eq!(field.data_type(), &DataType::Int64);
    }

    #[test]
    fn expr_schema_nullability() {
        let expr = col("foo").eq(lit(1));
        assert!(!expr.nullable(&MockExprSchema::new()).unwrap());
        assert!(
            expr.nullable(&MockExprSchema::new().with_nullable(true))
                .unwrap()
        );

        test_is_expr_nullable!(is_null);
        test_is_expr_nullable!(is_not_null);
        test_is_expr_nullable!(is_true);
        test_is_expr_nullable!(is_not_true);
        test_is_expr_nullable!(is_false);
        test_is_expr_nullable!(is_not_false);
        test_is_expr_nullable!(is_unknown);
        test_is_expr_nullable!(is_not_unknown);
    }

    #[test]
    fn test_between_nullability() {
        let get_schema = |nullable| {
            MockExprSchema::new()
                .with_data_type(DataType::Int32)
                .with_nullable(nullable)
        };

        let expr = col("foo").between(lit(1), lit(2));
        assert!(!expr.nullable(&get_schema(false)).unwrap());
        assert!(expr.nullable(&get_schema(true)).unwrap());

        let null = lit(ScalarValue::Int32(None));

        let expr = col("foo").between(null.clone(), lit(2));
        assert!(expr.nullable(&get_schema(false)).unwrap());

        let expr = col("foo").between(lit(1), null.clone());
        assert!(expr.nullable(&get_schema(false)).unwrap());

        let expr = col("foo").between(null.clone(), null);
        assert!(expr.nullable(&get_schema(false)).unwrap());
    }

    fn assert_nullability(expr: &Expr, schema: &dyn ExprSchema, expected: bool) {
        assert_eq!(
            expr.nullable(schema).unwrap(),
            expected,
            "Nullability of '{expr}' should be {expected}"
        );
    }

    fn assert_not_nullable(expr: &Expr, schema: &dyn ExprSchema) {
        assert_nullability(expr, schema, false);
    }

    fn assert_nullable(expr: &Expr, schema: &dyn ExprSchema) {
        assert_nullability(expr, schema, true);
    }

    #[test]
    fn test_case_expression_nullability() -> Result<()> {
        let nullable_schema = MockExprSchema::new()
            .with_data_type(DataType::Int32)
            .with_nullable(true);

        let not_nullable_schema = MockExprSchema::new()
            .with_data_type(DataType::Int32)
            .with_nullable(false);

        // CASE WHEN x IS NOT NULL THEN x ELSE 0
        let e = when(col("x").is_not_null(), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN NOT x IS NULL THEN x ELSE 0
        let e = when(not(col("x").is_null()), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN X = 5 THEN x ELSE 0
        let e = when(col("x").eq(lit(5)), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS NOT NULL AND x = 5 THEN x ELSE 0
        let e = when(and(col("x").is_not_null(), col("x").eq(lit(5))), col("x"))
            .otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x = 5 AND x IS NOT NULL THEN x ELSE 0
        let e = when(and(col("x").eq(lit(5)), col("x").is_not_null()), col("x"))
            .otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS NOT NULL OR x = 5 THEN x ELSE 0
        let e = when(or(col("x").is_not_null(), col("x").eq(lit(5))), col("x"))
            .otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x = 5 OR x IS NOT NULL THEN x ELSE 0
        let e = when(or(col("x").eq(lit(5)), col("x").is_not_null()), col("x"))
            .otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN (x = 5 AND x IS NOT NULL) OR (x = bar AND x IS NOT NULL) THEN x ELSE 0
        let e = when(
            or(
                and(col("x").eq(lit(5)), col("x").is_not_null()),
                and(col("x").eq(col("bar")), col("x").is_not_null()),
            ),
            col("x"),
        )
        .otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x = 5 OR x IS NULL THEN x ELSE 0
        let e = when(or(col("x").eq(lit(5)), col("x").is_null()), col("x"))
            .otherwise(lit(0))?;
        assert_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS TRUE THEN x ELSE 0
        let e = when(col("x").is_true(), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS NOT TRUE THEN x ELSE 0
        let e = when(col("x").is_not_true(), col("x")).otherwise(lit(0))?;
        assert_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS FALSE THEN x ELSE 0
        let e = when(col("x").is_false(), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS NOT FALSE THEN x ELSE 0
        let e = when(col("x").is_not_false(), col("x")).otherwise(lit(0))?;
        assert_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS UNKNOWN THEN x ELSE 0
        let e = when(col("x").is_unknown(), col("x")).otherwise(lit(0))?;
        assert_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x IS NOT UNKNOWN THEN x ELSE 0
        let e = when(col("x").is_not_unknown(), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN x LIKE 'x' THEN x ELSE 0
        let e = when(col("x").like(lit("x")), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN 0 THEN x ELSE 0
        let e = when(lit(0), col("x")).otherwise(lit(0))?;
        assert_not_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        // CASE WHEN 1 THEN x ELSE 0
        let e = when(lit(1), col("x")).otherwise(lit(0))?;
        assert_nullable(&e, &nullable_schema);
        assert_not_nullable(&e, &not_nullable_schema);

        Ok(())
    }

    #[test]
    fn test_inlist_nullability() {
        let get_schema = |nullable| {
            MockExprSchema::new()
                .with_data_type(DataType::Int32)
                .with_nullable(nullable)
        };

        let expr = col("foo").in_list(vec![lit(1); 5], false);
        assert!(!expr.nullable(&get_schema(false)).unwrap());
        assert!(expr.nullable(&get_schema(true)).unwrap());
        // Testing nullable() returns an error.
        assert!(
            expr.nullable(&get_schema(false).with_error_on_nullable(true))
                .is_err()
        );

        let null = lit(ScalarValue::Int32(None));
        let expr = col("foo").in_list(vec![null, lit(1)], false);
        assert!(expr.nullable(&get_schema(false)).unwrap());

        // Testing on long list
        let expr = col("foo").in_list(vec![lit(1); 6], false);
        assert!(expr.nullable(&get_schema(false)).unwrap());
    }

    #[test]
    fn test_subquery_membership_nullability() -> Result<()> {
        let body = |nullable| -> Result<Arc<LogicalPlan>> {
            let schema = Schema::new(vec![Field::new("k", DataType::Int32, nullable)]);
            Ok(Arc::new(table_scan(Some("t"), &schema, None)?.build()?))
        };
        let probe = |nullable| {
            MockExprSchema::new()
                .with_data_type(DataType::Int32)
                .with_nullable(nullable)
        };
        let quantified = |nullable| -> Result<QuantifiedSource> {
            Ok(QuantifiedSource::Subquery(Subquery {
                subquery: body(nullable)?,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            }))
        };

        // A non-null probe against a body that cannot produce NULL is two-valued.
        assert!(!in_subquery(col("foo"), body(false)?).nullable(&probe(false))?);
        assert!(!not_in_subquery(col("foo"), body(false)?).nullable(&probe(false))?);
        // A NULL from the body makes an unmatched probe UNKNOWN.
        assert!(in_subquery(col("foo"), body(true)?).nullable(&probe(false))?);
        assert!(not_in_subquery(col("foo"), body(true)?).nullable(&probe(false))?);
        assert!(in_subquery(lit(100), body(true)?).nullable(&probe(false))?);
        // So does a NULL probe.
        assert!(in_subquery(col("foo"), body(false)?).nullable(&probe(true))?);
        assert!(not_in_subquery(col("foo"), body(false)?).nullable(&probe(true))?);

        let any = |source| {
            Expr::AnyExpr(AnyExpr::new(Box::new(col("foo")), Operator::Eq, source))
        };
        let all = |source| {
            Expr::AllExpr(AllExpr::new(Box::new(col("foo")), Operator::Eq, source))
        };
        assert!(!any(quantified(false)?).nullable(&probe(false))?);
        assert!(any(quantified(true)?).nullable(&probe(false))?);
        assert!(any(quantified(false)?).nullable(&probe(true))?);
        assert!(!all(quantified(false)?).nullable(&probe(false))?);
        assert!(all(quantified(true)?).nullable(&probe(false))?);
        assert!(all(quantified(false)?).nullable(&probe(true))?);

        Ok(())
    }

    #[test]
    fn test_like_nullability() {
        let get_schema = |nullable| {
            MockExprSchema::new()
                .with_data_type(DataType::Utf8)
                .with_nullable(nullable)
        };

        let expr = col("foo").like(lit("bar"));
        assert!(!expr.nullable(&get_schema(false)).unwrap());
        assert!(expr.nullable(&get_schema(true)).unwrap());

        let expr = col("foo").like(lit(ScalarValue::Utf8(None)));
        assert!(expr.nullable(&get_schema(false)).unwrap());
    }

    #[test]
    fn expr_schema_data_type() {
        let expr = col("foo");
        assert_eq!(
            DataType::Utf8,
            expr.get_type(&MockExprSchema::new().with_data_type(DataType::Utf8))
                .unwrap()
        );
    }

    #[test]
    fn test_expr_metadata() {
        let mut meta = HashMap::new();
        meta.insert("bar".to_string(), "buzz".to_string());
        let meta = FieldMetadata::from(meta);
        let expr = col("foo");
        let schema = MockExprSchema::new()
            .with_data_type(DataType::Int32)
            .with_metadata(meta.clone());

        // col, alias, and cast should be metadata-preserving
        assert_eq!(meta, expr.metadata(&schema).unwrap());
        assert_eq!(meta, expr.clone().alias("bar").metadata(&schema).unwrap());
        assert_eq!(
            meta,
            expr.clone()
                .cast_to(&DataType::Int64, &schema)
                .unwrap()
                .metadata(&schema)
                .unwrap()
        );

        let schema = DFSchema::from_unqualified_fields(
            vec![meta.add_to_field(Field::new("foo", DataType::Int32, true))].into(),
            HashMap::new(),
        )
        .unwrap();

        // verify to_field method populates metadata
        assert_eq!(meta, expr.metadata(&schema).unwrap());

        // outer ref constructed by `out_ref_col_with_metadata` should be metadata-preserving
        let outer_ref = out_ref_col_with_metadata(
            DataType::Int32,
            meta.to_hashmap(),
            Column::from_name("foo"),
        );
        assert_eq!(meta, outer_ref.metadata(&schema).unwrap());
    }

    /// A CASE whose every result is NULL is of the type its typed NULLs
    /// agree on. Beside a typed result an untyped NULL leaves that result's
    /// type, and a NULL of another type, as any other result of one, leaves
    /// no type they agree on.
    #[test]
    fn case_of_typed_nulls_keeps_their_type() {
        let row = FieldMetadata::from(HashMap::from([(
            "pg_composite_name".to_string(),
            "public.r".to_string(),
        )]));
        let typed_null = Expr::Literal(ScalarValue::Utf8(None), Some(row.clone()));
        let schema = MockExprSchema::new().with_data_type(DataType::Utf8);
        let all_null = when(col("c").is_null(), typed_null.clone())
            .otherwise(lit(ScalarValue::Utf8(None)))
            .unwrap();
        assert_eq!(row, all_null.metadata(&schema).unwrap());

        let text = FieldMetadata::from(HashMap::from([(
            "pg_type".to_string(),
            "text".to_string(),
        )]));
        let schema = schema.with_metadata(text.clone());
        let beside_value = |null: Expr| {
            when(col("c").is_null(), null)
                .otherwise(col("c"))
                .unwrap()
                .metadata(&schema)
                .unwrap()
        };
        assert_eq!(text, beside_value(lit(ScalarValue::Utf8(None))));
        assert!(beside_value(typed_null).is_empty());
    }

    /// A schema whose one column is a `varchar(5)` column of a table.
    fn stored_varchar() -> MockExprSchema {
        MockExprSchema::new()
            .with_data_type(DataType::Utf8)
            .with_metadata(FieldMetadata::from(HashMap::from(
                [
                    ("pg_type", "varchar"),
                    ("pg_char_len", "5"),
                    ("pg_type_modifier", "9"),
                    ("pg_table_oid", "16384"),
                    ("pg_column_id", "2"),
                ]
                .map(|(key, value)| (key.to_string(), value.to_string())),
            )))
    }

    /// The type, length, modifier and table a field's metadata states.
    fn described(expr: &Expr, schema: &dyn ExprSchema) -> [Option<String>; 4] {
        let metadata = expr.metadata(schema).unwrap();
        ["pg_type", "pg_char_len", "pg_type_modifier", "pg_table_oid"]
            .map(|key| metadata.inner().get(key).cloned())
    }

    fn stated(description: [Option<&str>; 4]) -> [Option<String>; 4] {
        description.map(|value| value.map(str::to_string))
    }

    /// Only a column names a table. A negation has its operand's type and no
    /// modifier, as every operator's result.
    #[test]
    fn a_negation_has_neither_a_modifier_nor_a_column() {
        let schema = stored_varchar();
        assert_eq!(
            described(&col("c"), &schema),
            stated([Some("varchar"), Some("5"), Some("9"), Some("16384")])
        );
        assert_eq!(
            described(&Expr::Negative(Box::new(col("c"))), &schema),
            stated([Some("varchar"), Some("5"), Some("-1"), None])
        );
    }

    /// A CASE keeps a modifier that all its results have. A NULL result has
    /// none, and a CASE without an ELSE has one.
    #[test]
    fn a_case_keeps_the_modifier_its_results_share() {
        let schema = stored_varchar();
        let kept = stated([Some("varchar"), Some("5"), Some("9"), None]);
        let dropped = stated([Some("varchar"), None, None, None]);
        let results = || when(col("c").is_null(), col("c"));
        let null = || lit(ScalarValue::Utf8(None));
        assert_eq!(
            described(&results().otherwise(col("c")).unwrap(), &schema),
            kept
        );
        for expr in [
            results().end().unwrap(),
            results().otherwise(null()).unwrap(),
            // A length beside a modifier of -1 is none.
            results()
                .otherwise(Expr::Negative(Box::new(col("c"))))
                .unwrap(),
        ] {
            assert_eq!(described(&expr, &schema), dropped, "{expr}");
        }
    }

    /// A scalar subquery keeps its column's modifier and names no table.
    #[test]
    fn a_scalar_subquery_keeps_the_modifier_of_its_column() {
        let schema = stored_varchar();
        let column = schema.field.as_ref().clone().with_name("c");
        let subquery = table_scan(Some("t"), &Schema::new(vec![column]), None)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            described(&scalar_subquery(Arc::new(subquery)), &schema),
            stated([Some("varchar"), Some("5"), Some("9"), None])
        );
    }

    #[test]
    fn test_expr_placeholder() {
        let schema = MockExprSchema::new();

        let mut placeholder_meta = HashMap::new();
        placeholder_meta.insert("bar".to_string(), "buzz".to_string());
        let placeholder_meta = FieldMetadata::from(placeholder_meta);

        let expr = Expr::Placeholder(Placeholder::new_with_field(
            "".to_string(),
            Some(
                Field::new("", DataType::Utf8, true)
                    .with_metadata(placeholder_meta.to_hashmap())
                    .into(),
            ),
        ));

        let field = expr.to_field(&schema).unwrap().1;
        assert_eq!(
            (field.data_type(), field.is_nullable()),
            (&DataType::Utf8, true)
        );
        assert_eq!(placeholder_meta, expr.metadata(&schema).unwrap());

        let expr_alias = expr.alias("a placeholder by any other name");
        let expr_alias_field = expr_alias.to_field(&schema).unwrap().1;
        assert_eq!(
            (expr_alias_field.data_type(), expr_alias_field.is_nullable()),
            (&DataType::Utf8, true)
        );
        assert_eq!(placeholder_meta, expr_alias.metadata(&schema).unwrap());

        // Non-nullable placeholder field should remain non-nullable
        let expr = Expr::Placeholder(Placeholder::new_with_field(
            "".to_string(),
            Some(Field::new("", DataType::Utf8, false).into()),
        ));
        let expr_field = expr.to_field(&schema).unwrap().1;
        assert_eq!(
            (expr_field.data_type(), expr_field.is_nullable()),
            (&DataType::Utf8, false)
        );

        let expr_alias = expr.alias("a placeholder by any other name");
        let expr_alias_field = expr_alias.to_field(&schema).unwrap().1;
        assert_eq!(
            (expr_alias_field.data_type(), expr_alias_field.is_nullable()),
            (&DataType::Utf8, false)
        );
    }

    #[derive(Debug)]
    struct MockExprSchema {
        field: FieldRef,
        error_on_nullable: bool,
    }

    impl MockExprSchema {
        fn new() -> Self {
            Self {
                field: Arc::new(Field::new("mock_field", DataType::Null, false)),
                error_on_nullable: false,
            }
        }

        fn with_nullable(mut self, nullable: bool) -> Self {
            Arc::make_mut(&mut self.field).set_nullable(nullable);
            self
        }

        fn with_data_type(mut self, data_type: DataType) -> Self {
            Arc::make_mut(&mut self.field).set_data_type(data_type);
            self
        }

        fn with_error_on_nullable(mut self, error_on_nullable: bool) -> Self {
            self.error_on_nullable = error_on_nullable;
            self
        }

        fn with_metadata(mut self, metadata: FieldMetadata) -> Self {
            self.field =
                Arc::new(metadata.add_to_field(Arc::unwrap_or_clone(self.field)));
            self
        }
    }

    impl ExprSchema for MockExprSchema {
        fn nullable(&self, _col: &Column) -> Result<bool> {
            assert_or_internal_err!(!self.error_on_nullable, "nullable error");
            Ok(self.field.is_nullable())
        }

        fn field_from_column(&self, _col: &Column) -> Result<&FieldRef> {
            Ok(&self.field)
        }
    }

    /// A function whose result type is chosen by its second argument's
    /// value: `Decimal128(38, scale)` for a constant integer scale, `Float64`
    /// for any other argument.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct ScaledByConstant {
        signature: Signature,
    }

    impl ScalarUDFImpl for ScaledByConstant {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "scaled_by_constant"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Float64)
        }

        fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
            let data_type = match args.scalar_arguments.get(1) {
                Some(Some(ScalarValue::Int64(Some(scale)))) => {
                    DataType::Decimal128(38, i8::try_from(*scale).unwrap())
                }
                _ => DataType::Float64,
            };
            Ok(Arc::new(Field::new(self.name(), data_type, true)))
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            plan_err!("scaled_by_constant is only typed, never invoked")
        }
    }

    fn scaled_by_constant(args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::from(ScaledByConstant {
                signature: Signature::any(2, Volatility::Immutable),
            })),
            args,
        ))
    }

    fn bound_parameter(values: &Arc<PlanningValues>, ordinal: u32) -> Expr {
        let data_type = values.values_unrecorded()[ordinal as usize].data_type();
        Expr::Placeholder(Placeholder::new_bound(
            format!("${}", ordinal + 1),
            Some(Arc::new(Field::new("", data_type, true))),
            BoundValue::new(Arc::clone(values), ordinal).unwrap(),
        ))
    }

    #[test]
    fn a_result_type_chosen_by_a_bound_argument_records_the_read() {
        let values = Arc::new(PlanningValues::new(Arc::from(vec![
            ScalarValue::Float64(Some(1.5)),
            ScalarValue::Int64(Some(2)),
        ])));
        let schema = MockExprSchema::new();

        // Typing a bound placeholder on its own reads no value.
        let (_, field) = bound_parameter(&values, 1).to_field(&schema).unwrap();
        assert_eq!(field.data_type(), &DataType::Int64);
        assert!(values.reads().is_empty());

        // A function call hands its constant arguments' values over, so the
        // bound arguments are recorded and the type follows the value.
        let call = scaled_by_constant(vec![
            bound_parameter(&values, 0),
            bound_parameter(&values, 1),
        ]);
        let (_, field) = call.to_field(&schema).unwrap();
        assert_eq!(field.data_type(), &DataType::Decimal128(38, 2));
        assert_eq!(values.reads().ordinals().collect::<Vec<_>>(), vec![0, 1]);

        // The same call over unbound placeholders is typed generically.
        let unbound = |id: &str, data_type: DataType| {
            Expr::Placeholder(Placeholder::new_with_field(
                id.to_string(),
                Some(Arc::new(Field::new("", data_type, true))),
            ))
        };
        let generic = scaled_by_constant(vec![
            unbound("$1", DataType::Float64),
            unbound("$2", DataType::Int64),
        ]);
        assert_eq!(generic, call, "a bound value is not part of the call");
        let (_, field) = generic.to_field(&schema).unwrap();
        assert_eq!(field.data_type(), &DataType::Float64);

        // A literal argument is a constant as before.
        let literal = scaled_by_constant(vec![lit(1.5f64), lit(3i64)]);
        let (_, field) = literal.to_field(&schema).unwrap();
        assert_eq!(field.data_type(), &DataType::Decimal128(38, 3));
    }

    #[test]
    fn test_scalar_variable() {
        let mut meta = HashMap::new();
        meta.insert("bar".to_string(), "buzz".to_string());
        let meta = FieldMetadata::from(meta);

        let field = Field::new("foo", DataType::Int32, true);
        let field = meta.add_to_field(field);
        let field = Arc::new(field);

        let expr = Expr::ScalarVariable(field, vec!["foo".to_string()]);

        let schema = MockExprSchema::new();

        assert_eq!(meta, expr.metadata(&schema).unwrap());
    }

    /// A window function whose declared result field carries metadata.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TaggedRank {
        signature: Signature,
    }

    impl WindowUDFImpl for TaggedRank {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "tagged_rank"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn partition_evaluator(
            &self,
            _args: PartitionEvaluatorArgs,
        ) -> Result<Box<dyn PartitionEvaluator>> {
            plan_err!("tagged_rank is only typed")
        }

        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
            let metadata = HashMap::from([("pg_type".to_string(), "int8".to_string())]);
            Ok(Arc::new(
                Field::new(field_args.name(), DataType::Int64, false)
                    .with_metadata(metadata),
            ))
        }
    }

    /// A window function's field is the one the function declares, its
    /// metadata included, named as the expression.
    #[test]
    fn a_window_function_keeps_its_declared_field() {
        let function = Arc::new(WindowUDF::new_from_impl(TaggedRank {
            signature: Signature::nullary(Volatility::Immutable),
        }));
        let expr = Expr::from(WindowFunction::new(function, vec![]));
        let (_, field) = expr.to_field(&MockExprSchema::new()).unwrap();
        assert_eq!(field.name(), &expr.schema_name().to_string());
        assert_eq!(field.data_type(), &DataType::Int64);
        assert!(!field.is_nullable());
        assert_eq!(
            field.metadata().get("pg_type").map(String::as_str),
            Some("int8")
        );
    }
}
