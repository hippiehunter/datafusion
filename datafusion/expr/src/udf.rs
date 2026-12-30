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

//! [`ScalarUDF`]: Scalar User Defined Functions

use crate::async_udf::AsyncScalarUDF;
use crate::expr::schema_name_from_exprs_comma_separated_without_space;
use crate::session::SessionProvider;
use crate::simplify::{ExprSimplifyResult, SimplifyInfo};
use crate::sort_properties::{ExprProperties, SortProperties};
use crate::udf_eq::UdfEq;
use crate::{ColumnarValue, Documentation, Expr, Signature, Volatility};
use arrow::array::{Array, BooleanArray};
use arrow::buffer::NullBuffer;
use arrow::compute::filter;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{
    ExprSchema, Result, ScalarValue, TableReference, not_impl_err,
};
use datafusion_expr_common::dyn_eq::{DynEq, DynHash};
use datafusion_expr_common::interval_arithmetic::Interval;
use datafusion_physical_expr_common::utils::scatter;
use smallvec::SmallVec;
use std::any::Any;
use std::cmp::Ordering;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Logical representation of a Scalar User Defined Function.
///
/// A scalar function produces a single row output for each row of input. This
/// struct contains the information DataFusion needs to plan and invoke
/// functions you supply such as name, type signature, return type, and actual
/// implementation.
///
/// 1. For simple use cases, use [`create_udf`] (examples in [`simple_udf.rs`]).
///
/// 2. For advanced use cases, use [`ScalarUDFImpl`] which provides full API
///    access (examples in  [`advanced_udf.rs`]).
///
/// See [`Self::call`] to create an `Expr` which invokes a `ScalarUDF` with arguments.
///
/// # API Note
///
/// This is a separate struct from [`ScalarUDFImpl`] to maintain backwards
/// compatibility with the older API.
///
/// [`create_udf`]: crate::expr_fn::create_udf
/// [`simple_udf.rs`]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/udf/simple_udf.rs
/// [`advanced_udf.rs`]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/udf/advanced_udf.rs
#[derive(Clone)]
pub struct ScalarUDF {
    inner: Arc<dyn ScalarUDFImpl>,
    /// The context a binder inserted calls of this function in as a coercion
    /// of their first argument; `None` for a function the SQL called.
    inserted_coercion: Option<CoercionContext>,
    /// The range variable whose whole-row value a binder built calls of this
    /// record constructor as; `None` for a record the SQL constructed.
    whole_row_of: Option<TableReference>,
    /// The catalog routine a binder resolved calls of this function to;
    /// `None` for a call no catalog row was found for.
    routine: Option<RoutineMark>,
    /// The volatility a binder found for the arguments of the calls of this
    /// ([`Self::bound_to_arguments`]); `None` where it is the signature's.
    argument_volatility: Option<Volatility>,
}

/// The `pg_proc` row a binder resolved a call to. The function that runs is
/// the row's implementation, which may serve several rows and need not have
/// the row's name.
///
/// The OID and the form of a variadic call say how the call reads back: they
/// take no part in comparison, as the other marks of a binder take none.
/// `strict` decides what the call computes, so two calls that differ in it
/// are different calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RoutineMark {
    /// `pg_proc.oid`.
    pub oid: u32,
    /// A call with a NULL argument is NULL, and the function is not run for
    /// it: `pg_proc.proisstrict`, where the function is run over the row's
    /// parameters. Not set for a call that passes the elements of a variadic
    /// array, of which a NULL is a member and no NULL argument, nor for a
    /// routine whose body applies its own declaration, which can change after
    /// the call was bound.
    pub strict: bool,
    /// How the call passes the array of a variadic row; `None` for a row
    /// that is not variadic, where a written `VARIADIC` means nothing.
    pub variadic: Option<VariadicForm>,
}

/// How a call passes the variadic array of the routine it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VariadicForm {
    /// The trailing arguments are the elements of the array.
    Elements,
    /// The last argument, written `VARIADIC value`, is the array.
    Array,
}

/// The context in which a binder inserted a call, without the SQL writing it,
/// as the coercion of the call's first argument to the type the call returns:
/// PostgreSQL's coercion contexts for the coercions its parser adds, whose
/// nodes it marks `COERCE_IMPLICIT_CAST`. A reader that prints a bound tree
/// back as SQL reads it to tell such a call from one the SQL wrote.
///
/// The context is how the call reads back, not what it computes. As
/// PostgreSQL's `equal()` ignores a node's `CoercionForm`, a function compares
/// and hashes the same with or without it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CoercionContext {
    /// The type resolution of an operand or argument (`COERCION_IMPLICIT`).
    Implicit,
    /// The assignment of a value to a typed column, variable, default or
    /// subscript (`COERCION_ASSIGNMENT`).
    Assignment,
    /// A representation used only for comparison; it has no SQL cast to
    /// print even when other implicit coercions are displayed.
    ComparisonKey,
}

impl Debug for ScalarUDF {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("ScalarUDF");
        debug.field("inner", &self.inner);
        if let Some(context) = &self.inserted_coercion {
            debug.field("inserted_coercion", context);
        }
        if let Some(relation) = &self.whole_row_of {
            debug.field("whole_row_of", relation);
        }
        if let Some(routine) = &self.routine {
            debug.field("routine", routine);
        }
        // How far a call was bound is left out: readers tell expressions
        // apart by this text, and a stored expression's call is not bound
        // while the equal call of a statement is.
        debug.finish()
    }
}

impl PartialEq for ScalarUDF {
    fn eq(&self, other: &Self) -> bool {
        self.is_strict() == other.is_strict() && self.inner.dyn_eq(other.inner.as_any())
    }
}

impl PartialOrd for ScalarUDF {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let mut cmp = self.name().cmp(other.name());
        if cmp == Ordering::Equal {
            cmp = self.signature().partial_cmp(other.signature())?;
        }
        if cmp == Ordering::Equal {
            cmp = self.aliases().partial_cmp(other.aliases())?;
        }
        // Contract for PartialOrd and PartialEq consistency requires that
        // a == b if and only if partial_cmp(a, b) == Some(Equal).
        if cmp == Ordering::Equal && self != other {
            // Functions may have other properties besides name and signature
            // that differentiate two instances (e.g. type, or arbitrary parameters).
            // We cannot return Some(Equal) in such case.
            return None;
        }
        debug_assert!(
            cmp == Ordering::Equal || self != other,
            "Detected incorrect implementation of PartialEq when comparing functions: '{}' and '{}'. \
            The functions compare as equal, but they are not equal based on general properties that \
            the PartialOrd implementation observes,",
            self.name(),
            other.name()
        );
        Some(cmp)
    }
}

impl Eq for ScalarUDF {}

impl Hash for ScalarUDF {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.dyn_hash(state);
        self.is_strict().hash(state);
    }
}

impl ScalarUDF {
    /// Create a new `ScalarUDF` from a `[ScalarUDFImpl]` trait object
    ///
    /// Note this is the same as using the `From` impl (`ScalarUDF::from`)
    pub fn new_from_impl<F>(fun: F) -> ScalarUDF
    where
        F: ScalarUDFImpl + 'static,
    {
        Self::new_from_shared_impl(Arc::new(fun))
    }

    /// Create a new `ScalarUDF` from a `[ScalarUDFImpl]` trait object
    pub fn new_from_shared_impl(fun: Arc<dyn ScalarUDFImpl>) -> ScalarUDF {
        Self {
            inner: fun,
            inserted_coercion: None,
            whole_row_of: None,
            routine: None,
            argument_volatility: None,
        }
    }

    /// This function as a binder calls it when it inserts a coercion of a
    /// value, the call's first argument, in `context` ([`CoercionContext`]).
    pub fn as_inserted_coercion(&self, context: CoercionContext) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            inserted_coercion: Some(context),
            whole_row_of: self.whole_row_of.clone(),
            routine: self.routine,
            argument_volatility: self.argument_volatility,
        }
    }

    /// The context a binder inserted calls of this function in as a
    /// coercion, `None` for a function the SQL called.
    pub fn inserted_coercion(&self) -> Option<CoercionContext> {
        self.inserted_coercion
    }

    /// This record constructor as a binder calls it to build the whole-row
    /// value of the range variable `relation` (PostgreSQL's whole-row `Var`,
    /// `relation.*` in a value position), rather than a record the SQL
    /// constructs. A reader that prints a bound tree back as SQL reads it to
    /// tell `t.*` from a `ROW(...)` that happens to list `t`'s columns. As
    /// with [`Self::as_inserted_coercion`], the function compares and hashes
    /// the same with or without the mark.
    pub fn as_whole_row_reference(&self, relation: TableReference) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            inserted_coercion: self.inserted_coercion,
            whole_row_of: Some(relation),
            routine: self.routine,
            argument_volatility: self.argument_volatility,
        }
    }

    /// The range variable whose whole-row value calls of this function build,
    /// `None` for a record the SQL constructed.
    pub fn whole_row_reference(&self) -> Option<&TableReference> {
        self.whole_row_of.as_ref()
    }

    /// This function as the implementation of the catalog routine `routine`,
    /// which a binder resolved a call to.
    pub fn as_routine(&self, routine: RoutineMark) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            inserted_coercion: self.inserted_coercion,
            whole_row_of: self.whole_row_of.clone(),
            routine: Some(routine),
            argument_volatility: self.argument_volatility,
        }
    }

    /// The catalog routine a binder resolved calls of this function to.
    pub fn routine(&self) -> Option<RoutineMark> {
        self.routine
    }

    /// Whether the two functions run the same implementation object, whatever
    /// marks a binder put on either.
    pub fn same_implementation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Whether a call with a NULL argument is NULL without running the
    /// function ([`RoutineMark::strict`]).
    pub fn is_strict(&self) -> bool {
        self.routine.is_some_and(|routine| routine.strict)
    }

    /// Whether a call is NULL wherever one of its arguments is: the routine
    /// is strict, or the implementation says so of itself
    /// ([`ScalarUDFImpl::is_null_on_null`]).
    pub fn is_null_on_null(&self) -> bool {
        self.is_strict() || self.inner.is_null_on_null()
    }

    /// Replacing a call's implementation does not change how the binder wrote it.
    pub fn with_binding_marks_of(mut self: Arc<Self>, source: &Self) -> Arc<Self> {
        if source
            .inserted_coercion
            .is_some_and(|mark| self.inserted_coercion != Some(mark))
            || source
                .whole_row_of
                .as_ref()
                .is_some_and(|relation| self.whole_row_of.as_ref() != Some(relation))
            || source
                .routine
                .is_some_and(|routine| self.routine != Some(routine))
        {
            let function = Arc::make_mut(&mut self);
            function.inserted_coercion = source.inserted_coercion.or(function.inserted_coercion);
            if let Some(relation) = &source.whole_row_of {
                function.whole_row_of = Some(relation.clone());
            }
            function.routine = source.routine.or(function.routine);
        }
        self
    }

    /// Whether this function runs routines a user created
    /// ([`ScalarUDFImpl::is_user_routine`]).
    pub fn is_user_routine(&self) -> bool {
        self.inner.is_user_routine()
    }

    /// The volatility of a call of this function: that of the arguments a
    /// binder gave it ([`Self::bound_to_arguments`]), else the signature's.
    /// A reader that judges a call asks this; one that judges the function
    /// whatever it is called with (a registry of functions by name) asks the
    /// signature.
    ///
    /// A binder replaces a name of several overloads by the overload a call
    /// runs, so a signature that still says volatile, as one whose calls are
    /// observed one by one does, says it of the call.
    pub fn volatility(&self) -> Volatility {
        match (self.signature().volatility, self.argument_volatility) {
            (Volatility::Stable | Volatility::Immutable, Some(volatility)) => volatility,
            (volatility, _) => volatility,
        }
    }

    /// Whether [`Self::volatility_for_arguments`] is more than the signature
    /// says ([`ScalarUDFImpl::volatility_follows_arguments`]).
    pub fn volatility_follows_arguments(&self) -> bool {
        self.inner.volatility_follows_arguments()
    }

    /// The volatility of a call of this function with arguments of
    /// `arg_fields` ([`ScalarUDFImpl::volatility_for_arguments`]).
    pub fn volatility_for_arguments(&self, arg_fields: &[FieldRef]) -> Volatility {
        self.inner.volatility_for_arguments(arg_fields)
    }

    /// This function as a binder calls it with arguments of `arg_fields`:
    /// [`Self::volatility`] is then the call's. The function compares and
    /// hashes the same with or without it, since what a call computes does
    /// not depend on how far it was bound.
    pub fn bound_to_arguments(mut self: Arc<Self>, arg_fields: &[FieldRef]) -> Arc<Self> {
        let volatility = Some(self.volatility_for_arguments(arg_fields))
            .filter(|volatility| *volatility != self.signature().volatility);
        if self.argument_volatility != volatility {
            Arc::make_mut(&mut self).argument_volatility = volatility;
        }
        self
    }

    /// Return the underlying [`ScalarUDFImpl`] trait object for this function
    pub fn inner(&self) -> &Arc<dyn ScalarUDFImpl> {
        &self.inner
    }

    /// Adds additional names that can be used to invoke this function, in
    /// addition to `name`
    ///
    /// If you implement [`ScalarUDFImpl`] directly you should return aliases directly.
    pub fn with_aliases(self, aliases: impl IntoIterator<Item = &'static str>) -> Self {
        Self {
            inner: Arc::new(AliasedScalarUDFImpl::new(self.inner, aliases)),
            ..self
        }
    }

    /// Returns a [`Expr`] logical expression to call this UDF with specified
    /// arguments.
    ///
    /// This utility allows easily calling UDFs
    ///
    /// # Example
    /// ```no_run
    /// use datafusion_expr::{col, lit, ScalarUDF};
    /// # fn my_udf() -> ScalarUDF { unimplemented!() }
    /// let my_func: ScalarUDF = my_udf();
    /// // Create an expr for `my_func(a, 12.3)`
    /// let expr = my_func.call(vec![col("a"), lit(12.3)]);
    /// ```
    pub fn call(&self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(crate::expr::ScalarFunction::new_udf(
            Arc::new(self.clone()),
            args,
        ))
    }

    /// Returns this function's name.
    ///
    /// See [`ScalarUDFImpl::name`] for more details.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Returns this function's display_name.
    ///
    /// See [`ScalarUDFImpl::display_name`] for more details
    #[deprecated(
        since = "50.0.0",
        note = "This method is unused and will be removed in a future release"
    )]
    pub fn display_name(&self, args: &[Expr]) -> Result<String> {
        #[expect(deprecated)]
        self.inner.display_name(args)
    }

    /// Returns this function's schema_name.
    ///
    /// See [`ScalarUDFImpl::schema_name`] for more details
    pub fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }

    /// Returns the aliases for this function.
    ///
    /// See [`ScalarUDF::with_aliases`] for more details
    pub fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    /// Returns this function's [`Signature`] (what input types are accepted).
    ///
    /// See [`ScalarUDFImpl::signature`] for more details.
    pub fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    /// The datatype this function returns given the input argument types.
    /// This function is used when the input arguments are [`DataType`]s.
    ///
    ///  # Notes
    ///
    /// If a function implement [`ScalarUDFImpl::return_field_from_args`],
    /// its [`ScalarUDFImpl::return_type`] should raise an error.
    ///
    /// See [`ScalarUDFImpl::return_type`] for more details.
    pub fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    /// Return the datatype this function returns given the input argument types.
    ///
    /// See [`ScalarUDFImpl::return_field_from_args`] for more details. A
    /// strict routine's result is nullable when an argument is.
    pub fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable_argument =
            self.is_strict() && args.arg_fields.iter().any(|field| field.is_nullable());
        let field = self.inner.return_field_from_args(args)?;
        if nullable_argument && !field.is_nullable() {
            return Ok(Arc::new(field.as_ref().clone().with_nullable(true)));
        }
        Ok(field)
    }

    /// Do the function rewrite
    ///
    /// See [`ScalarUDFImpl::simplify`] for more details.
    pub fn simplify(
        &self,
        args: Vec<Expr>,
        info: &dyn SimplifyInfo,
    ) -> Result<ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }

    #[deprecated(since = "50.0.0", note = "Use `return_field_from_args` instead.")]
    pub fn is_nullable(&self, args: &[Expr], schema: &dyn ExprSchema) -> bool {
        #[expect(deprecated)]
        self.inner.is_nullable(args, schema)
    }

    /// Invoke the function on `args`, returning the appropriate result. A
    /// strict routine ([`RoutineMark::strict`]) answers NULL for the rows
    /// with a NULL argument and runs for the others only.
    ///
    /// See [`ScalarUDFImpl::invoke_with_args`] for details.
    pub fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.is_strict() {
            return self.invoke_strict(args);
        }
        self.invoke_implementation(args)
    }

    /// Run the implementation for the rows whose arguments are all non-NULL.
    ///
    /// An argument's nulls are its logical ones: a dictionary or run-end
    /// array has none of its own for a value that is NULL. A composite whose
    /// members are all NULL is a value, as PostgreSQL's `proisstrict` reads
    /// it.
    fn invoke_strict(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let null_result = |return_field: &FieldRef| {
            ScalarValue::try_new_null(return_field.data_type()).map(ColumnarValue::Scalar)
        };
        let mut nulls: Option<NullBuffer> = None;
        for argument in &args.args {
            match argument {
                ColumnarValue::Scalar(value) if value.is_null() => {
                    return null_result(args.return_field);
                }
                ColumnarValue::Scalar(_) => {}
                ColumnarValue::Array(array) => {
                    if let Some(own) =
                        array.logical_nulls().filter(|own| own.null_count() > 0)
                    {
                        nulls = NullBuffer::union(nulls.as_ref(), Some(&own));
                    }
                }
            }
        }
        let Some(nulls) = nulls else {
            return self.invoke_implementation(args);
        };
        let number_rows = nulls.len() - nulls.null_count();
        if number_rows == 0 {
            return null_result(args.return_field);
        }
        let called = BooleanArray::new(nulls.into_inner(), None);
        let compacted = args
            .args
            .into_iter()
            .map(|argument| match argument {
                ColumnarValue::Array(array) => {
                    Ok(ColumnarValue::Array(filter(&array, &called)?))
                }
                scalar @ ColumnarValue::Scalar(_) => Ok(scalar),
            })
            .collect::<Result<ArgumentValues>>()?;
        let results = self
            .invoke_implementation(ScalarFunctionArgs {
                args: compacted,
                number_rows,
                ..args
            })?
            .into_array(number_rows)?;
        Ok(ColumnarValue::Array(scatter(&called, &results)?))
    }

    /// Run the implementation on `args` as they are.
    fn invoke_implementation(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        #[cfg(debug_assertions)]
        let return_field = args.return_field;
        let result = self.inner.invoke_with_args(args)?;
        // Maybe this could be enabled always?
        // This doesn't use debug_assert!, but it's meant to run anywhere except on production. It's same in spirit, thus conditioning on debug_assertions.
        #[cfg(debug_assertions)]
        {
            let result_data_type = result.data_type();
            let expected_type = return_field.data_type();
            datafusion_common::assert_or_internal_err!(
                result_data_type == *expected_type
                    || equal_but_for_array_shapes(&result_data_type, expected_type),
                "Function '{}' returned value of type '{:?}' while the following type was promised at planning time and expected: '{:?}'",
                self.name(),
                result_data_type,
                expected_type
            );
            // TODO verify return data is non-null when it was promised to be?
        }
        Ok(result)
    }

    /// Determines which of the arguments passed to this function are evaluated eagerly
    /// and which may be evaluated lazily.
    ///
    /// See [ScalarUDFImpl::conditional_arguments] for more information.
    pub fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.inner.conditional_arguments(args)
    }

    /// Returns true if some of this `exprs` subexpressions may not be evaluated
    /// and thus any side effects (like divide by zero) may not be encountered.
    ///
    /// See [ScalarUDFImpl::short_circuits] for more information.
    pub fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }

    /// Computes the output interval for a [`ScalarUDF`], given the input
    /// intervals.
    ///
    /// # Parameters
    ///
    /// * `inputs` are the intervals for the inputs (children) of this function.
    ///
    /// # Example
    ///
    /// If the function is `ABS(a)`, and the input interval is `a: [-3, 2]`,
    /// then the output interval would be `[0, 3]`.
    pub fn evaluate_bounds(&self, inputs: &[&Interval]) -> Result<Interval> {
        self.inner.evaluate_bounds(inputs)
    }

    /// Updates bounds for child expressions, given a known interval for this
    /// function. This is used to propagate constraints down through an expression
    /// tree.
    ///
    /// # Parameters
    ///
    /// * `interval` is the currently known interval for this function.
    /// * `inputs` are the current intervals for the inputs (children) of this function.
    ///
    /// # Returns
    ///
    /// A `Vec` of new intervals for the children, in order.
    ///
    /// If constraint propagation reveals an infeasibility for any child, returns
    /// [`None`]. If none of the children intervals change as a result of
    /// propagation, may return an empty vector instead of cloning `children`.
    /// This is the default (and conservative) return value.
    ///
    /// # Example
    ///
    /// If the function is `ABS(a)`, the current `interval` is `[4, 5]` and the
    /// input `a` is given as `[-7, 3]`, then propagation would return `[-5, 3]`.
    pub fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        self.inner.propagate_constraints(interval, inputs)
    }

    /// Calculates the [`SortProperties`] of this function based on its
    /// children's properties.
    pub fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }

    pub fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.preserves_lex_ordering(inputs)
    }

    /// See [`ScalarUDFImpl::coerce_types`] for more details.
    pub fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    /// Returns the documentation for this Scalar UDF.
    ///
    /// Documentation can be accessed programmatically as well as
    /// generating publicly facing documentation.
    pub fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    /// Return true if this function is an async function
    pub fn as_async(&self) -> Option<&AsyncScalarUDF> {
        self.inner().as_any().downcast_ref::<AsyncScalarUDF>()
    }
}

impl<F> From<F> for ScalarUDF
where
    F: ScalarUDFImpl + 'static,
{
    fn from(fun: F) -> Self {
        Self::new_from_impl(fun)
    }
}

/// The evaluated arguments of one scalar function call, held inline for a
/// call of up to four: building them allocates nothing in the common case,
/// and a function consumes them as it would a vector (`remove`, `into_iter`,
/// indexing, slicing).
pub type ArgumentValues = SmallVec<[ColumnarValue; 4]>;

/// Arguments passed to [`ScalarUDFImpl::invoke_with_args`] when invoking a
/// scalar function.
///
/// Everything but the evaluated arguments is lent for the call (`'a`): the
/// caller keeps its fields, options and settings, so building the arguments
/// takes no reference count and allocates nothing for them. A function that
/// passes them on to a nested call lends them again; one that keeps one of
/// them past the call clones it there.
#[derive(Debug, Clone)]
pub struct ScalarFunctionArgs<'a> {
    /// The evaluated arguments to the function
    pub args: ArgumentValues,
    /// Field associated with each arg, if it exists
    pub arg_fields: &'a [FieldRef],
    /// The number of rows in record batch being evaluated
    pub number_rows: usize,
    /// The return field of the scalar function returned (from `return_type`
    /// or `return_field_from_args`) when creating the physical expression
    /// from the logical expression
    pub return_field: &'a FieldRef,
    /// The config options at execution time (static config — DataFusion
    /// execution settings, extension knobs). Do not use this to carry
    /// per-session state; use `session` instead.
    pub config_options: &'a ConfigOptions,
    /// The settings of the statement this evaluation belongs to, which a
    /// function whose result depends on a setting reads as it runs. `None`
    /// where no statement's settings apply, such as const-folding during
    /// planning; a function that reads a setting fails loudly there.
    pub session: Option<&'a dyn SessionProvider>,
}

impl ScalarFunctionArgs<'_> {
    /// The return type of the function. See [`Self::return_field`] for more
    /// details.
    pub fn return_type(&self) -> &DataType {
        self.return_field.data_type()
    }
}

/// Information about arguments passed to the function
///
/// This structure contains metadata about how the function was called
/// such as the type of the arguments, any scalar arguments and if the
/// arguments can (ever) be null
///
/// See [`ScalarUDFImpl::return_field_from_args`] for more information
#[derive(Debug)]
pub struct ReturnFieldArgs<'a> {
    /// The data types of the arguments to the function
    pub arg_fields: &'a [FieldRef],
    /// Is argument `i` to the function a scalar (constant)?
    ///
    /// If the argument `i` is not a scalar, it will be None
    ///
    /// For example, if a function is called like `my_function(column_a, 5)`
    /// this field will be `[None, Some(ScalarValue::Int32(Some(5)))]`
    pub scalar_arguments: &'a [Option<&'a ScalarValue>],
}

/// Trait for implementing user defined scalar functions.
///
/// This trait exposes the full API for implementing user defined functions and
/// can be used to implement any function.
///
/// See [`advanced_udf.rs`] for a full example with complete implementation and
/// [`ScalarUDF`] for other available options.
///
/// [`advanced_udf.rs`]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/udf/advanced_udf.rs
///
/// # Basic Example
/// ```
/// # use std::any::Any;
/// # use std::sync::LazyLock;
/// # use arrow::datatypes::DataType;
/// # use datafusion_common::{DataFusionError, plan_err, Result};
/// # use datafusion_expr::{col, ColumnarValue, Documentation, ScalarFunctionArgs, Signature, Volatility};
/// # use datafusion_expr::{ScalarUDFImpl, ScalarUDF};
/// # use datafusion_expr::scalar_doc_sections::DOC_SECTION_MATH;
/// /// This struct for a simple UDF that adds one to an int32
/// #[derive(Debug, PartialEq, Eq, Hash)]
/// struct AddOne {
///   signature: Signature,
/// }
///
/// impl AddOne {
///   fn new() -> Self {
///     Self {
///       signature: Signature::uniform(1, vec![DataType::Int32], Volatility::Immutable),
///      }
///   }
/// }
///
/// static DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| {
///         Documentation::builder(DOC_SECTION_MATH, "Add one to an int32", "add_one(2)")
///             .with_argument("arg1", "The int32 number to add one to")
///             .build()
///     });
///
/// fn get_doc() -> &'static Documentation {
///     &DOCUMENTATION
/// }
///
/// /// Implement the ScalarUDFImpl trait for AddOne
/// impl ScalarUDFImpl for AddOne {
///    fn as_any(&self) -> &dyn Any { self }
///    fn name(&self) -> &str { "add_one" }
///    fn signature(&self) -> &Signature { &self.signature }
///    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
///      if !matches!(args.get(0), Some(&DataType::Int32)) {
///        return plan_err!("add_one only accepts Int32 arguments");
///      }
///      Ok(DataType::Int32)
///    }
///    // The actual implementation would add one to the argument
///    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
///         unimplemented!()
///    }
///    fn documentation(&self) -> Option<&Documentation> {
///         Some(get_doc())
///     }
/// }
///
/// // Create a new ScalarUDF from the implementation
/// let add_one = ScalarUDF::from(AddOne::new());
///
/// // Call the function `add_one(col)`
/// let expr = add_one.call(vec![col("a")]);
/// ```
pub trait ScalarUDFImpl: Debug + DynEq + DynHash + Send + Sync {
    /// Returns this object as an [`Any`] trait object
    fn as_any(&self) -> &dyn Any;

    /// Returns this function's name
    fn name(&self) -> &str;

    /// Returns any aliases (alternate names) for this function.
    ///
    /// Aliases can be used to invoke the same function using different names.
    /// For example in some databases `now()` and `current_timestamp()` are
    /// aliases for the same function. This behavior can be obtained by
    /// returning `current_timestamp` as an alias for the `now` function.
    ///
    /// Note: `aliases` should only include names other than [`Self::name`].
    /// Defaults to `[]` (no aliases)
    fn aliases(&self) -> &[String] {
        &[]
    }

    /// Returns the user-defined display name of function, given the arguments
    ///
    /// This can be used to customize the output column name generated by this
    /// function.
    ///
    /// Defaults to `name(args[0], args[1], ...)`
    #[deprecated(
        since = "50.0.0",
        note = "This method is unused and will be removed in a future release"
    )]
    fn display_name(&self, args: &[Expr]) -> Result<String> {
        let names: Vec<String> = args.iter().map(ToString::to_string).collect();
        // TODO: join with ", " to standardize the formatting of Vec<Expr>, <https://github.com/apache/datafusion/issues/10364>
        Ok(format!("{}({})", self.name(), names.join(",")))
    }

    /// Returns the name of the column this expression would create
    ///
    /// See [`Expr::schema_name`] for details
    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        Ok(format!(
            "{}({})",
            self.name(),
            schema_name_from_exprs_comma_separated_without_space(args)?
        ))
    }

    /// Returns a [`Signature`] describing the argument types for which this
    /// function has an implementation, and the function's [`Volatility`].
    ///
    /// See [`Signature`] for more details on argument type handling
    /// and [`Self::return_type`] for computing the return type.
    ///
    /// [`Volatility`]: datafusion_expr_common::signature::Volatility
    fn signature(&self) -> &Signature;

    /// [`DataType`] returned by this function, given the types of the
    /// arguments.
    ///
    /// # Arguments
    ///
    /// `arg_types` Data types of the arguments. The implementation of
    /// `return_type` can assume that some other part of the code has coerced
    /// the actual argument types to match [`Self::signature`].
    ///
    /// # Notes
    ///
    /// If you provide an implementation for [`Self::return_field_from_args`],
    /// DataFusion will not call `return_type` (this function). While it is
    /// valid to to put [`unimplemented!()`] or [`unreachable!()`], it is
    /// recommended to return [`DataFusionError::Internal`] instead, which
    /// reduces the severity of symptoms if bugs occur (an error rather than a
    /// panic).
    ///
    /// [`DataFusionError::Internal`]: datafusion_common::DataFusionError::Internal
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType>;

    /// Create a new instance of this function with updated configuration.
    ///
    /// This method is called when configuration options change at runtime
    /// (e.g., via `SET` statements) to allow functions that depend on
    /// configuration to update themselves accordingly.
    ///
    /// Note the current [`ConfigOptions`] are also passed to [`Self::invoke_with_args`] so
    /// this API is not needed for functions where the values may
    /// depend on the current options.
    ///
    /// This API is useful for functions where the return
    /// **type** depends on the configuration options, such as the `now()` function
    /// which depends on the current timezone.
    ///
    /// # Arguments
    ///
    /// * `config` - The updated configuration options
    ///
    /// # Returns
    ///
    /// * `Some(ScalarUDF)` - A new instance of this function configured with the new settings
    /// * `None` - If this function does not change with new configuration settings (the default)
    fn with_updated_config(&self, _config: &ConfigOptions) -> Option<ScalarUDF> {
        None
    }

    /// What type will be returned by this function, given the arguments?
    ///
    /// By default, this function calls [`Self::return_type`] with the
    /// types of each argument.
    ///
    /// # Notes
    ///
    /// For the majority of UDFs, implementing [`Self::return_type`] is sufficient,
    /// as the result type is typically a deterministic function of the input types
    /// (e.g., `sqrt(f32)` consistently yields `f32`). Implementing this method directly
    /// is generally unnecessary unless the return type depends on runtime values.
    ///
    /// This function can be used for more advanced cases such as:
    ///
    /// 1. specifying nullability
    /// 2. return types based on the **values** of the arguments (rather than
    ///    their **types**.
    ///
    /// # Example creating `Field`
    ///
    /// Note the name of the [`Field`] is ignored, except for structured types such as
    /// `DataType::Struct`.
    ///
    /// ```rust
    /// # use std::sync::Arc;
    /// # use arrow::datatypes::{DataType, Field, FieldRef};
    /// # use datafusion_common::Result;
    /// # use datafusion_expr::ReturnFieldArgs;
    /// # struct Example{}
    /// # impl Example {
    /// fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
    ///     // report output is only nullable if any one of the arguments are nullable
    ///     let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
    ///     let field = Arc::new(Field::new("ignored_name", DataType::Int32, nullable));
    ///     Ok(field)
    /// }
    /// # }
    /// ```
    ///
    /// # Output Type based on Values
    ///
    /// For example, the following two function calls get the same argument
    /// types (something and a `Utf8` string) but return different types based
    /// on the value of the second argument:
    ///
    /// * `arrow_cast(x, 'Int16')` --> `Int16`
    /// * `arrow_cast(x, 'Float32')` --> `Float32`
    ///
    /// # Requirements
    ///
    /// This function **must** consistently return the same type for the same
    /// logical input even if the input is simplified (e.g. it must return the same
    /// value for `('foo' | 'bar')` as it does for ('foobar').
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let data_types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type())
            .cloned()
            .collect::<Vec<_>>();
        let return_type = self.return_type(&data_types)?;
        Ok(Arc::new(Field::new(self.name(), return_type, true)))
    }

    #[deprecated(
        since = "45.0.0",
        note = "Use `return_field_from_args` instead. if you use `is_nullable` that returns non-nullable with `return_type`, you would need to switch to `return_field_from_args`, you might have error"
    )]
    fn is_nullable(&self, _args: &[Expr], _schema: &dyn ExprSchema) -> bool {
        true
    }

    /// Invoke the function returning the appropriate result.
    ///
    /// # Performance
    ///
    /// For the best performance, the implementations should handle the common case
    /// when one or more of their arguments are constant values (aka
    /// [`ColumnarValue::Scalar`]).
    ///
    /// [`ColumnarValue::values_to_arrays`] can be used to convert the arguments
    /// to arrays, which will likely be simpler code, but be slower.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue>;

    /// Optionally apply per-UDF simplification / rewrite rules.
    ///
    /// This can be used to apply function specific simplification rules during
    /// optimization (e.g. `arrow_cast` --> `Expr::Cast`). The default
    /// implementation does nothing.
    ///
    /// Note that DataFusion handles simplifying arguments and  "constant
    /// folding" (replacing a function call with constant arguments such as
    /// `my_add(1,2) --> 3` ). Thus, there is no need to implement such
    /// optimizations manually for specific UDFs.
    ///
    /// # Arguments
    /// * `args`: The arguments of the function
    /// * `info`: The necessary information for simplification
    ///
    /// # Returns
    /// [`ExprSimplifyResult`] indicating the result of the simplification NOTE
    /// if the function cannot be simplified, the arguments *MUST* be returned
    /// unmodified
    ///
    /// # Notes
    ///
    /// The returned expression must have the same schema as the original
    /// expression, including both the data type and nullability. For example,
    /// if the original expression is nullable, the returned expression must
    /// also be nullable, otherwise it may lead to schema verification errors
    /// later in query planning.
    fn simplify(
        &self,
        args: Vec<Expr>,
        _info: &dyn SimplifyInfo,
    ) -> Result<ExprSimplifyResult> {
        Ok(ExprSimplifyResult::Original(args))
    }

    /// Returns true if some of this `exprs` subexpressions may not be evaluated
    /// and thus any side effects (like divide by zero) may not be encountered.
    ///
    /// Setting this to true prevents certain optimizations such as common
    /// subexpression elimination
    ///
    /// When overriding this function to return `true`, [ScalarUDFImpl::conditional_arguments] can also be
    /// overridden to report more accurately which arguments are eagerly evaluated and which ones
    /// lazily.
    fn short_circuits(&self) -> bool {
        false
    }

    /// Whether the function answers NULL whenever one of its arguments is
    /// NULL, whatever the others are. A function that does not say so may
    /// have a value for a NULL argument.
    fn is_null_on_null(&self) -> bool {
        false
    }

    /// Determines which of the arguments passed to this function are evaluated eagerly
    /// and which may be evaluated lazily.
    ///
    /// If this function returns `None`, all arguments are eagerly evaluated.
    /// Returning `None` is a micro optimization that saves a needless `Vec`
    /// allocation.
    ///
    /// If the function returns `Some`, returns (`eager`, `lazy`) where `eager`
    /// are the arguments that are always evaluated, and `lazy` are the
    /// arguments that may be evaluated lazily (i.e. may not be evaluated at all
    /// in some cases).
    ///
    /// Implementations must ensure that the two returned `Vec`s are disjunct,
    /// and that each argument from `args` is present in one the two `Vec`s.
    ///
    /// When overriding this function, [ScalarUDFImpl::short_circuits] must
    /// be overridden to return `true`.
    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        if self.short_circuits() {
            Some((vec![], args.iter().collect()))
        } else {
            None
        }
    }

    /// Computes the output [`Interval`] for a [`ScalarUDFImpl`], given the input
    /// intervals.
    ///
    /// # Parameters
    ///
    /// * `children` are the intervals for the children (inputs) of this function.
    ///
    /// # Example
    ///
    /// If the function is `ABS(a)`, and the input interval is `a: [-3, 2]`,
    /// then the output interval would be `[0, 3]`.
    fn evaluate_bounds(&self, _input: &[&Interval]) -> Result<Interval> {
        // We cannot assume the input datatype is the same of output type.
        Interval::make_unbounded(&DataType::Null)
    }

    /// Updates bounds for child expressions, given a known [`Interval`]s for this
    /// function.
    ///
    /// This function is used to propagate constraints down through an
    /// expression tree.
    ///
    /// # Parameters
    ///
    /// * `interval` is the currently known interval for this function.
    /// * `inputs` are the current intervals for the inputs (children) of this function.
    ///
    /// # Returns
    ///
    /// A `Vec` of new intervals for the children, in order.
    ///
    /// If constraint propagation reveals an infeasibility for any child, returns
    /// [`None`]. If none of the children intervals change as a result of
    /// propagation, may return an empty vector instead of cloning `children`.
    /// This is the default (and conservative) return value.
    ///
    /// # Example
    ///
    /// If the function is `ABS(a)`, the current `interval` is `[4, 5]` and the
    /// input `a` is given as `[-7, 3]`, then propagation would return `[-5, 3]`.
    fn propagate_constraints(
        &self,
        _interval: &Interval,
        _inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        Ok(Some(vec![]))
    }

    /// Calculates the [`SortProperties`] of this function based on its children's properties.
    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        if !self.preserves_lex_ordering(inputs)? {
            return Ok(SortProperties::Unordered);
        }

        let Some(first_order) = inputs.first().map(|p| &p.sort_properties) else {
            return Ok(SortProperties::Singleton);
        };

        if inputs
            .iter()
            .skip(1)
            .all(|input| &input.sort_properties == first_order)
        {
            Ok(*first_order)
        } else {
            Ok(SortProperties::Unordered)
        }
    }

    /// Returns true if the function preserves lexicographical ordering based on
    /// the input ordering.
    ///
    /// For example, `concat(a || b)` preserves lexicographical ordering, but `abs(a)` does not.
    fn preserves_lex_ordering(&self, _inputs: &[ExprProperties]) -> Result<bool> {
        Ok(false)
    }

    /// Coerce arguments of a function call to types that the function can evaluate.
    ///
    /// This function is only called if [`ScalarUDFImpl::signature`] returns
    /// [`crate::TypeSignature::UserDefined`]. Most UDFs should return one of
    /// the other variants of [`TypeSignature`] which handle common cases.
    ///
    /// See the [type coercion module](crate::type_coercion)
    /// documentation for more details on type coercion
    ///
    /// [`TypeSignature`]: crate::TypeSignature
    ///
    /// For example, if your function requires a floating point arguments, but the user calls
    /// it like `my_func(1::int)` (i.e. with `1` as an integer), coerce_types can return `[DataType::Float64]`
    /// to ensure the argument is converted to `1::double`
    ///
    /// # Parameters
    /// * `arg_types`: The argument types of the arguments  this function with
    ///
    /// # Return value
    /// A Vec the same length as `arg_types`. DataFusion will `CAST` the function call
    /// arguments to these specific types.
    fn coerce_types(&self, _arg_types: &[DataType]) -> Result<Vec<DataType>> {
        not_impl_err!("Function {} does not implement coerce_types", self.name())
    }

    /// Returns the documentation for this Scalar UDF.
    ///
    /// Documentation can be accessed programmatically as well as generating
    /// publicly facing documentation.
    fn documentation(&self) -> Option<&Documentation> {
        None
    }

    /// Whether this function runs routines a user created, which the
    /// catalog holds under routine object ids, rather than being a function
    /// the embedding provides. A reader that prints a bound tree back as SQL
    /// prints a user routine as the call of it by its name, whatever the
    /// name is, and reads only the embedding's own functions as constructs
    /// it knows.
    fn is_user_routine(&self) -> bool {
        false
    }

    /// The volatility of a call with arguments of `arg_fields`. A function
    /// that runs one body for some arguments and another for others has the
    /// signature of the most volatile of them, and answers here for the one
    /// the arguments choose.
    fn volatility_for_arguments(&self, _arg_fields: &[FieldRef]) -> Volatility {
        self.signature().volatility
    }

    /// Whether [`Self::volatility_for_arguments`] can differ from the
    /// signature's volatility. A binder computes the fields of a call's
    /// arguments for such a function only.
    fn volatility_follows_arguments(&self) -> bool {
        false
    }
}

/// ScalarUDF that adds an alias to the underlying function. It is better to
/// implement [`ScalarUDFImpl`], which supports aliases, directly if possible.
#[derive(Debug, PartialEq, Eq, Hash)]
struct AliasedScalarUDFImpl {
    inner: UdfEq<Arc<dyn ScalarUDFImpl>>,
    aliases: Vec<String>,
}

impl AliasedScalarUDFImpl {
    pub fn new(
        inner: Arc<dyn ScalarUDFImpl>,
        new_aliases: impl IntoIterator<Item = &'static str>,
    ) -> Self {
        let mut aliases = inner.aliases().to_vec();
        aliases.extend(new_aliases.into_iter().map(|s| s.to_string()));
        Self {
            inner: inner.into(),
            aliases,
        }
    }
}

#[warn(clippy::missing_trait_methods)] // Delegates, so it should implement every single trait method
impl ScalarUDFImpl for AliasedScalarUDFImpl {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn display_name(&self, args: &[Expr]) -> Result<String> {
        #[expect(deprecated)]
        self.inner.display_name(args)
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn is_nullable(&self, args: &[Expr], schema: &dyn ExprSchema) -> bool {
        #[expect(deprecated)]
        self.inner.is_nullable(args, schema)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn with_updated_config(&self, _config: &ConfigOptions) -> Option<ScalarUDF> {
        None
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &dyn SimplifyInfo,
    ) -> Result<ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.inner.conditional_arguments(args)
    }

    fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }

    fn is_null_on_null(&self) -> bool {
        self.inner.is_null_on_null()
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        self.inner.evaluate_bounds(input)
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        self.inner.propagate_constraints(interval, inputs)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.preserves_lex_ordering(inputs)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn is_user_routine(&self) -> bool {
        self.inner.is_user_routine()
    }

    fn volatility_for_arguments(&self, arg_fields: &[FieldRef]) -> Volatility {
        self.inner.volatility_for_arguments(arg_fields)
    }

    fn volatility_follows_arguments(&self) -> bool {
        self.inner.volatility_follows_arguments()
    }
}

/// Whether two types are one but for the shapes of the arrays in them, at the
/// top or inside a record. A PostgreSQL array type names its element type
/// only: each value carries its own dimensions and bounds, which its list's
/// nesting and item fields record, so a function computing an array promises
/// the element type, not the shape of the value it computes.
#[cfg(debug_assertions)]
fn equal_but_for_array_shapes(actual: &DataType, promised: &DataType) -> bool {
    fn element_type(field: &FieldRef) -> &DataType {
        let mut field = field;
        while let DataType::List(inner) = field.data_type() {
            field = inner;
        }
        field.data_type()
    }
    match (actual, promised) {
        (DataType::List(actual), DataType::List(promised)) => {
            equal_but_for_array_shapes(element_type(actual), element_type(promised))
        }
        (DataType::Struct(actual), DataType::Struct(promised)) => {
            actual.len() == promised.len()
                && actual.iter().zip(promised).all(|(actual, promised)| {
                    actual.name() == promised.name()
                        && actual.is_nullable() == promised.is_nullable()
                        && actual.metadata() == promised.metadata()
                        && equal_but_for_array_shapes(
                            actual.data_type(),
                            promised.data_type(),
                        )
                })
        }
        (actual, promised) => actual == promised,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{AsArray, DictionaryArray, Int32Array, Int64Array};
    use arrow::compute::cast;
    use arrow::datatypes::Int64Type;
    use datafusion_expr_common::signature::Volatility;
    use std::hash::DefaultHasher;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestScalarUDFImpl {
        name: &'static str,
        field: &'static str,
        signature: Signature,
    }
    impl ScalarUDFImpl for TestScalarUDFImpl {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            self.name
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            unimplemented!()
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            unimplemented!()
        }
    }

    // PartialEq and Hash must be consistent, and also PartialEq and PartialOrd
    // must be consistent, so they are tested together.
    #[test]
    fn test_partial_eq_hash_and_partial_ord() {
        // A parameterized function
        let f = test_func("foo", "a");

        // Same like `f`, different instance
        let f2 = test_func("foo", "a");
        assert_eq!(f, f2);
        assert_eq!(hash(&f), hash(&f2));
        assert_eq!(f.partial_cmp(&f2), Some(Ordering::Equal));

        // Different parameter
        let b = test_func("foo", "b");
        assert_ne!(f, b);
        assert_ne!(hash(&f), hash(&b)); // hash can collide for different values but does not collide in this test
        assert_eq!(f.partial_cmp(&b), None);

        // Different name
        let o = test_func("other", "a");
        assert_ne!(f, o);
        assert_ne!(hash(&f), hash(&o)); // hash can collide for different values but does not collide in this test
        assert_eq!(f.partial_cmp(&o), Some(Ordering::Less));

        // Different name and parameter
        assert_ne!(b, o);
        assert_ne!(hash(&b), hash(&o)); // hash can collide for different values but does not collide in this test
        assert_eq!(b.partial_cmp(&o), Some(Ordering::Less));
    }

    #[test]
    fn an_inserted_coercion_reads_back_its_context_and_compares_as_its_function() {
        let f = test_func("foo", "a");
        assert_eq!(f.inserted_coercion(), None);
        let implicit = f.as_inserted_coercion(CoercionContext::Implicit);
        let assignment = f.as_inserted_coercion(CoercionContext::Assignment);
        assert_eq!(implicit.inserted_coercion(), Some(CoercionContext::Implicit));
        assert_eq!(
            assignment.inserted_coercion(),
            Some(CoercionContext::Assignment)
        );
        assert_eq!(implicit, f);
        assert_eq!(hash(&implicit), hash(&f));
        assert_eq!(implicit.partial_cmp(&assignment), Some(Ordering::Equal));
        assert!(Arc::ptr_eq(implicit.inner(), f.inner()));
        assert_eq!(implicit.clone().inserted_coercion(), Some(CoercionContext::Implicit));
        assert_eq!(format!("{f:?}"), format!("ScalarUDF {{ inner: {:?} }}", f.inner()));
    }

    #[test]
    fn a_whole_row_reference_reads_back_its_relation_and_compares_as_its_function() {
        let f = test_func("foo", "a");
        assert_eq!(f.whole_row_reference(), None);
        let relation = TableReference::partial("s", "t");
        let whole_row = f.as_whole_row_reference(relation.clone());
        assert_eq!(whole_row.whole_row_reference(), Some(&relation));
        assert_eq!(whole_row, f);
        assert_eq!(hash(&whole_row), hash(&f));
        assert!(Arc::ptr_eq(whole_row.inner(), f.inner()));
        // Each mark survives the other.
        let both = whole_row.as_inserted_coercion(CoercionContext::Implicit);
        assert_eq!(both.whole_row_reference(), Some(&relation));
        assert_eq!(
            f.as_inserted_coercion(CoercionContext::Implicit)
                .as_whole_row_reference(relation.clone())
                .inserted_coercion(),
            Some(CoercionContext::Implicit)
        );
    }

    #[test]
    fn a_routine_mark_reads_back_and_only_its_strictness_compares() {
        let f = test_func("foo", "a");
        assert_eq!(f.routine(), None);
        assert!(!f.is_strict());
        let mark = |oid, strict, variadic| RoutineMark {
            oid,
            strict,
            variadic,
        };
        let called_on_null = f.as_routine(mark(1, false, None));
        let array = f.as_routine(mark(2, false, Some(VariadicForm::Array)));
        assert_eq!(
            array.routine(),
            Some(mark(2, false, Some(VariadicForm::Array)))
        );
        for same in [&called_on_null, &array] {
            assert_eq!(same, &f);
            assert_eq!(hash(same), hash(&f));
            assert_eq!(same.partial_cmp(&f), Some(Ordering::Equal));
        }
        let strict = f.as_routine(mark(1, true, None));
        assert!(strict.is_strict());
        assert_ne!(strict, f);
        assert_ne!(hash(&strict), hash(&f)); // hash can collide for different values but does not collide in this test
        assert_eq!(strict.partial_cmp(&f), None);
        assert_eq!(strict, f.as_routine(mark(3, true, None)));
        assert!(strict.same_implementation(&f));
        assert!(!strict.same_implementation(&test_func("foo", "a")));
        // Each mark survives the others, and goes over to a replacement.
        let relation = TableReference::partial("s", "t");
        let marked = strict
            .as_inserted_coercion(CoercionContext::Implicit)
            .as_whole_row_reference(relation.clone());
        assert_eq!(marked.routine(), strict.routine());
        let replacement = Arc::new(test_func("bar", "a")).with_binding_marks_of(&marked);
        assert_eq!(replacement.name(), "bar");
        assert_eq!(replacement.routine(), strict.routine());
        assert_eq!(replacement.whole_row_reference(), Some(&relation));
        assert_eq!(
            replacement.inserted_coercion(),
            Some(CoercionContext::Implicit)
        );
    }

    /// Immutable over an integer, volatile over a boolean and else what its
    /// signature says.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct FollowsArguments {
        signature: Signature,
    }

    impl ScalarUDFImpl for FollowsArguments {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "follows_arguments"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            unimplemented!()
        }

        fn volatility_for_arguments(&self, arg_fields: &[FieldRef]) -> Volatility {
            match arg_fields.first().map(|field| field.data_type()) {
                Some(DataType::Int64) => Volatility::Immutable,
                Some(DataType::Boolean) => Volatility::Volatile,
                _ => self.signature.volatility,
            }
        }

        fn volatility_follows_arguments(&self) -> bool {
            true
        }
    }

    #[test]
    fn a_call_is_as_volatile_as_its_arguments_make_it_and_compares_as_its_function() {
        let field = |data_type| [Arc::new(Field::new("a", data_type, true)) as FieldRef];
        let function = |volatility| {
            Arc::new(ScalarUDF::new_from_impl(FollowsArguments {
                signature: Signature::any(1, volatility),
            }))
        };
        let by_name = function(Volatility::Stable);
        assert!(by_name.volatility_follows_arguments());
        assert_eq!(by_name.volatility(), Volatility::Stable);
        for (data_type, volatility) in [
            (DataType::Int64, Volatility::Immutable),
            (DataType::Boolean, Volatility::Volatile),
            (DataType::Utf8, Volatility::Stable),
        ] {
            let bound = Arc::clone(&by_name).bound_to_arguments(&field(data_type));
            assert_eq!(bound.volatility(), volatility);
            assert_eq!(bound.signature().volatility, Volatility::Stable);
            assert_eq!(bound, by_name);
            assert_eq!(hash(&bound), hash(&by_name));
            assert_eq!(bound.partial_cmp(&by_name), Some(Ordering::Equal));
            assert_eq!(format!("{bound:?}"), format!("{by_name:?}"));
            assert!(bound.same_implementation(&by_name));
            // The other marks keep it; a replacement is bound again.
            assert_eq!(
                bound
                    .as_inserted_coercion(CoercionContext::Implicit)
                    .volatility(),
                volatility
            );
            assert_eq!(
                Arc::clone(&by_name)
                    .with_binding_marks_of(&bound)
                    .volatility(),
                Volatility::Stable
            );
        }
        // Bound again, to arguments the signature describes, the call is the
        // signature's; bound as it was, it is the same object.
        let bound = Arc::clone(&by_name).bound_to_arguments(&field(DataType::Int64));
        let again = Arc::clone(&bound).bound_to_arguments(&field(DataType::Int64));
        assert!(Arc::ptr_eq(&bound, &again));
        assert_eq!(
            bound
                .bound_to_arguments(&field(DataType::Utf8))
                .volatility(),
            Volatility::Stable
        );
        // A signature that says volatile says it of every call.
        assert_eq!(
            function(Volatility::Volatile)
                .bound_to_arguments(&field(DataType::Int64))
                .volatility(),
            Volatility::Volatile
        );
        // An alias asks the function it names.
        let aliased = by_name.as_ref().clone().with_aliases(["other"]);
        assert!(aliased.volatility_follows_arguments());
        assert_eq!(
            aliased.volatility_for_arguments(&field(DataType::Int64)),
            Volatility::Immutable
        );
    }

    /// Adds its two arguments, refusing a batch in which one is NULL, and
    /// counts the batches and rows it is given.
    #[derive(Debug)]
    struct StrictSum {
        signature: Signature,
        batches: AtomicUsize,
        rows: AtomicUsize,
    }

    impl PartialEq for StrictSum {
        fn eq(&self, other: &Self) -> bool {
            self.signature == other.signature
        }
    }

    impl Eq for StrictSum {}

    impl Hash for StrictSum {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.signature.hash(state);
        }
    }

    impl ScalarUDFImpl for StrictSum {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "strict_sum"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            self.batches.fetch_add(1, AtomicOrdering::Relaxed);
            self.rows
                .fetch_add(args.number_rows, AtomicOrdering::Relaxed);
            let columns = args
                .args
                .into_iter()
                .map(|argument| {
                    let column = argument.into_array(args.number_rows)?;
                    Ok(cast(&column, &DataType::Int64)?)
                })
                .collect::<Result<Vec<_>>>()?;
            assert!(columns.iter().all(|column| column.null_count() == 0));
            let [left, right] =
                [0, 1].map(|index| columns[index].as_primitive::<Int64Type>());
            Ok(ColumnarValue::Array(Arc::new(
                left.values()
                    .iter()
                    .zip(right.values())
                    .map(|(left, right)| left + right)
                    .collect::<Int64Array>(),
            )))
        }
    }

    /// The result of `strict_sum(left, right)`, bound to a strict row, with
    /// the batches and rows the function was run for.
    fn strict_sum(
        left: ColumnarValue,
        right: ColumnarValue,
        number_rows: usize,
    ) -> (Vec<Option<i64>>, usize, usize) {
        let implementation = Arc::new(StrictSum {
            signature: Signature::any(2, Volatility::Volatile),
            batches: AtomicUsize::new(0),
            rows: AtomicUsize::new(0),
        });
        let function = ScalarUDF::new_from_shared_impl(
            Arc::clone(&implementation) as Arc<dyn ScalarUDFImpl>
        )
        .as_routine(RoutineMark {
            oid: 1,
            strict: true,
            variadic: None,
        });
        let arg_fields = [&left, &right]
            .map(|argument| Arc::new(Field::new("a", argument.data_type(), true)));
        let result = function
            .invoke_with_args(ScalarFunctionArgs {
                args: [left, right].into_iter().collect(),
                arg_fields: &arg_fields,
                number_rows,
                return_field: &Arc::new(Field::new("r", DataType::Int64, true)),
                config_options: &ConfigOptions::default(),
                session: None,
            })
            .unwrap();
        assert_eq!(result.data_type(), DataType::Int64);
        let result = result.into_array(number_rows).unwrap();
        assert_eq!(result.len(), number_rows);
        (
            result.as_primitive::<Int64Type>().iter().collect(),
            implementation.batches.load(AtomicOrdering::Relaxed),
            implementation.rows.load(AtomicOrdering::Relaxed),
        )
    }

    #[test]
    fn a_strict_routine_runs_only_for_rows_without_a_null_argument() {
        let column = |values: &[Option<i64>]| {
            ColumnarValue::Array(Arc::new(Int64Array::from(values.to_vec())))
        };
        let scalar =
            |value: Option<i64>| ColumnarValue::Scalar(ScalarValue::Int64(value));
        // A dictionary has no NULL of its own: its second key names a NULL.
        let dictionary = || {
            ColumnarValue::Array(Arc::new(DictionaryArray::new(
                Int32Array::from(vec![0, 1, 0]),
                Arc::new(Int64Array::from(vec![Some(10), None])),
            )))
        };
        let full = || column(&[Some(1), Some(2), Some(3)]);
        let mixed = || column(&[None, Some(2), Some(3)]);
        for (left, right, expected, batches, rows) in [
            (full(), full(), vec![Some(2), Some(4), Some(6)], 1, 3),
            (
                full(),
                scalar(Some(5)),
                vec![Some(6), Some(7), Some(8)],
                1,
                3,
            ),
            (scalar(Some(5)), mixed(), vec![None, Some(7), Some(8)], 1, 2),
            (
                mixed(),
                column(&[Some(1), None, Some(3)]),
                vec![None, None, Some(6)],
                1,
                1,
            ),
            (full(), dictionary(), vec![Some(11), None, Some(13)], 1, 2),
            (full(), scalar(None), vec![None; 3], 0, 0),
            (scalar(None), scalar(Some(1)), vec![None; 3], 0, 0),
            (full(), column(&[None; 3]), vec![None; 3], 0, 0),
        ] {
            assert_eq!(strict_sum(left, right, 3), (expected, batches, rows));
        }
        // No row at all is no NULL argument.
        assert_eq!(strict_sum(column(&[]), column(&[]), 0), (vec![], 1, 0)
        );
    }

    fn test_func(name: &'static str, parameter: &'static str) -> ScalarUDF {
        ScalarUDF::from(TestScalarUDFImpl {
            name,
            field: parameter,
            signature: Signature::any(1, Volatility::Immutable),
        })
    }

    fn hash<T: Hash>(value: &T) -> u64 {
        let hasher = &mut DefaultHasher::new();
        value.hash(hasher);
        hasher.finish()
    }

    /// Returns its one argument whatever type it promised.
    #[cfg(debug_assertions)]
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Identity {
        signature: Signature,
    }

    #[cfg(debug_assertions)]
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

        fn invoke_with_args(
            &self,
            mut args: ScalarFunctionArgs,
        ) -> Result<ColumnarValue> {
            Ok(args.args.remove(0))
        }
    }

    /// A function promising an array returns arrays of that element type in
    /// any shape, and nothing else. `invoke_with_args` checks the promise only
    /// with debug assertions.
    #[cfg(debug_assertions)]
    #[test]
    fn a_promised_array_type_admits_values_of_any_shape() {
        let udf = ScalarUDF::from(Identity {
            signature: Signature::any(1, Volatility::Immutable),
        });
        let list = |data_type: DataType| {
            DataType::List(Arc::new(Field::new_list_field(data_type, true)))
        };
        let invoke = |value: ScalarValue, promised: DataType| {
            udf.invoke_with_args(ScalarFunctionArgs {
                arg_fields: &[Arc::new(Field::new("a", value.data_type(), true))],
                args: [ColumnarValue::Scalar(value)].into_iter().collect(),
                number_rows: 1,
                return_field: &Arc::new(Field::new("r", promised, true)),
                config_options: &ConfigOptions::default(),
                session: None,
            })
        };
        let matrix = ScalarValue::try_from(list(list(DataType::Int32))).unwrap();
        assert!(invoke(matrix.clone(), list(DataType::Int32)).is_ok());
        assert!(invoke(matrix, list(DataType::Int64)).is_err());
        assert!(invoke(ScalarValue::from("x"), list(DataType::Utf8)).is_err());
    }
}
