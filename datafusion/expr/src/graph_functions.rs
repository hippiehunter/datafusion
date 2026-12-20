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

//! Functions that only have meaning inside a GRAPH_TABLE's COLUMNS or WHERE
//! clause, where they describe a match rather than a row: `MATCHNUM()`
//! numbers the matches and `ELEMENT_NUMBER(v)` gives the position of a
//! `ONE ROW PER VERTEX` or `ONE ROW PER STEP` iterator variable in its path.
//!
//! The SQL planner resolves these names only while it plans a GRAPH_TABLE.
//! Compiling the graph table replaces every call; a call that reaches
//! evaluation is a planning bug.

use std::any::Any;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::{Result, internal_err};

use crate::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

/// A graph-only function of a GRAPH_TABLE. Neither takes a value: `MATCHNUM`
/// takes no argument, and the argument written to `ELEMENT_NUMBER` is the
/// name of an element variable, which the function holds. Both are `bigint`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GraphFunction {
    /// `MATCHNUM()`
    MatchNumber,
    /// `ELEMENT_NUMBER(v)`, holding the name of the element variable `v`
    /// as the statement's identifier rules normalize it.
    ElementNumber(String),
}

impl GraphFunction {
    /// The graph function the call `name(...)` denotes inside a GRAPH_TABLE;
    /// `element` reads the argument of an `ELEMENT_NUMBER` call as the
    /// element variable it names. `None` for any other name.
    pub fn from_call(
        name: &str,
        element: impl FnOnce() -> Result<String>,
    ) -> Result<Option<Self>> {
        if name.eq_ignore_ascii_case("matchnum") {
            Ok(Some(Self::MatchNumber))
        } else if name.eq_ignore_ascii_case("element_number") {
            element().map(|variable| Some(Self::ElementNumber(variable)))
        } else {
            Ok(None)
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::MatchNumber => "matchnum",
            Self::ElementNumber(_) => "element_number",
        }
    }

    /// The graph function an expression calls, if it calls one.
    pub fn of_expr(expr: &Expr) -> Option<&Self> {
        let Expr::ScalarFunction(call) = expr else {
            return None;
        };
        call.func
            .inner()
            .as_any()
            .downcast_ref::<GraphFunctionUdf>()
            .map(|udf| &udf.function)
    }

    /// The function as a scalar UDF the SQL planner can place in a plan,
    /// called with no arguments.
    pub fn udf(self) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::new_from_impl(GraphFunctionUdf {
            function: self,
            signature: Signature::nullary(Volatility::Volatile),
        }))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct GraphFunctionUdf {
    function: GraphFunction,
    signature: Signature,
}

impl ScalarUDFImpl for GraphFunctionUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    /// `element_number(v)` names its column by the variable it numbers.
    fn schema_name(&self, _args: &[Expr]) -> Result<String> {
        Ok(match &self.function {
            GraphFunction::MatchNumber => "matchnum()".to_string(),
            GraphFunction::ElementNumber(variable) => {
                format!("element_number({variable})")
            }
        })
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!(
            "{}() was evaluated outside the GRAPH_TABLE that names it",
            self.function.name()
        )
    }
}
