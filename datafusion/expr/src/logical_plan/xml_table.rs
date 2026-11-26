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

//! XMLTABLE: one row for each item its row expression yields over the
//! context item it is passed, and one column for each column it declares,
//! read from that item by the column's path and converted to the column's
//! declared type.
//!
//! [`XmlTable`] is the clause bound by the SQL planner: every expression it
//! wrote planned against the FROM items before it, each column's declared
//! type, and, for a column read by a path, the conversion of the path's
//! result to that type. The embedding evaluates paths (it owns the XML
//! value's representation and its dialect's XPath rules), so the planner
//! hands it the descriptor and the embedding plans the row source:
//! `ContextProvider::plan_xml_table` in the SQL planner.
//!
//! A column's conversion (the `value` of [`XmlTableColumnKind::Value`]) reads
//! the path's result as text from the column [`XmlTable::raw_column`] names, of
//! the schema [`XmlTable::raw_schema`] describes; the embedding's row source
//! supplies that column for each row. The result is NULL when the path
//! selects nothing, which is when the column's DEFAULT applies.
//!
//! [`XmlTableRelation`] keeps the clause as written over the row source in a
//! plan made to be printed back as SQL.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err};

use crate::Expr;
use crate::logical_plan::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// One `uri AS name` of an XMLNAMESPACES clause, or its `DEFAULT uri`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct XmlTableNamespace {
    /// The prefix, as the identifier folding read it; `None` for the
    /// `DEFAULT` namespace, which binds the empty prefix.
    pub name: Option<String>,
    pub uri: Expr,
}

/// One item of a PASSING clause: the context item when it has no name, else
/// a variable of that name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct XmlTablePassing {
    /// The variable's name, as the identifier folding read it.
    pub name: Option<String>,
    pub value: Expr,
    /// Written `BY VALUE`.
    pub by_value: bool,
}

/// What a column of XMLTABLE holds.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum XmlTableColumnKind {
    /// `FOR ORDINALITY`: the row's number, from 1.
    Ordinality,
    /// A column read from each row by a path.
    Value {
        /// The type the column declares.
        declared: FieldRef,
        /// The path as written; `None` when the column wrote none, which
        /// reads the column's name.
        path: Option<Expr>,
        /// The DEFAULT as written, before its conversion to the declared
        /// type.
        default: Option<Expr>,
        /// Written `NOT NULL`.
        not_null: bool,
        /// The column's value: the path's result read from the raw column
        /// converted to the declared type, or the converted DEFAULT where
        /// the path selected nothing.
        value: Expr,
    },
}

/// One column of XMLTABLE.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct XmlTableColumn {
    /// The column's name, as the identifier folding read it.
    pub name: String,
    pub kind: XmlTableColumnKind,
}

/// An XMLTABLE clause bound against the FROM items before it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct XmlTable {
    pub namespaces: Vec<XmlTableNamespace>,
    pub row_expression: Expr,
    pub passing: Vec<XmlTablePassing>,
    /// Written OraDB `RETURNING SEQUENCE BY REF`: each row item is a
    /// reference into the document it was selected from.
    pub returning_sequence_by_ref: bool,
    /// The columns declared; empty when an OraDB XMLTABLE wrote no COLUMNS
    /// clause, whose one column is each row item.
    pub columns: Vec<XmlTableColumn>,
}

impl XmlTable {
    /// The name of the text column the row source gives the path result of
    /// the column at `index` under.
    pub fn raw_column(index: usize) -> String {
        format!("__xmltable_raw_{index}")
    }

    /// The schema of the path results the columns' conversions read: one
    /// nullable text column for each column read by a path, named by
    /// [`Self::raw_column`] for the column's position in `positions`.
    pub fn raw_schema(positions: &[usize]) -> Result<DFSchema> {
        let fields = positions
            .iter()
            .map(|index| Field::new(Self::raw_column(*index), DataType::Utf8, true))
            .collect::<Vec<_>>();
        DFSchema::from_unqualified_fields(fields.into(), HashMap::new())
    }

    /// The expressions the clause wrote, in a fixed order: the row
    /// expression, the namespace URIs, the PASSING items, and each column's
    /// path and DEFAULT where it wrote them.
    pub fn written_expressions(&self) -> Vec<Expr> {
        let mut exprs = vec![self.row_expression.clone()];
        exprs.extend(self.namespaces.iter().map(|namespace| namespace.uri.clone()));
        exprs.extend(self.passing.iter().map(|item| item.value.clone()));
        for column in &self.columns {
            if let XmlTableColumnKind::Value { path, default, .. } = &column.kind {
                exprs.extend(path.iter().cloned());
                exprs.extend(default.iter().cloned());
            }
        }
        exprs
    }

    /// The clause with the expressions [`Self::written_expressions`] lists
    /// replaced, in the same order.
    pub fn with_written_expressions(&self, exprs: Vec<Expr>) -> Result<Self> {
        let expected = self.written_expressions().len();
        if exprs.len() != expected {
            return internal_err!(
                "XMLTABLE writes {expected} expressions, not {}",
                exprs.len()
            );
        }
        let mut exprs = exprs.into_iter();
        let mut take = || exprs.next();
        let mut table = self.clone();
        if let Some(row_expression) = take() {
            table.row_expression = row_expression;
        }
        for namespace in &mut table.namespaces {
            if let Some(uri) = take() {
                namespace.uri = uri;
            }
        }
        for item in &mut table.passing {
            if let Some(value) = take() {
                item.value = value;
            }
        }
        for column in &mut table.columns {
            if let XmlTableColumnKind::Value { path, default, .. } = &mut column.kind {
                if path.is_some() {
                    *path = take();
                }
                if default.is_some() {
                    *default = take();
                }
            }
        }
        Ok(table)
    }
}

/// An XMLTABLE item of a plan made to be printed back as SQL: the clause as
/// written over the row source the embedding planned for it, whose schema
/// is the item's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct XmlTableRelation {
    pub table: XmlTable,
    input: Arc<LogicalPlan>,
}

impl XmlTableRelation {
    pub fn new(input: LogicalPlan, table: XmlTable) -> Self {
        Self {
            table,
            input: Arc::new(input),
        }
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}

impl PartialOrd for XmlTableRelation {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.table, &self.input)
            .partial_cmp(&(&other.table, &other.input))
            .filter(|ordering| *ordering != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for XmlTableRelation {
    fn name(&self) -> &str {
        "XmlTableRelation"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        self.table.written_expressions()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let columns = self
            .table
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>();
        write!(f, "XmlTableRelation: {}", columns.join(", "))
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true) = (inputs.pop(), inputs.is_empty()) else {
            return internal_err!("XmlTableRelation has one input");
        };
        Ok(Self::new(input, self.table.with_written_expressions(exprs)?))
    }
}
