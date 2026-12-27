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

//! Column

use crate::error::{_schema_err, add_possible_columns_to_diag};
use crate::utils::parse_identifiers_normalized;
use crate::utils::quote_identifier;
use crate::{
    DFSchema, DataFusionError, Diagnostic, Result, SchemaError, Span, Spans,
    TableReference,
};
use arrow::datatypes::{Field, FieldRef};
use std::collections::HashSet;
use std::fmt;

/// The columns one USING / NATURAL join clause ties together.
///
/// A USING join exposes one merged column per join name. When the plan
/// carries that column (`merged`, a column of the join itself:
/// [`TableReference::join`]) beside the two inputs' own copies, the copies are
/// `hidden`: still reachable by their qualifier, but left out of `*` and never
/// what an unqualified name means. A plan built straight from the join,
/// without the merged column, instead keeps one copy visible: the right-side
/// one for a RIGHT join (`preferred`), the left one otherwise, since that is
/// the copy that is never null when the row exists.
#[derive(Debug, Clone)]
pub struct UsingColumns {
    pub columns: HashSet<Column>,
    pub preferred: Option<Column>,
    pub merged: Option<Column>,
    pub hidden: HashSet<Column>,
}

impl UsingColumns {
    pub fn new(columns: HashSet<Column>) -> Self {
        Self {
            columns,
            preferred: None,
            merged: None,
            hidden: HashSet::new(),
        }
    }

    pub fn with_preferred(columns: HashSet<Column>, preferred: Column) -> Self {
        Self {
            columns,
            preferred: Some(preferred),
            merged: None,
            hidden: HashSet::new(),
        }
    }

    /// The join column `merged` stands for, whose copies are `hidden`.
    pub fn with_merged(
        columns: HashSet<Column>,
        merged: Column,
        hidden: HashSet<Column>,
    ) -> Self {
        Self {
            columns,
            preferred: None,
            merged: Some(merged),
            hidden,
        }
    }

    pub fn with_hidden(mut self, hidden: HashSet<Column>) -> Self {
        self.hidden = hidden;
        self
    }

    /// The columns hidden among those of `schema`. A schema without the merged
    /// column, as of a select list that names a copy alone, hides none.
    pub fn hidden_in(&self, schema: &DFSchema) -> impl Iterator<Item = &Column> {
        let hides = self
            .merged
            .as_ref()
            .is_none_or(|merged| schema.has_column(merged));
        self.hidden.iter().filter(move |_| hides)
    }
}

impl From<HashSet<Column>> for UsingColumns {
    fn from(columns: HashSet<Column>) -> Self {
        Self::new(columns)
    }
}

/// A named reference to a qualified field in a schema.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Column {
    /// relation/table reference.
    pub relation: Option<TableReference>,
    /// field/column name.
    pub name: String,
    /// Original source code location, if known
    pub spans: Spans,
}

impl fmt::Debug for Column {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Column")
            .field("relation", &self.relation)
            .field("name", &self.name)
            .finish()
    }
}

impl Column {
    /// Create Column from optional qualifier and name. The optional qualifier, if present,
    /// will be parsed and normalized by default.
    ///
    /// See full details on [`TableReference::parse_str`]
    ///
    /// [`TableReference::parse_str`]: crate::TableReference::parse_str
    pub fn new(
        relation: Option<impl Into<TableReference>>,
        name: impl Into<String>,
    ) -> Self {
        Self {
            relation: relation.map(|r| r.into()),
            name: name.into(),
            spans: Spans::new(),
        }
    }

    /// Convenience method for when there is no qualifier
    pub fn new_unqualified(name: impl Into<String>) -> Self {
        Self {
            relation: None,
            name: name.into(),
            spans: Spans::new(),
        }
    }

    /// Create Column from unqualified name.
    ///
    /// Alias for `Column::new_unqualified`
    pub fn from_name(name: impl Into<String>) -> Self {
        Self {
            relation: None,
            name: name.into(),
            spans: Spans::new(),
        }
    }

    /// Create a Column from multiple normalized identifiers
    ///
    /// For example, `foo.bar` would be represented as a two element vector
    /// `["foo", "bar"]`
    fn from_idents(mut idents: Vec<String>) -> Option<Self> {
        let (relation, name) = match idents.len() {
            1 => (None, idents.remove(0)),
            2 => (
                Some(TableReference::Bare {
                    table: idents.remove(0).into(),
                }),
                idents.remove(0),
            ),
            3 => (
                Some(TableReference::Partial {
                    schema: idents.remove(0).into(),
                    table: idents.remove(0).into(),
                }),
                idents.remove(0),
            ),
            4 => (
                Some(TableReference::Full {
                    catalog: idents.remove(0).into(),
                    schema: idents.remove(0).into(),
                    table: idents.remove(0).into(),
                }),
                idents.remove(0),
            ),
            // any expression that failed to parse or has more than 4 period delimited
            // identifiers will be treated as an unqualified column name
            _ => return None,
        };
        Some(Self {
            relation,
            name,
            spans: Spans::new(),
        })
    }

    /// Deserialize a fully qualified name string into a column
    ///
    /// Treats the name as a SQL identifier. For example
    /// `foo.BAR` would be parsed to a reference to relation `foo`, column name `bar` (lower case)
    /// where `"foo.BAR"` would be parsed to a reference to column named `foo.BAR`
    pub fn from_qualified_name(flat_name: impl Into<String>) -> Self {
        let flat_name = flat_name.into();
        Self::from_idents(parse_identifiers_normalized(&flat_name, false)).unwrap_or_else(
            || Self {
                relation: None,
                name: flat_name,
                spans: Spans::new(),
            },
        )
    }

    /// Deserialize a fully qualified name string into a column preserving column text case
    pub fn from_qualified_name_ignore_case(flat_name: impl Into<String>) -> Self {
        let flat_name = flat_name.into();
        Self::from_idents(parse_identifiers_normalized(&flat_name, true)).unwrap_or_else(
            || Self {
                relation: None,
                name: flat_name,
                spans: Spans::new(),
            },
        )
    }

    /// return the column's name.
    ///
    /// Note: This ignores the relation and returns the column name only.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The relation a query names the column by: its relation, unless that is
    /// the join that merged the column ([`TableReference::join`]), whose
    /// columns a query names without one.
    pub fn written_relation(&self) -> Option<&TableReference> {
        self.relation
            .as_ref()
            .filter(|relation| !relation.is_join())
    }

    /// Serialize column into a flat name string, which tells it from every
    /// other column of its schema: the name
    /// [`DFSchema::field_names`](crate::DFSchema::field_names) gives it. It is
    /// not for display, which leaves out a relation no query can name.
    pub fn flat_name(&self) -> String {
        match &self.relation {
            Some(r) => format!("{}.{}", r, self.name),
            None => self.name.clone(),
        }
    }

    /// The column as a query writes it, its identifiers quoted where they need
    /// it.
    pub fn quoted_flat_name(&self) -> String {
        match self.written_relation() {
            Some(r) => {
                format!(
                    "{}.{}",
                    r.to_quoted_string(),
                    quote_identifier(self.name.as_str())
                )
            }
            None => quote_identifier(&self.name).to_string(),
        }
    }

    /// Qualify column if not done yet.
    ///
    /// If this column already has a [relation](Self::relation), it will be returned as is and the given parameters are
    /// ignored. Otherwise this will search through the given schemas to find the column.
    ///
    /// Will check for ambiguity at each level of `schemas`.
    ///
    /// A schema matches if there is a single column that -- when unqualified -- matches this column. There is an
    /// exception for `USING` statements, see below.
    ///
    /// # Using columns
    /// Take the following SQL statement:
    ///
    /// ```sql
    /// SELECT id FROM t1 JOIN t2 USING(id)
    /// ```
    ///
    /// In this case, both `t1.id` and `t2.id` will match unqualified column `id`. To express this possibility, use
    /// `using_columns`. Each entry in this array is a set of columns that are bound together via a `USING` clause. So
    /// in this example this would be `[{t1.id, t2.id}]`. Where the schemas hold the column that stands for both, the
    /// one the join merged, the name means that column, and it is ambiguous beside a column of another relation or
    /// join.
    ///
    /// Regarding ambiguity check, `schemas` is structured to allow levels of schemas to be passed in.
    /// For example:
    ///
    /// ```text
    /// schemas = &[
    ///    &[schema1, schema2], // first level
    ///    &[schema3, schema4], // second level
    /// ]
    /// ```
    ///
    /// Will search for a matching field in all schemas in the first level. If a matching field according to above
    /// mentioned conditions is not found, then will check the next level. If found more than one matching column across
    /// all schemas in a level, that isn't a USING column, will return an error due to ambiguous column.
    ///
    /// If checked all levels and couldn't find field, will return field not found error.
    pub fn normalize_with_schemas_and_ambiguity_check(
        self,
        schemas: &[&[&DFSchema]],
        using_columns: &[UsingColumns],
    ) -> Result<Self> {
        if self.relation.is_some() {
            return Ok(self);
        }

        for schema_level in schemas {
            let qualified_fields = schema_level
                .iter()
                .flat_map(|s| s.qualified_fields_with_unqualified_name(&self.name))
                .collect::<Vec<_>>();
            match qualified_fields.len() {
                0 => continue,
                1 => return Ok(Column::from(qualified_fields[0])),
                _ => {
                    let mut columns = schema_level
                        .iter()
                        .flat_map(|s| s.columns_with_unqualified_name(&self.name))
                        .collect::<Vec<_>>();
                    let hidden = using_columns
                        .iter()
                        .filter(|using| {
                            using
                                .merged
                                .as_ref()
                                .is_some_and(|merged| columns.contains(merged))
                        })
                        .flat_map(|using| &using.hidden)
                        .collect::<HashSet<_>>();
                    columns.retain(|column| !hidden.contains(column));
                    if let [column] = columns.as_slice() {
                        return Ok(column.clone());
                    }
                    // An unqualified field beside qualified ones of the same
                    // name is what the unqualified name means, the same rule
                    // `DFSchema::qualified_field_with_unqualified_name` applies.
                    let mut unqualified = columns.iter().filter(|c| c.relation.is_none());
                    if let Some(column) = unqualified.next()
                        && unqualified.next().is_none()
                    {
                        return Ok(column.clone());
                    }
                    for using_col in using_columns {
                        let all_matched =
                            columns.iter().all(|c| using_col.columns.contains(c));
                        if all_matched {
                            if let Some(ref preferred) = using_col.preferred
                                && columns.contains(preferred)
                            {
                                return Ok(preferred.clone());
                            }
                            return Ok(columns[0].clone());
                        }
                    }

                    // If not due to USING columns then due to ambiguous column name
                    return Err(ambiguous_reference(
                        &self.name,
                        self.spans().first(),
                        &columns,
                    ));
                }
            }
        }

        _schema_err!(SchemaError::FieldNotFound {
            field: Box::new(self),
            valid_fields: schemas
                .iter()
                .flat_map(|s| s.iter())
                .flat_map(|s| s.columns())
                .collect(),
        })
    }

    /// Returns a reference to the set of locations in the SQL query where this
    /// column appears, if known.
    pub fn spans(&self) -> &Spans {
        &self.spans
    }

    /// Returns a mutable reference to the set of locations in the SQL query
    /// where this column appears, if known.
    pub fn spans_mut(&mut self) -> &mut Spans {
        &mut self.spans
    }

    /// Replaces the set of locations in the SQL query where this column
    /// appears, if known.
    pub fn with_spans(mut self, spans: Spans) -> Self {
        self.spans = spans;
        self
    }

    /// Qualifies the column with the given table reference.
    pub fn with_relation(&self, relation: TableReference) -> Self {
        Self {
            relation: Some(relation),
            ..self.clone()
        }
    }
}

/// The refusal of the unqualified `name`, written at `span`, which each of
/// `columns` answers to.
pub fn ambiguous_reference(
    name: &str,
    span: Option<Span>,
    columns: &[Column],
) -> DataFusionError {
    let field = Column::new_unqualified(name);
    let mut diagnostic =
        Diagnostic::new_error(format!("column '{name}' is ambiguous"), span);
    // A schema has no spans, so the candidates are named rather than shown
    // where they are written.
    add_possible_columns_to_diag(&mut diagnostic, &field, columns);
    crate::schema_datafusion_err!(SchemaError::AmbiguousReference {
        field: Box::new(field),
    })
    .with_diagnostic(diagnostic)
}

impl From<&str> for Column {
    fn from(c: &str) -> Self {
        Self::from_qualified_name(c)
    }
}

/// Create a column, cloning the string
impl From<&String> for Column {
    fn from(c: &String) -> Self {
        Self::from_qualified_name(c)
    }
}

/// Create a column, reusing the existing string
impl From<String> for Column {
    fn from(c: String) -> Self {
        Self::from_qualified_name(c)
    }
}

/// Create a column, use qualifier and field name
impl From<(Option<&TableReference>, &Field)> for Column {
    fn from((relation, field): (Option<&TableReference>, &Field)) -> Self {
        Self::new(relation.cloned(), field.name())
    }
}

/// Create a column, use qualifier and field name
impl From<(Option<&TableReference>, &FieldRef)> for Column {
    fn from((relation, field): (Option<&TableReference>, &FieldRef)) -> Self {
        Self::new(relation.cloned(), field.name())
    }
}

impl std::str::FromStr for Column {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(s.into())
    }
}

/// The column as a query names it ([`Column::written_relation`]).
impl fmt::Display for Column {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.written_relation() {
            Some(relation) => write!(f, "{relation}.{}", self.name),
            None => write!(f, "{}", self.name),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, SchemaBuilder};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn create_qualified_schema(qualifier: &str, names: Vec<&str>) -> Result<DFSchema> {
        let mut schema_builder = SchemaBuilder::new();
        schema_builder.extend(
            names
                .iter()
                .map(|f| Field::new(*f, DataType::Boolean, true)),
        );
        let schema = Arc::new(schema_builder.finish());
        DFSchema::try_from_qualified_schema(qualifier, &schema)
    }

    #[test]
    fn test_normalize_with_schemas_and_ambiguity_check() -> Result<()> {
        let schema1 = create_qualified_schema("t1", vec!["a", "b"])?;
        let schema2 = create_qualified_schema("t2", vec!["c", "d"])?;
        let schema3 = create_qualified_schema("t3", vec!["a", "b", "c", "d", "e"])?;

        // already normalized
        let col = Column::new(Some("t1"), "a");
        let col = col.normalize_with_schemas_and_ambiguity_check(&[], &[])?;
        assert_eq!(col, Column::new(Some("t1"), "a"));

        // should find in first level (schema1)
        let col = Column::from_name("a");
        let col = col.normalize_with_schemas_and_ambiguity_check(
            &[&[&schema1, &schema2], &[&schema3]],
            &[],
        )?;
        assert_eq!(col, Column::new(Some("t1"), "a"));

        // should find in second level (schema3)
        let col = Column::from_name("e");
        let col = col.normalize_with_schemas_and_ambiguity_check(
            &[&[&schema1, &schema2], &[&schema3]],
            &[],
        )?;
        assert_eq!(col, Column::new(Some("t3"), "e"));

        // using column in first level (pick schema1)
        let mut using_cols = HashSet::new();
        using_cols.insert(Column::new(Some("t1"), "a"));
        using_cols.insert(Column::new(Some("t3"), "a"));
        let col = Column::from_name("a");
        let col = col.normalize_with_schemas_and_ambiguity_check(
            &[&[&schema1, &schema3], &[&schema2]],
            &[UsingColumns::new(using_cols)],
        )?;
        assert_eq!(col, Column::new(Some("t1"), "a"));

        // not found in any level
        let col = Column::from_name("z");
        let err = col
            .normalize_with_schemas_and_ambiguity_check(
                &[&[&schema1, &schema2], &[&schema3]],
                &[],
            )
            .expect_err("should've failed to find field");
        let expected = "Schema error: No field named z. \
            Valid fields are t1.a, t1.b, t2.c, t2.d, t3.a, t3.b, t3.c, t3.d, t3.e.";
        assert_eq!(err.strip_backtrace(), expected);

        // ambiguous column reference
        let col = Column::from_name("a");
        let err = col
            .normalize_with_schemas_and_ambiguity_check(
                &[&[&schema1, &schema3], &[&schema2]],
                &[],
            )
            .expect_err("should've found ambiguous field");
        let expected = "Schema error: Ambiguous reference to unqualified field a";
        assert_eq!(err.strip_backtrace(), expected);

        Ok(())
    }

    /// The rows of `copies` joined USING (k), and what the join says of `k`.
    fn joined_using_k(
        number: usize,
        copies: [&str; 2],
    ) -> Result<(DFSchema, UsingColumns)> {
        let merged = Column::new(Some(TableReference::join(0, number)), "k");
        let copies = copies.map(|table| Column::new(Some(table), "k"));
        let fields = std::iter::once(&merged)
            .chain(&copies)
            .map(|column| {
                let field = Field::new("k", DataType::Boolean, true);
                (column.relation.clone(), Arc::new(field))
            })
            .collect();
        let schema = DFSchema::new_with_metadata(fields, HashMap::new())?;
        let copies = HashSet::from(copies);
        let using = UsingColumns::with_merged(copies.clone(), merged, copies);
        Ok((schema, using))
    }

    #[test]
    fn a_merged_column_is_what_its_name_means() -> Result<()> {
        let k = || Column::from_name("k");
        let (left, left_using) = joined_using_k(0, ["a", "b"])?;
        let (right, right_using) = joined_using_k(1, ["c", "d"])?;
        let merged = left_using.merged.clone().expect("a merged column");

        assert_eq!(
            k().normalize_with_schemas_and_ambiguity_check(
                &[&[&left]],
                std::slice::from_ref(&left_using)
            )?,
            merged
        );

        // A schema holds the columns two joins merged under one name, and the
        // name means neither of them, nor one beside another relation's.
        let both = left.join(&right)?;
        let other = left.join(&create_qualified_schema("c", vec!["k"])?)?;
        for schema in [&both, &other] {
            let err = k()
                .normalize_with_schemas_and_ambiguity_check(
                    &[&[schema]],
                    &[left_using.clone(), right_using.clone()],
                )
                .expect_err("several columns are named k");
            assert_eq!(
                err.strip_backtrace(),
                "Schema error: Ambiguous reference to unqualified field k"
            );
        }

        // Rows that kept a copy alone hide nothing.
        let copy = create_qualified_schema("a", vec!["k"])?;
        assert_eq!(left_using.hidden_in(&copy).count(), 0);
        assert_eq!(left_using.hidden_in(&both).count(), 2);
        Ok(())
    }

    #[test]
    fn the_join_of_a_merged_column_is_not_shown() {
        let merged = Column::new(Some(TableReference::join(0, 0)), "K");
        assert_eq!(merged.to_string(), "K");
        assert_eq!(merged.quoted_flat_name(), "\"K\"");
        assert_eq!(merged.written_relation(), None);
        // Two of them stay two columns.
        let other = Column::new(Some(TableReference::join(0, 1)), "K");
        assert_ne!(merged.flat_name(), other.flat_name());
    }
}
