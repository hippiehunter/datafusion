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

use arrow::datatypes::{DataType, FieldRef, Fields};
use datafusion_common::datatype::DataTypeExt;
use datafusion_common::refusal_datafusion_err;
use datafusion_common::error::column_not_found;
use datafusion_common::{
    Column, DFSchema, DataFusionError, DataFusionSqlStateError, Diagnostic,
    MissingFromEntryReference, Result, ScalarValue, SchemaError, Span, TableReference,
    assert_or_internal_err, exec_datafusion_err, internal_err, not_impl_err,
    plan_datafusion_err, plan_err,
};
use datafusion_expr::{
    Case, Expr,
    expr::{Placeholder, ScalarFunction},
};
use sqlparser::ast::{
    AstBox as SQLBox, CaseWhen, Expr as SQLExpr, Ident, ObjectName, Spanned,
    WildcardAdditionalOptions,
};
use std::sync::Arc;

use crate::planner::{
    NameScope, PlVariable, PlVariablePrecedence, PlannerContext, PlannerResult,
    RangeVariables, RawCaseExpr, SqlToRel, WholeRowSource,
};
use crate::relation::model::column_not_allowed;
use crate::row_presence::row_presence_field;
use crate::rule_action::{RULE_NEW_RELATION, RULE_OLD_RELATION};
use datafusion_expr::UNNAMED_TABLE;

/// A relation's qualifier in a schema and the qualified columns its
/// whole-row value holds.
type WholeRowMembers<'a> = (
    &'a TableReference,
    Vec<(Option<&'a TableReference>, &'a FieldRef)>,
);

impl SqlToRel<'_> {
    pub(super) fn sql_identifier_to_expr(
        &self,
        id: &Ident,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let id_span = id.span;
        if id.value.starts_with('@') {
            // Scalar variable names retain the spelling supplied to the provider.
            let var_names = vec![id.value.clone()];
            let field = self
                .context_provider
                .get_variable_field(&var_names)
                .or_else(|| {
                    self.context_provider
                        .get_variable_type(&var_names)
                        .map(|ty| ty.into_nullable_field_ref())
                })
                .ok_or_else(|| {
                    plan_datafusion_err!("variable {var_names:?} has no type information")
                })?;
            Ok(Expr::ScalarVariable(field, var_names))
        } else {
            // A statement of a PL unit names the unit's variables too. The
            // unit's precedence says whether a variable is looked for before
            // the query levels in scope, only where none of them answers, or
            // as a conflict with any of them.
            let variable = self
                .context_provider
                .pl_variable(std::slice::from_ref(id))?;
            if let Some(variable) = variable
                .as_ref()
                .filter(|variable| variable.precedence == PlVariablePrecedence::Variable)
            {
                return Ok(variable.value.clone());
            }
            let (resolved, name) = self.identifier_in_scope(id, schema, planner_context)?;
            // A name several columns of one level answer to is still a
            // column: the reference is refused as ambiguous where it is
            // bound, never read as a variable.
            let resolved = match resolved {
                Some(resolved) => Some(resolved),
                None if variable.is_some()
                    && column_named_in_scope(&name, schema, planner_context) =>
                {
                    Some(Expr::Column(Column::new_unqualified(name.clone())))
                }
                None => None,
            };
            match (resolved, variable) {
                (Some(_), Some(variable))
                    if variable.precedence == PlVariablePrecedence::Ambiguous =>
                {
                    Err(ambiguous_pl_variable_error(
                        &self.ident_normalizer.normalize(id.clone()),
                        crate::utils::convert_parser_span(id_span),
                    ))
                }
                (Some(resolved), _) => Ok(resolved),
                (None, Some(variable)) => Ok(variable.value),
                (None, None) => {
                    if let Some(function) =
                        self.context_provider.bare_name_value_function(id)
                    {
                        return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                            function,
                            Vec::new(),
                        )));
                    }
                    // A name no column, relation or variable in scope answers
                    // to keeps where it is written whether or not spans are
                    // collected: when nothing resolves it later (a USING
                    // column, an output alias), binding refuses it there
                    // (PostgreSQL's `errorMissingColumn`). A name that
                    // resolves records no place unless spans are collected,
                    // so only a name unresolved in its own scope pays for its
                    // span.
                    let mut column = Column::new_unqualified(name);
                    if let Some(span) = crate::utils::convert_parser_span(id_span) {
                        column.spans_mut().add_span(span);
                    }
                    if planner_context.has_closed_expression_scope() {
                        return Err(column_not_found(&column, schema));
                    }
                    Ok(Expr::Column(column))
                }
            }
        }
    }

    /// The column, outer reference or whole-row value the bare name `id`
    /// denotes in the query levels in scope, from the innermost outward, and
    /// the name a reference nothing answers to keeps.
    fn identifier_in_scope(
        &self,
        id: &Ident,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<(Option<Expr>, String)> {
        let id_span = id.span;
        let own = planner_context.range_variables();
        // Don't use `col()` here because it will try to
        // interpret names with '.' as if they were
        // compound identifiers, but this is not a compound
        // identifier. (e.g. it is "foo.bar" not foo.bar)
        let mut normalize_ident = self.ident_normalizer.normalize(id.clone());

        // Check for qualified field with unqualified name
        if let Ok((qualifier, _)) =
            schema.qualified_field_with_unqualified_name(normalize_ident.as_str())
        {
            refuse_ambiguous_column(qualifier, &normalize_ident, own)?;
            let mut column = Column::new(
                qualifier.filter(|q| q.table() != UNNAMED_TABLE).cloned(),
                normalize_ident.clone(),
            );
            if self.options.collect_spans
                && let Some(span) = crate::utils::convert_parser_span(id_span)
            {
                column.spans_mut().add_span(span);
            }
            return Ok((Some(Expr::Column(column)), normalize_ident));
        }

        if let Some(provider_name) = self
            .context_provider
            .resolve_unquoted_column_name(id, schema)
        {
            normalize_ident = provider_name;
            if let Ok((qualifier, _)) =
                schema.qualified_field_with_unqualified_name(normalize_ident.as_str())
            {
                refuse_ambiguous_column(qualifier, &normalize_ident, own)?;
                let mut column = Column::new(
                    qualifier.filter(|q| q.table() != UNNAMED_TABLE).cloned(),
                    normalize_ident.clone(),
                );
                if self.options.collect_spans
                    && let Some(span) = crate::utils::convert_parser_span(id_span)
                {
                    column.spans_mut().add_span(span);
                }
                return Ok((Some(Expr::Column(column)), normalize_ident));
            }
        }

        // Several columns of the query answer to the name: it is one of them,
        // and no column of a query around it. The reference is settled or
        // refused as ambiguous where it is bound.
        if schema.has_column_with_unqualified_name(&normalize_ident) {
            return Ok((None, normalize_ident));
        }

        // Check the outer query schema stack (supports multi-level correlation)
        // Search from innermost to outermost ancestor
        for scope in planner_context.enclosing_name_scopes() {
            let found = scope
                .schema
                .qualified_field_with_unqualified_name(normalize_ident.as_str());
            // The innermost query that has a column of the name decides, also
            // where it has several.
            if found.is_err() && has_bare_column(scope.schema, &normalize_ident) {
                let error = ambiguous_column_error(&normalize_ident);
                let message = error.message().into_owned();
                return Err(error.with_diagnostic(Diagnostic::new_error(
                    message,
                    crate::utils::convert_parser_span(id_span),
                )));
            }
            if let Ok((qualifier, field)) = found {
                refuse_ambiguous_column(
                    qualifier,
                    &normalize_ident,
                    scope.range_variables,
                )?;
                // Found an exact match on a qualified name in an outer plan schema, so this is an outer reference column
                return Ok((
                    Some(planner_context.column_of_scope(&scope, qualifier, field)),
                    normalize_ident,
                ));
            }
        }

        // Postgres whole-row reference: a bare identifier that names a
        // relation in scope (rather than a column) resolves to a record of
        // that relation's columns, e.g. `row_to_json(t)` over a subquery
        // aliased `t`. A relation of an enclosing query is in scope the
        // same way, from the innermost outwards.
        let relation = TableReference::bare(normalize_ident.clone());
        let record = self.relation_whole_row(&relation, schema, planner_context)?;
        Ok((record, normalize_ident))
    }

    /// The whole-row value `relation.*` denotes where a value is written (a
    /// function argument, an operand): the record of the relation in scope
    /// of that name ([`Self::relation_whole_row`]), or a record variable of
    /// the statement's PL unit of that name, which ranks against the
    /// relation by the unit's precedence, as a qualified name does
    /// (FACTS F-15 records P3, P4). `None` when neither answers.
    pub(super) fn try_plan_whole_row_reference(
        &self,
        relation: &TableReference,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Expr>> {
        let record = self.pl_record(relation)?;
        if let Some((variable, _)) = &record
            && variable.precedence == PlVariablePrecedence::Variable
        {
            return Ok(Some(variable.value.clone()));
        }
        let whole_row = self.relation_whole_row(relation, schema, planner_context)?;
        match (whole_row, record) {
            (Some(_), Some((variable, _)))
                if variable.precedence == PlVariablePrecedence::Ambiguous =>
            {
                Err(ambiguous_pl_variable_error(
                    &format!("{}.*", relation.table()),
                    None,
                ))
            }
            (Some(whole_row), _) => Ok(Some(whole_row)),
            (None, record) => Ok(record.map(|(variable, _)| variable.value)),
        }
    }

    /// The record variable of the statement's PL unit that the bare name
    /// `relation` names: the variable, whose value is the bind of the
    /// record's composite type, and the record's fields. `None` for a
    /// qualified name and for a name no record variable answers to.
    fn pl_record(&self, relation: &TableReference) -> Result<Option<(PlVariable, Fields)>> {
        let TableReference::Bare { table } = relation else {
            return Ok(None);
        };
        // The name is already normalized: it is passed on as written.
        let name = Ident::with_quote('"', table.as_ref());
        let Some(variable) = self
            .context_provider
            .pl_variable(std::slice::from_ref(&name))?
        else {
            return Ok(None);
        };
        let members = match &variable.value {
            Expr::Placeholder(Placeholder {
                field: Some(field), ..
            }) => match field.data_type() {
                DataType::Struct(members) => members.clone(),
                _ => return Ok(None),
            },
            _ => return Ok(None),
        };
        Ok(Some((variable, members)))
    }

    /// The fields of the record variable `relation` names, each with its
    /// name and the value a statement reads it as, in the record's order:
    /// what `rec.*` expands to where it expands in place (a select list, a
    /// VALUES row, a ROW constructor). Each field is the variable `rec.f`
    /// names, so a field the unit declares is its own bind. `None` when no
    /// record variable has the name.
    pub(crate) fn pl_record_columns(
        &self,
        relation: &TableReference,
    ) -> Result<Option<Vec<(String, Expr)>>> {
        let Some((_, members)) = self.pl_record(relation)? else {
            return Ok(None);
        };
        let record = Ident::with_quote('"', relation.table());
        members
            .iter()
            .map(|member| {
                let path = [record.clone(), Ident::with_quote('"', member.name())];
                let field = self.context_provider.pl_variable(&path)?.ok_or_else(|| {
                    refusal_datafusion_err!("42703",
                        "record variable \"{}\" does not read its field \"{}\"",
                        relation.table(),
                        member.name()
                    )
                })?;
                Ok((member.name().clone(), field.value))
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    /// The columns the select-list wildcard `name.*` (written with
    /// `options`, or as `(name.*)` with none) expands to when a record
    /// variable of the statement's PL unit answers to `name`: each field of
    /// the record under its name, in the record's order, as `(name).*`
    /// expands, as PostgreSQL expands `SELECT r.* INTO s` and
    /// `INSERT INTO t SELECT r.*` (FACTS F-15 records P3). A FROM item of
    /// this query level (`schema`) of the name ranks against the record by
    /// the unit's precedence. `None` when no record has the name, when that
    /// FROM item outranks it, and for a wildcard with options, which select
    /// among a relation's columns.
    pub(crate) fn pl_record_wildcard_columns(
        &self,
        name: &ObjectName,
        options: Option<&WildcardAdditionalOptions>,
        schema: &DFSchema,
    ) -> Result<Option<Vec<Expr>>> {
        if options.is_some_and(selects_among_columns) {
            return Ok(None);
        }
        let relation = self.object_name_to_table_reference(name.clone())?;
        let Some((variable, _)) = self.pl_record(&relation)? else {
            return Ok(None);
        };
        if !schema.fields_indices_with_qualified(&relation).is_empty() {
            match variable.precedence {
                PlVariablePrecedence::Column => return Ok(None),
                PlVariablePrecedence::Ambiguous => {
                    return Err(ambiguous_pl_variable_error(
                        &format!("{}.*", relation.table()),
                        None,
                    ));
                }
                PlVariablePrecedence::Variable => {}
            }
        }
        Ok(self.pl_record_columns(&relation)?.map(|columns| {
            columns
                .into_iter()
                .map(|(field, value)| value.alias(field))
                .collect()
        }))
    }

    /// The columns the select-list wildcard `name.*` (written with `options`,
    /// or as `(name.*)` with none) expands to when the FROM item it names is
    /// one of a query around this one, whose own columns are `schema`: an
    /// outer reference to each of the item's columns, under its name. `None`
    /// when an item of this query answers to `name` or none in scope does,
    /// and for a wildcard with options.
    pub(crate) fn outer_wildcard_columns(
        &self,
        name: &ObjectName,
        options: Option<&WildcardAdditionalOptions>,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Vec<Expr>>> {
        if options.is_some_and(selects_among_columns) {
            return Ok(None);
        }
        let relation = self.object_name_to_table_reference(name.clone())?;
        if relation
            .catalog()
            .is_some_and(|catalog| !self.context_provider.names_current_catalog(catalog))
        {
            return Ok(None);
        }
        for scope in planner_context.name_scopes(schema) {
            if scope.level.is_none() {
                if self.scope_answers(&relation, &scope)? {
                    return Ok(None);
                }
                continue;
            }
            if let Some((_, members)) = self.whole_row_members(&relation, &scope)? {
                return Ok(Some(
                    members
                        .into_iter()
                        .map(|(qualifier, field)| {
                            planner_context
                                .column_of_scope(&scope, qualifier, field)
                                .alias(field.name())
                        })
                        .collect(),
                ));
            }
        }
        Ok(None)
    }

    /// The record variable a two-part name's qualifier names when the record
    /// has no field of the second part's name: the record's name, the
    /// field's, and how the unit reads the name. `None` for any other name.
    fn pl_record_without_field(
        &self,
        ids: &[Ident],
    ) -> Result<Option<(String, String, PlVariablePrecedence)>> {
        let [record, field] = ids else {
            return Ok(None);
        };
        let Some(variable) = self
            .context_provider
            .pl_variable(std::slice::from_ref(record))?
        else {
            return Ok(None);
        };
        let Expr::Placeholder(Placeholder {
            field: Some(declared),
            ..
        }) = &variable.value
        else {
            return Ok(None);
        };
        let DataType::Struct(members) = declared.data_type() else {
            return Ok(None);
        };
        let field = self.ident_normalizer.normalize(field.clone());
        if members.iter().any(|member| *member.name() == field) {
            return Ok(None);
        }
        Ok(Some((
            self.ident_normalizer.normalize(record.clone()),
            field,
            variable.precedence,
        )))
    }

    /// Expand a bare relation name used in value position into a record of all
    /// that relation's columns: `named_struct('c1', rel.c1, 'c2', rel.c2, ...)`.
    /// The field names become the record's attribute names (json keys for
    /// `row_to_json`). The relation is looked up in `schema`, then in the
    /// enclosing queries' FROM clauses, innermost first, as PostgreSQL looks a
    /// relation name up once no column of any level has the name; a relation
    /// of an enclosing query gives a record of outer references. Returns `None`
    /// when the name matches no relation in scope or when the context provides
    /// no `named_struct` implementation, so the caller falls back to plain
    /// column resolution.
    ///
    /// A function relation that returns a scalar is read whole as that
    /// scalar, the value of its one column, as PostgreSQL reads `x` over
    /// `f() AS x`.
    fn relation_whole_row(
        &self,
        relation: &TableReference,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Expr>> {
        let Some((scope, (qualifier, members))) =
            self.relation_in_scope(relation, schema, planner_context)?
        else {
            return Ok(None);
        };
        let column = |field_qualifier: Option<&TableReference>, field: &FieldRef| {
            planner_context.column_of_scope(&scope, field_qualifier, field)
        };
        if let [(field_qualifier, field)] = members.as_slice()
            && planner_context.is_scalar_function_relation(
                qualifier,
                field.name(),
                scope.level.is_some(),
            )
        {
            return Ok(Some(column(*field_qualifier, field)));
        }
        let Some(named_struct) = self.context_provider.get_function_meta("named_struct")
        else {
            return Ok(None);
        };
        let args = members
            .into_iter()
            .flat_map(|(field_qualifier, field)| {
                [
                    Expr::Literal(ScalarValue::Utf8(Some(field.name().clone())), None),
                    column(field_qualifier, field),
                ]
            })
            .collect();
        // The constructor is marked as this relation's whole row, so the
        // record reads back as `relation.*` rather than as a ROW(...) of its
        // columns, whatever the SQL around it constructs.
        let named_struct = Arc::new(named_struct.as_whole_row_reference(qualifier.clone()));
        let record = Expr::ScalarFunction(ScalarFunction::new_udf(named_struct, args));
        // An outer join leaves the relation's row-presence column NULL on
        // exactly the rows it null-extends, where the whole-row value is
        // NULL rather than a record of NULL fields.
        let record = match row_presence_field(scope.schema, qualifier) {
            Some((field_qualifier, field)) if field.is_nullable() => {
                Expr::Case(Case::new(
                    None,
                    vec![(
                        Box::new(column(field_qualifier, field).is_not_null()),
                        Box::new(record),
                    )],
                    None,
                ))
            }
            _ => record,
        };
        self.context_provider
            .plan_whole_row_reference(
                qualifier,
                scope.range_variables.whole_row_source(qualifier),
                record,
                scope.schema,
            )
            .map(Some)
    }

    /// The columns `relation.*` contributes where it expands in place, as in
    /// a VALUES row or a ROW constructor: each column of the FROM item
    /// `relation` names in this query's `schema` or, failing one, in an
    /// enclosing query's, innermost first, whose columns are outer
    /// references; or each field of the record variable of the statement's
    /// PL unit of that name ([`Self::pl_record_columns`]), which ranks
    /// against the FROM item by the unit's precedence (FACTS F-15 records
    /// P3). `None` when neither answers.
    pub(crate) fn relation_columns(
        &self,
        relation: &TableReference,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Vec<Expr>>> {
        let record = self.pl_record(relation)?;
        let record_columns = |columns: Option<Vec<(String, Expr)>>| -> Option<Vec<Expr>> {
            columns.map(|columns| columns.into_iter().map(|(_, column)| column).collect())
        };
        if record
            .as_ref()
            .is_some_and(|(variable, _)| variable.precedence == PlVariablePrecedence::Variable)
        {
            return self.pl_record_columns(relation).map(record_columns);
        }
        let Some((scope, (_, members))) =
            self.relation_in_scope(relation, schema, planner_context)?
        else {
            return self.pl_record_columns(relation).map(record_columns);
        };
        if record
            .as_ref()
            .is_some_and(|(variable, _)| variable.precedence == PlVariablePrecedence::Ambiguous)
        {
            return Err(ambiguous_pl_variable_error(
                &format!("{}.*", relation.table()),
                None,
            ));
        }
        Ok(Some(
            members
                .into_iter()
                .map(|(field_qualifier, field)| {
                    planner_context.column_of_scope(&scope, field_qualifier, field)
                })
                .collect(),
        ))
    }

    /// [`Self::relation_columns`] of the relation `relation.*` names in a row
    /// constructor.
    pub(super) fn columns_of_relation(
        &self,
        relation: &ObjectName,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Vec<Expr>>> {
        let relation = self.object_name_to_table_reference(relation.clone())?;
        self.relation_columns(&relation, schema, planner_context)
    }

    /// The FROM item `relation` names, looked up in `schema`, then in the
    /// enclosing queries' FROM clauses, innermost first: the query that has
    /// it, and the columns its whole-row value holds. `None` when no FROM
    /// item in scope has the name.
    fn relation_in_scope<'a>(
        &self,
        relation: &TableReference,
        schema: &'a DFSchema,
        planner_context: &'a PlannerContext,
    ) -> Result<Option<(NameScope<'a>, WholeRowMembers<'a>)>> {
        for scope in planner_context.name_scopes(schema) {
            if let Some(members) = self.whole_row_members(relation, &scope)? {
                return Ok(Some((scope, members)));
            }
        }
        Ok(None)
    }

    /// The relation of `scope` that `relation` names, with the columns its
    /// whole-row value holds, or `None` when the name matches no relation.
    fn whole_row_members<'a>(
        &self,
        relation: &TableReference,
        scope: &NameScope<'a>,
    ) -> Result<Option<WholeRowMembers<'a>>> {
        let mut named: Option<&'a TableReference> = None;
        for (qualifier, _) in scope.schema.iter() {
            let Some(qualifier) = qualifier.filter(|found| named != Some(*found)) else {
                continue;
            };
            if !self.names_range_variable(relation, qualifier, scope.range_variables)? {
                continue;
            }
            if named.is_some() {
                return Err(datafusion_common::sqlstate_datafusion_err(
                    "42P09",
                    format!("table reference \"{relation}\" is ambiguous"),
                ));
            }
            named = Some(qualifier);
        }
        let Some(qualifier) = named else {
            return Ok(None);
        };
        let members = scope
            .schema
            .iter()
            .filter(|(field_qualifier, field)| {
                *field_qualifier == Some(qualifier)
                    && !field
                        .metadata()
                        .get(datafusion_expr::utils::SYSTEM_COLUMN_METADATA_KEY)
                        .is_some_and(|value| value == "true")
            })
            .collect();
        Ok(Some((qualifier, members)))
    }

    /// Whether a reference qualified by `relation` names the FROM item whose
    /// range variable is `range_variable`, of which `range_variables` holds
    /// what is recorded: by its name, and, when the reference names a schema,
    /// as the relation's own name in that schema. The target of a write and a
    /// view go by the bare name the statement gave them, and the provider
    /// tells the schema it found them in.
    pub(crate) fn names_range_variable(
        &self,
        relation: &TableReference,
        range_variable: &TableReference,
        range_variables: &RangeVariables,
    ) -> Result<bool> {
        if relation.table() != range_variable.table() {
            return Ok(false);
        }
        let Some(schema) = relation.schema() else {
            return Ok(true);
        };
        let of_another_catalog = relation
            .catalog()
            .zip(range_variable.catalog())
            .is_some_and(|(written, found)| written != found);
        if of_another_catalog
            || !range_variables.names_relation_by_its_name(range_variable)
        {
            return Ok(false);
        }
        if let Some(found) = range_variable.schema() {
            return Ok(found == schema);
        }
        let found = match range_variables.whole_row_source(range_variable) {
            Some(WholeRowSource::Relation(named)) if named.schema().is_none() => {
                self.context_provider.relation_schema(named)?
            }
            Some(WholeRowSource::Relation(named) | WholeRowSource::RowOf(named)) => {
                named.schema().map(str::to_owned)
            }
            _ => None,
        };
        Ok(found.is_none_or(|found| found == schema))
    }

    /// Whether a FROM item of `scope` answers to the qualifier `relation`
    /// ([`Self::names_range_variable`]).
    fn scope_answers(
        &self,
        relation: &TableReference,
        scope: &NameScope<'_>,
    ) -> Result<bool> {
        for range_variable in range_variables(scope.schema) {
            if self.names_range_variable(
                relation,
                &range_variable,
                scope.range_variables,
            )? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// PostgreSQL's `errorMissingRTE` for a reference qualified by
    /// `relation` that no FROM item visible here answers to, when the query
    /// has an entry it means: a FROM item of that name it cannot reach (an
    /// earlier item of a comma list, seen from a later JOIN's ON clause; an
    /// alias where the reference names a schema), or the relation the
    /// reference names under an alias that hides its name. `Ok` when a visible
    /// FROM item answers to `relation`, whose column is then the one missing,
    /// and when the query has no such entry at all. `column` is the column
    /// the reference qualifies, `None` for `relation.*`; the error carries the
    /// reference ([`MissingFromEntryReference`]) and is reported at
    /// `reference_span`, the first identifier the reference is written with.
    pub(crate) fn check_from_entry_reference(
        &self,
        relation: &TableReference,
        column: Option<&str>,
        reference_span: Option<Span>,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<()> {
        for scope in planner_context.name_scopes(schema) {
            if self.scope_answers(relation, &scope)? {
                return Ok(());
            }
        }
        // The relation the reference names, when the catalog resolves it.
        let resolved = self
            .context_provider
            .resolve_table_reference(relation.clone())?;
        // The target of a write is recorded as it is written, without its
        // schema where the statement leaves that out.
        let names_source = |range_variable: &TableReference, scope: &NameScope<'_>| {
            resolved.schema().is_some()
                && scope
                    .range_variables
                    .whole_row_source(range_variable)
                    .is_some_and(|source| {
                        matches!(source, WholeRowSource::Relation(source)
                            if source.resolved_eq(&resolved)
                                && resolved.resolved_eq(source))
                    })
        };
        let siblings = planner_context.outer_from_schema();
        let siblings = siblings.as_deref().map(|schema| NameScope {
            schema,
            range_variables: planner_context.range_variables(),
            level: None,
        });
        let scopes = planner_context
            .name_scopes(schema)
            .map(|scope| (scope, true))
            .chain(siblings.map(|scope| (scope, false)));
        for (scope, reachable) in scopes {
            for range_variable in range_variables(scope.schema) {
                if range_variable.table() != relation.table()
                    && !names_source(&range_variable, &scope)
                {
                    continue;
                }
                let refused = |detail: Option<String>, hint: Option<String>| {
                    missing_from_entry_error(
                        relation,
                        column,
                        format!(
                            "invalid reference to FROM-clause entry for table \"{}\"",
                            relation.table()
                        ),
                        detail,
                        hint,
                        reference_span,
                    )
                };
                if reachable
                    && scope.range_variables.is_relation_alias(&range_variable)
                    && range_variable.table() != relation.table()
                {
                    return Err(refused(
                        None,
                        Some(format!(
                            "Perhaps you meant to reference the table alias \"{}\".",
                            range_variable.table()
                        )),
                    ));
                }
                return Err(refused(
                    Some(format!(
                        "There is an entry for table \"{}\", but it cannot be referenced from this part of the query.",
                        range_variable.table()
                    )),
                    None,
                ));
            }
        }
        Ok(())
    }

    /// The FROM-entry rule for the select-list wildcard `qualifier.*`, whose
    /// columns are those of a FROM item of this query level (`schema`): the
    /// errors of [`Self::check_from_entry_reference`], and PostgreSQL's
    /// `errorMissingRTE` "missing FROM-clause entry" when no FROM item of this
    /// level answers to `qualifier` (`SELECT x.* FROM t`). Both carry the
    /// reference with no column ([`MissingFromEntryReference`]), which is how
    /// a client names the condition: Oracle reports a wildcard whose qualifier
    /// names a schema as "table name not in FROM list" (ORA-00964) and one
    /// whose qualifier is a bare name as that name being an invalid
    /// identifier (ORA-00904). Both are reported at `reference_span`
    /// ([`Self::reference_start_span`]). A `qualifier` in another database is
    /// refused before any FROM item is looked for (0A000).
    pub(crate) fn check_wildcard_qualifier(
        &self,
        qualifier: &TableReference,
        reference_span: Option<Span>,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<()> {
        if let TableReference::Full {
            catalog,
            schema: named_schema,
            table,
        } = qualifier
            && !self.context_provider.names_current_catalog(catalog)
        {
            let written = [catalog.as_ref(), named_schema.as_ref(), table.as_ref(), "*"]
                .map(str::to_string);
            return Err(cross_database_reference_error(&written, reference_span));
        }
        self.check_from_entry_reference(
            qualifier,
            None,
            reference_span,
            schema,
            planner_context,
        )?;
        if !schema.fields_indices_with_qualified(qualifier).is_empty() {
            return Ok(());
        }
        Err(Self::missing_wildcard_entry_error(qualifier, reference_span))
    }

    /// PostgreSQL's `errorMissingRTE` "missing FROM-clause entry" for the
    /// wildcard `qualifier.*` when no FROM item in scope answers to
    /// `qualifier`, reported at `reference_span`.
    pub(crate) fn missing_wildcard_entry_error(
        qualifier: &TableReference,
        reference_span: Option<Span>,
    ) -> DataFusionError {
        missing_from_entry_refusal(qualifier, None, reference_span)
    }

    /// Where the reference written as `name` starts: the span of its first
    /// part, at which PostgreSQL reports a refusal of the reference (a
    /// wildcard's qualifier, an INSERT or UPDATE target column). `None` when
    /// the parser recorded no place.
    pub(crate) fn reference_start_span(name: &ObjectName) -> Option<Span> {
        name.0
            .first()
            .and_then(|part| crate::utils::convert_parser_span(part.span()))
    }

    pub(crate) fn sql_compound_identifier_to_expr(
        &self,
        ids: &[Ident],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        assert_or_internal_err!(ids.len() >= 2, "Not a compound identifier: {ids:?}");

        let ids_span = Span::union_iter(
            ids.iter()
                .filter_map(|id| crate::utils::convert_parser_span(id.span)),
        );
        // A refused reference is reported where its first identifier is
        // written, as PostgreSQL reports `errorMissingRTE`.
        let reference_span = crate::utils::convert_parser_span(ids[0].span);

        if ids[0].value.starts_with('@') {
            let var_names: Vec<_> = ids
                .iter()
                .cloned()
                .map(|id| self.ident_normalizer.normalize(id))
                .collect();
            let field = self
                .context_provider
                .get_variable_field(&var_names)
                .or_else(|| {
                    self.context_provider
                        .get_variable_type(&var_names)
                        .map(|ty| ty.into_nullable_field_ref())
                })
                .ok_or_else(|| {
                    exec_datafusion_err!("variable {var_names:?} has no type information")
                })?;
            Ok(Expr::ScalarVariable(field, var_names))
        } else {
            // A qualified name in a statement of a PL unit can name a
            // variable of a labeled block, a parameter qualified by the
            // routine's name or a field of a record variable, read against
            // the columns in scope by the unit's precedence.
            let variable = self.context_provider.pl_variable(ids)?;
            if let Some(variable) = variable
                .as_ref()
                .filter(|variable| variable.precedence == PlVariablePrecedence::Variable)
            {
                return Ok(variable.value.clone());
            }
            // PL/pgSQL reads `rec.f` as the record's field before it looks
            // for a column unless the unit reads columns first, and refuses a
            // field the record does not have even where a column of a FROM
            // item named like the record answers (FACTS F-15 records P2b,
            // P6, P6b). A unit that reads columns first falls back to the
            // record and refuses the name as no column (records R13, R13b).
            if variable.is_none()
                && let Some((record, field, precedence)) = self.pl_record_without_field(ids)?
                && precedence != PlVariablePrecedence::Column
            {
                return Err(missing_record_field_error(&record, &field, ids_span));
            }
            let written = ids;
            let (resolved, ids) =
                self.compound_identifier_in_scope(ids, ids_span, schema, planner_context)?;
            match (resolved, variable) {
                (Some(_), Some(variable))
                    if variable.precedence == PlVariablePrecedence::Ambiguous =>
                {
                    Err(ambiguous_pl_variable_error(&ids.join("."), ids_span))
                }
                (Some(resolved), _) => Ok(resolved),
                (None, Some(variable)) => Ok(variable.value),
                (None, None) => {
                    // A name no column or variable answers to can be a
                    // sequence pseudo-column, whatever FROM item its
                    // qualifier also names.
                    if let Some(pseudo_column) =
                        self.context_provider.sequence_pseudo_column(written)?
                    {
                        return Ok(pseudo_column);
                    }
                    // Nor that, it can call a function that takes no
                    // argument, written without parentheses (Oracle's
                    // `dbms_random.value`), named as a call's name is.
                    let function_name = written
                        .iter()
                        .map(|id| self.ident_normalizer.normalize(id.clone()))
                        .collect::<Vec<_>>()
                        .join(".");
                    if let Some(function) = self
                        .context_provider
                        .qualified_name_value_function(&function_name)
                    {
                        return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                            function,
                            Vec::new(),
                        )));
                    }
                    // No match found in any outer schema, return as a regular column
                    let (relation, column_name) = form_identifier(&ids)?;
                    if let Some(relation) = &relation {
                        // The select list and ORDER BY of a MODEL query block
                        // read the model's columns, which no FROM item of the
                        // block qualifies (ORA-00984).
                        for item in planner_context.model_block_relations() {
                            if self.names_range_variable(
                                relation,
                                item,
                                planner_context.range_variables(),
                            )? {
                                return Err(column_not_allowed());
                            }
                        }
                        self.check_from_entry_reference(
                            relation,
                            Some(column_name.as_str()),
                            reference_span,
                            schema,
                            planner_context,
                        )?;
                        // A qualifier that names a FROM item of an enclosing
                        // level alone (a correlated subquery's outer
                        // relation, the before and after rows of a
                        // RETURNING list) names that item, which lacks the
                        // column: PostgreSQL's `errorMissingColumn` (42703)
                        // against that level's columns.
                        if let Some(level) =
                            self.enclosing_level_naming(relation, schema, planner_context)?
                        {
                            let mut column =
                                Column::new(Some(relation.clone()), column_name.clone());
                            if let Some(span) = ids_span {
                                column.spans_mut().add_span(span);
                            }
                            return Err(DataFusionError::SchemaError(
                                Box::new(SchemaError::FieldNotFound {
                                    field: Box::new(column),
                                    valid_fields: level.columns(),
                                }),
                                Box::new(None),
                            ));
                        }
                    }
                    // The column keeps where it is written whether or
                    // not spans are collected: when no FROM item answers
                    // to its qualifier, binding refuses it there
                    // (PostgreSQL's `errorMissingRTE`).
                    let mut column = Column::new(relation, column_name.clone());
                    if let Some(span) = ids_span {
                        column.spans_mut().add_span(span);
                    }
                    if planner_context.has_closed_expression_scope() {
                        return Err(column_not_found(&column, schema));
                    }
                    Ok(Expr::Column(column))
                }
            }
        }
    }

    /// The normalized name `ids` with its schema written as an alias the
    /// catalog resolves ([`ContextProvider::resolve_schema_alias`]), such as
    /// PostgreSQL's `pg_temp.t.c` or `db.pg_temp.t.c`, replaced by the schema
    /// it names, when a query level in scope has the column so named. As
    /// PostgreSQL's `transformColumnRef` does, a name read as
    /// `schema.relation.column` comes before `relation.column.field`.
    ///
    /// [`ContextProvider::resolve_schema_alias`]: crate::planner::ContextProvider::resolve_schema_alias
    fn schema_alias_qualified(
        &self,
        ids: &[String],
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Option<Vec<String>> {
        // A name another database's part refuses is in scope: resolving it
        // gives the refusal.
        let in_scope = |candidate: &[String]| {
            planner_context.name_scopes(schema).any(|scope| {
                !matches!(self.search_scope(candidate, None, &scope), Ok(None))
            })
        };
        // The schema is the first part of `schema.relation.column` and the
        // second of `catalog.schema.relation.column`.
        [(0, 3), (1, 4)].into_iter().find_map(|(position, parts)| {
            if ids.len() < parts {
                return None;
            }
            let resolved = self.context_provider.resolve_schema_alias(&ids[position])?;
            let mut aliased = ids.to_vec();
            aliased[position] = resolved;
            in_scope(&aliased).then_some(aliased)
        })
    }

    /// The column, field of a column or outer reference the qualified name
    /// `ids` denotes in the query levels in scope, from the innermost
    /// outward, and the name's normalized parts. `None` when no query level
    /// answers to it.
    fn compound_identifier_in_scope(
        &self,
        ids: &[Ident],
        ids_span: Option<Span>,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<(Option<Expr>, Vec<String>)> {
        let provider_column_name = ids.last().and_then(|identifier| {
            self.context_provider
                .resolve_unquoted_column_name(identifier, schema)
        });
        let mut ids = ids
            .iter()
            .cloned()
            .map(|id| self.ident_normalizer.normalize(id))
            .collect::<Vec<_>>();
        if let Some(aliased) = self.schema_alias_qualified(&ids, schema, planner_context) {
            ids = aliased;
        }

        let own = NameScope {
            schema,
            range_variables: planner_context.range_variables(),
            level: None,
        };
        let needs_provider_name =
            matches!(self.search_scope(&ids, ids_span, &own), Ok(None));
        if needs_provider_name
            && let Some(last) = ids.last_mut()
            && let Some(provider_name) = provider_column_name
        {
            *last = provider_name;
        }
        if !self.context_provider.qualified_names_read_fields() {
            let resolved = self.relation_column_in_scope(&ids, ids_span, schema, planner_context)?;
            return Ok((resolved, ids));
        }
        let resolved = match self.search_scope(&ids, ids_span, &own)? {
            // Found matching field with spare identifier(s) for nested field(s) in structure
            Some((field, qualifier, nested_names)) if !nested_names.is_empty() => {
                // A name written `relation.column` is that relation's
                // column when an enclosing query ranges over a relation of
                // that name, even though this query has a column of the
                // same name as the relation: a relation ranks above a
                // column's field.
                if ids.len() - nested_names.len() == 1
                    && let Some(reference) =
                        self.outer_relation_reference(&ids, ids_span, planner_context)?
                {
                    return Ok((Some(reference), ids));
                }
                refuse_ambiguous_column(qualifier, field.name(), own.range_variables)?;
                // Found matching field with spare identifier(s) for nested field(s) in structure
                // A planner that recognizes the value but not the field
                // names the missing field; only a planner that declines
                // the value at all leaves the path open to the next one.
                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_compound_identifier(field, qualifier, nested_names)? {
                        PlannerResult::Planned(expr) => {
                            return Ok((Some(expr), ids));
                        }
                        PlannerResult::Original(_args) => {}
                    }
                }
                return plan_err!("could not parse compound identifier from {ids:?}");
            }
            // Found matching field with no spare identifier(s)
            Some((field, qualifier, _nested_names)) => {
                refuse_ambiguous_column(qualifier, field.name(), own.range_variables)?;
                let mut column = Column::from((qualifier, field));
                if self.options.collect_spans
                    && let Some(span) = ids_span
                {
                    column.spans_mut().add_span(span);
                }
                Some(Expr::Column(column))
            }
            // Return default where use all identifiers to not have a nested field
            // this len check is because at 5 identifiers will have to have a nested field
            None if ids.len() == 5 => {
                return not_impl_err!("compound identifier: {ids:?}");
            }
            None => {
                // Check the outer query schema stack (supports multi-level correlation)
                // Search from innermost to outermost ancestor
                let mut outer_reference = None;
                for scope in planner_context.enclosing_name_scopes() {
                    match self.search_scope(&ids, ids_span, &scope)? {
                        // Found matching field with spare identifier(s) for nested field(s) in structure
                        Some((field, qualifier, nested_names)) if !nested_names.is_empty() => {
                            // Nested outer-reference fields are rejected by the current expression carrier.
                            return not_impl_err!(
                                "Nested identifiers are not yet supported for OuterReferenceColumn {}",
                                Column::from((qualifier, field)).quoted_flat_name()
                            );
                        }
                        // Found matching field with no spare identifier(s)
                        Some((field, qualifier, _nested_names)) => {
                            refuse_ambiguous_column(
                                qualifier,
                                field.name(),
                                scope.range_variables,
                            )?;
                            // Found an exact match on a qualified name in an outer plan schema, so this is an outer reference column
                            outer_reference = Some(
                                planner_context.column_of_scope(&scope, qualifier, field),
                            );
                            break;
                        }
                        // Found no matching field in this level, continue to next ancestor
                        None => continue,
                    }
                }
                outer_reference
            }
        };
        Ok((resolved, ids))
    }

    /// PostgreSQL's `transformColumnRef` for the qualified name `ids`, its
    /// parts normalized: `relation.column`, `schema.relation.column` or
    /// `catalog.schema.relation.column`, the column of the FROM item the
    /// qualifier names in the innermost query level that has one, read as an
    /// outer reference from an enclosing level. A qualifier naming a schema
    /// names a relation by its own name, never an alias
    /// ([`Self::search_scope`]). The name never reads a field of a column, which
    /// is written `(column).field`: `t.c.f` is the column `f` of a relation
    /// `c` in schema `t`. A catalog other than the current database is
    /// refused before any relation is looked for (0A000), and a name of more
    /// than four parts names nothing (42601). `None` when no FROM item in
    /// scope has the column; the caller refuses the reference then.
    fn relation_column_in_scope(
        &self,
        ids: &[String],
        ids_span: Option<Span>,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Expr>> {
        match ids {
            [catalog, _, _, _] if !self.context_provider.names_current_catalog(catalog) => {
                return Err(cross_database_reference_error(ids, ids_span));
            }
            [_, _] | [_, _, _] | [_, _, _, _] => {}
            _ => {
                let message = format!(
                    "improper qualified name (too many dotted names): {}",
                    ids.join(".")
                );
                let diagnostic = Diagnostic::new_error(message.clone(), ids_span);
                return Err(datafusion_common::sqlstate_datafusion_err("42601", message)
                    .with_diagnostic(diagnostic));
            }
        }
        let (Some(relation), column) = form_identifier(ids)? else {
            return internal_err!("a qualified name has no qualifier: {ids:?}");
        };
        for scope in planner_context.name_scopes(schema) {
            // `refnameNamespaceItem`: the FROM items of the innermost level
            // that has one of the qualifier's name, which must be one.
            let mut named = None;
            for range_variable in range_variables(scope.schema) {
                if !self.names_range_variable(
                    &relation,
                    &range_variable,
                    scope.range_variables,
                )? {
                    continue;
                }
                if named.is_some() {
                    return Err(datafusion_common::sqlstate_datafusion_err(
                        "42P09",
                        format!("table reference \"{}\" is ambiguous", relation.table()),
                    )
                    .with_diagnostic(Diagnostic::new_error(
                        format!("table reference \"{}\" is ambiguous", relation.table()),
                        ids_span,
                    )));
                }
                named = Some(range_variable);
            }
            let Some(range_variable) = named else {
                continue;
            };
            // The column is that item's or none: a level further out is not
            // searched once the qualifier has named an item.
            let mut columns = scope.schema.iter().filter(|(qualifier, field)| {
                *qualifier == Some(&range_variable) && field.name() == column
            });
            let Some((qualifier, field)) = columns.next() else {
                return Ok(None);
            };
            if columns.next().is_some() {
                return Err(datafusion_common::sqlstate_datafusion_err(
                    "42702",
                    format!("column reference \"{column}\" is ambiguous"),
                ));
            }
            refuse_ambiguous_column(qualifier, column.as_str(), scope.range_variables)?;
            let mut read = planner_context.column_of_scope(&scope, qualifier, field);
            if let Expr::Column(column) = &mut read
                && self.options.collect_spans
                && let Some(span) = ids_span
            {
                column.spans_mut().add_span(span);
            }
            return Ok(Some(read));
        }
        Ok(None)
    }

    /// The outer reference `ids` names when an enclosing query's schema holds
    /// the column it spells as `relation.column`, searched from the innermost
    /// query outward. A match that reads a nested field of a column does not
    /// count.
    ///
    /// # Errors
    /// As [`Self::search_scope`].
    fn outer_relation_reference(
        &self,
        ids: &[String],
        ids_span: Option<Span>,
        planner_context: &PlannerContext,
    ) -> Result<Option<Expr>> {
        for scope in planner_context.enclosing_name_scopes() {
            if let Some((field, Some(qualifier), nested_names)) =
                self.search_scope(ids, ids_span, &scope)?
                && nested_names.is_empty()
            {
                refuse_ambiguous_column(
                    Some(qualifier),
                    field.name(),
                    scope.range_variables,
                )?;
                return Ok(Some(planner_context.column_of_scope(
                    &scope,
                    Some(qualifier),
                    field,
                )));
            }
        }
        Ok(None)
    }

    /// The field of `scope` the identifiers `ids` name, with its qualifier and
    /// the nested field names that follow it. A schema-qualified reference
    /// (`schema.table.column`) names only a FROM item that the relation's own
    /// name stands for, never an alias, a CTE or a derived table, whatever its
    /// name ([`Self::names_range_variable`]). A catalog written before the
    /// schema names the database the statement runs in, in whichever spelling
    /// the provider admits
    /// ([`ContextProvider::names_current_catalog`]).
    ///
    /// # Errors
    /// 0A000 when `ids`, written at `ids_span`, reach a FROM item only as
    /// another database's.
    ///
    /// [`ContextProvider::names_current_catalog`]: crate::planner::ContextProvider::names_current_catalog
    fn search_scope<'ids, 'schema>(
        &self,
        ids: &'ids [String],
        ids_span: Option<Span>,
        scope: &NameScope<'schema>,
    ) -> Result<
        Option<(
            &'schema FieldRef,
            Option<&'schema TableReference>,
            &'ids [String],
        )>,
    > {
        let schema: &'schema DFSchema = scope.schema;
        let mut names_other_database = false;
        for (qualifier, column, nested_names) in generate_schema_search_terms(ids) {
            let (catalog, qualifier) = match qualifier {
                Some(TableReference::Full {
                    catalog,
                    schema,
                    table,
                }) => (
                    Some(catalog),
                    Some(TableReference::Partial { schema, table }),
                ),
                other => (None, other),
            };
            let Ok((found, field)) =
                schema.qualified_field_with_name(qualifier.as_ref(), column)
            else {
                continue;
            };
            if let Some(written) = &qualifier
                && written.schema().is_some()
                && let Some(found) = found
                && !self.names_range_variable(written, found, scope.range_variables)?
            {
                continue;
            }
            if catalog.is_some_and(|catalog| {
                !self.context_provider.names_current_catalog(&catalog)
            }) {
                names_other_database = true;
                continue;
            }
            return Ok(Some((field, found, nested_names)));
        }
        if names_other_database {
            return Err(cross_database_reference_error(ids, ids_span));
        }
        Ok(None)
    }

    /// The columns of the innermost enclosing query whose FROM items answer to
    /// the qualifier `relation` when no FROM item of this level (`schema`)
    /// does; `None` when this level answers to it or no level does.
    fn enclosing_level_naming<'a>(
        &self,
        relation: &TableReference,
        schema: &'a DFSchema,
        planner_context: &'a PlannerContext,
    ) -> Result<Option<&'a DFSchema>> {
        for scope in planner_context.name_scopes(schema) {
            if self.scope_answers(relation, &scope)? {
                return Ok(scope.level.map(|_| scope.schema));
            }
        }
        Ok(None)
    }

    pub(super) fn sql_case_identifier_to_expr(
        &self,
        operand: Option<&SQLBox<SQLExpr>>,
        conditions: &[CaseWhen],
        else_result: Option<&SQLBox<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let expr = if let Some(e) = operand {
            Some(Box::new(self.sql_expr_to_logical_expr(
                e.as_ref(),
                schema,
                planner_context,
            )?))
        } else {
            None
        };
        let when_then_expr = conditions
            .iter()
            .map(|e| {
                Ok((
                    Box::new(self.sql_expr_to_logical_expr(
                        &e.condition,
                        schema,
                        planner_context,
                    )?),
                    Box::new(self.sql_expr_to_logical_expr(
                        &e.result,
                        schema,
                        planner_context,
                    )?),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let else_expr = if let Some(e) = else_result {
            Some(Box::new(self.sql_expr_to_logical_expr(
                e.as_ref(),
                schema,
                planner_context,
            )?))
        } else {
            None
        };

        let mut case = RawCaseExpr {
            expr,
            when_then_expr,
            else_expr,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_case(case, schema)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => case = original,
            }
        }
        let RawCaseExpr {
            expr,
            when_then_expr,
            else_expr,
        } = case;
        Ok(Expr::Case(Case::new(expr, when_then_expr, else_expr)))
    }
}

/// Whether the options of a wildcard select among the columns it lists, or name
/// or compute one anew.
fn selects_among_columns(options: &WildcardAdditionalOptions) -> bool {
    options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_ilike.is_some()
        || options.opt_rename.is_some()
}

// (relation, column name)
fn form_identifier(idents: &[String]) -> Result<(Option<TableReference>, &String)> {
    match idents.len() {
        1 => Ok((None, &idents[0])),
        2 => Ok((
            Some(TableReference::Bare {
                table: idents[0].clone().into(),
            }),
            &idents[1],
        )),
        3 => Ok((
            Some(TableReference::Partial {
                schema: idents[0].clone().into(),
                table: idents[1].clone().into(),
            }),
            &idents[2],
        )),
        4 => Ok((
            Some(TableReference::Full {
                catalog: idents[0].clone().into(),
                schema: idents[1].clone().into(),
                table: idents[2].clone().into(),
            }),
            &idents[3],
        )),
        _ => internal_err!("Incorrect number of identifiers: {}", idents.len()),
    }
}

/// Whether a column of some query level in scope has the unqualified name
/// `name`, even where several columns of one level have it.
fn column_named_in_scope(
    name: &str,
    schema: &DFSchema,
    planner_context: &PlannerContext,
) -> bool {
    schema.has_column_with_unqualified_name(name)
        || planner_context
            .outer_query_schema_stack()
            .iter()
            .any(|outer| outer.has_column_with_unqualified_name(name))
}

/// Whether a column of `scope`, the rows of an enclosing query, answers to the
/// bare name `name`. The rows a rule reads as `old` and `new` are named by
/// their relation alone.
fn has_bare_column(scope: &DFSchema, name: &str) -> bool {
    scope.iter().any(|(relation, field)| {
        field.name() == name
            && !matches!(
                relation,
                Some(TableReference::Bare { table })
                    if matches!(table.as_ref(), RULE_NEW_RELATION | RULE_OLD_RELATION)
            )
    })
}

/// PostgreSQL's refusal (42702) of a reference to `name`, a column of the
/// FROM item whose range variable is `relation`, where that item gives
/// several columns the name: a derived table or common table expression
/// whose select list repeats it (`(SELECT t.id, u.id FROM t, u) q`).
fn refuse_ambiguous_column(
    relation: Option<&TableReference>,
    name: &str,
    range_variables: &RangeVariables,
) -> Result<()> {
    match relation {
        Some(relation) if range_variables.names_ambiguous_column(relation, name) => {
            Err(ambiguous_column_error(name))
        }
        _ => Ok(()),
    }
}

/// PostgreSQL's refusal (42702) of a reference several columns of one query
/// answer to.
fn ambiguous_column_error(name: &str) -> DataFusionError {
    datafusion_common::sqlstate_datafusion_err(
        "42702",
        format!("column reference \"{name}\" is ambiguous"),
    )
}

/// PL/pgSQL's refusal under `variable_conflict = error` of a name that both
/// a column in scope and a variable of the unit answer to (42702), reported
/// where the name is written.
fn ambiguous_pl_variable_error(name: &str, span: Option<Span>) -> DataFusionError {
    let message = format!("column reference \"{name}\" is ambiguous");
    let diagnostic = Diagnostic::new_error(message.clone(), span);
    DataFusionError::External(Box::new(DataFusionSqlStateError {
        sqlstate: "42702".to_string(),
        message,
        detail: Some(
            "It could refer to either a PL/pgSQL variable or a table column.".to_string(),
        ),
        hint: None,
        routine: None,
        missing_from_entry: None,
        function_call: None,
    }))
    .with_diagnostic(diagnostic)
}

/// PL/pgSQL's refusal of `record.field` naming a field the record variable
/// does not have (42703 `record "r" has no field "zz"`, FACTS F-15 records
/// P6), reported where the name is written.
fn missing_record_field_error(record: &str, field: &str, span: Option<Span>) -> DataFusionError {
    let message = format!("record \"{record}\" has no field \"{field}\"");
    let diagnostic = Diagnostic::new_error(message.clone(), span);
    DataFusionError::External(Box::new(DataFusionSqlStateError {
        sqlstate: "42703".to_string(),
        message,
        detail: None,
        hint: None,
        routine: None,
        missing_from_entry: None,
        function_call: None,
    }))
    .with_diagnostic(diagnostic)
}

/// PostgreSQL's refusal (0A000) of the column reference `ids`, written at
/// `ids_span`, whose first part names another database.
fn cross_database_reference_error(
    ids: &[String],
    ids_span: Option<Span>,
) -> DataFusionError {
    let message = format!(
        "cross-database references are not implemented: {}",
        ids.join(".")
    );
    let diagnostic = Diagnostic::new_error(message.clone(), ids_span);
    datafusion_common::sqlstate_datafusion_err("0A000", message)
        .with_diagnostic(diagnostic)
}

/// PostgreSQL's `errorMissingRTE` (42P01) for a reference qualified by
/// `qualifier`: `column` is the column it qualifies, `None` for
/// `qualifier.*`. The error is reported at `reference_span`, the first
/// identifier of the reference as written.
fn missing_from_entry_error(
    qualifier: &TableReference,
    column: Option<&str>,
    message: String,
    detail: Option<String>,
    hint: Option<String>,
    reference_span: Option<Span>,
) -> DataFusionError {
    let diagnostic = Diagnostic::new_error(message.clone(), reference_span);
    DataFusionError::External(Box::new(DataFusionSqlStateError {
        sqlstate: "42P01".to_string(),
        message,
        detail,
        hint,
        routine: None,
        missing_from_entry: Some(Box::new(MissingFromEntryReference {
            qualifier: qualifier.clone(),
            column: column.map(str::to_owned),
        })),
        function_call: None,
    }))
    .with_diagnostic(diagnostic)
}

/// PostgreSQL's `errorMissingRTE` "missing FROM-clause entry" (42P01) for a
/// reference qualified by `qualifier` that no FROM item in scope answers to:
/// `column` is the column it qualifies, `None` for `qualifier.*`, and the
/// refusal is reported at `reference_span`, where the reference starts. An
/// embedder that binds a reference outside this planner (a RETURNING list
/// over a row's versions, a generation expression over the row being
/// defined) refuses it with this same error.
pub fn missing_from_entry_refusal(
    qualifier: &TableReference,
    column: Option<&str>,
    reference_span: Option<Span>,
) -> DataFusionError {
    missing_from_entry_error(
        qualifier,
        column,
        format!(
            "missing FROM-clause entry for table \"{}\"",
            qualifier.table()
        ),
        None,
        None,
        reference_span,
    )
}

/// The range variables that qualify the columns of `scope`, in order.
fn range_variables(scope: &DFSchema) -> Vec<TableReference> {
    let mut seen: Vec<TableReference> = Vec::new();
    for (qualifier, _) in scope.iter() {
        if let Some(qualifier) = qualifier
            && !seen.contains(qualifier)
        {
            seen.push(qualifier.clone());
        }
    }
    seen
}

// Possibilities we search with, in order from top to bottom for each len:
//
// len = 2:
// 1. (table.column)
// 2. (column).nested
//
// len = 3:
// 1. (schema.table.column)
// 2. (table.column).nested
// 3. (column).nested1.nested2
//
// len = 4:
// 1. (catalog.schema.table.column)
// 2. (schema.table.column).nested1
// 3. (table.column).nested1.nested2
// 4. (column).nested1.nested2.nested3
//
// len = 5:
// 1. (catalog.schema.table.column).nested
// 2. (schema.table.column).nested1.nested2
// 3. (table.column).nested1.nested2.nested3
// 4. (column).nested1.nested2.nested3.nested4
//
// len > 5:
// 1. (catalog.schema.table.column).nested[.nestedN]+
// 2. (schema.table.column).nested1.nested2[.nestedN]+
// 3. (table.column).nested1.nested2.nested3[.nestedN]+
// 4. (column).nested1.nested2.nested3.nested4[.nestedN]+
fn generate_schema_search_terms(
    ids: &[String],
) -> impl Iterator<Item = (Option<TableReference>, &String, &[String])> {
    // Take at most 4 identifiers to form a Column to search with
    // - 1 for the column name
    // - 0 to 3 for the TableReference
    let bound = ids.len().min(4);
    // Search terms from most specific to least specific
    (0..bound).rev().map(|i| {
        let nested_names_index = i + 1;
        let qualifier_and_column = &ids[0..nested_names_index];
        // Safe unwrap as qualifier_and_column can never be empty or exceed the bounds
        let (relation, column_name) = form_identifier(qualifier_and_column).unwrap();
        (relation, column_name, &ids[nested_names_index..])
    })
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    // testing according to documentation of generate_schema_search_terms function
    // where it ensures generated search terms are in correct order with correct values
    fn test_generate_schema_search_terms() -> Result<()> {
        type ExpectedItem = (
            Option<TableReference>,
            &'static str,
            &'static [&'static str],
        );
        fn assert_vec_eq(
            expected: Vec<ExpectedItem>,
            actual: Vec<(Option<TableReference>, &String, &[String])>,
        ) {
            for (expected, actual) in expected.into_iter().zip(actual) {
                assert_eq!(expected.0, actual.0, "qualifier");
                assert_eq!(expected.1, actual.1, "column name");
                assert_eq!(expected.2, actual.2, "nested names");
            }
        }

        let actual = generate_schema_search_terms(&[]).collect::<Vec<_>>();
        assert!(actual.is_empty());

        let ids = vec!["a".to_string()];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![(None, "a", &[])];
        assert_vec_eq(expected, actual);

        let ids = vec!["a".to_string(), "b".to_string()];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::bare("a")), "b", &[]),
            (None, "a", &["b"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::partial("a", "b")), "c", &[]),
            (Some(TableReference::bare("a")), "b", &["c"]),
            (None, "a", &["b", "c"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
        ];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::full("a", "b", "c")), "d", &[]),
            (Some(TableReference::partial("a", "b")), "c", &["d"]),
            (Some(TableReference::bare("a")), "b", &["c", "d"]),
            (None, "a", &["b", "c", "d"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
        ];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::full("a", "b", "c")), "d", &["e"]),
            (Some(TableReference::partial("a", "b")), "c", &["d", "e"]),
            (Some(TableReference::bare("a")), "b", &["c", "d", "e"]),
            (None, "a", &["b", "c", "d", "e"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
            "f".to_string(),
        ];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::full("a", "b", "c")), "d", &["e", "f"]),
            (
                Some(TableReference::partial("a", "b")),
                "c",
                &["d", "e", "f"],
            ),
            (Some(TableReference::bare("a")), "b", &["c", "d", "e", "f"]),
            (None, "a", &["b", "c", "d", "e", "f"]),
        ];
        assert_vec_eq(expected, actual);

        Ok(())
    }

    #[test]
    fn test_form_identifier() -> Result<()> {
        let err = form_identifier(&[]).expect_err("empty identifiers didn't fail");
        let expected = "Internal error: Incorrect number of identifiers: 0.\n\
         This issue was likely caused by a bug in DataFusion's code. Please help us to resolve this \
         by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues";
        assert!(expected.starts_with(&err.strip_backtrace()));

        let ids = vec!["a".to_string()];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, None);
        assert_eq!(column, "a");

        let ids = vec!["a".to_string(), "b".to_string()];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, Some(TableReference::bare("a")));
        assert_eq!(column, "b");

        let ids = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, Some(TableReference::partial("a", "b")));
        assert_eq!(column, "c");

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
        ];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, Some(TableReference::full("a", "b", "c")));
        assert_eq!(column, "d");

        let err = form_identifier(&[
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
        ])
        .expect_err("too many identifiers didn't fail");
        let expected = "Internal error: Incorrect number of identifiers: 5.\n\
         This issue was likely caused by a bug in DataFusion's code. Please help us to resolve this \
         by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues";
        assert!(expected.starts_with(&err.strip_backtrace()));

        Ok(())
    }
}
