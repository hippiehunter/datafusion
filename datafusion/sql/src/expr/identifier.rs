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

use arrow::datatypes::FieldRef;
use datafusion_common::datatype::DataTypeExt;
use datafusion_common::{
    Column, DFSchema, DataFusionError, DataFusionSqlStateError, Diagnostic,
    MissingFromEntryReference, Result, ScalarValue, Span, TableReference,
    assert_or_internal_err, exec_datafusion_err, internal_err, not_impl_err,
    plan_datafusion_err, plan_err,
};
use datafusion_expr::{Case, Expr, expr::ScalarFunction};
use sqlparser::ast::{
    AstBox as SQLBox, CaseWhen, Expr as SQLExpr, Ident, ObjectName, Spanned,
};
use std::sync::Arc;

use crate::planner::{PlannerContext, PlannerResult, RawCaseExpr, SqlToRel};
use crate::row_presence::row_presence_field;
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
            // Don't use `col()` here because it will try to
            // interpret names with '.' as if they were
            // compound identifiers, but this is not a compound
            // identifier. (e.g. it is "foo.bar" not foo.bar)
            let mut normalize_ident = self.ident_normalizer.normalize(id.clone());

            // Check for qualified field with unqualified name
            if let Ok((qualifier, _)) =
                schema.qualified_field_with_unqualified_name(normalize_ident.as_str())
            {
                let mut column = Column::new(
                    qualifier.filter(|q| q.table() != UNNAMED_TABLE).cloned(),
                    normalize_ident,
                );
                if self.options.collect_spans
                    && let Some(span) = crate::utils::convert_parser_span(id_span)
                {
                    column.spans_mut().add_span(span);
                }
                return Ok(Expr::Column(column));
            }

            if let Some(provider_name) = self
                .context_provider
                .resolve_unquoted_column_name(id, schema)
            {
                normalize_ident = provider_name;
                if let Ok((qualifier, _)) =
                    schema.qualified_field_with_unqualified_name(normalize_ident.as_str())
                {
                    let mut column = Column::new(
                        qualifier.filter(|q| q.table() != UNNAMED_TABLE).cloned(),
                        normalize_ident,
                    );
                    if self.options.collect_spans
                        && let Some(span) = crate::utils::convert_parser_span(id_span)
                    {
                        column.spans_mut().add_span(span);
                    }
                    return Ok(Expr::Column(column));
                }
            }

            // Check the outer query schema stack (supports multi-level correlation)
            // Search from innermost to outermost ancestor
            for outer in planner_context.outer_query_schema_stack().iter().rev() {
                if let Ok((qualifier, field)) =
                    outer.qualified_field_with_unqualified_name(normalize_ident.as_str())
                {
                    // Found an exact match on a qualified name in an outer plan schema, so this is an outer reference column
                    return Ok(Expr::OuterReferenceColumn(
                        Arc::clone(field),
                        Column::from((qualifier, field)),
                    ));
                }
            }

            // Postgres whole-row reference: a bare identifier that names a
            // relation in scope (rather than a column) resolves to a record of
            // that relation's columns, e.g. `row_to_json(t)` over a subquery
            // aliased `t`. A relation of an enclosing query is in scope the
            // same way, from the innermost outwards.
            let relation = TableReference::bare(normalize_ident.clone());
            if let Some(record) =
                self.try_plan_whole_row_reference(&relation, schema, planner_context)?
            {
                return Ok(record);
            }

            // A name no column or relation in scope answers to keeps where it
            // is written whether or not spans are collected: when nothing
            // resolves it later (a USING column, an output alias), binding
            // refuses it there (PostgreSQL's `errorMissingColumn`). A name
            // that resolves above records no place unless spans are
            // collected, so only a name unresolved in its own scope pays for
            // its span.
            let mut column = Column::new_unqualified(normalize_ident);
            if let Some(span) = crate::utils::convert_parser_span(id_span) {
                column.spans_mut().add_span(span);
            }
            Ok(Expr::Column(column))
        }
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
    pub(super) fn try_plan_whole_row_reference(
        &self,
        relation: &TableReference,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Expr>> {
        let Some((scope, outer, (qualifier, members))) =
            Self::relation_in_scope(relation, schema, planner_context)?
        else {
            return Ok(None);
        };
        if let [(field_qualifier, field)] = members.as_slice()
            && planner_context.is_scalar_function_relation(qualifier, field.name(), outer)
        {
            return Ok(Some(scope_column(*field_qualifier, field, outer)));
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
                    scope_column(field_qualifier, field, outer),
                ]
            })
            .collect();
        let record = Expr::ScalarFunction(ScalarFunction::new_udf(named_struct, args));
        // An outer join leaves the relation's row-presence column NULL on
        // exactly the rows it null-extends, where the whole-row value is
        // NULL rather than a record of NULL fields.
        let record = match row_presence_field(scope, qualifier) {
            Some((field_qualifier, field)) if field.is_nullable() => {
                Expr::Case(Case::new(
                    None,
                    vec![(
                        Box::new(scope_column(field_qualifier, field, outer).is_not_null()),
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
                planner_context.whole_row_source(qualifier),
                record,
                scope,
            )
            .map(Some)
    }

    /// The columns `relation.*` contributes where it expands in place, as in
    /// a VALUES row or a ROW constructor: each column of the FROM item
    /// `relation` names in this query's `schema` or, failing one, in an
    /// enclosing query's, innermost first, whose columns are outer
    /// references. `None` when no FROM item in scope has the name.
    pub(crate) fn relation_columns(
        &self,
        relation: &TableReference,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Option<Vec<Expr>>> {
        let Some((_, outer, (_, members))) =
            Self::relation_in_scope(relation, schema, planner_context)?
        else {
            return Ok(None);
        };
        Ok(Some(
            members
                .into_iter()
                .map(|(field_qualifier, field)| {
                    scope_column(field_qualifier, field, outer)
                })
                .collect(),
        ))
    }

    /// The FROM item `relation` names, looked up in `schema`, then in the
    /// enclosing queries' FROM clauses, innermost first: the schema of the
    /// scope that holds it, whether that scope is an enclosing query's, and
    /// the columns its whole-row value holds. `None` when no FROM item in
    /// scope has the name.
    fn relation_in_scope<'a>(
        relation: &TableReference,
        schema: &'a DFSchema,
        planner_context: &'a PlannerContext,
    ) -> Result<Option<(&'a DFSchema, bool, WholeRowMembers<'a>)>> {
        if let Some(members) = Self::whole_row_members(relation, schema)? {
            return Ok(Some((schema, false, members)));
        }
        for outer in planner_context.outer_query_schema_stack().iter().rev() {
            let outer: &DFSchema = outer;
            if let Some(members) = Self::whole_row_members(relation, outer)? {
                return Ok(Some((outer, true, members)));
            }
        }
        Ok(None)
    }

    /// The relation of `schema` that `relation` names, with the columns its
    /// whole-row value holds, or `None` when the name matches no relation.
    fn whole_row_members<'a>(
        relation: &TableReference,
        schema: &'a DFSchema,
    ) -> Result<Option<WholeRowMembers<'a>>> {
        let mut qualifiers = schema.iter().filter_map(|(qualifier, _)| {
            qualifier.filter(|qualifier| {
                qualifier.table() == relation.table()
                    && relation
                        .schema()
                        .is_none_or(|schema| qualifier.schema() == Some(schema))
                    && relation
                        .catalog()
                        .is_none_or(|catalog| qualifier.catalog() == Some(catalog))
            })
        });
        let Some(qualifier) = qualifiers.next() else {
            return Ok(None);
        };
        if qualifiers.any(|candidate| candidate != qualifier) {
            return Err(datafusion_common::sqlstate_datafusion_err(
                "42P09",
                format!("table reference \"{relation}\" is ambiguous"),
            ));
        }
        let members = schema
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
        let visible: Vec<&DFSchema> = std::iter::once(schema)
            .chain(
                planner_context
                    .outer_query_schema_stack()
                    .iter()
                    .rev()
                    .map(Arc::as_ref),
            )
            .collect();
        if visible.iter().any(|scope| {
            range_variables(scope).iter().any(|range_variable| {
                reference_names_range_variable(relation, range_variable, planner_context)
            })
        }) {
            return Ok(());
        }
        // The relation the reference names, when the catalog resolves it.
        let resolved = self
            .context_provider
            .resolve_table_reference(relation.clone())?;
        let names_source = |range_variable: &TableReference| {
            resolved.schema().is_some()
                && planner_context
                    .whole_row_source(range_variable)
                    .is_some_and(|source| {
                        source.schema().is_some()
                            && source.resolved_eq(&resolved)
                            && resolved.resolved_eq(source)
                    })
        };
        let siblings = planner_context.outer_from_schema();
        let scopes = visible
            .iter()
            .map(|scope| (*scope, true))
            .chain(siblings.as_deref().map(|scope| (scope, false)));
        for (scope, reachable) in scopes {
            for range_variable in range_variables(scope) {
                if range_variable.table() != relation.table()
                    && !names_source(&range_variable)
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
                    && planner_context.is_relation_alias(&range_variable)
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
    /// ([`Self::reference_start_span`]).
    pub(crate) fn check_wildcard_qualifier(
        &self,
        qualifier: &TableReference,
        reference_span: Option<Span>,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<()> {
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
            let provider_column_name = ids.last().and_then(|identifier| {
                self.context_provider
                    .resolve_unquoted_column_name(identifier, schema)
            });
            let mut ids = ids
                .iter()
                .cloned()
                .map(|id| self.ident_normalizer.normalize(id))
                .collect::<Vec<_>>();

            let needs_provider_name =
                search_dfschema(&ids, schema, planner_context).is_none();
            if needs_provider_name
                && let Some(last) = ids.last_mut()
                && let Some(provider_name) = provider_column_name
            {
                *last = provider_name;
            }
            let search_result = search_dfschema(&ids, schema, planner_context);
            match search_result {
                // Found matching field with spare identifier(s) for nested field(s) in structure
                Some((field, qualifier, nested_names)) if !nested_names.is_empty() => {
                    // A name written `relation.column` is that relation's
                    // column when an enclosing query ranges over a relation of
                    // that name, even though this query has a column of the
                    // same name as the relation: a relation ranks above a
                    // column's field.
                    if ids.len() - nested_names.len() == 1
                        && let Some(reference) =
                            outer_relation_reference(&ids, planner_context)
                    {
                        return Ok(reference);
                    }
                    // Found matching field with spare identifier(s) for nested field(s) in structure
                    // A planner that recognizes the value but not the field
                    // names the missing field; only a planner that declines
                    // the value at all leaves the path open to the next one.
                    for planner in self.context_provider.get_expr_planners() {
                        match planner.plan_compound_identifier(
                            field,
                            qualifier,
                            nested_names,
                        )? {
                            PlannerResult::Planned(expr) => {
                                return Ok(expr);
                            }
                            PlannerResult::Original(_args) => {}
                        }
                    }
                    plan_err!("could not parse compound identifier from {ids:?}")
                }
                // Found matching field with no spare identifier(s)
                Some((field, qualifier, _nested_names)) => {
                    let mut column = Column::from((qualifier, field));
                    if self.options.collect_spans
                        && let Some(span) = ids_span
                    {
                        column.spans_mut().add_span(span);
                    }
                    Ok(Expr::Column(column))
                }
                None => {
                    // Return default where use all identifiers to not have a nested field
                    // this len check is because at 5 identifiers will have to have a nested field
                    if ids.len() == 5 {
                        not_impl_err!("compound identifier: {ids:?}")
                    } else {
                        // Check the outer query schema stack (supports multi-level correlation)
                        // Search from innermost to outermost ancestor
                        for outer in
                            planner_context.outer_query_schema_stack().iter().rev()
                        {
                            let search_result =
                                search_dfschema(&ids, outer, planner_context);
                            match search_result {
                                // Found matching field with spare identifier(s) for nested field(s) in structure
                                Some((field, qualifier, nested_names))
                                    if !nested_names.is_empty() =>
                                {
                                    // Nested outer-reference fields are rejected by the current expression carrier.
                                    return not_impl_err!(
                                        "Nested identifiers are not yet supported for OuterReferenceColumn {}",
                                        Column::from((qualifier, field))
                                            .quoted_flat_name()
                                    );
                                }
                                // Found matching field with no spare identifier(s)
                                Some((field, qualifier, _nested_names)) => {
                                    // Found an exact match on a qualified name in an outer plan schema, so this is an outer reference column
                                    return Ok(Expr::OuterReferenceColumn(
                                        Arc::clone(field),
                                        Column::from((qualifier, field)),
                                    ));
                                }
                                // Found no matching field in this level, continue to next ancestor
                                None => continue,
                            }
                        }
                        // No match found in any outer schema, return as a regular column
                        let s = &ids[0..ids.len()];
                        // Safe unwrap as s can never be empty or exceed the bounds
                        let (relation, column_name) = form_identifier(s).unwrap();
                        if let Some(relation) = &relation {
                            self.check_from_entry_reference(
                                relation,
                                Some(column_name.as_str()),
                                reference_span,
                                schema,
                                planner_context,
                            )?;
                        }
                        // The column keeps where it is written whether or
                        // not spans are collected: when no FROM item answers
                        // to its qualifier, binding refuses it there
                        // (PostgreSQL's `errorMissingRTE`).
                        let mut column = Column::new(relation, column_name);
                        if let Some(span) = ids_span {
                            column.spans_mut().add_span(span);
                        }
                        Ok(Expr::Column(column))
                    }
                }
            }
        }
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

/// The outer reference `ids` names when an enclosing query's schema holds the
/// column it spells as `relation.column`, searched from the innermost query
/// outward. A match that reads a nested field of a column does not count.
fn outer_relation_reference(
    ids: &[String],
    planner_context: &PlannerContext,
) -> Option<Expr> {
    planner_context
        .outer_query_schema_stack()
        .iter()
        .rev()
        .find_map(|outer| match search_dfschema(ids, outer, planner_context) {
            Some((field, Some(qualifier), nested_names)) if nested_names.is_empty() => {
                Some(Expr::OuterReferenceColumn(
                    Arc::clone(field),
                    Column::from((Some(qualifier), field)),
                ))
            }
            _ => None,
        })
}

/// The field of `schema` the identifiers `ids` name, with its qualifier and
/// the nested field names that follow it. A schema-qualified reference
/// (`schema.table.column`) names only a FROM item that the relation's own
/// name stands for, never an alias, a CTE or a derived table, whatever its
/// name ([`PlannerContext::names_relation_by_its_name`]).
fn search_dfschema<'ids, 'schema>(
    ids: &'ids [String],
    schema: &'schema DFSchema,
    planner_context: &PlannerContext,
) -> Option<(
    &'schema FieldRef,
    Option<&'schema TableReference>,
    &'ids [String],
)> {
    generate_schema_search_terms(ids).find_map(|(qualifier, column, nested_names)| {
        let (found, field) = schema
            .qualified_field_with_name(qualifier.as_ref(), column)
            .ok()?;
        if qualifier.as_ref().is_some_and(|written| written.schema().is_some())
            && found.is_some_and(|found| !planner_context.names_relation_by_its_name(found))
        {
            return None;
        }
        Some((field, found, nested_names))
    })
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

/// Whether a reference qualified by `relation` names the FROM item whose
/// range variable is `range_variable`: by its name, and, when the reference
/// names a schema, as the relation's own name in that schema.
fn reference_names_range_variable(
    relation: &TableReference,
    range_variable: &TableReference,
    planner_context: &PlannerContext,
) -> bool {
    relation.table() == range_variable.table()
        && (relation.schema().is_none()
            || planner_context.names_relation_by_its_name(range_variable)
                && range_variable
                    .schema()
                    .is_none_or(|schema| relation.schema() == Some(schema))
                && relation.catalog().is_none_or(|catalog| {
                    range_variable.catalog().is_none_or(|found| found == catalog)
                }))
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

/// The column `field` of a FROM item in scope, read as a reference to the
/// enclosing query when `outer`.
fn scope_column(
    qualifier: Option<&TableReference>,
    field: &FieldRef,
    outer: bool,
) -> Expr {
    let column = Column::from((qualifier, field));
    if outer {
        Expr::OuterReferenceColumn(Arc::clone(field), column)
    } else {
        Expr::Column(column)
    }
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
