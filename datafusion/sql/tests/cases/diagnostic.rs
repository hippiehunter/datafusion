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

use insta::assert_snapshot;
use std::collections::HashMap;

use datafusion_common::{
    DataFusionError, DataFusionSqlStateError, Diagnostic, Location, Result, SchemaError,
    Span,
};
use datafusion_sql::{
    parser::{DFParser, DFParserBuilder},
    planner::{ParserOptions, SqlToRel},
};
use regex::Regex;

use crate::{MockContextProvider, MockSessionState};

// Note: string::concat from datafusion_functions was removed

fn do_query(sql: &'static str) -> Diagnostic {
    let statement = DFParserBuilder::new(sql)
        .build()
        .expect("unable to create parser")
        .parse_statement()
        .expect("unable to parse query");
    let options = ParserOptions {
        collect_spans: true,
        ..ParserOptions::default()
    };
    let state = MockSessionState::default();
    let context = MockContextProvider { state };
    let sql_to_rel = SqlToRel::new_with_options(&context, options);
    match sql_to_rel.statement_to_plan(statement) {
        Ok(_) => panic!("expected error"),
        Err(err) => match err.diagnostic() {
            Some(diag) => diag.clone(),
            None => panic!("expected diagnostic"),
        },
    }
}

/// Given a query that contains tag delimited spans, returns a mapping from the
/// span name to the [`Span`]. Tags are comments of the form `/*tag*/`. In case
/// you want the same location to open two spans, or close open and open
/// another, you can use '+' to separate the names (the order matters). The
/// names of spans can only contain letters, digits, underscores, and dashes.
///
///
/// ## Example
///
/// ```rust
/// let spans = get_spans("SELECT /*myspan*/car/*myspan*/ FROM cars");
/// // myspan is                            ^^^
/// dbg!(&spans["myspan"]);
/// ```
///
/// ## Example
///
/// ```rust
/// let spans = get_spans(
///     "SELECT /*whole+left*/speed/*left*/ + /*right*/10/*right+whole*/ FROM cars",
///     // whole is           ^^^^^^^^^^^^^^^^^^^^^^^^^^^
///     // left is            ^^^^^
///     // right is                                    ^^
/// );
/// dbg!(&spans["whole"]);
/// dbg!(&spans["left"]);
/// dbg!(&spans["right"]);
/// ```
fn get_spans(query: &'static str) -> HashMap<String, Span> {
    let mut spans = HashMap::new();

    let mut bytes_per_line = vec![];
    for line in query.lines() {
        bytes_per_line.push(line.len());
    }

    let byte_offset_to_loc = |s: &str, byte_offset: usize| -> Location {
        let mut line = 1;
        let mut column = 1;
        for (i, c) in s.chars().enumerate() {
            if i == byte_offset {
                return Location { line, column };
            }
            if c == '\n' {
                line += 1;
                column = 1;
            } else {
                column += 1;
            }
        }
        Location { line, column }
    };

    let re = Regex::new(r#"/\*([\w\d\+_-]+)\*/"#).unwrap();
    let mut stack: Vec<(String, usize)> = vec![];
    for c in re.captures_iter(query) {
        let m = c.get(0).unwrap();
        let tags = c.get(1).unwrap().as_str().split("+").collect::<Vec<_>>();

        for tag in tags {
            if stack.last().map(|(top_tag, _)| top_tag.as_str()) == Some(tag) {
                let (_, start) = stack.pop().unwrap();
                let end = m.start();

                spans.insert(
                    tag.to_string(),
                    Span::new(
                        byte_offset_to_loc(query, start),
                        byte_offset_to_loc(query, end),
                    ),
                );
            } else {
                stack.push((tag.to_string(), m.end()));
            }
        }
    }

    if !stack.is_empty() {
        panic!("unbalanced tags");
    }

    spans
}

#[test]
fn test_table_not_found() -> Result<()> {
    let query = "SELECT * FROM /*a*/personx/*a*/";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"table 'personx' not found");
    assert_eq!(diag.span, Some(spans["a"]));
    Ok(())
}

#[test]
fn test_unqualified_column_not_found() -> Result<()> {
    let query = "SELECT /*a*/first_namex/*a*/ FROM person";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"column 'first_namex' not found");
    assert_eq!(diag.span, Some(spans["a"]));
    Ok(())
}

#[test]
fn test_qualified_column_not_found() -> Result<()> {
    let query = "SELECT /*a*/person.first_namex/*a*/ FROM person";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"column 'first_namex' not found in 'person'");
    assert_eq!(diag.span, Some(spans["a"]));
    Ok(())
}

#[test]
fn test_union_wrong_number_of_columns() -> Result<()> {
    let query = "/*whole+left*/SELECT first_name FROM person/*left*/ UNION ALL /*right*/SELECT first_name, last_name FROM person/*right+whole*/";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"UNION queries have different number of columns");
    assert_eq!(diag.span, Some(spans["whole"]));
    assert_snapshot!(diag.notes[0].message, @"this side has 1 fields");
    assert_eq!(diag.notes[0].span, Some(spans["left"]));
    assert_snapshot!(diag.notes[1].message, @"this side has 2 fields");
    assert_eq!(diag.notes[1].span, Some(spans["right"]));
    Ok(())
}

#[test]
fn test_missing_non_aggregate_in_group_by() -> Result<()> {
    let query = "SELECT id, /*a*/first_name/*a*/ FROM person GROUP BY id";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"'person.first_name' must appear in GROUP BY clause because it's not an aggregate expression");
    assert_eq!(diag.span, Some(spans["a"]));
    assert_snapshot!(diag.helps[0].message, @"Either add 'person.first_name' to GROUP BY clause, or use an aggregate function like ANY_VALUE(person.first_name)");
    Ok(())
}

#[test]
fn test_ambiguous_reference() -> Result<()> {
    let query = "SELECT /*a*/first_name/*a*/ FROM person a, person b";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"column 'first_name' is ambiguous");
    assert_eq!(diag.span, Some(spans["a"]));
    assert_snapshot!(diag.notes[0].message, @"possible column a.first_name");
    assert_snapshot!(diag.notes[1].message, @"possible column b.first_name");
    Ok(())
}

#[test]
fn test_incompatible_types_binary_arithmetic() -> Result<()> {
    let query = "SELECT /*whole+left*/id/*left*/ + /*right*/birth_date/*right+whole*/ FROM person";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"expressions have incompatible types");
    assert_eq!(diag.span, Some(spans["whole"]));

    let left_note = diag
        .notes
        .iter()
        .find(|n| n.span == Some(spans["left"]))
        .expect("left note");
    assert_snapshot!(left_note.message, @"has type UInt32");

    let right_note = diag
        .notes
        .iter()
        .find(|n| n.span == Some(spans["right"]))
        .expect("right note");
    assert!(right_note.message.contains("Timestamp"));
    Ok(())
}

#[test]
fn test_field_not_found_suggestion() -> Result<()> {
    let query = "SELECT /*whole*/first_na/*whole*/ FROM person";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"column 'first_na' not found");
    assert_eq!(diag.span, Some(spans["whole"]));
    assert_eq!(diag.notes.len(), 1);

    let mut suggested_fields: Vec<String> = diag
        .notes
        .iter()
        .filter_map(|note| {
            if note.message.starts_with("possible column") {
                Some(note.message.replace("possible column ", ""))
            } else {
                None
            }
        })
        .collect();
    suggested_fields.sort();
    assert_snapshot!(suggested_fields[0], @"person.first_name");
    Ok(())
}

#[test]
fn test_ambiguous_column_suggestion() -> Result<()> {
    let query = "SELECT /*whole*/id/*whole*/ FROM test_decimal, person";
    let spans = get_spans(query);
    let diag = do_query(query);

    assert_snapshot!(diag.message, @"column 'id' is ambiguous");
    assert_eq!(diag.span, Some(spans["whole"]));

    assert_eq!(diag.notes.len(), 2);

    let mut suggested_fields: Vec<String> = diag
        .notes
        .iter()
        .filter_map(|note| {
            if note.message.starts_with("possible column") {
                Some(note.message.replace("possible column ", ""))
            } else {
                None
            }
        })
        .collect();

    suggested_fields.sort();
    assert_eq!(suggested_fields, vec!["person.id", "test_decimal.id"]);

    Ok(())
}

// Removed: test_invalid_function
// (concat function from pruned datafusion_functions crate unavailable for suggestion)

#[test]
fn test_scalar_subquery_multiple_columns() -> Result<(), Box<dyn std::error::Error>> {
    let query = "SELECT (SELECT 1 AS /*x*/x/*x*/, 2 AS /*y*/y/*y*/) AS col";
    let spans = get_spans(query);
    let diag = do_query(query);

    assert_snapshot!(diag.message, @"Too many columns! The subquery should only return one column");

    let expected_span = Some(Span {
        start: spans["x"].start,
        end: spans["y"].end,
    });
    assert_eq!(diag.span, expected_span);
    assert_eq!(
        diag.notes
            .iter()
            .map(|n| (n.message.as_str(), n.span))
            .collect::<Vec<_>>(),
        vec![("Extra column 1", Some(spans["y"]))]
    );
    assert_eq!(
        diag.helps
            .iter()
            .map(|h| h.message.as_str())
            .collect::<Vec<_>>(),
        vec!["Select only one column in the subquery"]
    );

    Ok(())
}

#[test]
fn test_in_subquery_multiple_columns() -> Result<(), Box<dyn std::error::Error>> {
    // This query uses an IN subquery with multiple columns - this should trigger an error
    let query = "SELECT * FROM person WHERE id IN (SELECT /*id*/id/*id*/, /*first*/first_name/*first*/ FROM person)";
    let spans = get_spans(query);
    let diag = do_query(query);

    assert_snapshot!(diag.message, @"Too many columns! The subquery should only return one column");

    let expected_span = Some(Span {
        start: spans["id"].start,
        end: spans["first"].end,
    });
    assert_eq!(diag.span, expected_span);
    assert_eq!(
        diag.notes
            .iter()
            .map(|n| (n.message.as_str(), n.span))
            .collect::<Vec<_>>(),
        vec![("Extra column 1", Some(spans["first"]))]
    );
    assert_eq!(
        diag.helps
            .iter()
            .map(|h| h.message.as_str())
            .collect::<Vec<_>>(),
        vec!["Select only one column in the subquery"]
    );
    Ok(())
}

#[test]
fn test_unary_op_plus_with_column() -> Result<()> {
    // Test with a direct query that references a column with an incompatible type
    let query = "SELECT +/*whole*/first_name/*whole*/ FROM person";
    let spans = get_spans(query);
    let diag = do_query(query);
    assert_snapshot!(diag.message, @"+ cannot be used with Utf8");
    assert_eq!(diag.span, Some(spans["whole"]));
    assert_snapshot!(diag.notes[0].message, @"+ can only be used with numbers, intervals, and timestamps");
    assert_snapshot!(diag.helps[0].message, @"perhaps you need to cast person.first_name");
    Ok(())
}

#[test]
fn test_unary_op_plus_with_non_column() -> Result<()> {
    // create a table with a column of type varchar
    let query = "SELECT +'a'";
    let diag = do_query(query);
    assert_eq!(diag.message, "+ cannot be used with Utf8");
    assert_snapshot!(diag.notes[0].message, @"+ can only be used with numbers, intervals, and timestamps");
    assert_eq!(diag.notes[0].span, None);
    assert_snapshot!(diag.helps[0].message, @r#"perhaps you need to cast Utf8("a")"#);
    assert_eq!(diag.helps[0].span, None);
    assert_eq!(diag.span, None);
    Ok(())
}

#[test]
fn test_syntax_error() -> Result<()> {
    // create a table with a column of type varchar
    let query = "CREATE EXTERNAL TABLE t(c1 int) STORED AS CSV PARTITIONED BY (c1, p1 /*int*/int/*int*/) LOCATION 'foo.csv'";
    let spans = get_spans(query);
    match DFParser::parse_sql(query) {
        Ok(_) => panic!("expected error"),
        Err(err) => match err.diagnostic() {
            Some(diag) => {
                let diag = diag.clone();
                assert_snapshot!(diag.message, @"Expected: ',' or ')' after partition definition, found: int at Line: 1, Column: 77");
                println!("{spans:?}");
                assert_eq!(diag.span, Some(spans["int"]));
                Ok(())
            }
            None => {
                panic!("expected diagnostic")
            }
        },
    }
}

/// The refusal of `sql`, planned as an embedder that collects no spans
/// plans it.
fn refusal(sql: &'static str) -> DataFusionError {
    let statement = DFParserBuilder::new(sql)
        .build()
        .expect("unable to create parser")
        .parse_statement()
        .expect("unable to parse query");
    let context = MockContextProvider {
        state: MockSessionState::default(),
    };
    let sql_to_rel = SqlToRel::new_with_options(&context, ParserOptions::default());
    sql_to_rel.statement_to_plan(statement).expect_err(sql)
}

/// Where the refusal of `sql` is reported, planned as an embedder that
/// collects no spans plans it.
fn refusal_start(sql: &'static str) -> Option<Location> {
    refusal(sql)
        .diagnostic()
        .and_then(|diag| diag.span)
        .map(|span| span.start)
}

/// Where the refusal of `sql` is reported as an embedder reads the place:
/// the refusal's diagnostic, or else the column the binder could not
/// resolve, which keeps where it is written.
fn reference_refusal_start(sql: &'static str) -> Option<Location> {
    let error = refusal(sql);
    let diagnosed = error.diagnostic().and_then(|diag| diag.span);
    let unresolved = match error.find_root() {
        DataFusionError::SchemaError(schema_error, _) => match schema_error.as_ref() {
            SchemaError::FieldNotFound { field, .. }
            | SchemaError::AmbiguousReference { field } => field.spans().first(),
            _ => None,
        },
        _ => None,
    };
    diagnosed.or(unresolved).map(|span| span.start)
}

/// A column no relation in scope has is PostgreSQL's `errorMissingColumn`
/// (42703), and an INSERT or UPDATE target column the table lacks its
/// `checkInsertTargets` / `transformUpdateTargetList` refusal: each is
/// reported where the reference starts whether or not spans are collected,
/// at the line and column PostgreSQL 18 reports, in
/// every clause and whatever else the statement spells the same way. A
/// RETURNING wildcard whose qualifier no FROM item answers to is reported
/// where the qualifier is written.
#[test]
fn an_unknown_column_is_reported_where_its_reference_starts() {
    for (sql, line, column) in [
        ("SELECT nope FROM person", 1, 8),
        ("SELECT NOPE FROM person", 1, 8),
        ("SELECT person.nope FROM person", 1, 8),
        ("SELECT p.nope FROM person AS p", 1, 8),
        ("SELECT id FROM person WHERE nope = 1", 1, 29),
        ("SELECT id FROM person ORDER BY nope", 1, 32),
        ("SELECT id FROM person GROUP BY nope", 1, 32),
        ("SELECT 'nope', nope FROM person", 1, 16),
        ("SELECT (SELECT nope FROM person AS r) FROM person AS p", 1, 16),
        ("SELECT \"Nope\" FROM person", 1, 8),
        ("SELECT person.\"Nope\" FROM person", 1, 8),
        ("SELECT 'é',\n  nope FROM person", 2, 3),
        ("SELECT 'é',\n  person.nope FROM person", 2, 3),
        ("INSERT INTO person (id, nope) VALUES (1, 2)", 1, 25),
        ("INSERT INTO person (id, \"Nope\") VALUES (1, 2)", 1, 25),
        ("UPDATE person SET nope = 1", 1, 19),
        ("UPDATE person SET (id, nope) = (1, 2)", 1, 24),
        (
            "INSERT INTO person (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET nope = 1",
            1,
            67,
        ),
        (
            "INSERT INTO person (id) VALUES (1) \
             ON CONFLICT (id) DO UPDATE SET (age, nope) = (1, 2)",
            1,
            73,
        ),
        ("UPDATE person SET age = nope", 1, 25),
        ("UPDATE person SET age = 1 RETURNING nope", 1, 37),
        ("DELETE FROM person RETURNING person.nope", 1, 30),
        ("DELETE FROM person WHERE nope = 1", 1, 26),
        ("UPDATE person SET age = 1 RETURNING q.*", 1, 37),
        ("UPDATE person SET age = 1 RETURNING id, q.*", 1, 41),
    ] {
        assert_eq!(
            reference_refusal_start(sql),
            Some(Location::new(line, column)),
            "{sql}"
        );
    }
}

/// An INSERT or UPDATE target column the table lacks is refused with
/// PostgreSQL's 42703 and message, which names the relation.
#[test]
fn an_unknown_target_column_names_its_relation() {
    for sql in [
        "INSERT INTO person (id, nope) VALUES (1, 2)",
        "UPDATE person SET nope = 1",
        "UPDATE person SET (id, nope) = (1, 2)",
    ] {
        let error = refusal(sql);
        let DataFusionError::External(external) = error.find_root() else {
            panic!("{sql}: not a SQLSTATE refusal: {error}");
        };
        let refused = external
            .downcast_ref::<DataFusionSqlStateError>()
            .expect("a SQLSTATE refusal");
        assert_eq!(refused.sqlstate, "42703", "{sql}");
        assert_eq!(
            refused.message, "column \"nope\" of relation \"person\" does not exist",
            "{sql}"
        );
    }
}

/// The `INTO` that names the table a statement creates stands in the
/// statement's first SELECT block; one in any other block, or in a query
/// inside the statement, is refused at the table's name, as PostgreSQL 18
/// refuses it.
#[test]
fn an_into_that_creates_no_table_is_refused_at_its_name() {
    let nested = "SELECT ... INTO is not allowed here";
    let later = "INTO is only allowed on first SELECT of UNION/INTERSECT/EXCEPT";
    for (sql, message, column) in [
        ("SELECT * FROM (SELECT 1 AS a INTO t) AS d", nested, 35),
        ("SELECT (SELECT 1 INTO t)", nested, 23),
        ("SELECT 1 WHERE EXISTS (SELECT 1 INTO t)", nested, 38),
        ("WITH w AS (SELECT 1 AS a INTO t) SELECT a FROM w", nested, 31),
        ("CREATE TABLE c AS SELECT 1 AS a INTO t", nested, 38),
        ("INSERT INTO person (id) SELECT 1 INTO t", nested, 39),
        ("SELECT * FROM (SELECT 1 AS a INTO t UNION SELECT 2) AS d", nested, 35),
        ("SELECT 1 AS a UNION SELECT 2 INTO t", later, 35),
        ("SELECT 1 AS a UNION (SELECT 2 INTO t LIMIT 1)", later, 36),
        ("VALUES (1) UNION SELECT 1 INTO t", later, 32),
        ("SELECT 1 AS a INTO s EXCEPT SELECT 2 INTO t", later, 43),
        ("SELECT * FROM (SELECT 1 AS a UNION SELECT 2 INTO t) AS d", later, 50),
    ] {
        let error = refusal(sql);
        let DataFusionError::External(external) = error.find_root() else {
            panic!("{sql}: not a SQLSTATE refusal: {error}");
        };
        let refused = external
            .downcast_ref::<DataFusionSqlStateError>()
            .expect("a SQLSTATE refusal");
        assert_eq!(
            (refused.sqlstate.as_str(), refused.message.as_str()),
            ("42601", message),
            "{sql}"
        );
        assert_eq!(refusal_start(sql), Some(Location::new(1, column)), "{sql}");
    }
}

/// A reference whose qualifier no FROM item answers to is PostgreSQL's
/// `errorMissingRTE`, reported at the first identifier the reference is
/// written with whether or not spans are collected: the line and column
/// PostgreSQL 18 reports, on every path that refuses
/// it (a column whose qualifier names no entry, a wildcard, an entry the
/// reference cannot reach, a VALUES row).
#[test]
fn a_missing_from_entry_is_reported_where_its_reference_starts() {
    for (sql, line, column) in [
        ("SELECT q.id FROM person", 1, 8),
        ("SELECT 1, q.* FROM person", 1, 11),
        ("SELECT (q.*) FROM person", 1, 9),
        ("SELECT s.q.id FROM person", 1, 8),
        ("SELECT s.q.* FROM person", 1, 8),
        ("SELECT person.id, q.id FROM person", 1, 19),
        ("SELECT 'q.id', q.id FROM person", 1, 16),
        ("SELECT \"Q\".id FROM person", 1, 8),
        ("SELECT (SELECT q.id FROM person AS r) FROM person AS p", 1, 16),
        ("SELECT id FROM person AS p WHERE q.id = 1", 1, 34),
        ("SELECT 'é',\n  q.id FROM person", 2, 3),
        ("SELECT 'é',\n  1, q.* FROM person", 2, 6),
        ("SELECT public.person.id FROM public.person e", 1, 8),
        ("SELECT 1, public.person.* FROM public.person e", 1, 11),
        ("SELECT * FROM (VALUES (q.*)) v(x)", 1, 24),
    ] {
        assert_eq!(
            refusal_start(sql),
            Some(Location::new(line, column)),
            "{sql}"
        );
    }
}

/// PostgreSQL checks a call's argument notation before it looks the routine
/// up: the refusal names no routine, and is reported at the argument at
/// fault, a repeated name at the name. The places are PostgreSQL 18's.
#[test]
fn malformed_argument_notation_is_reported_at_the_argument_at_fault() {
    let positional = "positional argument cannot follow named argument";
    let repeated = "argument name \"a\" used more than once";
    for (sql, message, column) in [
        ("SELECT nosuch(a => 1, 2)", positional, 23),
        ("SELECT nosuch(a => 1, (2))", positional, 24),
        ("SELECT nosuch(a => 1, 2, a => 3)", positional, 23),
        ("SELECT nosuch(a => 1, a => 2)", repeated, 23),
        ("SELECT nosuch(a => 1, b => 2, A => 3)", repeated, 31),
        ("SELECT nosuch(a => 1, a => 3, 2)", repeated, 23),
        ("SELECT * FROM nosuch(a => 1, 2)", positional, 30),
        ("SELECT * FROM nosuch(a => 1, A => 2)", repeated, 30),
    ] {
        let error = refusal(sql);
        let DataFusionError::External(external) = error.find_root() else {
            panic!("{sql}: not a SQLSTATE refusal: {error}");
        };
        let refused = external
            .downcast_ref::<DataFusionSqlStateError>()
            .expect("a SQLSTATE refusal");
        assert_eq!(refused.sqlstate, "42601", "{sql}");
        assert_eq!(refused.message, message, "{sql}");
        assert_eq!(refusal_start(sql), Some(Location::new(1, column)), "{sql}");
    }
    // PostgreSQL analyzes every argument before it judges the notation.
    for (sql, column) in [
        ("SELECT nosuch(a => nocol, 2)", 20),
        ("SELECT nosuch(a => 1, nocol)", 23),
        ("SELECT * FROM nosuch(a => nocol, 2)", 27),
    ] {
        assert!(refusal(sql).to_string().contains("nocol"), "{sql}");
        assert_eq!(
            reference_refusal_start(sql),
            Some(Location::new(1, column)),
            "{sql}"
        );
    }
}
