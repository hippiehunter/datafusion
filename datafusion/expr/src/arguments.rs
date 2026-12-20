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

//! Argument resolution logic for named function parameters

use crate::Expr;
use datafusion_common::{
    Diagnostic, Result, ScalarValue, Span, plan_err, sqlstate_datafusion_err,
};
use datafusion_common::refusal_err;
use std::collections::HashMap;

/// Resolves function arguments, handling named and positional notation.
///
/// This function validates and reorders arguments to match the function's parameter names
/// when named arguments are used.
///
/// # Rules
/// - All positional arguments must come before named arguments
/// - Named arguments can be in any order after positional arguments
/// - Parameter names follow SQL identifier rules: unquoted names are case-insensitive
///   (normalized to lowercase), quoted names are case-sensitive
/// - No duplicate parameter names allowed
///
/// # Arguments
/// * `param_names` - The function's parameter names in order
/// * `args` - The argument expressions
/// * `arg_names` - Optional parameter name for each argument
///
/// # Returns
/// A vector of expressions in the correct order matching the parameter names
///
/// # Examples
/// ```text
/// Given parameters ["a", "b", "c"]
/// And call: func(10, c => 30, b => 20)
/// Returns: [Expr(10), Expr(20), Expr(30)]
/// ```
pub fn resolve_function_arguments(
    param_names: &[String],
    param_defaults: Option<&[Option<ScalarValue>]>,
    args: Vec<Expr>,
    arg_names: Vec<Option<String>>,
) -> Result<Vec<Expr>> {
    if args.len() != arg_names.len() {
        return plan_err!(
            "Internal error: args length ({}) != arg_names length ({})",
            args.len(),
            arg_names.len()
        );
    }

    // Check if all arguments are positional (fast path)
    if arg_names.iter().all(|name| name.is_none()) {
        return Ok(args);
    }

    check_argument_notation(&arg_names, &[])?;

    reorder_named_arguments(param_names, param_defaults, args, arg_names)
}

/// The first argument that breaks the notation of a call, positional
/// arguments and then named ones with no name written twice, and PostgreSQL's
/// message for it. `arg_names` holds the name each argument is written with.
pub fn argument_notation_fault(arg_names: &[Option<String>]) -> Option<(usize, String)> {
    let first_named = arg_names.iter().position(Option::is_some)?;
    (first_named + 1..arg_names.len()).find_map(|position| match &arg_names[position] {
        None => Some((
            position,
            "positional argument cannot follow named argument".to_string(),
        )),
        Some(name) => arg_names[first_named..position]
            .iter()
            .flatten()
            .any(|earlier| earlier == name)
            .then(|| {
                (
                    position,
                    format!("argument name \"{name}\" used more than once"),
                )
            }),
    })
}

/// Refuse a call whose arguments break the notation of a call
/// ([`argument_notation_fault`]). PostgreSQL's `ParseFuncOrColumn` makes the
/// check for every kind of routine before it looks one up, and reports the
/// argument at fault: `arg_spans` says where each argument is written, as far
/// as the caller knows.
pub fn check_argument_notation(
    arg_names: &[Option<String>],
    arg_spans: &[Option<Span>],
) -> Result<()> {
    let Some((position, message)) = argument_notation_fault(arg_names) else {
        return Ok(());
    };
    let span = arg_spans.get(position).copied().flatten();
    Err(sqlstate_datafusion_err("42601", message.as_str())
        .with_diagnostic(Diagnostic::new_error(message, span)))
}

/// Reorders arguments based on named parameters to match signature order
fn reorder_named_arguments(
    param_names: &[String],
    param_defaults: Option<&[Option<ScalarValue>]>,
    args: Vec<Expr>,
    arg_names: Vec<Option<String>>,
) -> Result<Vec<Expr>> {
    // Build HashMap for O(1) parameter name lookups
    let param_index_map: HashMap<&str, usize> = param_names
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.as_str(), idx))
        .collect();

    let positional_count = arg_names.iter().filter(|n| n.is_none()).count();

    // Capture args length before consuming the vector
    let args_len = args.len();

    let expected_arg_count = param_names.len();

    if positional_count > expected_arg_count {
        return refusal_err!("42883",
            "Too many positional arguments: expected at most {}, got {}",
            expected_arg_count,
            positional_count
        );
    }

    let mut result: Vec<Option<Expr>> = vec![None; expected_arg_count];

    for (i, (arg, arg_name)) in args.into_iter().zip(arg_names).enumerate() {
        if let Some(name) = arg_name {
            // Named argument - O(1) lookup in HashMap
            let param_index =
                param_index_map.get(name.as_str()).copied().ok_or_else(|| {
                    datafusion_common::refusal_datafusion_err!("42883",
                        "Unknown parameter name '{}'. Valid parameters are: [{}]",
                        name,
                        param_names.join(", ")
                    )
                })?;

            if result[param_index].is_some() {
                // No name is written twice, so a positional argument filled
                // the slot: no declaration accepts this argument list.
                return refusal_err!("42883",
                    "Parameter '{}' is already supplied positionally at position {}",
                    name,
                    param_index + 1
                );
            }

            result[param_index] = Some(arg);
        } else {
            result[i] = Some(arg);
        }
    }

    // Only require parameters up to the number of arguments provided (supports optional parameters)
    // Every parameter up to the last one supplied must have a value: the
    // call supplied it, or the function declares a default for it.
    let last_supplied = result
        .iter()
        .rposition(|slot| slot.is_some())
        .map_or(0, |index| index + 1);
    let required_count = last_supplied.max(args_len);
    for (i, slot) in result.iter_mut().enumerate().take(required_count) {
        if slot.is_none() {
            let default = param_defaults
                .and_then(|defaults| defaults.get(i))
                .and_then(|default| default.as_ref());
            match default {
                Some(value) => *slot = Some(Expr::Literal(value.clone(), None)),
                None => {
                    return refusal_err!("42883", "Missing required parameter '{}'", param_names[i]);
                }
            }
        }
    }

    Ok(result.into_iter().take(required_count).flatten().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lit;

    #[test]
    fn test_all_positional() {
        let param_names = vec!["a".to_string(), "b".to_string()];

        let args = vec![lit(1), lit("hello")];
        let arg_names = vec![None, None];

        let result =
            resolve_function_arguments(&param_names, None, args.clone(), arg_names)
                .unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_all_named() {
        let param_names = vec!["a".to_string(), "b".to_string()];

        let args = vec![lit(1), lit("hello")];
        let arg_names = vec![Some("a".to_string()), Some("b".to_string())];

        let result =
            resolve_function_arguments(&param_names, None, args, arg_names).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_named_reordering() {
        let param_names = vec!["a".to_string(), "b".to_string(), "c".to_string()];

        // Call with: func(c => 3.0, a => 1, b => "hello")
        let args = vec![lit(3.0), lit(1), lit("hello")];
        let arg_names = vec![
            Some("c".to_string()),
            Some("a".to_string()),
            Some("b".to_string()),
        ];

        let result =
            resolve_function_arguments(&param_names, None, args, arg_names).unwrap();

        // Should be reordered to [a, b, c] = [1, "hello", 3.0]
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], lit(1));
        assert_eq!(result[1], lit("hello"));
        assert_eq!(result[2], lit(3.0));
    }

    #[test]
    fn test_mixed_positional_and_named() {
        let param_names = vec!["a".to_string(), "b".to_string(), "c".to_string()];

        // Call with: func(1, c => 3.0, b => "hello")
        let args = vec![lit(1), lit(3.0), lit("hello")];
        let arg_names = vec![None, Some("c".to_string()), Some("b".to_string())];

        let result =
            resolve_function_arguments(&param_names, None, args, arg_names).unwrap();

        // Should be reordered to [a, b, c] = [1, "hello", 3.0]
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], lit(1));
        assert_eq!(result[1], lit("hello"));
        assert_eq!(result[2], lit(3.0));
    }

    #[test]
    fn test_positional_after_named_error() {
        let param_names = vec!["a".to_string(), "b".to_string()];

        // Call with: func(a => 1, "hello") - ERROR
        let args = vec![lit(1), lit("hello")];
        let arg_names = vec![Some("a".to_string()), None];

        let result = resolve_function_arguments(&param_names, None, args, arg_names);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("positional argument cannot follow named argument")
        );
    }

    #[test]
    fn test_unknown_parameter_name() {
        let param_names = vec!["a".to_string(), "b".to_string()];

        // Call with: func(x => 1, b => "hello") - ERROR
        let args = vec![lit(1), lit("hello")];
        let arg_names = vec![Some("x".to_string()), Some("b".to_string())];

        let result = resolve_function_arguments(&param_names, None, args, arg_names);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Unknown parameter")
        );
    }

    #[test]
    fn test_duplicate_parameter_name() {
        let param_names = vec!["a".to_string(), "b".to_string()];

        // Call with: func(a => 1, a => 2) - ERROR
        let args = vec![lit(1), lit(2)];
        let arg_names = vec![Some("a".to_string()), Some("a".to_string())];

        let result = resolve_function_arguments(&param_names, None, args, arg_names);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("argument name \"a\" used more than once")
        );
    }

    #[test]
    fn a_fault_of_the_notation_is_the_first_argument_at_fault() {
        let name = |name: &str| Some(name.to_string());
        for (arg_names, fault) in [
            (vec![], None),
            (vec![None, None], None),
            (vec![None, name("b"), name("a")], None),
            (vec![name("a"), name("A")], None),
            (vec![name("a"), None, name("a")], Some((1, "positional"))),
            (vec![name("a"), name("a"), None], Some((1, "\"a\""))),
            (
                vec![None, name("b"), name("c"), name("b")],
                Some((3, "\"b\"")),
            ),
        ] {
            let found = argument_notation_fault(&arg_names);
            assert_eq!(
                found.as_ref().map(|(position, _)| *position),
                fault.map(|(position, _)| position),
                "{arg_names:?}"
            );
            if let (Some((_, message)), Some((_, part))) = (found, fault) {
                assert!(message.contains(part), "{message}");
            }
        }
    }

    #[test]
    fn test_missing_required_parameter() {
        let param_names = vec!["a".to_string(), "b".to_string(), "c".to_string()];

        // Call with: func(a => 1, c => 3.0) - missing 'b'
        let args = vec![lit(1), lit(3.0)];
        let arg_names = vec![Some("a".to_string()), Some("c".to_string())];

        let result = resolve_function_arguments(&param_names, None, args, arg_names);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Missing required parameter")
        );
    }
}
