//! AST preprocessing pass that strips unreferenced capture groups from `REGEXP_EXTRACT` patterns.
//!
//! Rust's `regex` engine tracks start/end byte offsets for every capturing group in a compiled
//! pattern even if the caller never reads them, and supports no backreferences. Converting unused
//! capturing groups `(...)` / `(?<name>...)` into non-capturing `(?:...)` preserves match
//! semantics while reducing NFA capture-slot overhead, `CaptureLocations` size, and shared
//! Cranelift stack-slot size.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};

use regex_syntax::ast::parse::Parser;
use regex_syntax::ast::print::Printer;
use regex_syntax::ast::{Ast, Flags, GroupKind, Span};

use crate::ast::{Function, Literal, UntypedExpr};

/// Rewrites `REGEXP_EXTRACT` nodes in `expr` so that capture groups never referenced for a given
/// pattern are converted to non-capturing `(?:...)` groups and the remaining capture indices are
/// remapped densely (`1..=k`).
///
/// Returns `Cow::Borrowed(expr)` without cloning when no capture group can be stripped.
pub(crate) fn strip_unused_regexp_captures(expr: &UntypedExpr) -> Cow<'_, UntypedExpr> {
    let mut used_by_pattern: HashMap<&str, BTreeSet<u64>> = HashMap::new();
    collect_used_groups(expr, &mut used_by_pattern);

    let mut stripped: HashMap<&str, (String, &BTreeSet<u64>)> = HashMap::new();
    for (pattern, used_groups) in &used_by_pattern {
        if let Some(rewritten) = strip_pattern(pattern, used_groups) {
            stripped.insert(*pattern, (rewritten, used_groups));
        }
    }
    if stripped.is_empty() {
        return Cow::Borrowed(expr);
    }

    let mut owned = expr.clone();
    rewrite_expr(&mut owned, &stripped);
    Cow::Owned(owned)
}

/// Extracts `(pattern, capture_index)` from a well-formed `REGEXP_EXTRACT` call.
fn regexp_extract_parts(args: &[UntypedExpr]) -> Option<(&str, u64)> {
    if !(2..=3).contains(&args.len()) {
        return None;
    }
    let UntypedExpr::Literal(Literal::String(pattern)) = &args[1] else {
        return None;
    };
    let capture_index = match args.get(2) {
        None => 0,
        Some(UntypedExpr::Literal(Literal::U64(index))) => *index,
        Some(_) => return None,
    };
    Some((pattern.as_ref(), capture_index))
}

fn collect_used_groups<'a>(
    expr: &'a UntypedExpr,
    used_by_pattern: &mut HashMap<&'a str, BTreeSet<u64>>,
) {
    let UntypedExpr::FnCall { function, args } = expr else {
        return;
    };
    for arg in args {
        collect_used_groups(arg, used_by_pattern);
    }
    if *function == Function::RegexpExtract
        && let Some((pattern, capture_index)) = regexp_extract_parts(args)
    {
        let used = used_by_pattern.entry(pattern).or_default();
        if capture_index > 0 {
            used.insert(capture_index);
        }
    }
}

/// Strips capture groups not in `used` from `pattern` by rewriting unused capturing AST nodes to
/// non-capturing `(?:...)` groups and printing the modified AST back.
///
/// Returns `None` if `pattern` fails to parse (leaving it for `Regex::new` to report the original
/// pattern in `CompileError::InvalidRegex`) or if every capture group in `pattern` is already used.
fn strip_pattern(pattern: &str, used: &BTreeSet<u64>) -> Option<String> {
    let mut ast = Parser::new().parse(pattern).ok()?;
    if !strip_ast(&mut ast, used) {
        return None;
    }
    let mut out = String::with_capacity(pattern.len());
    Printer::new().print(&ast, &mut out).ok()?;
    Some(out)
}

fn strip_ast(ast: &mut Ast, used: &BTreeSet<u64>) -> bool {
    match ast {
        Ast::Empty(_)
        | Ast::Flags(_)
        | Ast::Literal(_)
        | Ast::Dot(_)
        | Ast::Assertion(_)
        | Ast::ClassUnicode(_)
        | Ast::ClassPerl(_)
        | Ast::ClassBracketed(_) => false,
        Ast::Repetition(rep) => strip_ast(&mut rep.ast, used),
        Ast::Group(group) => {
            let index = match &group.kind {
                GroupKind::CaptureIndex(index) => Some(u64::from(*index)),
                GroupKind::CaptureName { name, .. } => Some(u64::from(name.index)),
                GroupKind::NonCapturing(_) => None,
            };
            let stripped_here = index.is_some_and(|idx| !used.contains(&idx));
            if stripped_here {
                // Keep the group wrapper as `(?:...)` to preserve alternation precedence,
                // quantifiers, and inline flag scoping.
                group.kind = GroupKind::NonCapturing(Flags {
                    span: Span::splat(group.span.start),
                    items: Vec::new(),
                });
            }
            strip_ast(&mut group.ast, used) || stripped_here
        }
        Ast::Alternation(alt) => {
            let mut stripped = false;
            for child in &mut alt.asts {
                stripped |= strip_ast(child, used);
            }
            stripped
        }
        Ast::Concat(concat) => {
            let mut stripped = false;
            for child in &mut concat.asts {
                stripped |= strip_ast(child, used);
            }
            stripped
        }
    }
}

fn rewrite_expr(expr: &mut UntypedExpr, stripped: &HashMap<&str, (String, &BTreeSet<u64>)>) {
    let UntypedExpr::FnCall { function, args } = expr else {
        return;
    };
    for arg in args.iter_mut() {
        rewrite_expr(arg, stripped);
    }
    if *function != Function::RegexpExtract {
        return;
    }
    let Some((new_pattern, new_index)) =
        regexp_extract_parts(args).and_then(|(pattern, capture_index)| {
            let (new_pattern, used) = stripped.get(pattern)?;
            let new_index =
                (capture_index > 0).then(|| used.range(..=capture_index).count() as u64);
            Some((new_pattern.as_str(), new_index))
        })
    else {
        return;
    };
    args[1] = UntypedExpr::literal(new_pattern);
    if let Some(new_index) = new_index {
        args[2] = UntypedExpr::literal(new_index);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use proptest::prelude::*;
    use regex::Regex;

    use super::*;
    use crate::ast::deserialize;
    use crate::compile::compile;
    use crate::types::{VarType, VariableValue};

    #[test]
    fn test_borrows_when_nothing_to_strip() {
        let expr = deserialize(r#"(ADD a 1u64)"#).unwrap();
        assert!(matches!(
            strip_unused_regexp_captures(&expr),
            Cow::Borrowed(_)
        ));

        let expr = deserialize(
            r#"(ADD (REGEXP_EXTRACT s "(\\d+)-(\\d+)" 1u64) (REGEXP_EXTRACT s "(\\d+)-(\\d+)" 2u64))"#,
        )
        .unwrap();
        assert!(matches!(
            strip_unused_regexp_captures(&expr),
            Cow::Borrowed(_)
        ));

        let expr = deserialize(r#"(REGEXP_EXTRACT s "(?:a)(?:b)" 0u64)"#).unwrap();
        assert!(matches!(
            strip_unused_regexp_captures(&expr),
            Cow::Borrowed(_)
        ));
    }

    #[test]
    fn test_strips_unused_and_remaps_indices() {
        let expr = deserialize(
            r#"(CONCAT "-" "false"
                (REGEXP_EXTRACT s "(?<g1>[a-z]+)-(?<g2>\\d+)-(?<g3>[a-z]+)-(?<g4>\\d+)" 2u64)
                (REGEXP_EXTRACT s "(?<g1>[a-z]+)-(?<g2>\\d+)-(?<g3>[a-z]+)-(?<g4>\\d+)" 4u64))"#,
        )
        .unwrap();
        let rewritten = strip_unused_regexp_captures(&expr);
        assert!(matches!(rewritten, Cow::Owned(_)));
        assert_eq!(
            crate::ast::serialize(&rewritten),
            r#"(CONCAT "-" "false" (REGEXP_EXTRACT s "(?:[a-z]+)-(?<g2>\\d+)-(?:[a-z]+)-(?<g4>\\d+)" 1u64) (REGEXP_EXTRACT s "(?:[a-z]+)-(?<g2>\\d+)-(?:[a-z]+)-(?<g4>\\d+)" 2u64))"#
        );

        let var_types = HashMap::from([("s", VarType::Str)]);
        let mut compiled = compile(&expr, &var_types).unwrap().context();
        assert_eq!(
            unsafe {
                compiled
                    .call(&[VariableValue::some("aa-11-bb-22")])
                    .as_str()
            },
            Some("11-22")
        );
    }

    #[test]
    fn test_group_zero_strips_all_captures() {
        let expr = deserialize(r#"(REGEXP_EXTRACT s "(foo)|(bar)")"#).unwrap();
        let rewritten = strip_unused_regexp_captures(&expr);
        assert_eq!(
            crate::ast::serialize(&rewritten),
            r#"(REGEXP_EXTRACT s "(?:foo)|(?:bar)")"#
        );

        let var_types = HashMap::from([("s", VarType::Str)]);
        let mut compiled = compile(&expr, &var_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("xxbar")]).as_str() },
            Some("bar")
        );
    }

    #[test]
    fn test_nested_captures_flags_and_verbose_mode() {
        // Nested groups: 1 = ((a)(b)), 2 = (a), 3 = (b), 4 = (c). Keep only 2 and 4.
        let pattern = r#"((a)(b))(c)"#;
        let used = BTreeSet::from([2, 4]);
        let stripped = strip_pattern(pattern, &used).unwrap();
        assert_eq!(stripped, "(?:(a)(?:b))(c)");

        // Inline flag scoping preserved when outer group becomes non-capturing.
        let pattern = r#"((?i)foo)(bar)"#;
        let used = BTreeSet::from([2]);
        let stripped = strip_pattern(pattern, &used).unwrap();
        let orig = Regex::new(pattern).unwrap();
        let next = Regex::new(&stripped).unwrap();
        assert_eq!(next.captures_len(), 2);
        for input in ["FOObar", "FOOBAR", "foobar"] {
            assert_eq!(
                orig.captures(input)
                    .and_then(|c| c.get(2))
                    .map(|m| m.as_str()),
                next.captures(input)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str()),
                "mismatch on {input:?}"
            );
        }

        // Verbose mode (?x) with comments.
        let pattern = "(?x)\n(foo) # first\n(bar) # second";
        let used = BTreeSet::from([2]);
        let stripped = strip_pattern(pattern, &used).unwrap();
        let orig = Regex::new(pattern).unwrap();
        let next = Regex::new(&stripped).unwrap();
        assert_eq!(next.captures_len(), 2);
        assert_eq!(
            orig.captures("foobar")
                .and_then(|c| c.get(2))
                .map(|m| m.as_str()),
            next.captures("foobar")
                .and_then(|c| c.get(1))
                .map(|m| m.as_str()),
        );
    }

    #[test]
    fn test_python_named_groups_literal_parens_and_utf8_offsets() {
        // `(?P<name>...)` opener range ends right after `>`.
        let pattern = r#"(?P<first>[a-z]+)-(?P<second>\d+)"#;
        let stripped = strip_pattern(pattern, &BTreeSet::from([2])).unwrap();
        assert_eq!(stripped, r#"(?:[a-z]+)-(?P<second>\d+)"#);

        // Escaped `(` and character-class `[(]` are not groups and stay untouched.
        let pattern = r#"\([(](unused)(\d+)\)"#;
        let stripped = strip_pattern(pattern, &BTreeSet::from([2])).unwrap();
        assert_eq!(stripped, r#"\([(](?:unused)(\d+)\)"#);
        let next = Regex::new(&stripped).unwrap();
        assert_eq!(
            next.captures("((unused42)")
                .and_then(|c| c.get(1))
                .map(|m| m.as_str()),
            Some("42")
        );

        // Multi-byte UTF-8 before a stripped group uses byte offsets cleanly.
        let pattern = r#"café-🚀-(?P<drop>[a-z]+)-(?<keep>\d+)"#;
        let stripped = strip_pattern(pattern, &BTreeSet::from([2])).unwrap();
        assert_eq!(stripped, r#"café-🚀-(?:[a-z]+)-(?<keep>\d+)"#);
        let next = Regex::new(&stripped).unwrap();
        assert_eq!(
            next.captures("café-🚀-abc-99")
                .and_then(|c| c.get(1))
                .map(|m| m.as_str()),
            Some("99")
        );
    }

    #[test]
    fn test_invalid_pattern_preserves_original_in_error() {
        let expr = deserialize(r#"(REGEXP_EXTRACT s "(unclosed" 1u64)"#).unwrap();
        assert!(matches!(
            strip_unused_regexp_captures(&expr),
            Cow::Borrowed(_)
        ));
        let var_types = HashMap::from([("s", VarType::Str)]);
        let err = compile(&expr, &var_types).err().unwrap();
        assert!(err.to_string().contains("(unclosed"), "{err}");
    }

    #[test]
    fn test_nested_regexp_extract_in_haystack() {
        let expr = deserialize(
            r#"(REGEXP_EXTRACT (REGEXP_EXTRACT s "(x)(y:123)" 2u64) "(y):(\\d+)" 2u64)"#,
        )
        .unwrap();
        let var_types = HashMap::from([("s", VarType::Str)]);
        let mut compiled = compile(&expr, &var_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("xy:123")]).as_str() },
            Some("123")
        );
    }

    #[test]
    fn test_sparse_high_indices_collapse_and_deduplicate() {
        let empty_groups = "()".repeat(70);
        let pattern = format!(r#"{empty_groups}(\\d+)-(\\d+)"#);
        let expr = deserialize(&format!(
            r#"(ADD (REGEXP_EXTRACT s "{pattern}" 71u64) (REGEXP_EXTRACT s "{pattern}" 72u64))"#
        ))
        .unwrap();
        let rewritten = strip_unused_regexp_captures(&expr);
        // 70 unused groups become non-capturing, and 71/72 remap to 1/2 (well within the
        // 64-group shared stack-slot cap).
        let serialized = crate::ast::serialize(&rewritten);
        assert!(
            serialized.contains("1u64") && serialized.contains("2u64"),
            "{serialized}"
        );

        let var_types = HashMap::from([("s", VarType::Str)]);
        let mut compiled = compile(&expr, &var_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("12-30")]).as_f64() },
            Some(42.0)
        );
    }

    fn arb_atom() -> impl Strategy<Value = &'static str> {
        prop_oneof![
            Just("a"),
            Just("b"),
            Just("[a-c]+"),
            Just("\\d+"),
            Just("(a|b)"),
            Just("((?i)a)"),
            Just("(a)?"),
            Just("((a)(b))"),
            Just("(?<NAME>a|b)+"),
            Just("(?P<NAME>a|b)"),
        ]
    }

    proptest! {
        #[test]
        fn proptest_strip_pattern_matches_original(
            parts in prop::collection::vec(arb_atom(), 1..=5),
            mask in 0u32..64,
            input in "[aAbB0-9]{0,12}",
        ) {
            let pattern: String = parts
                .iter()
                .enumerate()
                .map(|(i, part)| part.replace("NAME", &format!("n{i}")))
                .collect();
            let orig = Regex::new(&pattern).unwrap();
            let num_caps = orig.captures_len() as u64;
            let mut used = BTreeSet::new();
            for idx in 1..num_caps {
                if (mask & (1u32 << ((idx - 1) % 31))) != 0 {
                    used.insert(idx);
                }
            }
            let Some(stripped) = strip_pattern(&pattern, &used) else {
                return Ok(());
            };
            let next = Regex::new(&stripped).unwrap();
            prop_assert_eq!(next.captures_len(), used.len() + 1);

            let orig_caps = orig.captures(&input);
            let next_caps = next.captures(&input);
            prop_assert_eq!(orig_caps.is_some(), next_caps.is_some());
            if let (Some(orig_caps), Some(next_caps)) = (orig_caps, next_caps) {
                prop_assert_eq!(
                    orig_caps.get(0).map(|m| m.range()),
                    next_caps.get(0).map(|m| m.range()),
                );
                for &old_idx in &used {
                    let new_idx = used.range(..=old_idx).count();
                    prop_assert_eq!(
                        orig_caps.get(old_idx as usize).map(|m| m.range()),
                        next_caps.get(new_idx).map(|m| m.range()),
                    );
                }
            }
        }
    }
}
