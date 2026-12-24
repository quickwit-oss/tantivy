//! Specialized execution engines for `REGEXP_EXTRACT` patterns.
//!
//! Three tiers are selected at compile time from the parsed `regex_syntax::hir::Hir`:
//!
//! 1. [`DelimitedMatcher`]: single-pass SIMD (`memmem` + `memchr`/`memchr2`/`memchr3`) extractor
//!    for patterns composed strictly of literals, optional start/end anchors (`^`/`\A`, `$`/`\z`),
//!    top-level capture groups, and greedy negated ASCII byte classes (`[^c]+`, `[^c1c2]+`, etc.)
//!    whose following literal starts with one of the excluded bytes (making backtracking
//!    impossible). Covers common log extraction shapes such as
//!    `https://(?<domain>[^/]+)/(?<ver>[^/]+)/(?<path>[^/?]+)`.
//! 2. [`PrefixedOnePassMatcher`]: drives `regex_automata::dfa::onepass::DFA::try_search_slots`
//!    anchored directly at byte 0 (for `^`/`\A`-anchored patterns) or at each `memmem` occurrence
//!    of a required literal prefix, skipping the unanchored hybrid forward+reverse DFA passes.
//! 3. `regex_automata::meta::Regex`: general fallback with per-`EvalContext` `meta::Cache` (zero
//!    cross-thread pool contention).

use memchr::memmem::Finder;
use memchr::{memchr, memchr2, memchr3};
use regex_automata::dfa::onepass;
use regex_automata::meta::{self, Regex as MetaRegex};
use regex_automata::nfa::thompson;
use regex_automata::util::captures::Captures;
use regex_automata::util::primitives::NonMaxUsize;
use regex_automata::util::syntax;
use regex_automata::{Anchored, Input, MatchKind};
use regex_syntax::hir::{Class, Hir, HirKind, Look};

use super::CompileError;

/// Maximum OnePass DFA memory budget (matches `regex_automata::meta::Config` default).
const ONEPASS_SIZE_LIMIT: usize = 2 * 1024 * 1024;
/// Maximum pattern length eligible for [`DelimitedMatcher`] so pathological huge patterns still
/// go through `regex::Regex` size-limit checks.
const DELIMITED_MAX_PATTERN_LEN: usize = 65_536;

/// A single bytecode instruction executed by [`DelimitedMatcher`].
#[derive(Debug)]
enum DelimitedOp {
    /// Matches an exact UTF-8 byte sequence at the current cursor.
    Literal(Box<[u8]>),
    /// Greedily consumes bytes until the first byte in `excluded[..excluded_len]` (all ASCII
    /// `<= 0x7F`, so stopping on any of them is always on a valid UTF-8 codepoint boundary) or
    /// end-of-haystack. Fails if fewer than `min_len` bytes are consumed.
    NegatedAsciiRun {
        excluded: [u8; 3],
        excluded_len: u8,
        min_len: usize,
    },
    /// Records the start offset of 1-based capture group `group_index`.
    StartGroup(usize),
    /// Records the end offset of 1-based capture group `group_index`.
    EndGroup(usize),
}

/// Single-pass SIMD extractor for non-backtracking literal + negated-ASCII-class patterns.
#[derive(Debug)]
pub(crate) struct DelimitedMatcher {
    anchored_start: bool,
    anchored_end: bool,
    /// When `!anchored_start`, the required non-empty leading literal used to locate candidate
    /// match starts via `memmem`.
    prefix_finder: Option<Finder<'static>>,
    /// Byte length of the leading literal matched by `prefix_finder` (or `0` when
    /// `anchored_start`).
    prefix_len: usize,
    /// Index in `ops` of the leading `Literal` already verified by `prefix_finder` (skipped when
    /// starting from a `prefix_finder` hit).
    prefix_op_index: usize,
    ops: Box<[DelimitedOp]>,
    captures_len: usize,
}

impl DelimitedMatcher {
    fn try_from_hir(pattern: &str, hir: &Hir) -> Option<Self> {
        if pattern.len() > DELIMITED_MAX_PATTERN_LEN {
            return None;
        }
        let mut flat = Vec::new();
        let mut anchored_start = false;
        let mut anchored_end = false;
        let mut max_group = 0usize;
        let mut seen_consuming = false;

        flatten_delimited_hir(
            hir,
            &mut flat,
            &mut anchored_start,
            &mut anchored_end,
            &mut max_group,
            &mut seen_consuming,
        )?;

        // Merge adjacent `Literal` ops that are not separated by a capture boundary.
        let mut ops: Vec<DelimitedOp> = Vec::with_capacity(flat.len());
        for op in flat {
            match (ops.last_mut(), op) {
                (Some(DelimitedOp::Literal(prev)), DelimitedOp::Literal(next)) => {
                    let mut merged = Vec::with_capacity(prev.len() + next.len());
                    merged.extend_from_slice(prev);
                    merged.extend_from_slice(&next);
                    *prev = merged.into_boxed_slice();
                }
                (_, op) => ops.push(op),
            }
        }

        // Verify the non-backtracking invariant: every `NegatedAsciiRun` must be followed either
        // by end-of-pattern or by a non-empty `Literal` whose first byte is in `excluded`.
        for i in 0..ops.len() {
            let DelimitedOp::NegatedAsciiRun {
                excluded,
                excluded_len,
                ..
            } = ops[i]
            else {
                continue;
            };
            let excluded_slice = &excluded[..excluded_len as usize];
            let next_consuming = ops[i + 1..].iter().find(|op| {
                matches!(
                    op,
                    DelimitedOp::Literal(_) | DelimitedOp::NegatedAsciiRun { .. }
                )
            });
            match next_consuming {
                None => {}
                Some(DelimitedOp::Literal(lit)) if !lit.is_empty() => {
                    if !excluded_slice.contains(&lit[0]) {
                        return None;
                    }
                }
                _ => return None,
            }
        }

        let captures_len = max_group + 1;

        if anchored_start {
            return Some(Self {
                anchored_start: true,
                anchored_end,
                prefix_finder: None,
                prefix_len: 0,
                prefix_op_index: usize::MAX,
                ops: ops.into_boxed_slice(),
                captures_len,
            });
        }

        // Unanchored patterns must begin with a non-empty literal (possibly preceded only by
        // `StartGroup` markers) so `memmem` can visit every candidate match start in exact
        // leftmost-first order.
        let prefix_op_index = ops.iter().position(|op| {
            matches!(
                op,
                DelimitedOp::Literal(_) | DelimitedOp::NegatedAsciiRun { .. }
            )
        })?;
        let DelimitedOp::Literal(ref prefix) = ops[prefix_op_index] else {
            return None;
        };
        if prefix.is_empty() {
            return None;
        }
        let prefix_len = prefix.len();
        let prefix_finder = Finder::new(prefix.as_ref()).into_owned();

        Some(Self {
            anchored_start: false,
            anchored_end,
            prefix_finder: Some(prefix_finder),
            prefix_len,
            prefix_op_index,
            ops: ops.into_boxed_slice(),
            captures_len,
        })
    }

    #[inline]
    pub(crate) fn captures_len(&self) -> usize {
        self.captures_len
    }

    #[inline]
    pub(crate) fn search(&self, haystack: &str, slots: &mut [Option<usize>]) -> bool {
        let bytes = haystack.as_bytes();
        if self.anchored_start {
            return self.try_match_at(bytes, 0, false, slots);
        }
        let finder = self
            .prefix_finder
            .as_ref()
            .expect("unanchored DelimitedMatcher always has a prefix_finder");
        let mut search_from = 0;
        while let Some(rel) = finder.find(&bytes[search_from..]) {
            let start = search_from + rel;
            if self.try_match_at(bytes, start, true, slots) {
                return true;
            }
            search_from = start + 1;
        }
        false
    }

    #[inline(always)]
    fn try_match_at(
        &self,
        bytes: &[u8],
        start: usize,
        skip_prefix_op: bool,
        slots: &mut [Option<usize>],
    ) -> bool {
        let mut pos = start;
        for (op_idx, op) in self.ops.iter().enumerate() {
            match op {
                DelimitedOp::Literal(lit) => {
                    if skip_prefix_op && op_idx == self.prefix_op_index {
                        pos += self.prefix_len;
                        continue;
                    }
                    let end = pos + lit.len();
                    if end > bytes.len() || &bytes[pos..end] != lit.as_ref() {
                        return false;
                    }
                    pos = end;
                }
                DelimitedOp::NegatedAsciiRun {
                    excluded,
                    excluded_len,
                    min_len,
                } => {
                    let rest = &bytes[pos..];
                    let run_len = match *excluded_len {
                        1 => memchr(excluded[0], rest).unwrap_or(rest.len()),
                        2 => memchr2(excluded[0], excluded[1], rest).unwrap_or(rest.len()),
                        3 => memchr3(excluded[0], excluded[1], excluded[2], rest)
                            .unwrap_or(rest.len()),
                        _ => unreachable!("excluded_len is always 1..=3"),
                    };
                    if run_len < *min_len {
                        return false;
                    }
                    pos += run_len;
                }
                DelimitedOp::StartGroup(idx) => {
                    slots[*idx * 2] = Some(pos);
                }
                DelimitedOp::EndGroup(idx) => {
                    slots[*idx * 2 + 1] = Some(pos);
                }
            }
        }
        if self.anchored_end && pos != bytes.len() {
            return false;
        }
        slots[0] = Some(start);
        slots[1] = Some(pos);
        true
    }
}

/// Recursively flattens `hir` into [`DelimitedOp`]s, returning `None` if any construct is outside
/// the exact non-backtracking subset.
fn flatten_delimited_hir(
    hir: &Hir,
    ops: &mut Vec<DelimitedOp>,
    anchored_start: &mut bool,
    anchored_end: &mut bool,
    max_group: &mut usize,
    seen_consuming: &mut bool,
) -> Option<()> {
    match hir.kind() {
        HirKind::Empty => Some(()),
        HirKind::Literal(lit) => {
            if *anchored_end {
                // Consuming bytes after `\z` / `$` can never match; defer to general engine.
                return None;
            }
            if !lit.0.is_empty() {
                *seen_consuming = true;
                ops.push(DelimitedOp::Literal(lit.0.clone()));
            }
            Some(())
        }
        HirKind::Look(Look::Start) => {
            if *seen_consuming || *anchored_end {
                return None;
            }
            *anchored_start = true;
            Some(())
        }
        HirKind::Look(Look::End) => {
            *anchored_end = true;
            Some(())
        }
        HirKind::Look(_) => None,
        HirKind::Capture(cap) => {
            let group_idx = usize::try_from(cap.index).ok()?;
            *max_group = (*max_group).max(group_idx);
            ops.push(DelimitedOp::StartGroup(group_idx));
            flatten_delimited_hir(
                &cap.sub,
                ops,
                anchored_start,
                anchored_end,
                max_group,
                seen_consuming,
            )?;
            ops.push(DelimitedOp::EndGroup(group_idx));
            Some(())
        }
        HirKind::Concat(items) => {
            for item in items {
                flatten_delimited_hir(
                    item,
                    ops,
                    anchored_start,
                    anchored_end,
                    max_group,
                    seen_consuming,
                )?;
            }
            Some(())
        }
        HirKind::Repetition(rep) => {
            if *anchored_end || !rep.greedy || rep.max.is_some() || rep.min > 1 {
                return None;
            }
            let (excluded, excluded_len) = extract_negated_ascii_class(&rep.sub)?;
            *seen_consuming = true;
            ops.push(DelimitedOp::NegatedAsciiRun {
                excluded,
                excluded_len,
                min_len: rep.min as usize,
            });
            Some(())
        }
        HirKind::Class(_) | HirKind::Alternation(_) => None,
    }
}

/// If `hir` is a Unicode character class whose complement is 1..=3 ASCII bytes (`<= 0x7F`),
/// returns those excluded bytes and their count.
fn extract_negated_ascii_class(hir: &Hir) -> Option<([u8; 3], u8)> {
    let HirKind::Class(Class::Unicode(cls)) = hir.kind() else {
        return None;
    };
    let mut complement = cls.clone();
    complement.negate();
    let mut excluded = [0u8; 3];
    let mut len = 0usize;
    for range in complement.ranges() {
        let start = range.start() as u32;
        let end = range.end() as u32;
        if end > 0x7F {
            return None;
        }
        for cp in start..=end {
            if len >= 3 {
                return None;
            }
            excluded[len] = cp as u8;
            len += 1;
        }
    }
    if len == 0 {
        return None;
    }
    Some((excluded, len as u8))
}

/// Anchored or literal-prefixed `onepass::DFA` matcher that skips unanchored hybrid forward+reverse
/// DFA passes.
#[derive(Debug)]
pub(crate) struct PrefixedOnePassMatcher {
    dfa: onepass::DFA,
    anchored_start: bool,
    /// Optional required leading literal: checked with `starts_with` when `anchored_start`, or
    /// scanned with `memmem` when `!anchored_start`.
    prefix: Box<[u8]>,
    prefix_finder: Option<Finder<'static>>,
    captures_len: usize,
    slot_len: usize,
}

impl PrefixedOnePassMatcher {
    fn try_from_hir(pattern: &str, hir: &Hir) -> Option<Self> {
        let (anchored_start, prefix) = extract_required_anchor_and_prefix(hir);
        if !anchored_start && prefix.is_empty() {
            return None;
        }
        let dfa = onepass::Builder::new()
            .configure(
                onepass::Config::new()
                    .size_limit(Some(ONEPASS_SIZE_LIMIT))
                    .byte_classes(true),
            )
            .syntax(syntax::Config::new().utf8(true))
            .thompson(thompson::Config::new().utf8(true))
            .build(pattern)
            .ok()?;
        let nfa = dfa.get_nfa();
        if nfa.pattern_len() != 1 {
            return None;
        }
        let captures_len = nfa.group_info().all_group_len();
        let slot_len = nfa.group_info().implicit_slot_len().max(captures_len * 2);
        let prefix_finder = if anchored_start {
            None
        } else {
            Some(Finder::new(&prefix).into_owned())
        };
        Some(Self {
            dfa,
            anchored_start,
            prefix: prefix.into_boxed_slice(),
            prefix_finder,
            captures_len,
            slot_len,
        })
    }

    #[inline]
    pub(crate) fn captures_len(&self) -> usize {
        self.captures_len
    }

    #[inline]
    pub(crate) fn slot_len(&self) -> usize {
        self.slot_len
    }

    #[inline]
    pub(crate) fn create_cache(&self) -> onepass::Cache {
        self.dfa.create_cache()
    }

    #[inline]
    pub(crate) fn search(
        &self,
        cache: &mut onepass::Cache,
        haystack: &str,
        slots: &mut [Option<NonMaxUsize>],
    ) -> bool {
        let bytes = haystack.as_bytes();
        if self.anchored_start {
            if !self.prefix.is_empty() && !bytes.starts_with(&self.prefix) {
                return false;
            }
            slots.fill(None);
            let input = Input::new(haystack).anchored(Anchored::Yes);
            return matches!(self.dfa.try_search_slots(cache, &input, slots), Ok(Some(_)));
        }
        let finder = self
            .prefix_finder
            .as_ref()
            .expect("unanchored PrefixedOnePassMatcher always has a prefix_finder");
        let mut search_from = 0;
        while let Some(rel) = finder.find(&bytes[search_from..]) {
            let start = search_from + rel;
            slots.fill(None);
            let input = Input::new(haystack).range(start..).anchored(Anchored::Yes);
            if matches!(self.dfa.try_search_slots(cache, &input, slots), Ok(Some(_))) {
                return true;
            }
            search_from = start + 1;
        }
        false
    }
}

/// Extracts whether every match of `hir` must begin at byte 0 (`Look::Start`) and any exact
/// leading literal bytes unconditionally required at the start of every match.
///
/// Conservative by construction: stops immediately on `Alternation`, `Repetition`, `Class`, or
/// non-start `Look` assertions so false positives are impossible.
fn extract_required_anchor_and_prefix(hir: &Hir) -> (bool, Vec<u8>) {
    let mut anchored_start = false;
    let mut prefix = Vec::new();
    collect_leading_anchor_and_prefix(hir, &mut anchored_start, &mut prefix);
    (anchored_start, prefix)
}

/// Returns `true` if traversal may continue into subsequent sibling elements of a `Concat`.
fn collect_leading_anchor_and_prefix(
    hir: &Hir,
    anchored_start: &mut bool,
    prefix: &mut Vec<u8>,
) -> bool {
    match hir.kind() {
        HirKind::Empty => true,
        HirKind::Look(Look::Start) => {
            if prefix.is_empty() {
                *anchored_start = true;
                true
            } else {
                false
            }
        }
        HirKind::Literal(lit) => {
            prefix.extend_from_slice(&lit.0);
            true
        }
        HirKind::Capture(cap) => {
            collect_leading_anchor_and_prefix(&cap.sub, anchored_start, prefix)
        }
        HirKind::Concat(items) => {
            for item in items {
                if !collect_leading_anchor_and_prefix(item, anchored_start, prefix) {
                    return false;
                }
            }
            true
        }
        HirKind::Look(_) | HirKind::Class(_) | HirKind::Repetition(_) | HirKind::Alternation(_) => {
            false
        }
    }
}

/// Selected execution engine for a compiled `REGEXP_EXTRACT` pattern.
#[derive(Debug)]
pub(crate) enum CompiledRegexEngine {
    Delimited(DelimitedMatcher),
    PrefixedOnePass(Box<PrefixedOnePassMatcher>),
    Meta(MetaRegex),
}

/// Per-[`super::EvalContext`] mutable scratch matching [`CompiledRegexEngine`].
pub(crate) enum CachedEngineState {
    Delimited {
        slots: Box<[Option<usize>]>,
    },
    PrefixedOnePass {
        cache: onepass::Cache,
        slots: Box<[Option<NonMaxUsize>]>,
    },
    Meta {
        cache: Box<meta::Cache>,
        captures: Captures,
    },
}

impl CompiledRegexEngine {
    pub(crate) fn compile(pattern: &str) -> Result<Self, CompileError> {
        let hir = regex_syntax::ParserBuilder::new()
            .utf8(true)
            .build()
            .parse(pattern)
            .map_err(|_| invalid_regex_error(pattern))?;

        if let Some(delimited) = DelimitedMatcher::try_from_hir(pattern, &hir) {
            return Ok(Self::Delimited(delimited));
        }
        if let Some(onepass) = PrefixedOnePassMatcher::try_from_hir(pattern, &hir) {
            return Ok(Self::PrefixedOnePass(Box::new(onepass)));
        }
        let meta = meta::Builder::new()
            .configure(
                meta::Config::new()
                    .match_kind(MatchKind::LeftmostFirst)
                    .utf8_empty(true),
            )
            .syntax(syntax::Config::new().utf8(true))
            .build(pattern)
            .map_err(|_| invalid_regex_error(pattern))?;
        Ok(Self::Meta(meta))
    }

    #[inline(always)]
    pub(crate) fn captures_len(&self) -> usize {
        match self {
            Self::Delimited(m) => m.captures_len(),
            Self::PrefixedOnePass(m) => m.captures_len(),
            Self::Meta(m) => m.captures_len(),
        }
    }

    pub(crate) fn create_state(&self) -> CachedEngineState {
        match self {
            Self::Delimited(m) => CachedEngineState::Delimited {
                slots: vec![None; m.captures_len() * 2].into_boxed_slice(),
            },
            Self::PrefixedOnePass(m) => CachedEngineState::PrefixedOnePass {
                cache: m.create_cache(),
                slots: vec![None; m.slot_len()].into_boxed_slice(),
            },
            Self::Meta(m) => CachedEngineState::Meta {
                cache: Box::new(m.create_cache()),
                captures: m.create_captures(),
            },
        }
    }

    #[inline(always)]
    pub(crate) fn search(&self, state: &mut CachedEngineState, haystack: &str) -> bool {
        match (self, state) {
            (Self::Delimited(m), CachedEngineState::Delimited { slots }) => {
                m.search(haystack, slots)
            }
            (Self::PrefixedOnePass(m), CachedEngineState::PrefixedOnePass { cache, slots }) => {
                m.search(cache, haystack, slots)
            }
            (Self::Meta(m), CachedEngineState::Meta { cache, captures }) => {
                let input = Input::new(haystack);
                m.search_captures_with(cache, &input, captures);
                captures.is_match()
            }
            _ => unreachable!("CachedEngineState variant must match CompiledRegexEngine"),
        }
    }

    #[inline(always)]
    pub(crate) fn get_group(state: &CachedEngineState, index: usize) -> Option<(usize, usize)> {
        match state {
            CachedEngineState::Delimited { slots } => {
                let start = (*slots.get(index * 2)?)?;
                let end = (*slots.get(index * 2 + 1)?)?;
                Some((start, end))
            }
            CachedEngineState::PrefixedOnePass { slots, .. } => {
                let start = (*slots.get(index * 2)?)?.get();
                let end = (*slots.get(index * 2 + 1)?)?.get();
                Some((start, end))
            }
            CachedEngineState::Meta { captures, .. } => {
                captures.get_group(index).map(|span| (span.start, span.end))
            }
        }
    }
}

#[cold]
fn invalid_regex_error(pattern: &str) -> CompileError {
    let source = regex::Regex::new(pattern)
        .expect_err("pattern rejected by regex_syntax/regex_automata must fail regex::Regex::new");
    CompileError::InvalidRegex {
        pattern: pattern.to_string(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use regex::Regex;

    use super::*;

    fn assert_matches_regex_crate(pattern: &str, haystack: &str) {
        let engine = CompiledRegexEngine::compile(pattern).unwrap();
        let mut state = engine.create_state();
        let reference = Regex::new(pattern).unwrap();
        assert_eq!(engine.captures_len(), reference.captures_len());

        let got_matched = engine.search(&mut state, haystack);
        let ref_caps = reference.captures(haystack);
        assert_eq!(
            got_matched,
            ref_caps.is_some(),
            "pattern={pattern:?} haystack={haystack:?}"
        );
        if let Some(ref_caps) = ref_caps {
            for group in 0..reference.captures_len() {
                let expected = ref_caps.get(group).map(|m| (m.start(), m.end()));
                let actual = CompiledRegexEngine::get_group(&state, group);
                assert_eq!(
                    actual, expected,
                    "pattern={pattern:?} haystack={haystack:?} group={group}"
                );
            }
        }
    }

    #[test]
    fn test_tier_selection() {
        // Tier 1: DelimitedMatcher
        assert!(matches!(
            CompiledRegexEngine::compile(r"https://(?<domain>[^/]+)/(?<ver>[^/]+)/(?<path>[^/?]+)")
                .unwrap(),
            CompiledRegexEngine::Delimited(_)
        ));
        assert!(matches!(
            CompiledRegexEngine::compile(r"^([^/]+)/([^/?]+)$").unwrap(),
            CompiledRegexEngine::Delimited(_)
        ));
        assert!(matches!(
            CompiledRegexEngine::compile(r"key=([^&]*)").unwrap(),
            CompiledRegexEngine::Delimited(_)
        ));
        // Non-backtracking invariant rejects literal whose first byte isn't excluded by run.
        assert!(!matches!(
            CompiledRegexEngine::compile(r"https://([^/]+)foo").unwrap(),
            CompiledRegexEngine::Delimited(_)
        ));

        // Tier 2: PrefixedOnePassMatcher
        assert!(matches!(
            CompiledRegexEngine::compile(r"latency=(\d+)").unwrap(),
            CompiledRegexEngine::PrefixedOnePass(_)
        ));
        assert!(matches!(
            CompiledRegexEngine::compile(r"^(\d+)\.(\d+)\.(\d+)\.(\d+)$").unwrap(),
            CompiledRegexEngine::PrefixedOnePass(_)
        ));

        // Tier 3: Meta fallback (unanchored without prefix, or non-onepass alternation)
        assert!(matches!(
            CompiledRegexEngine::compile(r"([a-z]+)-(\d+)").unwrap(),
            CompiledRegexEngine::Meta(_)
        ));
        assert!(matches!(
            CompiledRegexEngine::compile(
                r"^(?<ip1>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)\.(?<ip2>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)\.(?<ip3>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)\.(?<ip4>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)$"
            )
            .unwrap(),
            CompiledRegexEngine::Meta(_)
        ));
    }

    #[test]
    fn test_delimited_and_onepass_edge_cases() {
        let endpoint = r"https://(?<domain>[^/]+)/(?<ver>[^/]+)/(?<path>[^/?]+)";
        for haystack in [
            "https://api.example.com/v1/users?id=42",
            "https://api.example.com/v1/users/extra",
            "https://api.example.com/v1/users",
            "prefix https:///broken https://good.io/v2/items?q=1",
            "https://a/b/c",
            "https://café.example/v1/héllo?x=1",
            "https:///v1/users",
            "https://only-domain/",
            "http://not-https.com/v1/users",
            "",
        ] {
            assert_matches_regex_crate(endpoint, haystack);
        }

        let latency = r"latency=(\d+)";
        for haystack in [
            "latency= latency=42ms",
            "latency=0",
            "no latency here",
            "latency=abc latency=999",
        ] {
            assert_matches_regex_crate(latency, haystack);
        }

        let ipv4 = r"^(?<ip1>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)\.(?<ip2>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)\.(?<ip3>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)\.(?<ip4>25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)$";
        for haystack in [
            "10.0.1.255",
            "256.0.0.1",
            "1.2.3.4\n",
            " 1.2.3.4",
            "0.0.0.0",
        ] {
            assert_matches_regex_crate(ipv4, haystack);
        }
    }

    proptest! {
        #[test]
        fn proptest_delimited_matches_regex_crate(
            haystack in "[a-z/:?&=0-9 .é]{0,80}"
        ) {
            for pattern in [
                r"https://(?<domain>[^/]+)/(?<ver>[^/]+)/(?<path>[^/?]+)",
                r"a=([^&=]+)&b=([^&]*)",
                r"^([^/]+)/([^/?]+)$",
                r":([^:/?]*):([^/]+)",
            ] {
                assert_matches_regex_crate(pattern, &haystack);
            }
        }

        #[test]
        fn proptest_prefixed_onepass_matches_regex_crate(
            haystack in "[a-z0-9=/._:-]{0,60}"
        ) {
            for pattern in [
                r"v=(\d+)/([a-z]+)",
                r"p=(?:foo|bar)-([0-9]+)",
                r"^([a-z]+):(\d+)$",
                r"a=([a-z]*)b",
            ] {
                assert_matches_regex_crate(pattern, &haystack);
            }
        }
    }
}
