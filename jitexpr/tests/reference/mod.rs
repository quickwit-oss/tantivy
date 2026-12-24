//! A reference evaluator for `jitexpr`, to check compiled expressions against.
//!
//! # Types
//!
//! The reference types expressions with the typing rules of the compiler: a call picks its type
//! from the types of its arguments, the types accepted by its parent, and the column types of the
//! segment (an `ADD` of two `i64` columns runs over `i64`, the same `ADD` under `DIVIDE` runs over
//! `f64`). These rules are the specification of the types of jitexpr: the reference re-implements
//! them (in [`Reference::infer`] and [`Reference::apply`]) to know the type of each call, and
//! checks the type of the result.
//!
//! # Values
//!
//! The values are computed independently of the compiler, from the documentation of the functions
//! (`jitexpr/src/functions/*.rs`), with plain Rust. Deliberate semantics a reader may not expect:
//!
//! | Expression | Value |
//! |---|---|
//! | `NOT(null)` | `true` |
//! | `NEQ` with a null operand | `true` |
//! | `OR` | ignores null operands; null if all are null |
//! | `AND` | null if any operand is null |
//! | `IS_NULL`, `REGEXP_LIKE` | never null |
//! | `ABS(-0.0)`, `ABS(NaN)` | unchanged (`x < 0 ? -x : x`) |
//! | `ABS(i64::MIN)` | `i64::MIN` |
//! | integer `ADD`, `SUBTRACT`, `MULTIPLY` | wrap on overflow |
//! | `MIN`/`MAX` over `f64` | ignore NaN; `MIN` of NaN is `inf` |
//! | `DIVIDE`, `INT_MOD` by zero | null |
//! | `SQRT` of a negative number | null |
//! | `POW` of a negative base with a NaN result (e.g. a non-integral exponent) | null |
//! | ordered comparison with NaN, or of a string and a number | `false` |
//! | a string function where a number is expected | parsed as `f64`, null if unparseable |
//! | a string column or literal where a number is expected | null (not parsed) |
//!
//! The type of a variable used both as a string and as a number in one expression depends on the
//! order of its uses: type inference narrows the types of a variable at each use (e.g. `s0` has no
//! type after `(LOWER s0)` in `(IF b0 (LOWER s0) s0)` if `s0` is a number column). The reference
//! does the same.
//!
//! Regular expressions use the `regex` crate, like the implementation: the reference does not check
//! the pattern dialect.

#![allow(dead_code)]

use std::cmp::Ordering;
use std::collections::HashMap;

use super::common::OwnedValue;
use super::jitexpr::ast::{Function, Literal, UntypedExpr};
use super::jitexpr::types::{SafeF64, VarType};

/// A set of types, like `jitexpr::ast::InferredTypeSet`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Types {
    pub string: bool,
    pub i64: bool,
    pub u64: bool,
    pub f64: bool,
    pub boolean: bool,
}

impl Types {
    pub const NONE: Types = Types {
        string: false,
        i64: false,
        u64: false,
        f64: false,
        boolean: false,
    };
    pub const ALL: Types = Types {
        string: true,
        i64: true,
        u64: true,
        f64: true,
        boolean: true,
    };
    pub const NUMERICAL: Types = Types {
        i64: true,
        u64: true,
        f64: true,
        ..Types::NONE
    };
    pub const ORDERED: Types = Types {
        string: true,
        ..Types::NUMERICAL
    };
    pub const STRING: Types = Types {
        string: true,
        ..Types::NONE
    };
    pub const BOOLEAN: Types = Types {
        boolean: true,
        ..Types::NONE
    };
    pub const I64: Types = Types {
        i64: true,
        ..Types::NONE
    };
    pub const F64: Types = Types {
        f64: true,
        ..Types::NONE
    };

    pub fn single(var_type: VarType) -> Types {
        match var_type {
            VarType::Bool => Types::BOOLEAN,
            VarType::I64 => Types::I64,
            VarType::U64 => Types {
                u64: true,
                ..Types::NONE
            },
            VarType::F64 => Types::F64,
            VarType::Str => Types::STRING,
            VarType::None => Types::NONE,
        }
    }

    pub fn and(self, other: Types) -> Types {
        Types {
            string: self.string && other.string,
            i64: self.i64 && other.i64,
            u64: self.u64 && other.u64,
            f64: self.f64 && other.f64,
            boolean: self.boolean && other.boolean,
        }
    }

    pub fn or(self, other: Types) -> Types {
        Types {
            string: self.string || other.string,
            i64: self.i64 || other.i64,
            u64: self.u64 || other.u64,
            f64: self.f64 || other.f64,
            boolean: self.boolean || other.boolean,
        }
    }

    pub fn is_none(self) -> bool {
        self == Types::NONE
    }

    pub fn has_number(self) -> bool {
        !self.and(Types::NUMERICAL).is_none()
    }

    pub fn contains(self, var_type: VarType) -> bool {
        match var_type {
            VarType::Bool => self.boolean,
            VarType::I64 => self.i64,
            VarType::U64 => self.u64,
            VarType::F64 => self.f64,
            VarType::Str => self.string,
            VarType::None => true,
        }
    }
}

/// The types a literal can be represented with.
pub fn literal_types(literal: &Literal) -> Types {
    match literal {
        Literal::None => Types::ALL,
        Literal::Bool(_) => Types::BOOLEAN,
        Literal::I64(v) => Types {
            i64: true,
            u64: *v >= 0,
            f64: true,
            ..Types::NONE
        },
        Literal::U64(v) => Types {
            i64: *v <= i64::MAX as u64,
            u64: true,
            f64: true,
            ..Types::NONE
        },
        Literal::F64(v) => {
            let v = v.get();
            let integral = v.fract() == 0.0;
            Types {
                i64: integral && v >= i64::MIN as f64 && v < -(i64::MIN as f64),
                u64: integral && v >= 0.0 && v < u64::MAX as f64,
                f64: true,
                ..Types::NONE
            }
        }
        Literal::String(_) => Types::STRING,
    }
}

fn with_float_fallback(types: Types) -> Types {
    if types.is_none() { Types::F64 } else { types }
}

/// The numerical type of a numerical call: `i64`, then `u64`, then `f64`.
fn select_numerical(types: Types) -> VarType {
    if types.i64 {
        VarType::I64
    } else if types.u64 {
        VarType::U64
    } else {
        VarType::F64
    }
}

/// The type of an `IF`: string, then bool, then a numerical type.
fn select_if_type(types: Types) -> VarType {
    if types.string {
        VarType::Str
    } else if types.boolean {
        VarType::Bool
    } else {
        select_numerical(with_float_fallback(types.and(Types::NUMERICAL)))
    }
}

/// The type of a string function returning to a parent accepting `target`.
fn string_function_types(target: Types) -> Option<Types> {
    if target.string {
        Some(Types::STRING)
    } else if target.f64 {
        Some(Types::F64)
    } else {
        None
    }
}

/// The type of a function computing an `i64` returning to a parent accepting `target`.
fn i64_function_types(target: Types) -> Option<Types> {
    if target.i64 {
        Some(Types::I64)
    } else if target.f64 {
        Some(Types::F64)
    } else {
        None
    }
}

/// True if the value of `expr` is computed by a function (and not a column or a literal).
fn is_function_result(expr: &UntypedExpr) -> bool {
    match expr {
        UntypedExpr::FnCall {
            function: Function::If,
            args,
        } => args.iter().skip(1).any(is_function_result),
        UntypedExpr::FnCall { .. } => true,
        _ => false,
    }
}

fn common_types(left: Types, right: Types) -> Types {
    if left.is_none() {
        return right;
    }
    if right.is_none() {
        return left;
    }
    let direct = left.and(right);
    if direct.is_none() && left.has_number() && right.has_number() {
        Types::F64
    } else {
        direct
    }
}

fn common_types_for_branches(
    left_expr: &UntypedExpr,
    left: Types,
    right_expr: &UntypedExpr,
    right: Types,
    target: Types,
) -> Types {
    let common = common_types(left, right);
    if !common.is_none() || !target.f64 {
        return common;
    }
    let left_str_fn = left == Types::STRING && is_function_result(left_expr);
    let right_str_fn = right == Types::STRING && is_function_result(right_expr);
    if (left_str_fn && right.has_number()) || (right_str_fn && left.has_number()) {
        Types::F64
    } else {
        Types::NONE
    }
}

/// The integer constant of a literal argument (e.g. the length of `LEFT`).
pub fn constant_i64(expr: &UntypedExpr) -> Option<i64> {
    match expr {
        UntypedExpr::Literal(Literal::I64(v)) => Some(*v),
        UntypedExpr::Literal(Literal::U64(v)) => i64::try_from(*v).ok(),
        UntypedExpr::Literal(Literal::F64(v)) => {
            let f = v.get();
            (f.fract() == 0.0 && f >= i64::MIN as f64 && f < -(i64::MIN as f64)).then_some(f as i64)
        }
        _ => None,
    }
}

/// Parses a string as `f64`, like the `Str -> F64` coercion: no trimming, finite values only, and
/// `-0.0` folded to `0.0`.
pub fn parse_f64(s: &str) -> Option<f64> {
    s.parse::<f64>()
        .ok()
        .and_then(SafeF64::new)
        .map(SafeF64::get)
}

/// Converts a value of `from` to `to`, like `TypedExpr::coerce`.
fn convert(value: OwnedValue, to: VarType) -> OwnedValue {
    match (value, to) {
        (OwnedValue::None, _) => OwnedValue::None,
        (OwnedValue::I64(v), VarType::F64) => OwnedValue::F64(v as f64),
        (OwnedValue::U64(v), VarType::F64) => OwnedValue::F64(v as f64),
        (OwnedValue::I64(v), VarType::U64) => OwnedValue::U64(v as u64),
        (OwnedValue::U64(v), VarType::I64) => OwnedValue::I64(v as i64),
        (OwnedValue::Str(s), VarType::F64) => {
            parse_f64(&s).map_or(OwnedValue::None, OwnedValue::F64)
        }
        (value @ OwnedValue::I64(_), VarType::I64)
        | (value @ OwnedValue::U64(_), VarType::U64)
        | (value @ OwnedValue::F64(_), VarType::F64)
        | (value @ OwnedValue::Bool(_), VarType::Bool)
        | (value @ OwnedValue::Str(_), VarType::Str) => value,
        (value, to) => panic!("the reference cannot convert {value:?} to {to:?}"),
    }
}

/// Converts a literal to `var_type`, one of its types.
fn literal_value(literal: &Literal, var_type: VarType) -> OwnedValue {
    match (literal, var_type) {
        (Literal::None, _) => OwnedValue::None,
        (Literal::Bool(v), VarType::Bool) => OwnedValue::Bool(*v),
        (Literal::String(v), VarType::Str) => OwnedValue::Str(v.to_string()),
        (Literal::I64(v), VarType::I64) => OwnedValue::I64(*v),
        (Literal::I64(v), VarType::U64) => OwnedValue::U64(*v as u64),
        (Literal::I64(v), VarType::F64) => OwnedValue::F64(*v as f64),
        (Literal::U64(v), VarType::I64) => OwnedValue::I64(*v as i64),
        (Literal::U64(v), VarType::U64) => OwnedValue::U64(*v),
        (Literal::U64(v), VarType::F64) => OwnedValue::F64(*v as f64),
        (Literal::F64(v), VarType::I64) => OwnedValue::I64(v.get() as i64),
        (Literal::F64(v), VarType::U64) => OwnedValue::U64(v.get() as u64),
        (Literal::F64(v), VarType::F64) => OwnedValue::F64(v.get()),
        (literal, var_type) => panic!("literal {literal:?} has no type {var_type:?}"),
    }
}

/// Exact comparison of two numbers of any numerical types.
pub fn compare_numbers(a: &OwnedValue, b: &OwnedValue) -> Option<Ordering> {
    fn compare_f64_i128(f: f64, i: i128) -> Option<Ordering> {
        if f.is_nan() {
            return None;
        }
        // Every `i64` and `u64` is in (-2^127, 2^127).
        const LIMIT: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
        if f >= LIMIT {
            return Some(Ordering::Greater);
        }
        if f < -LIMIT {
            return Some(Ordering::Less);
        }
        match (f.trunc() as i128).cmp(&i) {
            Ordering::Equal => f.fract().partial_cmp(&0.0),
            ordering => Some(ordering),
        }
    }
    fn as_i128(v: &OwnedValue) -> Option<i128> {
        match v {
            OwnedValue::I64(v) => Some(i128::from(*v)),
            OwnedValue::U64(v) => Some(i128::from(*v)),
            _ => None,
        }
    }
    match (a, b) {
        (OwnedValue::F64(x), OwnedValue::F64(y)) => x.partial_cmp(y),
        (OwnedValue::F64(x), other) => compare_f64_i128(*x, as_i128(other)?),
        (other, OwnedValue::F64(y)) => compare_f64_i128(*y, as_i128(other)?).map(Ordering::reverse),
        (x, y) => Some(as_i128(x)?.cmp(&as_i128(y)?)),
    }
}

fn round_f64(value: f64, precision: i64) -> f64 {
    if !value.is_finite() {
        return value;
    }
    if precision == 0 {
        return value.round();
    }
    if precision > 0 {
        if precision > 308 {
            return value;
        }
        let factor = 10f64.powi(precision as i32);
        let scaled = value * factor;
        if scaled.is_finite() {
            scaled.round() / factor
        } else {
            value
        }
    } else {
        let decimal_places = precision.unsigned_abs();
        if decimal_places > 308 {
            return 0.0f64.copysign(value);
        }
        let factor = 10f64.powi(decimal_places as i32);
        (value / factor).round() * factor
    }
}

fn round_i128(value: i128, precision: i64) -> Option<i64> {
    if precision >= 0 {
        return i64::try_from(value).ok();
    }
    let decimal_places = precision.unsigned_abs();
    if decimal_places > 19 {
        return Some(0);
    }
    let factor = 10i128.pow(decimal_places as u32);
    let quotient = value / factor;
    let remainder = value % factor;
    let adjustment = if remainder.abs() * 2 >= factor {
        value.signum()
    } else {
        0
    };
    i64::try_from((quotient + adjustment) * factor).ok()
}

fn f64_to_i64(value: f64) -> Option<i64> {
    (value.is_finite() && value >= i64::MIN as f64 && value < -(i64::MIN as f64))
        .then_some(value as i64)
}

/// A typed value: the static type of the expression, and its value on a row.
pub type Typed = (VarType, OwnedValue);

fn absent() -> Typed {
    (VarType::None, OwnedValue::None)
}

/// Evaluates expressions for the column types of a segment and the values of a row.
pub struct Reference<'a> {
    pub columns: &'a HashMap<&'a str, VarType>,
    pub row: &'a HashMap<&'a str, OwnedValue>,
}

impl Reference<'_> {
    /// Evaluates `expr` like the compiled expression: typed for any type.
    pub fn eval(&self, expr: &UntypedExpr) -> Typed {
        self.apply(expr, Types::ALL)
    }

    // ---- Types ----

    /// The types `expr` can have for `target` on the segment; `NONE` if it cannot be typed.
    fn segment_types(&self, expr: &UntypedExpr, target: Types) -> Types {
        let mut variables = HashMap::new();
        self.seed(expr, &mut variables);
        self.infer(expr, target, &mut variables)
            .unwrap_or(Types::NONE)
    }

    fn seed<'e>(&self, expr: &'e UntypedExpr, variables: &mut HashMap<&'e str, Types>) {
        match expr {
            UntypedExpr::Variable(name) => {
                let types = self
                    .columns
                    .get(name.as_ref())
                    .map_or(Types::NONE, |var_type| Types::single(*var_type));
                variables.insert(name.as_ref(), types);
            }
            UntypedExpr::Literal(_) => {}
            UntypedExpr::FnCall { args, .. } => {
                args.iter().for_each(|arg| self.seed(arg, variables));
            }
        }
    }

    /// Infers the types of `expr` for `target`; `None` is a type error. A call that cannot be
    /// typed is absent (`NONE`).
    fn infer<'e>(
        &self,
        expr: &'e UntypedExpr,
        target: Types,
        variables: &mut HashMap<&'e str, Types>,
    ) -> Option<Types> {
        match expr {
            UntypedExpr::Literal(literal) => {
                let types = literal_types(literal).and(target);
                (!types.is_none()).then_some(types)
            }
            UntypedExpr::Variable(name) => {
                let types = variables.entry(name.as_ref()).or_insert(target);
                *types = types.and(target);
                Some(*types)
            }
            UntypedExpr::FnCall { function, args } => Some(
                self.infer_call(*function, args, target, variables)
                    .unwrap_or(Types::NONE),
            ),
        }
    }

    fn infer_call<'e>(
        &self,
        function: Function,
        args: &'e [UntypedExpr],
        target: Types,
        variables: &mut HashMap<&'e str, Types>,
    ) -> Option<Types> {
        let mut infer = |arg: &'e UntypedExpr, arg_target: Types| -> Option<Types> {
            self.infer(arg, arg_target, variables)
        };
        match function {
            Function::And | Function::Or | Function::Not => {
                target.boolean.then_some(())?;
                for arg in args {
                    infer(arg, Types::BOOLEAN)?;
                }
                Some(Types::BOOLEAN)
            }
            Function::IsNull | Function::IsNotNull | Function::Eq | Function::Neq => {
                target.boolean.then_some(())?;
                for arg in args {
                    infer(arg, Types::ALL)?;
                }
                Some(Types::BOOLEAN)
            }
            Function::Gt | Function::GtEq | Function::Lt | Function::LtEq => {
                target.boolean.then_some(())?;
                for arg in args {
                    infer(arg, Types::ORDERED)?;
                }
                Some(Types::BOOLEAN)
            }
            Function::RegexpLike => {
                target.boolean.then_some(())?;
                infer(&args[0], Types::ALL)?;
                infer(&args[1], Types::STRING)?;
                Some(Types::BOOLEAN)
            }
            Function::Lower
            | Function::Upper
            | Function::Trim
            | Function::Concat
            | Function::TextJoin => {
                let types = string_function_types(target)?;
                for arg in args {
                    infer(arg, Types::STRING)?;
                }
                Some(types)
            }
            Function::Left | Function::Right | Function::Substring => {
                let types = string_function_types(target)?;
                infer(&args[0], Types::STRING)?;
                for arg in &args[1..] {
                    infer(arg, Types::I64)?;
                }
                Some(types)
            }
            Function::SplitAfter | Function::SplitBefore | Function::RegexpExtract => {
                let types = string_function_types(target)?;
                infer(&args[0], Types::STRING)?;
                infer(&args[1], Types::STRING)?;
                if let Some(arg) = args.get(2) {
                    let arg_target = if function == Function::RegexpExtract {
                        Types::NUMERICAL
                    } else {
                        Types::I64
                    };
                    infer(arg, arg_target)?;
                }
                Some(types)
            }
            Function::SubstringCount => {
                let types = i64_function_types(target)?;
                for arg in args {
                    infer(arg, Types::STRING)?;
                }
                Some(types)
            }
            Function::Ceil | Function::Floor => {
                let types = i64_function_types(target)?;
                infer(&args[0], Types::NUMERICAL)?;
                Some(types)
            }
            Function::Round => {
                infer(&args[0], Types::NUMERICAL)?;
                if let Some(precision) = args.get(1) {
                    infer(precision, Types::I64)?;
                }
                let precision = args.get(1).and_then(constant_i64).unwrap_or(0);
                if precision <= 0 {
                    i64_function_types(target)
                } else {
                    target.f64.then_some(Types::F64)
                }
            }
            Function::Divide | Function::IntMod | Function::Pow | Function::Sqrt => {
                target.f64.then_some(())?;
                for arg in args {
                    infer(arg, Types::NUMERICAL)?;
                }
                Some(Types::F64)
            }
            Function::Add
            | Function::Subtract
            | Function::Multiply
            | Function::Min
            | Function::Max => {
                target.has_number().then_some(())?;
                let mut types = Types::NUMERICAL;
                for arg in args {
                    types = types.and(infer(arg, Types::NUMERICAL)?);
                }
                let types = with_float_fallback(types).and(target);
                (!types.is_none()).then_some(types)
            }
            Function::Abs => {
                target.has_number().then_some(())?;
                let arg_types = infer(&args[0], Types::NUMERICAL)?;
                if arg_types.is_none() {
                    return Some(Types::NONE);
                }
                let types = arg_types.and(target);
                (!types.is_none()).then_some(types)
            }
            Function::If => {
                infer(&args[0], Types::BOOLEAN)?;
                let left = infer(&args[1], target)?;
                let right = infer(&args[2], target)?;
                if left.is_none() && right.is_none() {
                    return Some(Types::NONE);
                }
                let types =
                    common_types_for_branches(&args[1], left, &args[2], right, target).and(target);
                (!types.is_none()).then_some(types)
            }
        }
    }

    // ---- Values ----

    /// Evaluates `expr` typed for `target`, like `CompileFnBuilder::apply_types`.
    fn apply(&self, expr: &UntypedExpr, target: Types) -> Typed {
        match expr {
            UntypedExpr::Literal(Literal::None) => absent(),
            UntypedExpr::Literal(literal) => {
                let types = literal_types(literal).and(target);
                let var_type = [
                    VarType::Bool,
                    VarType::I64,
                    VarType::U64,
                    VarType::F64,
                    VarType::Str,
                ]
                .into_iter()
                .find(|var_type| types.contains(*var_type))
                .unwrap_or_else(|| panic!("literal {literal:?} typed for {target:?}"));
                (var_type, literal_value(literal, var_type))
            }
            UntypedExpr::Variable(name) => {
                let Some(&column_type) = self.columns.get(name.as_ref()) else {
                    return absent();
                };
                let value = self
                    .row
                    .get(name.as_ref())
                    .cloned()
                    .unwrap_or(OwnedValue::None);
                if target.contains(column_type) {
                    (column_type, value)
                } else if column_type.is_numerical() && target.has_number() {
                    let var_type = select_numerical(target.and(Types::NUMERICAL));
                    (var_type, convert(value, var_type))
                } else {
                    // A column of another type is absent, like a missing column.
                    absent()
                }
            }
            UntypedExpr::FnCall { function, args } => {
                let (var_type, value) = self.call(*function, args, target);
                // Function results are converted to `f64` when the parent expects `f64`.
                if !target.contains(var_type)
                    && matches!(var_type, VarType::Str | VarType::I64 | VarType::U64)
                    && target.f64
                {
                    (VarType::F64, convert(value, VarType::F64))
                } else {
                    (var_type, value)
                }
            }
        }
    }

    /// Like [`Reference::apply`], but absent if `expr` cannot have one of the `target` types on the
    /// segment, like `CompileFnBuilder::apply_types_or_none`.
    fn apply_or_absent(&self, expr: &UntypedExpr, target: Types) -> Typed {
        let has_target_type = match expr {
            UntypedExpr::Literal(literal) => {
                literal.is_none() || !literal_types(literal).and(target).is_none()
            }
            UntypedExpr::Variable(_) => true,
            UntypedExpr::FnCall { .. } => {
                let types = self.segment_types(expr, Types::ALL);
                !types.and(target).is_none() || (target.f64 && (types.string || types.has_number()))
            }
        };
        if has_target_type {
            self.apply(expr, target)
        } else {
            absent()
        }
    }

    fn call(&self, function: Function, args: &[UntypedExpr], target: Types) -> Typed {
        match function {
            Function::And | Function::Or => {
                let values: Vec<OwnedValue> = args
                    .iter()
                    .map(|arg| self.apply(arg, Types::BOOLEAN).1)
                    .collect();
                let bools: Vec<Option<bool>> = values
                    .iter()
                    .map(|value| match value {
                        OwnedValue::Bool(b) => Some(*b),
                        _ => None,
                    })
                    .collect();
                let value = if function == Function::And {
                    if bools.iter().all(Option::is_some) {
                        OwnedValue::Bool(bools.iter().all(|b| b.unwrap()))
                    } else {
                        OwnedValue::None
                    }
                } else if bools.iter().any(Option::is_some) {
                    OwnedValue::Bool(bools.contains(&Some(true)))
                } else {
                    OwnedValue::None
                };
                (VarType::Bool, value)
            }
            Function::Not => {
                let value = match self.apply(&args[0], Types::BOOLEAN).1 {
                    OwnedValue::Bool(b) => OwnedValue::Bool(!b),
                    _ => OwnedValue::Bool(true),
                };
                (VarType::Bool, value)
            }
            Function::IsNull | Function::IsNotNull => {
                let is_null = self.apply(&args[0], Types::ALL).1 == OwnedValue::None;
                (
                    VarType::Bool,
                    OwnedValue::Bool(is_null == (function == Function::IsNull)),
                )
            }
            Function::Eq | Function::Neq => {
                let (lhs, rhs) = self.comparison_operands(args, Types::ALL);
                let equal = match (&lhs.1, &rhs.1) {
                    (OwnedValue::None, _) | (_, OwnedValue::None) => None,
                    (OwnedValue::Bool(a), OwnedValue::Bool(b)) => Some(a == b),
                    (OwnedValue::Str(a), OwnedValue::Str(b)) => Some(a == b),
                    (a, b) => Some(compare_numbers(a, b) == Some(Ordering::Equal)),
                };
                let value = match (function, equal) {
                    (Function::Eq, None) => OwnedValue::None,
                    (Function::Eq, Some(equal)) => OwnedValue::Bool(equal),
                    (_, equal) => OwnedValue::Bool(!equal.unwrap_or(false)),
                };
                (VarType::Bool, value)
            }
            Function::Gt | Function::GtEq | Function::Lt | Function::LtEq => {
                let (lhs, rhs) = self.comparison_operands(args, Types::ORDERED);
                let ordering = match (&lhs.1, &rhs.1) {
                    (OwnedValue::None, _) | (_, OwnedValue::None) => {
                        return (VarType::Bool, OwnedValue::None);
                    }
                    (OwnedValue::Str(a), OwnedValue::Str(b)) => {
                        Some(a.as_bytes().cmp(b.as_bytes()))
                    }
                    (a, b) => compare_numbers(a, b),
                };
                let value = ordering.is_some_and(|ordering| match function {
                    Function::Gt => ordering.is_gt(),
                    Function::GtEq => ordering.is_ge(),
                    Function::Lt => ordering.is_lt(),
                    _ => ordering.is_le(),
                });
                (VarType::Bool, OwnedValue::Bool(value))
            }
            Function::RegexpLike => {
                let input_target = match &args[0] {
                    UntypedExpr::Literal(literal) => literal_types(literal),
                    _ => Types::ALL,
                };
                let UntypedExpr::Literal(Literal::String(pattern)) = &args[1] else {
                    unreachable!("the pattern of REGEXP_LIKE is a literal");
                };
                let value = match self.apply(&args[0], input_target).1 {
                    OwnedValue::Str(s) => regex::Regex::new(pattern).unwrap().is_match(&s),
                    _ => false,
                };
                (VarType::Bool, OwnedValue::Bool(value))
            }
            Function::If => self.call_if(args, target),
            Function::Add
            | Function::Subtract
            | Function::Multiply
            | Function::Min
            | Function::Max => {
                let mut types = Types::NUMERICAL.and(target);
                for arg in args {
                    types = types.and(self.segment_types(arg, Types::NUMERICAL));
                }
                let var_type = select_numerical(with_float_fallback(types));
                let operands: Vec<Typed> = args
                    .iter()
                    .map(|arg| self.apply_or_absent(arg, Types::single(var_type)))
                    .collect();
                if operands.iter().any(|(t, _)| !t.is_numerical()) {
                    return absent();
                }
                let values: Vec<OwnedValue> =
                    operands.into_iter().map(|(_, value)| value).collect();
                if values.contains(&OwnedValue::None) {
                    return (var_type, OwnedValue::None);
                }
                (var_type, numerical_operation(function, var_type, &values))
            }
            Function::Abs => {
                let arg_types = self.segment_types(&args[0], Types::NUMERICAL);
                let var_type = select_numerical(with_float_fallback(arg_types.and(target)));
                let (arg_type, value) = self.apply_or_absent(&args[0], Types::single(var_type));
                if !arg_type.is_numerical() {
                    return absent();
                }
                let value = match value {
                    OwnedValue::I64(v) => OwnedValue::I64(v.wrapping_abs()),
                    OwnedValue::F64(v) => OwnedValue::F64(if v < 0.0 { -v } else { v }),
                    other => other,
                };
                (var_type, value)
            }
            Function::Ceil | Function::Floor => {
                let (arg_type, value) = self.apply(&args[0], Types::NUMERICAL);
                if !arg_type.is_numerical() {
                    return absent();
                }
                let value = match value {
                    OwnedValue::I64(v) => OwnedValue::I64(v),
                    OwnedValue::U64(v) => {
                        i64::try_from(v).map_or(OwnedValue::None, OwnedValue::I64)
                    }
                    OwnedValue::F64(v) => {
                        let rounded = if function == Function::Ceil {
                            v.ceil()
                        } else {
                            v.floor()
                        };
                        f64_to_i64(rounded).map_or(OwnedValue::None, OwnedValue::I64)
                    }
                    _ => OwnedValue::None,
                };
                (VarType::I64, value)
            }
            Function::Round => {
                let precision = match args.get(1) {
                    None => 0,
                    Some(arg) => match constant_i64(arg) {
                        Some(precision) => precision,
                        None => return absent(),
                    },
                };
                let (arg_type, value) = self.apply(&args[0], Types::NUMERICAL);
                if !arg_type.is_numerical() {
                    return absent();
                }
                if precision > 0 {
                    let value = match value {
                        OwnedValue::I64(v) => OwnedValue::F64(round_f64(v as f64, precision)),
                        OwnedValue::U64(v) => OwnedValue::F64(round_f64(v as f64, precision)),
                        OwnedValue::F64(v) => OwnedValue::F64(round_f64(v, precision)),
                        _ => OwnedValue::None,
                    };
                    (VarType::F64, value)
                } else {
                    let value = match value {
                        OwnedValue::I64(v) => round_i128(i128::from(v), precision),
                        OwnedValue::U64(v) => i64::try_from(v)
                            .ok()
                            .and_then(|v| round_i128(i128::from(v), precision)),
                        OwnedValue::F64(v) => f64_to_i64(round_f64(v, precision)),
                        _ => None,
                    };
                    (
                        VarType::I64,
                        value.map_or(OwnedValue::None, OwnedValue::I64),
                    )
                }
            }
            Function::Divide | Function::IntMod | Function::Pow => {
                let operands: Vec<Typed> =
                    args.iter().map(|arg| self.apply(arg, Types::F64)).collect();
                if operands.iter().any(|(t, _)| *t != VarType::F64) {
                    return absent();
                }
                let (OwnedValue::F64(a), OwnedValue::F64(b)) = (&operands[0].1, &operands[1].1)
                else {
                    return (VarType::F64, OwnedValue::None);
                };
                let (a, b) = (*a, *b);
                let value = match function {
                    Function::Divide if b == 0.0 => None,
                    Function::Divide => Some(a / b),
                    Function::IntMod if b == 0.0 => None,
                    Function::IntMod => {
                        let remainder = a % b;
                        Some(
                            if (b > 0.0 && remainder < 0.0) || (b < 0.0 && remainder > 0.0) {
                                remainder + b
                            } else {
                                remainder
                            },
                        )
                    }
                    // A complex result: a negative base and a NaN result.
                    _ if a < 0.0 && a.powf(b).is_nan() => None,
                    _ => Some(a.powf(b)),
                };
                (
                    VarType::F64,
                    value.map_or(OwnedValue::None, OwnedValue::F64),
                )
            }
            Function::Sqrt => {
                let (arg_type, value) = self.apply(&args[0], Types::F64);
                if arg_type != VarType::F64 {
                    return absent();
                }
                let value = match value {
                    OwnedValue::F64(v) if !v.sqrt().is_nan() => OwnedValue::F64(v.sqrt()),
                    _ => OwnedValue::None,
                };
                (VarType::F64, value)
            }
            Function::SubstringCount => {
                let operands: Vec<Typed> = args
                    .iter()
                    .map(|arg| self.apply(arg, Types::STRING))
                    .collect();
                if operands.iter().any(|(t, _)| *t != VarType::Str) {
                    return absent();
                }
                let value = match (&operands[0].1, &operands[1].1) {
                    (OwnedValue::Str(haystack), OwnedValue::Str(needle)) => {
                        OwnedValue::I64(if needle.is_empty() {
                            0
                        } else {
                            haystack.matches(needle.as_str()).count() as i64
                        })
                    }
                    _ => OwnedValue::None,
                };
                (VarType::I64, value)
            }
            _ => self.call_string_function(function, args),
        }
    }

    /// The operands of a comparison, a string function compared with a number parsed as `f64`.
    fn comparison_operands(&self, args: &[UntypedExpr], operand_target: Types) -> (Typed, Typed) {
        let apply = |arg: &UntypedExpr| match arg {
            UntypedExpr::Literal(literal) => self.apply(arg, literal_types(literal)),
            _ => self.apply(arg, operand_target),
        };
        let lhs = apply(&args[0]);
        let rhs = apply(&args[1]);
        let lhs_str_fn = is_function_result(&args[0]) && lhs.0 == VarType::Str;
        let rhs_str_fn = is_function_result(&args[1]) && rhs.0 == VarType::Str;
        let lhs_num = lhs.0.is_numerical();
        let rhs_num = rhs.0.is_numerical();
        let lhs = if lhs_str_fn && rhs_num {
            (VarType::F64, convert(lhs.1, VarType::F64))
        } else {
            lhs
        };
        let rhs = if rhs_str_fn && lhs_num {
            (VarType::F64, convert(rhs.1, VarType::F64))
        } else {
            rhs
        };
        (lhs, rhs)
    }

    fn call_if(&self, args: &[UntypedExpr], target: Types) -> Typed {
        let condition = self.apply_or_absent(&args[0], Types::BOOLEAN);
        if condition.0 != VarType::Bool {
            return absent();
        }
        let branch_target = if target.f64 {
            target.or(Types::NUMERICAL)
        } else {
            target
        };
        let left = self.segment_types(&args[1], branch_target);
        let right = self.segment_types(&args[2], branch_target);
        let combined = common_types_for_branches(&args[1], left, &args[2], right, target);
        let types = if !combined.and(target).is_none() {
            combined.and(target)
        } else if target.f64 && combined.has_number() {
            Types::F64
        } else {
            Types::NONE
        };
        if types.is_none() {
            return absent();
        }
        let var_type = select_if_type(types);
        let branch = |arg: &UntypedExpr| -> OwnedValue {
            let (branch_type, value) = self.apply_or_absent(arg, Types::single(var_type));
            let convertible = branch_type == var_type
                || branch_type == VarType::None
                || (branch_type.is_numerical() && var_type.is_numerical())
                || (branch_type == VarType::Str && var_type == VarType::F64);
            if convertible {
                convert(value, var_type)
            } else {
                OwnedValue::None
            }
        };
        let when_true = branch(&args[1]);
        let when_false = branch(&args[2]);
        let value = match condition.1 {
            OwnedValue::Bool(true) => when_true,
            OwnedValue::Bool(false) => when_false,
            _ => OwnedValue::None,
        };
        (var_type, value)
    }

    fn call_string_function(&self, function: Function, args: &[UntypedExpr]) -> Typed {
        let input_index = if matches!(function, Function::Concat | Function::TextJoin) {
            2
        } else {
            0
        };
        let inputs: Vec<Typed> = args[input_index..]
            .iter()
            .take(if input_index == 0 { 1 } else { usize::MAX })
            .map(|arg| self.apply(arg, Types::STRING))
            .collect();
        if inputs.iter().any(|(t, _)| *t != VarType::Str) {
            return absent();
        }
        let string_literal = |index: usize| -> Option<&str> {
            match args.get(index) {
                Some(UntypedExpr::Literal(Literal::String(s))) => Some(s.as_ref()),
                _ => None,
            }
        };
        // Constants that make the call absent on every row.
        let constant = |index: usize| -> Result<Option<i64>, ()> {
            match args.get(index) {
                None => Ok(None),
                Some(arg) => match constant_i64(arg) {
                    Some(value) if value >= 0 => Ok(Some(value)),
                    _ => Err(()),
                },
            }
        };
        let strings: Option<Vec<&str>> = inputs
            .iter()
            .map(|(_, value)| match value {
                OwnedValue::Str(s) => Some(s.as_str()),
                _ => None,
            })
            .collect();
        let value = match function {
            Function::Lower | Function::Upper | Function::Trim | Function::RegexpExtract => {
                let Some(strings) = strings else {
                    return (VarType::Str, OwnedValue::None);
                };
                let s = strings[0];
                match function {
                    Function::Lower => Some(s.to_lowercase()),
                    Function::Upper => Some(s.to_uppercase()),
                    Function::Trim => {
                        let delimiter = string_literal(1).unwrap();
                        let mode = string_literal(2).unwrap();
                        let mut out = s;
                        if !delimiter.is_empty() {
                            if mode.eq_ignore_ascii_case("leading")
                                || mode.eq_ignore_ascii_case("both")
                            {
                                out = out.strip_prefix(delimiter).unwrap_or(out);
                            }
                            if mode.eq_ignore_ascii_case("trailing")
                                || mode.eq_ignore_ascii_case("both")
                            {
                                out = out.strip_suffix(delimiter).unwrap_or(out);
                            }
                        }
                        Some(out.to_string())
                    }
                    _ => {
                        let pattern = string_literal(1).unwrap();
                        let group = match args.get(2) {
                            Some(UntypedExpr::Literal(Literal::U64(group))) => *group as usize,
                            _ => 0,
                        };
                        regex::Regex::new(pattern)
                            .unwrap()
                            .captures(s)
                            .and_then(|captures| captures.get(group))
                            .map(|m| m.as_str().to_string())
                    }
                }
            }
            Function::Left | Function::Right => {
                let Ok(Some(length)) = constant(1) else {
                    return absent();
                };
                let Some(strings) = strings else {
                    return (VarType::Str, OwnedValue::None);
                };
                let s = strings[0];
                let length = (length as usize).min(s.len());
                if function == Function::Left {
                    s.is_char_boundary(length).then(|| s[..length].to_string())
                } else {
                    let start = s.len() - length;
                    s.is_char_boundary(start).then(|| s[start..].to_string())
                }
            }
            Function::Substring => {
                let (Ok(Some(start)), Ok(Some(length))) = (constant(1), constant(2)) else {
                    return absent();
                };
                let Some(strings) = strings else {
                    return (VarType::Str, OwnedValue::None);
                };
                let s = strings[0];
                let (start, length) = (start as usize, length as usize);
                if start >= s.len() || length == 0 {
                    Some(String::new())
                } else {
                    let end = start.saturating_add(length).min(s.len());
                    (s.is_char_boundary(start) && s.is_char_boundary(end))
                        .then(|| s[start..end].to_string())
                }
            }
            Function::SplitAfter | Function::SplitBefore => {
                let Some(separator) = string_literal(1) else {
                    return absent();
                };
                let Ok(occurrence) = constant(2) else {
                    return absent();
                };
                let occurrence = occurrence.unwrap_or(0) as usize;
                let Some(strings) = strings else {
                    return (VarType::Str, OwnedValue::None);
                };
                let s = strings[0];
                Some(if separator.is_empty() {
                    if function == Function::SplitBefore {
                        String::new()
                    } else {
                        s.to_string()
                    }
                } else {
                    match s.match_indices(separator).nth(occurrence) {
                        Some((index, matched)) if function == Function::SplitBefore => {
                            let _ = matched;
                            s[..index].to_string()
                        }
                        Some((index, matched)) => s[index + matched.len()..].to_string(),
                        None => String::new(),
                    }
                })
            }
            Function::Concat | Function::TextJoin => {
                let Some(strings) = strings else {
                    return (VarType::Str, OwnedValue::None);
                };
                let delimiter = string_literal(0).unwrap();
                let ignore_empty = string_literal(1).unwrap().eq_ignore_ascii_case("true");
                let mut out = String::new();
                for part in strings {
                    if ignore_empty && part.is_empty() {
                        continue;
                    }
                    if !out.is_empty() {
                        out.push_str(delimiter);
                    }
                    out.push_str(part);
                }
                Some(out)
            }
            _ => unreachable!("{function:?} is not a string function"),
        };
        (
            VarType::Str,
            value.map_or(OwnedValue::None, OwnedValue::Str),
        )
    }
}

fn numerical_operation(function: Function, var_type: VarType, values: &[OwnedValue]) -> OwnedValue {
    match var_type {
        VarType::I64 => {
            let values: Vec<i64> = values
                .iter()
                .map(|value| match value {
                    OwnedValue::I64(v) => *v,
                    other => panic!("expected an i64, got {other:?}"),
                })
                .collect();
            OwnedValue::I64(match function {
                Function::Add => values.iter().fold(0i64, |sum, v| sum.wrapping_add(*v)),
                Function::Subtract => values[0].wrapping_sub(values[1]),
                Function::Multiply => values[0].wrapping_mul(values[1]),
                Function::Min => values
                    .iter()
                    .fold(i64::MAX, |min, v| if *v < min { *v } else { min }),
                _ => values
                    .iter()
                    .fold(i64::MIN, |max, v| if *v > max { *v } else { max }),
            })
        }
        VarType::U64 => {
            let values: Vec<u64> = values
                .iter()
                .map(|value| match value {
                    OwnedValue::U64(v) => *v,
                    other => panic!("expected a u64, got {other:?}"),
                })
                .collect();
            OwnedValue::U64(match function {
                Function::Add => values.iter().fold(0u64, |sum, v| sum.wrapping_add(*v)),
                Function::Subtract => values[0].wrapping_sub(values[1]),
                Function::Multiply => values[0].wrapping_mul(values[1]),
                Function::Min => values
                    .iter()
                    .fold(u64::MAX, |min, v| if *v < min { *v } else { min }),
                _ => values
                    .iter()
                    .fold(0, |max, v| if *v > max { *v } else { max }),
            })
        }
        _ => {
            let values: Vec<f64> = values
                .iter()
                .map(|value| match value {
                    OwnedValue::F64(v) => *v,
                    other => panic!("expected an f64, got {other:?}"),
                })
                .collect();
            OwnedValue::F64(match function {
                Function::Add => values.iter().fold(0.0, |sum, v| sum + v),
                Function::Subtract => values[0] - values[1],
                Function::Multiply => values[0] * values[1],
                Function::Min => values
                    .iter()
                    .fold(f64::INFINITY, |min, v| if *v < min { *v } else { min }),
                _ => values
                    .iter()
                    .fold(f64::NEG_INFINITY, |max, v| if *v > max { *v } else { max }),
            })
        }
    }
}
