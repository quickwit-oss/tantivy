use std::sync::Arc;

use crate::ast::{InferredTypeSet, Literal};
use crate::functions::FnCallEnum;
use crate::types::{SafeF64, VarType};

#[derive(Clone, PartialEq)]
pub struct TypedVariable {
    /// The source-level variable name.
    pub variable_name: Arc<str>,
    /// The concrete type expected in this input slot.
    pub r#type: VarType,
    /// The position in the compiled input array.
    pub variable_id: usize,
}

#[derive(Clone, PartialEq)]
pub(crate) struct TypedExpr {
    pub(crate) return_type: VarType,
    pub(crate) ast: TypedExprAst,
}

impl TypedExpr {
    pub(crate) fn coerce(self, target_type: VarType) -> TypedExpr {
        if target_type == self.return_type {
            self
        } else if self.return_type == VarType::None {
            // Any absent expression lowers to a typed zero matching `target_type`.
            TypedExpr {
                return_type: target_type,
                ast: TypedExprAst::Literal(TypedLiteral::None),
            }
        } else {
            let TypedExpr { return_type, ast } = self;
            let ast = match (ast, target_type) {
                (TypedExprAst::Literal(TypedLiteral::U64(value)), VarType::I64)
                    if value <= i64::MAX as u64 =>
                {
                    TypedExprAst::Literal(TypedLiteral::I64(value as i64))
                }
                (TypedExprAst::Literal(TypedLiteral::U64(value)), VarType::F64) => {
                    TypedExprAst::Literal(TypedLiteral::F64(SafeF64::from_integer(value)))
                }
                (TypedExprAst::Literal(TypedLiteral::I64(value)), VarType::U64) if value >= 0 => {
                    TypedExprAst::Literal(TypedLiteral::U64(value as u64))
                }
                (TypedExprAst::Literal(TypedLiteral::I64(value)), VarType::F64) => {
                    TypedExprAst::Literal(TypedLiteral::F64(SafeF64::from_integer(value)))
                }
                (TypedExprAst::Literal(TypedLiteral::F64(value)), VarType::U64)
                    if value.get().fract() == 0.0
                        && value.get() >= 0.0
                        && value.get() < u64::MAX as f64 =>
                {
                    TypedExprAst::Literal(TypedLiteral::U64(value.get() as u64))
                }
                (TypedExprAst::Literal(TypedLiteral::F64(value)), VarType::I64)
                    if value.get().fract() == 0.0
                        && value.get() >= i64::MIN as f64
                        && value.get() < -(i64::MIN as f64) =>
                {
                    TypedExprAst::Literal(TypedLiteral::I64(value.get() as i64))
                }
                (TypedExprAst::Literal(TypedLiteral::String(value)), VarType::F64) => {
                    match crate::compile::str_to_f64::parse_str_to_f64(&value) {
                        Some(parsed) => TypedExprAst::Literal(TypedLiteral::F64(parsed)),
                        None => TypedExprAst::Literal(TypedLiteral::None),
                    }
                }
                (ast, target_type) => TypedExprAst::Coerce {
                    target_type,
                    expr: Box::new(TypedExpr { return_type, ast }),
                },
            };
            TypedExpr {
                return_type: target_type,
                ast,
            }
        }
    }

    pub(crate) fn none() -> TypedExpr {
        TypedExpr {
            return_type: VarType::None,
            ast: TypedExprAst::Literal(TypedLiteral::None),
        }
    }

    pub(crate) fn from_typed_literal(literal: TypedLiteral) -> TypedExpr {
        let return_type = literal.r#type();
        TypedExpr {
            return_type,
            ast: TypedExprAst::Literal(literal),
        }
    }

    /// Returns `true` if `self` is a string-returning function call (including an `IF` whose
    /// selected branch can come from a string function), as opposed to a bare `Str` variable or
    /// string literal.
    pub(crate) fn is_str_fn(&self) -> bool {
        if self.return_type != VarType::Str {
            return false;
        }
        match &self.ast {
            TypedExprAst::FnCall(FnCallEnum::If(if_call)) => {
                if_call.args[1].is_str_fn() || if_call.args[2].is_str_fn()
            }
            TypedExprAst::FnCall(_) => true,
            TypedExprAst::Literal(_) | TypedExprAst::Variable(_) | TypedExprAst::Coerce { .. } => {
                false
            }
        }
    }

    pub(crate) fn is_numeric_or_str_fn(&self) -> bool {
        self.return_type.is_numerical() || self.is_str_fn()
    }

    /// Returns the numeric types this expression can represent without a runtime cast.
    ///
    /// Numeric literals report all numeric types that can represent their value losslessly (e.g.
    /// `1i64` also fits `U64` and `F64`); string functions coerce to `F64`; variables and other
    /// function calls report only their concrete `return_type`.
    pub(crate) fn compatible_numerical_types(&self) -> InferredTypeSet {
        if self.is_str_fn() {
            return InferredTypeSet::F64;
        }
        match &self.ast {
            TypedExprAst::Literal(TypedLiteral::I64(value)) => InferredTypeSet {
                i64: true,
                u64: *value >= 0,
                f64: true,
                ..InferredTypeSet::NONE
            },
            TypedExprAst::Literal(TypedLiteral::U64(value)) => InferredTypeSet {
                i64: *value <= i64::MAX as u64,
                u64: true,
                f64: true,
                ..InferredTypeSet::NONE
            },
            TypedExprAst::Literal(TypedLiteral::F64(value)) => {
                let val = value.get();
                let is_integral = val.fract() == 0.0;
                InferredTypeSet {
                    i64: is_integral && val >= i64::MIN as f64 && val < -(i64::MIN as f64),
                    u64: is_integral && val >= 0.0 && val < u64::MAX as f64,
                    f64: true,
                    ..InferredTypeSet::NONE
                }
            }
            _ => match self.return_type {
                VarType::I64 => InferredTypeSet::I64,
                VarType::U64 => InferredTypeSet::U64,
                VarType::F64 => InferredTypeSet::F64,
                _ => InferredTypeSet::NONE,
            },
        }
    }

    /// Returns the types this expression can represent for polymorphic branch matching (`IF`).
    pub(crate) fn compatible_types(&self) -> InferredTypeSet {
        match self.return_type {
            VarType::Bool => InferredTypeSet::BOOLEAN,
            VarType::Str => InferredTypeSet::STRING,
            VarType::None => InferredTypeSet::NONE,
            VarType::I64 | VarType::U64 | VarType::F64 => self.compatible_numerical_types(),
        }
    }

    #[cfg(test)]
    pub(crate) fn literal(val: impl Into<Literal>) -> TypedExpr {
        let literal: Literal = val.into();
        let r#type = literal.r#type();
        let literal = match literal {
            Literal::None => TypedLiteral::None,
            Literal::Bool(value) => TypedLiteral::Bool(value),
            Literal::U64(value) => TypedLiteral::U64(value),
            Literal::I64(value) => TypedLiteral::I64(value),
            Literal::F64(value) => TypedLiteral::F64(value),
            Literal::String(_) => panic!("typed string literals require registered backing data"),
        };
        TypedExprAst::Literal(literal).with_type(r#type)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TypedLiteral {
    None,
    Bool(bool),
    U64(u64),
    I64(i64),
    F64(SafeF64),
    String(Arc<str>),
}

impl TypedLiteral {
    /// Converts an untyped [`Literal`] into its default normalized [`TypedLiteral`].
    ///
    /// Integral numeric literals that fit in `i64` normalize to `TypedLiteral::I64` (matching
    /// `TypedExpr`'s canonical representation); parent operators adapt them to `U64`/`F64` via
    /// [`TypedExpr::coerce`] when needed.
    pub(crate) fn from_untyped(literal: &Literal) -> TypedLiteral {
        match literal {
            Literal::None => TypedLiteral::None,
            Literal::Bool(value) => TypedLiteral::Bool(*value),
            Literal::I64(value) => TypedLiteral::I64(*value),
            Literal::U64(value) => {
                if *value <= i64::MAX as u64 {
                    TypedLiteral::I64(*value as i64)
                } else {
                    TypedLiteral::U64(*value)
                }
            }
            Literal::F64(value) => {
                let val = value.get();
                let is_integral = val.is_finite() && val.fract() == 0.0;
                if is_integral && val >= i64::MIN as f64 && val < -(i64::MIN as f64) {
                    TypedLiteral::I64(val as i64)
                } else if is_integral && val >= 0.0 && val < u64::MAX as f64 {
                    TypedLiteral::U64(val as u64)
                } else {
                    TypedLiteral::F64(*value)
                }
            }
            Literal::String(value) => TypedLiteral::String(Arc::clone(value)),
        }
    }

    pub(crate) fn r#type(&self) -> VarType {
        match self {
            TypedLiteral::None => VarType::None,
            TypedLiteral::Bool(_) => VarType::Bool,
            TypedLiteral::U64(_) => VarType::U64,
            TypedLiteral::I64(_) => VarType::I64,
            TypedLiteral::F64(_) => VarType::F64,
            TypedLiteral::String(_) => VarType::Str,
        }
    }
}

#[derive(Clone, PartialEq)]
pub(crate) enum TypedExprAst {
    Literal(TypedLiteral),
    Variable(TypedVariable),
    Coerce {
        target_type: VarType,
        expr: Box<TypedExpr>,
    },
    FnCall(FnCallEnum),
}

impl TypedExprAst {
    #[cfg(test)]
    pub(crate) fn with_type(self, return_type: VarType) -> TypedExpr {
        TypedExpr {
            return_type,
            ast: self,
        }
    }

    pub(crate) fn variable(variable_name: impl ToString, r#type: VarType) -> TypedExprAst {
        TypedExprAst::Variable(TypedVariable {
            variable_name: Arc::from(variable_name.to_string()),
            r#type,
            variable_id: 0,
        })
    }

    pub(crate) fn from_fn_call(fn_call: impl Into<FnCallEnum>) -> TypedExprAst {
        TypedExprAst::FnCall(fn_call.into())
    }
}

impl std::fmt::Debug for TypedExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "({:?} : {:?})", self.ast, self.return_type)
    }
}

impl std::fmt::Debug for TypedExprAst {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            TypedExprAst::Literal(literal) => write!(f, "{:?}", literal),
            TypedExprAst::Variable(variable) => write!(f, "{:?}", variable),
            TypedExprAst::Coerce { target_type, expr } => {
                write!(f, "coerce({:?} as {:?})", expr, target_type)
            }
            TypedExprAst::FnCall(fn_call) => {
                write!(f, "{fn_call:?}")
            }
        }
    }
}

impl std::fmt::Debug for TypedVariable {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{{{}:{:?}}}", self.variable_name, self.r#type)
    }
}
