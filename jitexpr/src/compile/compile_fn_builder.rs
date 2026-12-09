use std::collections::HashMap;
use std::marker::PhantomData;
use std::mem;
use std::sync::Arc;

use cranelift::codegen::Context as CodegenContext;
use cranelift::codegen::control::ControlPlane;
use cranelift::codegen::ir::{MemFlagsData, UserFuncName};
use cranelift::prelude::*;
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{FuncId, Module, ModuleError, default_libcall_names};
use regex::Regex;

use super::compiled_fn::JitEntry;
use super::{
    CompileError, CompiledFn, LoweringContext, TypedExpr, TypedExprAst, TypedLiteral, TypedVariable,
};
use crate::ast::{Function, UntypedExpr, strip_unused_regexp_captures};
use crate::functions::{
    RegexpExtractFnCall, SharedRegexMatches, declare_native_functions, register_jit_symbols,
};
use crate::types::VarType;

pub(crate) struct CompileFnBuilder<'types, 'names> {
    variable_types: HashMap<&'names str, VarType>,
    input_vars: Vec<TypedVariable>,
    regexes: Vec<Arc<Regex>>,
    _types_lifetime: PhantomData<&'types ()>,
}

pub(super) struct LoweredFunction {
    module: JITModule,
    pub(super) context: CodegenContext,
    function_id: FuncId,
    pub(super) input_vars: Vec<TypedVariable>,
    expression: Box<TypedExpr>,
}

fn make_jit_builder() -> Result<JITBuilder, CompileError> {
    let mut shared_flags = settings::builder();
    shared_flags
        .set("opt_level", "speed")
        .map_err(ModuleError::from)?;
    shared_flags
        .set("use_colocated_libcalls", "false")
        .map_err(ModuleError::from)?;
    shared_flags
        .set("is_pic", "false")
        .map_err(ModuleError::from)?;

    let isa_builder = cranelift_native::builder().unwrap_or_else(|message| {
        panic!("host machine is not supported: {message}");
    });
    #[cfg(target_arch = "aarch64")]
    let isa_builder = {
        let mut isa_builder = isa_builder;
        isa_builder
            .set("sign_return_address", "false")
            .map_err(ModuleError::from)?;
        isa_builder
            .set("sign_return_address_all", "false")
            .map_err(ModuleError::from)?;
        isa_builder
    };
    let isa = isa_builder
        .finish(settings::Flags::new(shared_flags))
        .map_err(ModuleError::from)?;

    Ok(JITBuilder::with_isa(isa, default_libcall_names()))
}

impl<'types, 'names> CompileFnBuilder<'types, 'names> {
    pub(crate) fn new(variable_types: &'types HashMap<&'names str, VarType>) -> Self {
        CompileFnBuilder {
            variable_types: variable_types.clone(),
            input_vars: Vec::new(),
            regexes: Vec::new(),
            _types_lifetime: PhantomData,
        }
    }

    /// Interns a compiled `REGEXP_EXTRACT` pattern so duplicate patterns within an expression
    /// compile once and share a single per-context `CaptureLocations` buffer.
    pub(crate) fn intern_regex(
        &mut self,
        pattern: &str,
    ) -> Result<(usize, Arc<Regex>), CompileError> {
        if let Some((id, regex)) = self
            .regexes
            .iter()
            .enumerate()
            .find(|(_, regex)| regex.as_str() == pattern)
        {
            return Ok((id, Arc::clone(regex)));
        }
        let regex = Arc::new(
            Regex::new(pattern).map_err(|source| CompileError::InvalidRegex {
                pattern: pattern.to_string(),
                source,
            })?,
        );
        let id = self.regexes.len();
        self.regexes.push(Arc::clone(&regex));
        Ok((id, regex))
    }

    /// If a variable is missing from `variable_types`, it is treated as `None`.
    pub(crate) fn build_typed_expr(
        &mut self,
        untyped_expr: &UntypedExpr,
    ) -> Result<TypedExpr, CompileError> {
        let untyped_expr = strip_unused_regexp_captures(untyped_expr);
        // Drop segment columns whose type cannot satisfy the expression's static type constraints
        // (treating them as missing on this segment). This prevents a mismatched column (e.g.
        // `b1: U64` in `(IF b0 (IF false true b1) b1)`) from hijacking an enclosing `IF`'s type.
        if let Ok(inferred) = crate::ast::infer_types(&untyped_expr) {
            self.variable_types.retain(|name, var_type| {
                inferred
                    .get(name)
                    .is_none_or(|allowed| allowed.contains(*var_type))
            });
        }
        let mut typed_expr = self.synthesize_types(&untyped_expr)?;
        self.assign_variable_ids(&mut typed_expr);
        Ok(typed_expr)
    }

    pub(crate) fn assign_variable_ids(&mut self, typed_expr: &mut TypedExpr) {
        self.input_vars = assign_variable_ids(typed_expr);
    }

    /// Synthesizes a [`TypedExpr`] in a single bottom-up pass: leaves take their concrete types
    /// (missing variables become `None`), children are typed first, and each function validates
    /// and coerces its already-typed arguments.
    fn synthesize_types(&mut self, untyped_expr: &UntypedExpr) -> Result<TypedExpr, CompileError> {
        match untyped_expr {
            UntypedExpr::Literal(literal) => Ok(TypedExpr::from_typed_literal(
                TypedLiteral::from_untyped(literal),
            )),
            UntypedExpr::Variable(variable_name) => {
                let variable_type = self
                    .variable_types
                    .get(variable_name.as_ref())
                    .copied()
                    .unwrap_or(VarType::None);
                if variable_type == VarType::None {
                    Ok(TypedExpr::none())
                } else {
                    Ok(TypedExpr {
                        return_type: variable_type,
                        ast: TypedExprAst::variable(variable_name, variable_type),
                    })
                }
            }
            UntypedExpr::FnCall { function, args } => {
                // Validate argument count and literal-arg contracts against the untyped AST before
                // normalizing child literals (e.g. `1u64` -> `1i64`).
                function.validate_args(args)?;
                let typed_args = args
                    .iter()
                    .map(|arg| self.synthesize_types(arg))
                    .collect::<Result<Vec<_>, _>>()?;
                if *function == Function::RegexpExtract {
                    RegexpExtractFnCall::build_typed_with_context(typed_args, self)
                } else {
                    function.build_typed(typed_args)
                }
            }
        }
    }

    pub(super) fn compile_typed_expr(
        self,
        expression: TypedExpr,
    ) -> Result<CompiledFn, CompileError> {
        self.lower_typed_expr(expression)?.into_compiled_fn()
    }

    /// Compiles an expression whose variable ids are already assigned.
    ///
    /// Precondition: `input_vars` are the inputs of `expression`, as assigned by
    /// `assign_variable_ids`.
    pub(super) fn compile_with_inputs(
        input_vars: Vec<TypedVariable>,
        expression: TypedExpr,
    ) -> Result<CompiledFn, CompileError> {
        // The variable types are only used to build a typed expression: `expression` is already
        // typed.
        let builder = CompileFnBuilder {
            variable_types: HashMap::new(),
            input_vars,
            regexes: Vec::new(),
            _types_lifetime: PhantomData,
        };
        builder.compile_typed_expr(expression)
    }

    pub(super) fn compile_typed_expr_to_assembly(
        self,
        expression: TypedExpr,
    ) -> Result<String, CompileError> {
        self.lower_typed_expr(expression)?.into_assembly()
    }

    fn lower_typed_expr(self, expression: TypedExpr) -> Result<LoweredFunction, CompileError> {
        self.lower_typed_expr_with_builder(expression, make_jit_builder()?)
    }

    pub(super) fn lower_typed_expr_with_builder(
        self,
        expression: TypedExpr,
        mut jit_builder: JITBuilder,
    ) -> Result<LoweredFunction, CompileError> {
        let CompileFnBuilder { input_vars, .. } = self;
        let expression = Box::new(expression);

        register_jit_symbols(&mut jit_builder);
        let mut module = JITModule::new(jit_builder);
        let target_config = module.target_config();
        let pointer_type = target_config.pointer_type();

        // The native entry point mirrors JitEntry: its arguments point to the
        // input slots and evaluation context. VariableValue is returned as
        // two integer-class values according to the native C ABI.
        let mut signature = module.make_signature();
        signature.params.push(AbiParam::new(pointer_type));
        signature.params.push(AbiParam::new(pointer_type));
        signature.returns.push(AbiParam::new(types::I64));
        signature.returns.push(AbiParam::new(types::I64));
        let function_id = module.declare_anonymous_function(&signature)?;

        let mut context = module.make_context();
        context.func.signature = signature;
        context.func.name = UserFuncName::user(0, function_id.as_u32());
        let native_functions =
            declare_native_functions(&mut module, &mut context.func, pointer_type)?;

        let mut function_builder_context = FunctionBuilderContext::new();
        {
            let mut builder =
                FunctionBuilder::new(&mut context.func, &mut function_builder_context);
            let entry_block = builder.create_block();
            builder.append_block_params_for_function_params(entry_block);
            builder.switch_to_block(entry_block);
            builder.seal_block(entry_block);

            let args_ptr = builder.block_params(entry_block)[0];
            let eval_context_ptr = builder.block_params(entry_block)[1];
            let mut lowering_context = LoweringContext {
                args_ptr,
                eval_context_ptr,
                string_arena_was_reset: false,
                pointer_type,
                native_functions: &native_functions,
                shared_regex_matches: SharedRegexMatches::collect(&expression),
            };
            let lowered = lowering_context.compile_expr(&expression, &mut builder)?;
            let value_bits = match expression.return_type {
                VarType::Bool => builder.ins().uextend(types::I64, lowered.value),
                VarType::F64 => {
                    builder
                        .ins()
                        .bitcast(types::I64, MemFlagsData::new(), lowered.value)
                }
                VarType::Str => {
                    // Str returns `(ptr, len)` without `is_present`, so zero `ptr` when absent.
                    let null = builder.ins().iconst(pointer_type, 0);
                    builder
                        .ins()
                        .select(lowered.is_present, lowered.value, null)
                }
                VarType::U64 | VarType::I64 | VarType::None => lowered.value,
            };
            let second_word = if expression.return_type == VarType::Str {
                lowered.string_len
            } else {
                builder.ins().uextend(types::I64, lowered.is_present)
            };
            builder.ins().return_(&[value_bits, second_word]);
            builder.finalize(target_config);
        }

        Ok(LoweredFunction {
            module,
            context,
            function_id,
            input_vars,
            expression,
        })
    }
}

impl LoweredFunction {
    pub(super) fn into_compiled_fn(self) -> Result<CompiledFn, CompileError> {
        let LoweredFunction {
            mut module,
            mut context,
            function_id,
            input_vars,
            expression,
        } = self;

        module.define_function(function_id, &mut context)?;
        module.finalize_definitions()?;

        let code = module.get_finalized_function(function_id);
        // SAFETY: `code` is the finalized entry point for the function whose ABI
        // was built above to exactly match `JitEntry`. The module is retained by
        // `CompiledFn`, so its executable allocation outlives `entry`.
        let entry = unsafe { mem::transmute::<*const u8, JitEntry>(code) };
        Ok(CompiledFn::new(entry, module, input_vars, expression))
    }

    fn into_assembly(mut self) -> Result<String, CompileError> {
        self.context.set_disasm(true);
        let compiled_code = self
            .context
            .compile(self.module.isa(), &mut ControlPlane::default())
            .map_err(ModuleError::from)?;
        Ok(compiled_code
            .vcode
            .clone()
            .expect("Cranelift assembly was requested before compilation"))
    }
}

fn assign_variable_ids(expr: &mut TypedExpr) -> Vec<TypedVariable> {
    let mut name_to_vars: HashMap<Arc<str>, TypedVariable> = HashMap::new();
    assign_variable_ids_aux(&mut expr.ast, &mut name_to_vars);
    let mut input_vars: Vec<TypedVariable> = name_to_vars.into_values().collect();
    input_vars.sort_by_key(|var| var.variable_id);
    input_vars
}

fn assign_variable_ids_aux(
    ast: &mut TypedExprAst,
    name_to_vars: &mut HashMap<Arc<str>, TypedVariable>,
) {
    match ast {
        TypedExprAst::Literal(_) => {}
        TypedExprAst::Variable(var) => {
            if let Some(typed_var) = name_to_vars.get(&var.variable_name) {
                assert_eq!(
                    typed_var.r#type, var.r#type,
                    "variable `{}` appears with two different types (`{:?}` and `{:?}`); a typed \
                     expr AST must be built with a single explicit type per variable",
                    var.variable_name, typed_var.r#type, var.r#type,
                );
                var.variable_id = typed_var.variable_id;
            } else {
                var.variable_id = name_to_vars.len();
                name_to_vars.insert(var.variable_name.clone(), var.clone());
            };
        }
        TypedExprAst::Coerce { expr, .. } => {
            assign_variable_ids_aux(&mut expr.ast, name_to_vars);
        }
        TypedExprAst::FnCall(fn_call) => {
            for arg in fn_call.args_mut() {
                assign_variable_ids_aux(&mut arg.ast, name_to_vars);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::ast::Function;
    use crate::functions::{AddFnCall, FnCallEnum};

    #[test]
    fn test_regexp_extract_matches_shared_haystack_and_pattern_once() {
        let pattern = r#"^(\\d+)\\.(\\d+)$"#;
        let untyped_expr = crate::ast::deserialize(&format!(
            r#"(ADD (REGEXP_EXTRACT a "{pattern}" 1u64) (REGEXP_EXTRACT a "{pattern}" 2u64)
                (REGEXP_EXTRACT b "{pattern}" 1u64))"#
        ))
        .unwrap();
        let variable_types = HashMap::from([("a", VarType::Str), ("b", VarType::Str)]);
        let mut builder = CompileFnBuilder::new(&variable_types);
        let typed_expr = builder.build_typed_expr(&untyped_expr).unwrap();
        // Identical patterns across all 3 calls intern to a single compiled Regex.
        assert_eq!(builder.regexes.len(), 1);
        let lowered = builder.lower_typed_expr(typed_expr).unwrap();

        let ir = lowered.context.func.display().to_string();
        let num_calls = ir.lines().filter(|line| line.contains("call fn")).count();
        // One shared match of `a`, one match of `b`, and one `Str -> F64` coercion per operand.
        assert_eq!(num_calls, 1 + 1 + 3, "{ir}");
    }

    #[test]
    fn test_regexp_extract_oob_capture_emits_no_call() {
        let untyped_expr =
            crate::ast::deserialize(r#"(REGEXP_EXTRACT a "([a-z]+)" 99u64)"#).unwrap();
        let variable_types = HashMap::from([("a", VarType::Str)]);
        let mut builder = CompileFnBuilder::new(&variable_types);
        let typed_expr = builder.build_typed_expr(&untyped_expr).unwrap();
        let lowered = builder.lower_typed_expr(typed_expr).unwrap();

        let ir = lowered.context.func.display().to_string();
        let num_calls = ir.lines().filter(|line| line.contains("call fn")).count();
        assert_eq!(num_calls, 0, "{ir}");
    }

    #[test]
    fn test_apply_types_to_literal() {
        let untyped_expr = UntypedExpr::literal("hello");
        let variable_types = HashMap::new();
        let mut builder = CompileFnBuilder::new(&variable_types);
        let typed_expr = builder.build_typed_expr(&untyped_expr).unwrap();

        assert_eq!(typed_expr.return_type, VarType::Str);
        let TypedExprAst::Literal(TypedLiteral::String(value)) = typed_expr.ast else {
            panic!("expected a typed string literal");
        };
        assert_eq!(value.as_ref(), "hello");
    }

    #[test]
    fn test_assign_variable_ids_two_variables_different_types() {
        let untyped_expr = UntypedExpr::new_fn_call(
            Function::Add,
            vec![UntypedExpr::variable("x"), UntypedExpr::variable("y")],
        )
        .unwrap();
        let variable_types = HashMap::from([("x", VarType::U64), ("y", VarType::F64)]);
        let mut builder = CompileFnBuilder::new(&variable_types);

        let _typed_expr = builder.build_typed_expr(&untyped_expr).unwrap();
        let var_args = &builder.input_vars;

        assert_eq!(var_args.len(), 2);
        assert_eq!(var_args[0].variable_name.as_ref(), "x");
        assert_eq!(var_args[0].r#type, VarType::U64);
        assert_eq!(var_args[0].variable_id, 0);
        assert_eq!(var_args[1].variable_name.as_ref(), "y");
        assert_eq!(var_args[1].r#type, VarType::F64);
        assert_eq!(var_args[1].variable_id, 1);
    }

    #[test]
    #[should_panic(expected = "appears with two different types")]
    fn test_assign_variable_ids_panics_on_inconsistent_types() {
        let mut typed_expr = TypedExpr {
            return_type: VarType::F64,
            ast: TypedExprAst::FnCall(FnCallEnum::Add(AddFnCall {
                args: vec![
                    TypedExprAst::variable("x", VarType::U64).with_type(VarType::U64),
                    TypedExprAst::variable("x", VarType::F64).with_type(VarType::F64),
                ]
                .into_boxed_slice(),
            })),
        };

        assign_variable_ids(&mut typed_expr);
    }

    #[test]
    fn test_assign_variable_ids_dedups_repeated_variable() {
        let untyped_expr = UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::variable("x"),
                UntypedExpr::new_fn_call(
                    Function::Add,
                    vec![UntypedExpr::variable("y"), UntypedExpr::variable("x")],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let variable_types: HashMap<&str, VarType> =
            HashMap::from([("x", VarType::U64), ("y", VarType::U64)]);
        let mut builder = CompileFnBuilder::new(&variable_types);

        let _typed_expr = builder.build_typed_expr(&untyped_expr).unwrap();
        let var_args = &builder.input_vars;

        assert_eq!(var_args.len(), 2);
        assert_eq!(var_args[0].variable_name.as_ref(), "x");
        assert_eq!(var_args[0].r#type, VarType::U64);
        assert_eq!(var_args[0].variable_id, 0);
        assert_eq!(var_args[1].variable_name.as_ref(), "y");
        assert_eq!(var_args[1].r#type, VarType::U64);
        assert_eq!(var_args[1].variable_id, 1);
    }

    #[test]
    fn test_jit_entry_returns_variable_value_as_two_abi_words() {
        let variable_types = HashMap::new();
        let mut builder = CompileFnBuilder::new(&variable_types);
        let expression = builder
            .build_typed_expr(&UntypedExpr::literal(1u64))
            .unwrap();

        let lowered = builder.lower_typed_expr(expression).unwrap();
        let signature = &lowered.context.func.signature;

        assert_eq!(signature.params.len(), 2);
        assert!(
            signature
                .params
                .iter()
                .all(|param| param.value_type == types::I64)
        );
        assert_eq!(signature.returns.len(), 2);
        assert_eq!(signature.returns[0].value_type, types::I64);
        assert_eq!(signature.returns[1].value_type, types::I64);
    }
}
