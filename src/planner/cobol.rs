//! Capture arithmetic inside COBOL COMPUTE before DataFusion plans its operators.
use super::names::INTERNAL_PREFIX;
use crate::{
    config::CobolMode,
    error::{Error, Result},
    functions::cobol_compute::{Compute, Decimal, Expression, Operator},
};
use datafusion::{
    logical_expr::ScalarUDF,
    prelude::SessionContext,
    sql::sqlparser::ast::{
        BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
        ObjectName, ObjectNamePart, Statement, UnaryOperator, Value, VisitMut, VisitorMut,
    },
};
use sha2::{Digest, Sha256};
use std::ops::ControlFlow;

pub(super) fn rewrite(
    context: &SessionContext,
    statements: &mut Vec<Statement>,
    mode: Option<CobolMode>,
) -> Result<bool> {
    let mut rewriter = Rewrite {
        context,
        mode,
        changed: false,
    };
    match statements.visit(&mut rewriter) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(rewriter.changed),
    }
}

struct Rewrite<'a> {
    context: &'a SessionContext,
    mode: Option<CobolMode>,
    changed: bool,
}

impl VisitorMut for Rewrite<'_> {
    type Break = Error;

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(function) = expr
            && let [part] = function.name.0.as_slice()
            && let Some(ident) = part.as_ident()
        {
            let matched = |name: &str| {
                if ident.quote_style.is_some() {
                    ident.value == name
                } else {
                    ident.value.eq_ignore_ascii_case(name)
                }
            };
            let rounded = match (matched("cobol_compute"), matched("cobol_compute_rounded")) {
                (true, _) => false,
                (_, true) => true,
                _ => return ControlFlow::Continue(()),
            };
            if let Err(error) = self.bind(function, rounded) {
                return ControlFlow::Break(error);
            }
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

impl Rewrite<'_> {
    fn bind(&self, function: &mut Function, rounded: bool) -> Result<()> {
        let name = function.name.to_string();
        let mode = self
            .mode
            .ok_or_else(|| Error::sql(format!("{name} requires cobol.mode in the job YAML")))?;
        let display = function.to_string();
        let usage = || {
            Error::sql(format!(
                "{name} requires exactly two arguments (expression, scale)"
            ))
        };
        let FunctionArguments::List(args) = &mut function.args else {
            return Err(usage());
        };
        if !matches!(function.parameters, FunctionArguments::None)
            || !function.within_group.is_empty()
            || function.filter.is_some()
            || function.null_treatment.is_some()
            || function.over.is_some()
            || args.duplicate_treatment.is_some()
            || !args.clauses.is_empty()
        {
            return Err(usage());
        }
        let [
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(scale)),
        ] = args.args.as_slice()
        else {
            return Err(usage());
        };
        let max_scale = mode.result_precision() as i8;
        let scale = numeric_literal(scale)
            .and_then(|text| text.parse::<i8>().ok())
            .filter(|scale| (-38..=max_scale).contains(scale))
            .ok_or_else(|| {
                Error::sql(format!(
                    "{name} scale must be an integer literal between -38 and {max_scale}"
                ))
            })?;
        if mode == CobolMode::IbmExtend && rounded && scale == 31 {
            return Err(Error::sql(format!(
                "{name} does not support scale 31 in ibm-extend mode"
            )));
        }
        let mut operands = Vec::new();
        let expression = compile(expression, &mut operands).map_err(|e| e.context(&name))?;
        // A registered function owns its expression. Equal calls can reuse a
        // name, even when multiple statements are planned in the same session.
        let hash = Sha256::digest(format!("{mode:?}\n{display}"));
        let internal_name = format!("{INTERNAL_PREFIX}cobol_{}", hex::encode(hash));
        self.context.register_udf(ScalarUDF::from(Compute::new(
            internal_name.clone(),
            display,
            mode,
            scale,
            rounded,
            expression,
            operands.len(),
        )));
        function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::with_quote(
            '"',
            internal_name,
        ))]);
        args.args = operands
            .into_iter()
            .map(|expression| FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)))
            .collect();
        Ok(())
    }
}

fn numeric_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => Some(text.clone()),
            _ => None,
        },
        Expr::Nested(expr)
        | Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => numeric_literal(expr),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => numeric_literal(expr).map(|text| match text.strip_prefix('-') {
            Some(positive) => positive.to_owned(),
            None => format!("-{text}"),
        }),
        _ => None,
    }
}

fn compile(expr: &Expr, operands: &mut Vec<Expr>) -> Result<Expression> {
    match expr {
        Expr::Nested(expr)
        | Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => compile(expr, operands),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => Ok(Expression::Negate(Box::new(compile(expr, operands)?))),
        Expr::BinaryOp { left, op, right } => {
            let op = match op {
                BinaryOperator::Plus => Operator::Add,
                BinaryOperator::Minus => Operator::Subtract,
                BinaryOperator::Multiply => Operator::Multiply,
                BinaryOperator::Divide => Operator::Divide,
                _ => {
                    return Err(Error::sql(format!(
                        "unsupported COBOL arithmetic operator {op}"
                    )));
                }
            };
            Ok(Expression::Binary(
                op,
                Box::new(compile(left, operands)?),
                Box::new(compile(right, operands)?),
            ))
        }
        Expr::Value(value) if matches!(value.value, Value::Number(_, _)) => {
            let Value::Number(text, _) = &value.value else {
                unreachable!()
            };
            Decimal::literal(text)
                .map(Expression::Literal)
                .ok_or_else(|| Error::sql("COBOL numeric literal is outside the supported range"))
        }
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::CompoundFieldAccess { .. }
        | Expr::Cast { .. }
        | Expr::Function(_)
        | Expr::TypedString(_)
        | Expr::Value(_) => {
            let mut operand = expr.clone();
            if let Expr::Cast {
                expr, data_type, ..
            } = &mut operand
                && matches!(
                    data_type,
                    datafusion::sql::sqlparser::ast::DataType::Decimal(_)
                        | datafusion::sql::sqlparser::ast::DataType::Numeric(_)
                        | datafusion::sql::sqlparser::ast::DataType::Dec(_)
                )
                && let Some(text) = numeric_literal(expr)
            {
                // A decimal cast of a numeric literal must not first parse it as Float64.
                **expr = Expr::Value(Value::SingleQuotedString(text).into());
            }
            let index = operands.len();
            operands.push(operand);
            Ok(Expression::Input(index))
        }
        _ => Err(Error::sql(
            "expected a COBOL arithmetic expression with fixed-point operands",
        )),
    }
}
