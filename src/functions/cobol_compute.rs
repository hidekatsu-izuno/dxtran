//! Execution of a COBOL expression compiled before DataFusion's SQL type coercion.
mod decimal;

pub(crate) use decimal::{Decimal, Expression, Operator};

use super::arguments::Arguments;
use crate::config::CobolMode;
use datafusion::{
    arrow::{array::Decimal128Builder, datatypes::DataType},
    common::Result,
    logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility},
};
use decimal::Format;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct Compute {
    name: String,
    display: String,
    mode: CobolMode,
    scale: i8,
    rounded: bool,
    expression: Expression,
    signature: Signature,
}

impl Compute {
    pub(crate) fn new(
        name: String,
        display: String,
        mode: CobolMode,
        scale: i8,
        rounded: bool,
        expression: Expression,
        input_count: usize,
    ) -> Self {
        Self {
            name,
            display,
            mode,
            scale,
            rounded,
            expression,
            signature: if input_count == 0 {
                Signature::nullary(Volatility::Immutable)
            } else {
                Signature::any(input_count, Volatility::Immutable)
            },
        }
    }
}

impl ScalarUDFImpl for Compute {
    fn name(&self) -> &str {
        &self.name
    }

    fn schema_name(&self, _args: &[datafusion::logical_expr::Expr]) -> Result<String> {
        Ok(self.display.clone())
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        for data_type in types {
            Format::of_type(data_type)?;
        }
        Ok(DataType::Decimal128(
            self.mode.result_precision(),
            self.scale,
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let inputs = args
            .args
            .iter()
            .map(|arg| Format::of_type(&arg.data_type()))
            .collect::<Result<Vec<_>>>()?;
        let expression = self
            .expression
            .prepare(self.mode, &inputs, self.scale, self.rounded)?;
        let arguments = Arguments::new(&args.args)?;
        let mut result = Decimal128Builder::with_capacity(arguments.rows())
            .with_precision_and_scale(self.mode.result_precision(), self.scale)?;
        for row in 0..arguments.rows() {
            if arguments.is_null(row) {
                result.append_null();
            } else {
                result.append_value(expression.result(
                    self.mode,
                    self.scale,
                    self.rounded,
                    |index| arguments.value(index, row),
                )?);
            }
        }
        arguments.finish(Arc::new(result.finish()))
    }
}
