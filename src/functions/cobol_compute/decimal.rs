//! Decimal arithmetic and intermediate-result sizing for COBOL COMPUTE.
use crate::config::CobolMode;
use datafusion::{
    arrow::datatypes::DataType,
    common::{Result, ScalarValue, exec_datafusion_err, plan_datafusion_err},
};
use num_bigint::{BigInt, Sign};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Decimal {
    coefficient: BigInt,
    scale: i32,
}

fn ten(digits: i32) -> BigInt {
    BigInt::from(10u8).pow(digits as u32)
}

fn quotient(numerator: BigInt, denominator: BigInt, rounded: bool) -> BigInt {
    let mut result = &numerator / &denominator;
    if rounded {
        let remainder = numerator % &denominator;
        if remainder.magnitude() * 2u8 >= *denominator.magnitude() {
            result += if remainder.sign() == denominator.sign() {
                1
            } else {
                -1
            };
        }
    }
    result
}

impl Decimal {
    fn new(coefficient: impl Into<BigInt>, scale: i32) -> Self {
        Self {
            coefficient: coefficient.into(),
            scale,
        }
    }

    pub(crate) fn literal(text: &str) -> Option<Self> {
        let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
        let exponent: i32 = exponent.parse().ok()?;
        let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = format!("{integer}{fraction}");
        let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
        // Bound the sizes used to represent operands. The standard exponent range
        // also gets checked when normalizing the result of each operation.
        let significant = digits.trim_start_matches('0');
        if significant.len() > 76 || !(-1075..=1075).contains(&scale) {
            return None;
        }
        let coefficient = digits.parse::<BigInt>().ok()?;
        Some(Self::new(coefficient, scale))
    }

    fn from_scalar(value: ScalarValue) -> Result<Self> {
        Ok(match value {
            ScalarValue::Int8(Some(v)) => Self::new(v, 0),
            ScalarValue::Int16(Some(v)) => Self::new(v, 0),
            ScalarValue::Int32(Some(v)) => Self::new(v, 0),
            ScalarValue::Int64(Some(v)) => Self::new(v, 0),
            ScalarValue::UInt8(Some(v)) => Self::new(v, 0),
            ScalarValue::UInt16(Some(v)) => Self::new(v, 0),
            ScalarValue::UInt32(Some(v)) => Self::new(v, 0),
            ScalarValue::UInt64(Some(v)) => Self::new(v, 0),
            ScalarValue::Decimal32(Some(v), _, s) => Self::new(v, s.into()),
            ScalarValue::Decimal64(Some(v), _, s) => Self::new(v, s.into()),
            ScalarValue::Decimal128(Some(v), _, s) => Self::new(v, s.into()),
            ScalarValue::Decimal256(Some(v), _, s) => {
                Self::new(BigInt::from_signed_bytes_le(&v.to_le_bytes()), s.into())
            }
            _ => {
                return Err(exec_datafusion_err!(
                    "COBOL arithmetic expects a fixed-point value"
                ));
            }
        })
    }

    fn is_zero(&self) -> bool {
        self.coefficient.sign() == Sign::NoSign
    }

    fn digits(&self) -> i32 {
        self.coefficient.magnitude().to_str_radix(10).len() as i32
    }

    fn at_scale(&self, scale: i32, rounded: bool) -> BigInt {
        let shift = scale - self.scale;
        if shift >= 0 {
            &self.coefficient * ten(shift)
        } else {
            quotient(self.coefficient.clone(), ten(-shift), rounded)
        }
    }

    fn divide(&self, rhs: &Self, scale: i32, rounded: bool) -> Result<Self> {
        if rhs.is_zero() {
            return Err(exec_datafusion_err!("COBOL arithmetic division by zero"));
        }
        let shift = scale + rhs.scale - self.scale;
        let coefficient = if shift >= 0 {
            quotient(
                &self.coefficient * ten(shift),
                rhs.coefficient.clone(),
                rounded,
            )
        } else {
            quotient(
                self.coefficient.clone(),
                &rhs.coefficient * ten(-shift),
                rounded,
            )
        };
        Ok(Self::new(coefficient, scale))
    }

    fn significant(&self, digits: i32) -> Self {
        let drop = self.digits() - digits;
        if drop > 0 {
            let scale = self.scale - drop;
            Self::new(self.at_scale(scale, true), scale)
        } else {
            self.clone()
        }
    }

    fn standard(&self) -> Result<Self> {
        let value = self.significant(32);
        let exponent = value.digits() - value.scale - 1;
        if !value.is_zero() && !(-999..=999).contains(&exponent) {
            return Err(exec_datafusion_err!(
                "COBOL standard intermediate exponent overflow"
            ));
        }
        Ok(value)
    }

    fn standard_quotient(&self, rhs: &Self) -> Result<Self> {
        if rhs.is_zero() {
            return Err(exec_datafusion_err!("COBOL arithmetic division by zero"));
        }
        if self.is_zero() {
            return Ok(Self::new(0, 0));
        }
        let mut exponent = self.digits() - rhs.digits();
        let below_power = if exponent >= 0 {
            self.coefficient.magnitude()
                < &(rhs.coefficient.magnitude() * ten(exponent).magnitude())
        } else {
            self.coefficient.magnitude() * ten(-exponent).magnitude() < *rhs.coefficient.magnitude()
        };
        exponent += rhs.scale - self.scale - i32::from(below_power);
        self.divide(rhs, 31 - exponent, true)?.standard()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Operator {
    Add,
    Subtract,
    Multiply,
    Divide,
}

impl Operator {
    fn calculate(self, lhs: &Decimal, rhs: &Decimal, division_scale: i32) -> Result<Decimal> {
        Ok(match self {
            Self::Add | Self::Subtract => {
                let scale = lhs.scale.max(rhs.scale);
                let lhs = lhs.at_scale(scale, false);
                let rhs = rhs.at_scale(scale, false);
                Decimal::new(
                    if self == Self::Add {
                        lhs + rhs
                    } else {
                        lhs - rhs
                    },
                    scale,
                )
            }
            Self::Multiply => {
                Decimal::new(&lhs.coefficient * &rhs.coefficient, lhs.scale + rhs.scale)
            }
            Self::Divide => lhs.divide(rhs, division_scale, false)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Expression {
    Literal(Decimal),
    Input(usize),
    Negate(Box<Self>),
    Binary(Operator, Box<Self>, Box<Self>),
}

#[derive(Clone, Copy)]
pub(super) struct Format {
    integer: i32,
    scale: i32,
}

impl Format {
    pub(super) fn of_type(data_type: &DataType) -> Result<Self> {
        use DataType::*;
        let (digits, scale) = match data_type {
            Null => (0, 0),
            Int8 | UInt8 => (3, 0),
            Int16 | UInt16 => (5, 0),
            Int32 | UInt32 => (10, 0),
            Int64 => (19, 0),
            UInt64 => (20, 0),
            Decimal32(p, s) | Decimal64(p, s) | Decimal128(p, s) | Decimal256(p, s) => {
                (i32::from(*p), i32::from(*s))
            }
            _ => {
                return Err(plan_datafusion_err!(
                    "COBOL arithmetic requires integer or Decimal operands; got {data_type}"
                ));
            }
        };
        Ok(Self {
            integer: digits - scale,
            scale,
        })
    }

    fn of_value(value: &Decimal) -> Self {
        let integer = if value.is_zero() {
            0
        } else {
            (value.digits() - value.scale).max(0)
        };
        Self {
            integer,
            scale: value.scale,
        }
    }

    fn digits(self) -> i32 {
        (self.integer + self.scale).max(0)
    }

    fn max_value(self) -> Decimal {
        Decimal::new(ten(self.digits()) - 1u8, self.scale)
    }

    fn limited(self, cap: i32, reference_scale: i32) -> Self {
        let scale = self.scale.min((cap - self.integer).max(reference_scale));
        Self {
            integer: self.integer.min(cap - scale),
            scale,
        }
    }
}

struct Operand {
    format: Format,
    maximum: Decimal,
    divisor: Decimal,
}

impl Operand {
    fn literal(value: &Decimal) -> Self {
        let magnitude = Decimal::new(value.coefficient.magnitude().clone(), value.scale);
        Self {
            format: Format::of_value(value),
            maximum: magnitude.clone(),
            divisor: magnitude,
        }
    }

    fn input(format: Format) -> Self {
        Self {
            format,
            maximum: format.max_value(),
            divisor: Decimal::new(1, format.scale),
        }
    }
}

#[derive(Clone, Copy)]
enum Arithmetic {
    Standard,
    Ibm { cap: i32, reference_scale: i32 },
    Fujitsu { cap: i32, reference_scale: i32 },
}

impl Arithmetic {
    fn operation(
        self,
        op: Operator,
        lhs: Operand,
        rhs: Operand,
    ) -> Result<(Option<Format>, Operand)> {
        let left = lhs.format;
        let right = rhs.format;
        let (cap, reference_scale, fujitsu) = match self {
            Self::Standard => return Ok((None, lhs)),
            Self::Ibm {
                cap,
                reference_scale,
            } => (cap, reference_scale, false),
            Self::Fujitsu {
                cap,
                reference_scale,
            } => (cap, reference_scale, true),
        };
        let tentative_scale = match op {
            Operator::Add | Operator::Subtract => left.scale.max(right.scale),
            Operator::Multiply => left.scale + right.scale,
            Operator::Divide => (left.scale - right.scale).max(reference_scale),
        };
        let tentative = Format {
            integer: match op {
                Operator::Add | Operator::Subtract => left.integer.max(right.integer) + 1,
                Operator::Multiply => left.integer + right.integer,
                Operator::Divide => (left.integer + right.scale).max(0),
            },
            scale: tentative_scale,
        };
        let (tentative, maximum) = if fujitsu && left.digits() + right.digits() < 30 {
            // Estimate with PICTURE maxima, the actual literal magnitude, and the
            // smallest nonzero divisor for a declared data item.
            let maximum = match op {
                Operator::Subtract => {
                    Operator::Add.calculate(&lhs.maximum, &rhs.maximum, tentative_scale)?
                }
                Operator::Divide if rhs.divisor.is_zero() => {
                    lhs.maximum
                        .divide(&Decimal::new(1, right.scale), tentative_scale, false)?
                }
                _ => op.calculate(&lhs.maximum, rhs.divisor_for(op), tentative_scale)?,
            };
            (Format::of_value(&maximum), Some(maximum))
        } else {
            (tentative, None)
        };
        let format = tentative.limited(cap, reference_scale);
        // NetCOBOL uses declared widths for wide operands and propagates the
        // intermediate item's full range at 30 or more tentative digits.
        let maximum = maximum
            .filter(|_| tentative.digits() < 30)
            .unwrap_or_else(|| format.max_value());
        let operand = Operand {
            format,
            maximum: maximum.clone(),
            divisor: maximum,
        };
        Ok((Some(format), operand))
    }
}

impl Operand {
    fn divisor_for(&self, op: Operator) -> &Decimal {
        if op == Operator::Divide {
            &self.divisor
        } else {
            &self.maximum
        }
    }
}

impl Expression {
    fn reference_scale(&self, inputs: &[Format], divisor: bool) -> i32 {
        match self {
            Self::Binary(op, left, right) => left
                .reference_scale(inputs, false)
                .max(right.reference_scale(inputs, *op == Operator::Divide)),
            Self::Negate(expr) => expr.reference_scale(inputs, divisor),
            _ if divisor => 0,
            Self::Literal(value) => value.scale,
            Self::Input(index) => inputs[*index].scale,
        }
    }

    pub(super) fn prepare(
        &self,
        mode: CobolMode,
        inputs: &[Format],
        scale: i8,
        rounded: bool,
    ) -> Result<Prepared> {
        let reference_scale = self
            .reference_scale(inputs, false)
            .max(i32::from(scale) + i32::from(rounded))
            .max(0);
        let arithmetic = match mode {
            CobolMode::Standard2002 => Arithmetic::Standard,
            CobolMode::IbmCompat => Arithmetic::Ibm {
                cap: 30,
                reference_scale: reference_scale.min(30),
            },
            CobolMode::IbmExtend => Arithmetic::Ibm {
                cap: 31,
                reference_scale: reference_scale.min(31),
            },
            CobolMode::Fujitsu18 => Arithmetic::Fujitsu {
                cap: 30,
                reference_scale: reference_scale.min(30),
            },
            CobolMode::Fujitsu31 => Arithmetic::Fujitsu {
                cap: 38,
                reference_scale: reference_scale.min(38),
            },
        };
        Ok(self.bind(arithmetic, inputs)?.0)
    }

    fn bind(&self, arithmetic: Arithmetic, inputs: &[Format]) -> Result<(Prepared, Operand)> {
        Ok(match self {
            Self::Literal(value) => (Prepared::Literal(value.clone()), Operand::literal(value)),
            Self::Input(index) => (Prepared::Input(*index), Operand::input(inputs[*index])),
            Self::Negate(expr) => {
                let (expr, shape) = expr.bind(arithmetic, inputs)?;
                (Prepared::Negate(Box::new(expr)), shape)
            }
            Self::Binary(op, left, right) => {
                let (left, lhs) = left.bind(arithmetic, inputs)?;
                let (right, rhs) = right.bind(arithmetic, inputs)?;
                let (format, shape) = arithmetic.operation(*op, lhs, rhs)?;
                (
                    Prepared::Binary(*op, Box::new(left), Box::new(right), format),
                    shape,
                )
            }
        })
    }
}

pub(super) enum Prepared {
    Literal(Decimal),
    Input(usize),
    Negate(Box<Self>),
    Binary(Operator, Box<Self>, Box<Self>, Option<Format>),
}

impl Prepared {
    fn evaluate(
        &self,
        standard: bool,
        input: &impl Fn(usize) -> Result<ScalarValue>,
    ) -> Result<Decimal> {
        match self {
            Self::Literal(value) => {
                if standard {
                    value.standard()
                } else {
                    Ok(value.clone())
                }
            }
            Self::Input(index) => {
                let value = Decimal::from_scalar(input(*index)?)?;
                if standard {
                    value.standard()
                } else {
                    Ok(value)
                }
            }
            Self::Negate(expr) => {
                let mut value = expr.evaluate(standard, input)?;
                value.coefficient = -value.coefficient;
                Ok(value)
            }
            Self::Binary(op, left, right, format) => {
                let lhs = left.evaluate(standard, input)?;
                let rhs = right.evaluate(standard, input)?;
                match format {
                    Some(format) => {
                        let result = op.calculate(&lhs, &rhs, format.scale)?;
                        let coefficient =
                            result.at_scale(format.scale, false) % ten(format.digits());
                        Ok(Decimal::new(coefficient, format.scale))
                    }
                    None if *op == Operator::Divide => lhs.standard_quotient(&rhs),
                    None => op.calculate(&lhs, &rhs, 0)?.standard(),
                }
            }
        }
    }

    pub(super) fn result(
        &self,
        mode: CobolMode,
        scale: i8,
        rounded: bool,
        input: impl Fn(usize) -> Result<ScalarValue>,
    ) -> Result<i128> {
        let standard = mode == CobolMode::Standard2002;
        let mut value = self.evaluate(standard, &input)?;
        if standard && !rounded {
            // ISO 1989:2002 §8.8.1.3.1.3 rounds the intermediate to 31
            // significant places before assignment without ROUNDED.
            value = value.significant(31);
        }
        let coefficient = value.at_scale(scale.into(), rounded);
        if coefficient.magnitude() >= ten(mode.result_precision().into()).magnitude() {
            return Err(exec_datafusion_err!("COBOL arithmetic result overflow"));
        }
        i128::try_from(coefficient)
            .map_err(|_| exec_datafusion_err!("COBOL arithmetic result overflow"))
    }
}
