//! Finite Float64 arithmetic and row-aligned diagnostics.

use std::fmt;

use polars_arrow::array::{
    BooleanArray, MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray,
};
use serde::Deserialize;

pub const MATH_CALCULATE_ID: &str = "math.calculate";
pub const MATH_NON_FINITE_INPUT: (&str, &str) =
    ("MATH_NON_FINITE_INPUT", "Operands must be finite");
pub const MATH_ZERO_DIVISOR: (&str, &str) = ("MATH_ZERO_DIVISOR", "Divisor must be nonzero");
pub const MATH_NON_FINITE_RESULT: (&str, &str) =
    ("MATH_NON_FINITE_RESULT", "Result must be finite");

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Operation {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Power,
}

pub struct Calculation {
    pub values: PrimitiveArray<f64>,
    pub non_finite_input: BooleanArray,
    pub zero_divisor: BooleanArray,
    pub non_finite_result: BooleanArray,
}

#[derive(Debug, PartialEq, Eq)]
pub struct OperandLengthMismatch;

impl fmt::Display for OperandLengthMismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("arithmetic operands must have the same length")
    }
}

impl std::error::Error for OperandLengthMismatch {}

#[derive(Clone, Copy)]
enum Issue {
    NonFiniteInput,
    ZeroDivisor,
    NonFiniteResult,
}

impl Operation {
    fn evaluate(self, left: f64, right: f64) -> Result<f64, Issue> {
        if !left.is_finite() || !right.is_finite() {
            return Err(Issue::NonFiniteInput);
        }
        if matches!(self, Self::Divide | Self::Modulo) && right == 0.0 {
            return Err(Issue::ZeroDivisor);
        }
        let value = match self {
            Self::Add => left + right,
            Self::Subtract => left - right,
            Self::Multiply => left * right,
            Self::Divide => left / right,
            // Match Polars column arithmetic, including overflow in the quotient.
            Self::Modulo => left - right * (left / right).floor(),
            Self::Power => left.powf(right),
        };
        if value.is_finite() {
            Ok(value)
        } else {
            Err(Issue::NonFiniteResult)
        }
    }

    /// Missing operands yield a null value and no issue. Failed rows match one mask only.
    pub fn calculate(
        self,
        left: &PrimitiveArray<f64>,
        right: &PrimitiveArray<f64>,
    ) -> Result<Calculation, OperandLengthMismatch> {
        let len = left.len();
        if len != right.len() {
            return Err(OperandLengthMismatch);
        }
        let mut values = MutablePrimitiveArray::<f64>::with_capacity(len);
        let mut non_finite_input = MutableBooleanArray::with_capacity(len);
        let mut zero_divisor = MutableBooleanArray::with_capacity(len);
        let mut non_finite_result = MutableBooleanArray::with_capacity(len);
        for (left, right) in left.iter().zip(right.iter()) {
            let result = left
                .zip(right)
                .map(|(&left, &right)| self.evaluate(left, right));
            let issue = result.and_then(Result::err);
            values.push(result.and_then(Result::ok));
            non_finite_input.push_value(matches!(issue, Some(Issue::NonFiniteInput)));
            zero_divisor.push_value(matches!(issue, Some(Issue::ZeroDivisor)));
            non_finite_result.push_value(matches!(issue, Some(Issue::NonFiniteResult)));
        }
        Ok(Calculation {
            values: values.into(),
            non_finite_input: non_finite_input.into(),
            zero_divisor: zero_divisor.into(),
            non_finite_result: non_finite_result.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculates_all_operations_and_matches_polars_modulo() {
        let left = PrimitiveArray::from_slice([8.0, -5.0, 4.0]);
        let right = PrimitiveArray::from_slice([2.0, 3.0, -3.0]);
        for (operation, expected) in [
            ("add", [10.0, -2.0, 1.0]),
            ("subtract", [6.0, -8.0, 7.0]),
            ("multiply", [16.0, -15.0, -12.0]),
            ("divide", [4.0, -5.0 / 3.0, -4.0 / 3.0]),
            ("modulo", [0.0, 1.0, -2.0]),
            ("power", [64.0, -125.0, 0.015625]),
        ] {
            let operation: Operation =
                serde_json::from_value(serde_json::Value::String(operation.into())).unwrap();
            let result = operation.calculate(&left, &right).unwrap();
            assert_eq!(result.values, PrimitiveArray::from_slice(expected));
            let clear = BooleanArray::from_slice([false; 3]);
            assert_eq!(result.non_finite_input, clear);
            assert_eq!(result.zero_divisor, clear);
            assert_eq!(result.non_finite_result, clear);
        }
    }

    #[test]
    fn reports_one_issue_per_invalid_row_and_skips_missing_operands() {
        let left = PrimitiveArray::from([Some(f64::NAN), Some(1.0), Some(1e308), None, Some(5.0)]);
        let right = PrimitiveArray::from_slice([0.0, -0.0, 1e-308, f64::INFINITY, 2.0]);
        for operation in [Operation::Divide, Operation::Modulo] {
            let result = operation.calculate(&left, &right).unwrap();
            let last = if matches!(operation, Operation::Divide) {
                2.5
            } else {
                1.0
            };
            assert_eq!(
                result.values,
                PrimitiveArray::from([None, None, None, None, Some(last)])
            );
            assert_eq!(
                result.non_finite_input,
                BooleanArray::from_slice([true, false, false, false, false])
            );
            assert_eq!(
                result.zero_divisor,
                BooleanArray::from_slice([false, true, false, false, false])
            );
            assert_eq!(
                result.non_finite_result,
                BooleanArray::from_slice([false, false, true, false, false])
            );
        }
        let power = Operation::Power
            .calculate(
                &PrimitiveArray::from_slice([-2.0]),
                &PrimitiveArray::from_slice([0.5]),
            )
            .unwrap();
        assert_eq!(power.non_finite_result, BooleanArray::from_slice([true]));
        assert!(matches!(
            Operation::Add.calculate(&left, &PrimitiveArray::from_slice([0.0])),
            Err(OperandLengthMismatch),
        ));
    }
}
