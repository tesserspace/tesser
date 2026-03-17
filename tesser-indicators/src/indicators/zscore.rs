//! Rolling Z-score indicator.

use std::collections::VecDeque;
use std::marker::PhantomData;

use rust_decimal::{Decimal, MathematicalOps};

use crate::core::{decimal_from_usize, Indicator, IndicatorError, Input};

/// Computes a rolling Z-score over the last `period` samples.
///
/// The Z-score is defined as:
/// `z = (x - mean(window)) / std(window)`.
#[derive(Debug, Clone)]
pub struct RollingZScore<I = Decimal> {
    period: usize,
    divisor: Decimal,
    sum: Decimal,
    sum_of_squares: Decimal,
    window: VecDeque<Decimal>,
    marker: PhantomData<I>,
}

impl<I> RollingZScore<I>
where
    I: Input,
{
    /// Creates a new rolling Z-score indicator.
    pub fn new(period: usize) -> Result<Self, IndicatorError> {
        if period == 0 {
            return Err(IndicatorError::invalid_period("RollingZScore", period));
        }

        Ok(Self {
            period,
            divisor: decimal_from_usize(period),
            sum: Decimal::ZERO,
            sum_of_squares: Decimal::ZERO,
            window: VecDeque::with_capacity(period),
            marker: PhantomData,
        })
    }

    fn compute(&self) -> Option<Decimal> {
        let last = *self.window.back()?;
        let n = self.divisor;
        let mean = self.sum / n;
        // variance = (n * sum(x^2) - (sum(x))^2) / n^2
        let mut numerator = self.sum_of_squares * n - self.sum * self.sum;
        if numerator.is_sign_negative() {
            numerator = Decimal::ZERO;
        }
        let variance = numerator / (n * n);
        let std = variance.sqrt().unwrap_or(Decimal::ZERO);
        if std.is_zero() {
            return None;
        }
        Some((last - mean) / std)
    }
}

impl<I> Indicator for RollingZScore<I>
where
    I: Input,
{
    type Input = I;
    type Output = Decimal;

    fn next(&mut self, input: Self::Input) -> Option<Self::Output> {
        let value = input.value();
        self.window.push_back(value);
        self.sum += value;
        self.sum_of_squares += value * value;

        if self.window.len() > self.period {
            if let Some(oldest) = self.window.pop_front() {
                self.sum -= oldest;
                self.sum_of_squares -= oldest * oldest;
            }
        }

        if self.window.len() == self.period {
            self.compute()
        } else {
            None
        }
    }

    fn reset(&mut self) {
        self.sum = Decimal::ZERO;
        self.sum_of_squares = Decimal::ZERO;
        self.window.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use rust_decimal::Decimal;

    use super::RollingZScore;
    use crate::Indicator;

    fn dec(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn assert_close(lhs: Decimal, rhs: Decimal) {
        let tolerance = dec("0.00000001");
        assert!((lhs - rhs).abs() <= tolerance, "{lhs} != {rhs}");
    }

    #[test]
    fn warms_up_to_period() {
        let mut z = RollingZScore::new(3).unwrap();
        assert_eq!(z.next(dec("1")), None);
        assert_eq!(z.next(dec("2")), None);
        assert!(z.next(dec("3")).is_some());
    }

    #[test]
    fn computes_known_z_score() {
        let mut z = RollingZScore::new(5).unwrap();
        let mut out = None;
        for value in ["1", "2", "3", "4", "5"] {
            out = z.next(dec(value));
        }
        // window mean = 3, variance = 2, std = sqrt(2), z = (5-3)/sqrt(2) = sqrt(2)
        assert_close(out.unwrap(), dec("1.41421356"));
    }

    #[test]
    fn returns_none_on_constant_series() {
        let mut z = RollingZScore::new(3).unwrap();
        z.next(dec("10"));
        z.next(dec("10"));
        assert_eq!(z.next(dec("10")), None);
    }
}
