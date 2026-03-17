//! Price/volume impulse factor indicator.

use rust_decimal::Decimal;
use tesser_core::Candle;

use crate::core::{Indicator, IndicatorError};
use crate::indicators::RollingZScore;

/// Output of [`PriceVolumeImpulse`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PriceVolumeImpulseOutput {
    /// Rolling Z-score of the candle-to-candle return.
    pub z_return: Decimal,
    /// Rolling Z-score of the candle volume.
    pub z_volume: Decimal,
    /// `z_return * max(z_volume, 0)`.
    pub impulse: Decimal,
    /// Simple return computed as `(close - prev_close) / prev_close`.
    pub simple_return: Decimal,
}

/// Volume-confirmed momentum factor.
///
/// This indicator treats volume as a portable proxy for activity/REV:
/// when volume is unusually high and returns are unusually positive/negative,
/// the impulse strengthens in that direction.
#[derive(Debug, Clone)]
pub struct PriceVolumeImpulse {
    return_z: RollingZScore<Decimal>,
    volume_z: RollingZScore<Decimal>,
    prev_close: Option<Decimal>,
}

impl PriceVolumeImpulse {
    /// Creates a new indicator with separate Z-score windows for returns and volume.
    pub fn new(return_period: usize, volume_period: usize) -> Result<Self, IndicatorError> {
        Ok(Self {
            return_z: RollingZScore::new(return_period)?,
            volume_z: RollingZScore::new(volume_period)?,
            prev_close: None,
        })
    }

    fn compute_return(&mut self, close: Decimal) -> Option<Decimal> {
        let prev = self.prev_close.replace(close)?;
        if prev.is_zero() {
            return Some(Decimal::ZERO);
        }
        Some(((close - prev) / prev).round_dp(12))
    }
}

impl Indicator for PriceVolumeImpulse {
    type Input = Candle;
    type Output = PriceVolumeImpulseOutput;

    fn next(&mut self, input: Self::Input) -> Option<Self::Output> {
        let z_volume = self.volume_z.next(input.volume);
        let simple_return = self.compute_return(input.close)?;
        let z_return = self.return_z.next(simple_return);
        let z_return = z_return?;
        let z_volume = z_volume?;
        let impulse = z_return * z_volume.max(Decimal::ZERO);
        Some(PriceVolumeImpulseOutput {
            z_return,
            z_volume,
            impulse,
            simple_return,
        })
    }

    fn reset(&mut self) {
        self.return_z.reset();
        self.volume_z.reset();
        self.prev_close = None;
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use rust_decimal::Decimal;
    use tesser_core::{Candle, Interval, Symbol};

    use super::PriceVolumeImpulse;
    use crate::Indicator;

    fn candle(close: f64, volume: f64) -> Candle {
        Candle {
            symbol: Symbol::from("SOLUSDT"),
            interval: Interval::OneMinute,
            open: Decimal::from_f64_retain(close).unwrap(),
            high: Decimal::from_f64_retain(close).unwrap(),
            low: Decimal::from_f64_retain(close).unwrap(),
            close: Decimal::from_f64_retain(close).unwrap(),
            volume: Decimal::from_f64_retain(volume).unwrap(),
            timestamp: Utc::now(),
        }
    }

    #[test]
    fn warms_up_with_prev_close_and_windows() {
        let mut pvi = PriceVolumeImpulse::new(3, 3).unwrap();
        // First candle sets prev_close.
        assert!(pvi.next(candle(100.0, 10.0)).is_none());
        // Return window not warm yet.
        assert!(pvi.next(candle(110.0, 50.0)).is_none());
        assert!(pvi.next(candle(90.0, 5.0)).is_none());
        // Z-scores available after both windows warm up.
        assert!(pvi.next(candle(120.0, 80.0)).is_some());
    }

    #[test]
    fn reset_clears_state() {
        let mut pvi = PriceVolumeImpulse::new(2, 2).unwrap();
        pvi.next(candle(100.0, 10.0));
        pvi.next(candle(120.0, 30.0));
        assert!(pvi.next(candle(80.0, 5.0)).is_some());
        pvi.reset();
        assert!(pvi.next(candle(100.0, 10.0)).is_none());
    }
}
