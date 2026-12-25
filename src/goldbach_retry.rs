//! Exponential backoff and HTTP status error classification for outbound gateway
//! submission attempts. No network calls or automatic redispatch.

#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    pub base_seconds: f64,
    pub max_seconds: f64,
    pub jitter_ratio: f64,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            base_seconds: 2.,
            max_seconds: 300.,
            jitter_ratio: 0.25,
        }
    }
}

impl Backoff {
    /// `sample` is supplied by the caller so scheduled deadlines can be tested exactly.
    pub fn delay(self, attempt: u64, sample: f64) -> Option<f64> {
        if !self.base_seconds.is_finite()
            || self.base_seconds < 0.
            || !self.max_seconds.is_finite()
            || self.max_seconds < 0.
            || !(0.0..=1.0).contains(&self.jitter_ratio)
            || !(0.0..=1.0).contains(&sample)
        {
            return None;
        }
        let mut delay = self.base_seconds.min(self.max_seconds);
        if delay == 0. {
            return Some(0.);
        }
        for _ in 1..attempt {
            if delay >= self.max_seconds {
                break;
            }
            delay = (delay * 2.).min(self.max_seconds);
        }
        Some((delay * (1. + self.jitter_ratio * (2. * sample - 1.))).min(self.max_seconds))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Retryable,
    Terminal,
}

/// Classification alone never proves that an upload is absent.
pub fn classify_http_error(status: u16) -> Option<ErrorClass> {
    match status {
        408 | 429 | 500..=599 => Some(ErrorClass::Retryable),
        400..=499 => Some(ErrorClass::Terminal),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_jitter_and_saturation_work_across_attempts() {
        let jitter = Backoff {
            max_seconds: 10.,
            ..Backoff::default()
        };
        for (attempt, low, high) in [
            (1, 1.5, 2.5),
            (2, 3., 5.),
            (3, 6., 10.),
            (4, 7.5, 10.),
            (10, 7.5, 10.),
        ] {
            assert_eq!(jitter.delay(attempt, 0.), Some(low));
            assert_eq!(jitter.delay(attempt, 1.), Some(high));
        }
        let p = Backoff::default();
        assert_eq!(p.delay(1, 0.), Some(1.5));
        assert_eq!(p.delay(1, 1.), Some(2.5));
        assert_eq!(p.delay(u64::MAX, 1.), Some(300.));
        assert_eq!(p.delay(1, f64::NAN), None);
        assert_eq!(p.delay(1, -0.1), None);
        assert_eq!(p.delay(1, 1.1), None);
        let zero = Backoff {
            base_seconds: 0.,
            ..Backoff::default()
        };
        assert_eq!(zero.delay(3, 0.5), Some(0.));
    }

    #[test]
    fn classify_http_error_distinguishes_retryable_terminal_and_non_error() {
        for status in [408, 429, 500, 502, 503, 504, 599] {
            assert_eq!(classify_http_error(status), Some(ErrorClass::Retryable));
        }
        for status in [400, 401, 403, 404, 409, 422, 499] {
            assert_eq!(classify_http_error(status), Some(ErrorClass::Terminal));
        }
        for status in [200, 204, 302, 600] {
            assert_eq!(classify_http_error(status), None);
        }
    }
}
