use std::time::Duration;

const BUCKETS: [u64; 23] = [
    50,
    100,
    200,
    400,
    800,
    1_500,
    2_500,
    5_000,
    10_000,
    20_000,
    30_000,
    50_000,
    75_000,
    100_000,
    150_000,
    250_000,
    500_000,
    1_000_000,
    2_000_000,
    5_000_000,
    10_000_000,
    30_000_000,
    u64::MAX,
];

#[derive(Clone, Debug)]
pub struct Histogram {
    counts: [u64; BUCKETS.len()],
    count: u64,
    maximum: u64,
    total: u128,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            counts: [0; BUCKETS.len()],
            count: 0,
            maximum: 0,
            total: 0,
        }
    }
}

impl Histogram {
    pub fn record(&mut self, elapsed: Duration) {
        let value = micros(elapsed);
        let bucket = BUCKETS.partition_point(|upper| *upper < value);
        self.counts[bucket] = self.counts[bucket].saturating_add(1);
        self.count = self.count.saturating_add(1);
        self.maximum = self.maximum.max(value);
        self.total = self.total.saturating_add(u128::from(value));
    }

    pub fn merge(&mut self, other: &Self) {
        for (count, increment) in self.counts.iter_mut().zip(other.counts) {
            *count = count.saturating_add(increment);
        }
        self.count = self.count.saturating_add(other.count);
        self.maximum = self.maximum.max(other.maximum);
        self.total = self.total.saturating_add(other.total);
    }

    pub fn summary(&self) -> Quantiles {
        Quantiles {
            count: self.count,
            p50_us: self.percentile(50),
            p95_us: self.percentile(95),
            p99_us: self.percentile(99),
            max_us: self.maximum,
            mean_us: self.total.checked_div(u128::from(self.count)).unwrap_or(0) as u64,
        }
    }

    fn percentile(&self, percentile: u64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let rank = (u128::from(self.count) * u128::from(percentile)).div_ceil(100);
        let mut accumulated = 0u128;
        for (limit, count) in BUCKETS.into_iter().zip(self.counts) {
            accumulated += u128::from(count);
            if accumulated >= rank {
                return limit.min(self.maximum);
            }
        }
        self.maximum
    }
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Quantiles {
    pub count: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
    pub mean_us: u64,
}
