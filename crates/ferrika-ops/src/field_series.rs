//! Numeric field series: values taken from records (for example a JSON
//! field such as `$.amount`), put on a fixed time-bucket grid and summarised
//! per bucket, plus an equal-width histogram of the values.
//!
//! Pure functions without I/O. The bucket grid is given by its start, width
//! and count, so a front end can line the series up with the buckets of its
//! own timeline (for example [`crate::time_histogram`]).
//!
//! Values that are not finite (NaN, infinities) are ignored everywhere, by
//! [`Agg::Count`] too, so every aggregate is computed over the same values.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The most buckets [`bucketize`] returns; a larger count is cut to this.
pub const MAX_SERIES_BUCKETS: usize = 100_000;
/// The most bins [`numeric_histogram`] returns; a larger count is cut to this.
pub const MAX_HISTOGRAM_BINS: usize = 10_000;

/// One value at one time.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SeriesPoint {
    /// Epoch milliseconds (the record timestamp).
    pub ts_ms: i64,
    pub value: f64,
}

impl SeriesPoint {
    pub fn new(ts_ms: i64, value: f64) -> Self {
        SeriesPoint { ts_ms, value }
    }
}

/// How the values of one bucket are summarised.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Agg {
    /// Number of (finite) values.
    Count,
    Min,
    Max,
    /// Arithmetic mean.
    Avg,
    Sum,
    /// 95th percentile by the nearest-rank method: the values sorted
    /// ascending, the one at 1-based rank `ceil(0.95 × n)`. Always one of
    /// the values (no interpolation); with fewer than 20 values that is the
    /// largest one.
    P95,
}

impl Agg {
    pub const ALL: [Agg; 6] = [Agg::Count, Agg::Min, Agg::Max, Agg::Avg, Agg::Sum, Agg::P95];

    /// The lower-case name, as [`FromStr`] reads it.
    pub fn as_str(self) -> &'static str {
        match self {
            Agg::Count => "count",
            Agg::Min => "min",
            Agg::Max => "max",
            Agg::Avg => "avg",
            Agg::Sum => "sum",
            Agg::P95 => "p95",
        }
    }
}

impl fmt::Display for Agg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Agg {
    type Err = String;

    /// `count`, `min`, `max`, `avg` (or `mean`), `sum`, `p95`; any case.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "count" => Ok(Agg::Count),
            "min" => Ok(Agg::Min),
            "max" => Ok(Agg::Max),
            "avg" | "mean" => Ok(Agg::Avg),
            "sum" => Ok(Agg::Sum),
            "p95" => Ok(Agg::P95),
            other => Err(format!(
                "unknown aggregation '{other}' (expected count, min, max, avg, sum or p95)"
            )),
        }
    }
}

/// The values of one bucket that the aggregate needs.
#[derive(Debug, Clone, Default)]
struct Acc {
    count: u64,
    min: f64,
    max: f64,
    sum: f64,
    /// Only kept for [`Agg::Avg`] (overflow fallback) and [`Agg::P95`].
    values: Vec<f64>,
}

impl Acc {
    fn push(&mut self, value: f64, keep: bool) {
        if self.count == 0 {
            self.min = value;
            self.max = value;
        } else {
            self.min = self.min.min(value);
            self.max = self.max.max(value);
        }
        self.count += 1;
        self.sum += value;
        if keep {
            self.values.push(value);
        }
    }

    fn finish(mut self, agg: Agg) -> Option<f64> {
        if agg == Agg::Count {
            return Some(self.count as f64);
        }
        if self.count == 0 {
            return None;
        }
        match agg {
            Agg::Count => Some(self.count as f64),
            Agg::Min => Some(self.min),
            Agg::Max => Some(self.max),
            Agg::Sum => Some(self.sum),
            Agg::Avg => Some(mean(self.sum, &self.values)),
            Agg::P95 => {
                self.values.sort_by(f64::total_cmp);
                Some(self.values[nearest_rank(95, self.values.len()) - 1])
            }
        }
    }
}

/// The mean of `values` whose plain sum is `sum`. If the sum left the f64
/// range, the values are divided before they are added.
fn mean(sum: f64, values: &[f64]) -> f64 {
    let n = values.len() as f64;
    if sum.is_finite() {
        sum / n
    } else {
        values.iter().map(|v| v / n).sum()
    }
}

/// The 1-based nearest rank of percentile `pct` among `n > 0` values:
/// `ceil(pct × n / 100)`, at least 1.
fn nearest_rank(pct: u32, n: usize) -> usize {
    let n128 = n as u128;
    let rank = (u128::from(pct) * n128).div_ceil(100);
    rank.clamp(1, n128) as usize
}

/// Puts `points` on a grid of `buckets` buckets of `bucket_ms` milliseconds
/// starting at `start_ms`, and summarises each bucket with `agg`.
///
/// Returns one `(bucket start, value)` per bucket, in time order. Bucket `i`
/// covers `[start_ms + i × bucket_ms, start_ms + (i + 1) × bucket_ms)`.
/// The value is `None` for a bucket without values, except for
/// [`Agg::Count`], which gives `Some(0.0)` there.
///
/// - Points before `start_ms` or at or after the end of the last bucket are
///   dropped; points with a non-finite value are ignored.
/// - The input does not need to be sorted.
/// - A `bucket_ms` of 0 or less, or 0 buckets, gives an empty result.
/// - The grid is cut where a bucket start would no longer fit in an `i64`,
///   and at [`MAX_SERIES_BUCKETS`] buckets.
pub fn bucketize(
    points: &[SeriesPoint],
    start_ms: i64,
    bucket_ms: i64,
    buckets: usize,
    agg: Agg,
) -> Vec<(i64, Option<f64>)> {
    if bucket_ms <= 0 || buckets == 0 {
        return Vec::new();
    }
    // Buckets whose start still fits in i64.
    let fitting = (i128::from(i64::MAX) - i128::from(start_ms)) / i128::from(bucket_ms) + 1;
    let buckets = (buckets.min(MAX_SERIES_BUCKETS) as i128).min(fitting) as usize;

    let keep = matches!(agg, Agg::Avg | Agg::P95);
    let mut accs = vec![Acc::default(); buckets];
    for point in points {
        if !point.value.is_finite() {
            continue;
        }
        let offset = i128::from(point.ts_ms) - i128::from(start_ms);
        if offset < 0 {
            continue;
        }
        let index = offset / i128::from(bucket_ms);
        if let Some(acc) = usize::try_from(index).ok().and_then(|i| accs.get_mut(i)) {
            acc.push(point.value, keep);
        }
    }

    accs.into_iter()
        .enumerate()
        .map(|(i, acc)| {
            // Fits: `buckets` was cut to the starts that fit in i64.
            let start = i128::from(start_ms) + i as i128 * i128::from(bucket_ms);
            (start as i64, acc.finish(agg))
        })
        .collect()
}

/// An equal-width histogram of `values` in `bins` bins.
///
/// Returns `(lower edge, upper edge, count)` per bin from the smallest to the
/// largest value. Every bin is `[lower, upper)` except the last, which also
/// holds the largest value. Non-finite values are ignored.
///
/// - No finite values, or 0 bins: an empty result.
/// - All values equal: one bin `(v, v, n)`.
/// - `bins` is cut at [`MAX_HISTOGRAM_BINS`].
pub fn numeric_histogram(values: &[f64], bins: usize) -> Vec<(f64, f64, u64)> {
    let bins = bins.min(MAX_HISTOGRAM_BINS);
    if bins == 0 {
        return Vec::new();
    }
    let mut finite = values.iter().copied().filter(|v| v.is_finite());
    let Some(first) = finite.next() else {
        return Vec::new();
    };
    let (min, max) = finite.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));
    if min == max {
        let n = values.iter().filter(|v| v.is_finite()).count() as u64;
        return vec![(min, max, n)];
    }

    // Edge `i` of `bins + 1`; a convex combination, so it stays within
    // [min, max] even when `max - min` would overflow.
    let edge = |i: usize| -> f64 {
        if i == 0 {
            min
        } else if i >= bins {
            max
        } else {
            let t = i as f64 / bins as f64;
            min * (1.0 - t) + max * t
        }
    };
    let edges: Vec<f64> = (0..=bins).map(edge).collect();
    // Halved so the width cannot overflow.
    let half_width = max / 2.0 - min / 2.0;

    let mut counts = vec![0u64; bins];
    for v in values.iter().copied().filter(|v| v.is_finite()) {
        let t = (v / 2.0 - min / 2.0) / half_width;
        let mut index = ((t * bins as f64).floor().max(0.0) as usize).min(bins - 1);
        // Rounding can put a value next to an edge one bin off; settle it
        // against the edges that are reported.
        while index > 0 && v < edges[index] {
            index -= 1;
        }
        while index + 1 < bins && v >= edges[index + 1] {
            index += 1;
        }
        counts[index] += 1;
    }

    counts
        .into_iter()
        .enumerate()
        .map(|(i, count)| (edges[i], edges[i + 1], count))
        .collect()
}

/// A finite number from a JSON value: a number, or a string holding one
/// (surrounding whitespace allowed, for example `" 12.5 "` or `"1e3"`).
/// Anything else (booleans, null, objects, arrays, other text, and strings
/// such as `"NaN"` or `"inf"`) gives `None`.
pub fn numeric_value(value: &Value) -> Option<f64> {
    let number = match value {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.trim().parse::<f64>().ok()?,
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => return None,
    };
    number.is_finite().then_some(number)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn p(ts_ms: i64, value: f64) -> SeriesPoint {
        SeriesPoint::new(ts_ms, value)
    }

    fn values(out: &[(i64, Option<f64>)]) -> Vec<Option<f64>> {
        out.iter().map(|(_, v)| *v).collect()
    }

    #[test]
    fn grid_starts_line_up() {
        let out = bucketize(&[], 1_000, 60_000, 3, Agg::Avg);
        let starts: Vec<i64> = out.iter().map(|(s, _)| *s).collect();
        assert_eq!(starts, vec![1_000, 61_000, 121_000]);
        assert_eq!(values(&out), vec![None, None, None]);
    }

    #[test]
    fn count_gives_zero_for_empty_buckets() {
        let out = bucketize(&[p(5, 1.0), p(25, 2.0)], 0, 10, 3, Agg::Count);
        assert_eq!(values(&out), vec![Some(1.0), Some(0.0), Some(1.0)]);
    }

    #[test]
    fn every_aggregate_over_one_bucket() {
        let points: Vec<SeriesPoint> = [4.0, -2.0, 10.0, 0.0].iter().map(|v| p(0, *v)).collect();
        let one = |agg| bucketize(&points, 0, 10, 1, agg)[0].1;
        assert_eq!(one(Agg::Count), Some(4.0));
        assert_eq!(one(Agg::Min), Some(-2.0));
        assert_eq!(one(Agg::Max), Some(10.0));
        assert_eq!(one(Agg::Sum), Some(12.0));
        assert_eq!(one(Agg::Avg), Some(3.0));
        assert_eq!(one(Agg::P95), Some(10.0));
    }

    #[test]
    fn bucket_edges_are_half_open() {
        // 10 is the first ms of bucket 1; 29 the last of bucket 2; 30 is out.
        let points = [p(0, 1.0), p(9, 1.0), p(10, 1.0), p(29, 1.0), p(30, 1.0)];
        let out = bucketize(&points, 0, 10, 3, Agg::Count);
        assert_eq!(values(&out), vec![Some(2.0), Some(1.0), Some(1.0)]);
    }

    #[test]
    fn points_outside_the_range_are_dropped() {
        let points = [
            p(-1, 100.0),
            p(99, 100.0),
            p(100, 100.0),
            p(i64::MIN, 1.0),
            p(i64::MAX, 1.0),
            p(150, 7.0),
        ];
        let out = bucketize(&points, 100, 50, 2, Agg::Sum);
        assert_eq!(values(&out), vec![Some(100.0), Some(7.0)]);
    }

    #[test]
    fn non_finite_values_are_ignored() {
        let points = [
            p(0, f64::NAN),
            p(1, f64::INFINITY),
            p(2, f64::NEG_INFINITY),
            p(3, 5.0),
        ];
        for agg in Agg::ALL {
            let expected = if agg == Agg::Count { 1.0 } else { 5.0 };
            assert_eq!(
                bucketize(&points, 0, 10, 1, agg)[0].1,
                Some(expected),
                "{agg}"
            );
        }
        let only_nan = [p(0, f64::NAN)];
        assert_eq!(bucketize(&only_nan, 0, 10, 1, Agg::Count)[0].1, Some(0.0));
        assert_eq!(bucketize(&only_nan, 0, 10, 1, Agg::Max)[0].1, None);
    }

    #[test]
    fn unsorted_input_gives_the_same_result() {
        let sorted: Vec<SeriesPoint> = (0..50).map(|i| p(i * 7, (i % 11) as f64)).collect();
        let mut shuffled = sorted.clone();
        shuffled.reverse();
        shuffled.swap(3, 40);
        shuffled.swap(10, 20);
        for agg in Agg::ALL {
            assert_eq!(
                bucketize(&sorted, 0, 30, 12, agg),
                bucketize(&shuffled, 0, 30, 12, agg)
            );
        }
    }

    #[test]
    fn degenerate_grids_are_empty() {
        let points = [p(0, 1.0)];
        assert!(bucketize(&points, 0, 0, 5, Agg::Count).is_empty());
        assert!(bucketize(&points, 0, -10, 5, Agg::Count).is_empty());
        assert!(bucketize(&points, 0, 10, 0, Agg::Count).is_empty());
    }

    #[test]
    fn grid_near_i64_limits_does_not_overflow() {
        // Only two bucket starts fit before i64::MAX.
        let start = i64::MAX - 15;
        let out = bucketize(&[p(i64::MAX, 3.0), p(start, 1.0)], start, 10, 5, Agg::Sum);
        assert_eq!(out, vec![(start, Some(1.0)), (start + 10, Some(3.0))]);

        // A huge width from the far negative end.
        let out = bucketize(
            &[p(i64::MIN, 1.0), p(0, 2.0), p(i64::MAX, 4.0)],
            i64::MIN,
            i64::MAX,
            3,
            Agg::Sum,
        );
        assert_eq!(out.len(), 3);
        assert_eq!(out[0], (i64::MIN, Some(1.0)));
        assert_eq!(out[1], (-1, Some(2.0)));
        assert_eq!(out[2], (i64::MAX - 1, Some(4.0)));
    }

    #[test]
    fn bucket_count_is_capped() {
        let out = bucketize(&[], 0, 1, usize::MAX, Agg::Count);
        assert_eq!(out.len(), MAX_SERIES_BUCKETS);
    }

    #[test]
    fn avg_and_sum_at_the_f64_limit() {
        let points = [p(0, f64::MAX), p(0, f64::MAX)];
        assert_eq!(bucketize(&points, 0, 10, 1, Agg::Avg)[0].1, Some(f64::MAX));
        assert_eq!(
            bucketize(&points, 0, 10, 1, Agg::Sum)[0].1,
            Some(f64::INFINITY)
        );
    }

    #[test]
    fn p95_uses_the_nearest_rank() {
        // n = 20: rank ceil(19) = 19.
        let points: Vec<SeriesPoint> = (1..=20).rev().map(|v| p(0, v as f64)).collect();
        assert_eq!(bucketize(&points, 0, 10, 1, Agg::P95)[0].1, Some(19.0));
        // n = 100: rank 95.
        let points: Vec<SeriesPoint> = (1..=100).map(|v| p(0, v as f64)).collect();
        assert_eq!(bucketize(&points, 0, 10, 1, Agg::P95)[0].1, Some(95.0));
        // n = 21: rank ceil(19.95) = 20.
        let points: Vec<SeriesPoint> = (1..=21).map(|v| p(0, v as f64)).collect();
        assert_eq!(bucketize(&points, 0, 10, 1, Agg::P95)[0].1, Some(20.0));
        // n = 1: the value itself.
        assert_eq!(
            bucketize(&[p(0, -3.5)], 0, 10, 1, Agg::P95)[0].1,
            Some(-3.5)
        );
    }

    #[test]
    fn nearest_rank_bounds() {
        assert_eq!(nearest_rank(95, 1), 1);
        assert_eq!(nearest_rank(95, 19), 19);
        assert_eq!(nearest_rank(95, 20), 19);
        assert_eq!(nearest_rank(0, 10), 1);
        assert_eq!(nearest_rank(100, 10), 10);
        assert_eq!(
            nearest_rank(95, usize::MAX),
            (u128::from(95u32) * usize::MAX as u128).div_ceil(100) as usize
        );
    }

    #[test]
    fn agg_names_round_trip() {
        for agg in Agg::ALL {
            assert_eq!(agg.as_str().parse::<Agg>(), Ok(agg));
            assert_eq!(serde_json::to_string(&agg).unwrap(), format!("\"{agg}\""));
        }
        assert_eq!(" AVG ".parse::<Agg>(), Ok(Agg::Avg));
        assert_eq!("mean".parse::<Agg>(), Ok(Agg::Avg));
        assert!("median".parse::<Agg>().is_err());
    }

    #[test]
    fn histogram_empty_cases() {
        assert!(numeric_histogram(&[], 5).is_empty());
        assert!(numeric_histogram(&[f64::NAN, f64::INFINITY], 5).is_empty());
        assert!(numeric_histogram(&[1.0, 2.0], 0).is_empty());
    }

    #[test]
    fn histogram_single_value() {
        assert_eq!(
            numeric_histogram(&[4.0, 4.0, f64::NAN, 4.0], 10),
            vec![(4.0, 4.0, 3)]
        );
        assert_eq!(numeric_histogram(&[-0.5], 3), vec![(-0.5, -0.5, 1)]);
    }

    #[test]
    fn histogram_equal_width_bins() {
        let out = numeric_histogram(&[0.0, 1.0, 2.5, 5.0, 7.5, 9.9, 10.0], 4);
        assert_eq!(
            out,
            vec![(0.0, 2.5, 2), (2.5, 5.0, 1), (5.0, 7.5, 1), (7.5, 10.0, 3)]
        );
        let total: u64 = out.iter().map(|b| b.2).sum();
        assert_eq!(total, 7);
    }

    #[test]
    fn histogram_ignores_non_finite_values() {
        let out = numeric_histogram(&[0.0, f64::NAN, 1.0, f64::NEG_INFINITY], 2);
        assert_eq!(out, vec![(0.0, 0.5, 1), (0.5, 1.0, 1)]);
    }

    #[test]
    fn histogram_whole_f64_range() {
        let out = numeric_histogram(&[f64::MIN, 0.0, f64::MAX], 2);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].0, f64::MIN);
        assert_eq!(out[1].1, f64::MAX);
        assert!(out.iter().all(|b| b.0.is_finite() && b.1.is_finite()));
        assert_eq!(out.iter().map(|b| b.2).sum::<u64>(), 3);
        assert_eq!(out[1].2, 2); // 0.0 is the middle edge, so it opens bin 1.
    }

    #[test]
    fn histogram_counts_match_reported_edges() {
        // Awkward widths where floating-point rounding is likely.
        let values: Vec<f64> = (0..1000).map(|i| i as f64 * 0.1 + 0.3).collect();
        for bins in [3, 7, 10, 13, 97] {
            let out = numeric_histogram(&values, bins);
            assert_eq!(out.len(), bins);
            assert_eq!(out.iter().map(|b| b.2).sum::<u64>(), 1000);
            for (i, (lo, hi, count)) in out.iter().enumerate() {
                let last = i + 1 == bins;
                let expected = values
                    .iter()
                    .filter(|v| **v >= *lo && (**v < *hi || (last && **v <= *hi)))
                    .count() as u64;
                assert_eq!(*count, expected, "bins {bins}, bin {i}");
            }
        }
    }

    #[test]
    fn histogram_bin_count_is_capped() {
        assert_eq!(
            numeric_histogram(&[0.0, 1.0], usize::MAX).len(),
            MAX_HISTOGRAM_BINS
        );
    }

    #[test]
    fn numeric_value_from_json() {
        assert_eq!(numeric_value(&json!(12)), Some(12.0));
        assert_eq!(numeric_value(&json!(-3.25)), Some(-3.25));
        assert_eq!(numeric_value(&json!(u64::MAX)), Some(u64::MAX as f64));
        assert_eq!(numeric_value(&json!("42")), Some(42.0));
        assert_eq!(numeric_value(&json!(" 12.5 ")), Some(12.5));
        assert_eq!(numeric_value(&json!("1e3")), Some(1000.0));
        assert_eq!(numeric_value(&json!("-0.5")), Some(-0.5));
        for none in [
            json!(null),
            json!(true),
            json!([1]),
            json!({"a": 1}),
            json!(""),
            json!("12 apples"),
            json!("NaN"),
            json!("inf"),
            json!("-infinity"),
            json!("1e999"),
        ] {
            assert_eq!(numeric_value(&none), None, "{none}");
        }
    }
}
