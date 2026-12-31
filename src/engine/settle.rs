//! Settlement lock math for crypto 15m markets.
//!
//! YES iff round_half_up(A, N) ≥ K, where A is the mean of the 60 one-second CF prints in
//! [T−60 s, T) (27 of 27 live windows). Half-up rounding means YES iff A ≥ K − ½·10⁻ᴺ.
//!
//! With m prints already in the window (sum S) and n = 60 − m to come, YES needs the mean
//! of the remaining prints to reach R = (60·K' − S) / n. Those prints are modeled as the
//! latest print x plus a random walk: their mean has variance σ²·(a + (n+1)(2n+1)/(6n)),
//! where a is the time (s) until the window starts (0 inside the final minute).
//!
//! The flip probability is the larger of two fat-tailed estimates (never a Gaussian):
//! - Student-t with ν = 3 at scale sd (std √3·sd);
//! - the asset's own recent moves over exactly this horizon (both tails averaged).

use rust_decimal::{prelude::ToPrimitive, Decimal};
use serde::Serialize;

/// Minimum history (prints) before the empirical tail is used.
const MIN_EMPIRICAL: usize = 600;

/// The current state of one market's settlement window, for the lock math.
pub struct LockInputs<'a> {
    pub now_ms: i64,
    pub close_ms: i64,
    pub strike: Decimal,
    pub decimals: u32,
    /// Prints already inside [T−60 s, T): (count, sum).
    pub in_window: (u32, Decimal),
    /// The latest print (source time ms, value).
    pub latest: (i64, Decimal),
    /// σ: per-second index volatility (price units per √s).
    pub sigma: f64,
    /// Recent prints, oldest first, roughly one per second: (source ms, value).
    pub history: &'a [(i64, f64)],
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct LockMath {
    pub m: u32,
    pub n: u32,
    /// Seconds until the settlement window starts (0 inside the final minute).
    pub a: f64,
    /// Effective threshold K − ½·10⁻ᴺ.
    pub k_eff: f64,
    /// Mean the remaining prints need for YES.
    pub r_required: f64,
    pub x: f64,
    /// x − R: positive favors YES.
    pub distance: f64,
    pub sigma: f64,
    pub sd: f64,
    pub z: f64,
    pub flip_t3: f64,
    pub flip_empirical: Option<f64>,
    pub empirical_samples: usize,
    pub yes_favored: bool,
    /// Probability the favored side wins: 1 − max(flip estimates).
    pub p_lock: f64,
    /// Probability of YES.
    pub p_yes: f64,
}

/// Student-t CDF with ν = 3 (closed form).
pub fn t3_cdf(t: f64) -> f64 {
    let s = t / 3_f64.sqrt();
    0.5 + (s / (1.0 + s * s) + s.atan()) / std::f64::consts::PI
}

/// Variance factor of the mean of the remaining prints (in units of σ²).
pub fn variance_factor(a: f64, n: u32) -> f64 {
    let n = f64::from(n.max(1));
    a.max(0.0) + (n + 1.0) * (2.0 * n + 1.0) / (6.0 * n)
}

pub fn lock_math(inputs: &LockInputs) -> Option<LockMath> {
    let (m, sum) = inputs.in_window;
    let m = m.min(60);
    let n = 60 - m;
    if n == 0 {
        return None; // settled arithmetic, nothing to estimate
    }
    let window_start = inputs.close_ms - 60_000;
    let a = ((window_start - inputs.now_ms) as f64 / 1000.0).max(0.0);
    let half_ulp = Decimal::new(5, inputs.decimals + 1);
    let k_eff = (inputs.strike - half_ulp).to_f64()?;
    let sum = sum.to_f64()?;
    let r_required = (60.0 * k_eff - sum) / f64::from(n);
    let x = inputs.latest.1.to_f64()?;
    let distance = x - r_required;
    let sd = inputs.sigma * variance_factor(a, n).sqrt();
    if !(sd.is_finite() && sd > 0.0) {
        return None;
    }
    let z = distance.abs() / sd;
    let flip_t3 = 1.0 - t3_cdf(z);
    let (flip_empirical, empirical_samples) = empirical_flip(inputs.history, a.round() as usize, n as usize, distance.abs());
    let flip = flip_empirical.map_or(flip_t3, |empirical| empirical.max(flip_t3));
    let p_lock = 1.0 - flip;
    let yes_favored = distance >= 0.0;
    Some(LockMath {
        m,
        n,
        a,
        k_eff,
        r_required,
        x,
        distance,
        sigma: inputs.sigma,
        sd,
        z,
        flip_t3,
        flip_empirical,
        empirical_samples,
        yes_favored,
        p_lock,
        p_yes: if yes_favored { p_lock } else { 1.0 - p_lock },
    })
}

/// The Coinbase guard (seen live: Coinbase ZEC jumped 1.0, Kalshi's YES bids followed within 50 ms, and the
/// CF relay caught up half a second later). `shifted` is the same math with
/// the latest print moved by Coinbase's move since that print arrived. The guard only ever
/// lowers confidence: a flipped side is not a lock, and the lower p_lock wins.
pub fn apply_spot_lead(base: LockMath, shifted: Option<LockMath>) -> Result<LockMath, String> {
    match shifted {
        Some(shifted) if shifted.yes_favored != base.yes_favored => Err(format!(
            "Coinbase has moved past the threshold since the last CF print (projected z {:.2} the other way)",
            shifted.z
        )),
        Some(shifted) if shifted.p_lock < base.p_lock => Ok(shifted),
        _ => Ok(base),
    }
}

/// Share of recent history where the mean of the `n` prints starting `a + 1` s later
/// moved at least `distance` away from the starting print, in whichever direction did
/// so more often (averaging the two hid a one-sided, trending tail). Windows
/// that span a feed gap are skipped.
pub fn empirical_flip(history: &[(i64, f64)], a: usize, n: usize, distance: f64) -> (Option<f64>, usize) {
    let span = a + n;
    if n == 0 || history.len() <= span + 1 {
        return (None, 0);
    }
    let mut prefix = Vec::with_capacity(history.len() + 1);
    prefix.push(0.0);
    for (_, value) in history {
        prefix.push(prefix.last().copied().unwrap_or(0.0) + value);
    }
    let mut samples = 0_usize;
    let (mut down, mut up) = (0_usize, 0_usize);
    for start in 0..history.len() - span {
        let end = start + span;
        // One print per second: a window with a gap would compare the wrong horizon.
        if history[end].0 - history[start].0 != (span as i64) * 1000 {
            continue;
        }
        let mean = (prefix[end + 1] - prefix[start + a + 1]) / n as f64;
        let moved = mean - history[start].1;
        samples += 1;
        if moved <= -distance {
            down += 1;
        }
        if moved >= distance {
            up += 1;
        }
    }
    if samples < MIN_EMPIRICAL {
        return (None, samples);
    }
    (Some(down.max(up) as f64 / samples as f64), samples)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn t3_cdf_matches_known_values() {
        assert!((t3_cdf(0.0) - 0.5).abs() < 1e-12);
        assert!((t3_cdf(1.0) - 0.804_50).abs() < 1e-4);
        assert!((t3_cdf(3.182) - 0.975).abs() < 1e-3, "t(0.975, 3) = 3.182");
        assert!((t3_cdf(-2.0) + t3_cdf(2.0) - 1.0).abs() < 1e-12);
        assert!((variance_factor(0.0, 60) - 61.0 * 121.0 / 360.0).abs() < 1e-12, "20.5");
    }

    fn inputs<'a>(now: i64, m: u32, sum: &str, x: &str, sigma: f64, history: &'a [(i64, f64)]) -> LockInputs<'a> {
        LockInputs {
            now_ms: now,
            close_ms: 900_000,
            strike: Decimal::from_str("100.00").unwrap(),
            decimals: 2,
            in_window: (m, Decimal::from_str(sum).unwrap()),
            latest: (now - 200, Decimal::from_str(x).unwrap()),
            sigma,
            history,
        }
    }

    #[test]
    fn lock_math_tracks_the_required_average() {
        // 50 prints in at 101 (sum 5050), 10 to come. YES needs the rest to average
        // (60·99.995 − 5050)/10 = 94.97 — far below x = 101: locked YES.
        let math = lock_math(&inputs(890_000, 50, "5050", "101", 0.05, &[])).unwrap();
        assert!((math.r_required - 94.97).abs() < 1e-9);
        assert!(math.yes_favored && math.p_lock > 0.999_99, "{math:?}");
        // At the threshold with the full minute to come: a coin flip.
        let math = lock_math(&inputs(840_000, 0, "0", "99.995", 0.05, &[])).unwrap();
        assert!((math.p_yes - 0.5).abs() < 1e-9);
        // Before the final minute the extra a seconds widen the spread.
        let early = lock_math(&inputs(780_000, 0, "0", "100.10", 0.05, &[])).unwrap();
        let late = lock_math(&inputs(840_000, 0, "0", "100.10", 0.05, &[])).unwrap();
        assert!(early.a > 59.0 && early.sd > late.sd && early.p_lock < late.p_lock);
        // NO favored when x sits below R.
        let math = lock_math(&inputs(890_000, 50, "4950", "99", 0.05, &[])).unwrap();
        assert!(!math.yes_favored && math.p_yes < 0.001);
    }

    /// The 15:29 ZEC fill, replayed: the stale CF print said locked (z 3.92, p_lock 0.9853);
    /// Coinbase's +1.0 move since that print says not locked.
    #[test]
    fn coinbase_lead_lowers_the_lock_and_never_raises_it() {
        let math_at = |x: &str| {
            lock_math(&LockInputs {
                // T−52 s: 9 prints in (≈1212.45 each), 51 to come; R ≈ 1214.47.
                now_ms: 848_000,
                close_ms: 900_000,
                strike: Decimal::from_str("1214.17").unwrap(),
                decimals: 2,
                in_window: (9, Decimal::from_str("10912.05").unwrap()),
                latest: (848_000, Decimal::from_str(x).unwrap()),
                sigma: 0.1271,
                history: &[],
            })
            .unwrap()
        };
        let base = math_at("1212.38");
        assert!(!base.yes_favored && base.p_lock > 0.98, "{base:?}");
        let guarded = apply_spot_lead(base.clone(), Some(math_at("1213.38"))).unwrap();
        assert!(guarded.p_lock < base.p_lock && guarded.p_lock < 0.985, "{guarded:?}");
        // A move away from the threshold never raises confidence.
        assert_eq!(apply_spot_lead(base.clone(), Some(math_at("1211.38"))).unwrap().p_lock, base.p_lock);
        // A move across it is not a lock at all.
        assert!(apply_spot_lead(base.clone(), Some(math_at("1220.00"))).is_err());
        assert_eq!(apply_spot_lead(base.clone(), None).unwrap().p_lock, base.p_lock);
    }

    #[test]
    fn empirical_tail_counts_moves_over_the_exact_horizon() {
        // A walk alternating +1/−1 each second: the mean of the next 2 prints moves by
        // ±0.5 from any start — never by 1 or more.
        let history: Vec<(i64, f64)> = (0..2000).map(|i| (i * 1000, if i % 2 == 0 { 0.0 } else { 1.0 })).collect();
        let (flip, samples) = empirical_flip(&history, 0, 2, 1.0);
        assert_eq!(flip, Some(0.0));
        assert!(samples > 1900);
        let (flip, _) = empirical_flip(&history, 0, 2, 0.5);
        assert_eq!(flip, Some(0.5), "half the starts move 0.5 up, half 0.5 down");
        // A steady one-way drift is fully adverse for one side.
        let drift: Vec<(i64, f64)> = (0..2000).map(|i| (i * 1000, -(i as f64))).collect();
        assert_eq!(empirical_flip(&drift, 0, 2, 1.0).0, Some(1.0));
        // A gap breaks the horizon: those windows are skipped, not miscounted.
        let mut gapped = history.clone();
        gapped[1000].0 += 5_000;
        assert!(empirical_flip(&gapped, 0, 2, 1.0).1 < 2000);
    }
}
