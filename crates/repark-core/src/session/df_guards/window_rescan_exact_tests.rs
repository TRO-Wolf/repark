#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::float_cmp
)]

use super::{Exact, PRODUCT_CELLS, PRODUCT_SCALE, SUM_CELLS, SUM_SCALE, Wide};

fn split(value: f64) -> (f64, f64) {
    let spread = 134_217_729.0 * value;
    let high = spread - (spread - value);
    (high, value - high)
}

fn two_product(left: f64, right: f64) -> (f64, f64) {
    let product = left * right;
    let (left_high, left_low) = split(left);
    let (right_high, right_low) = split(right);
    (
        product,
        ((left_high * right_high - product) + left_high * right_low + left_low * right_high)
            + left_low * right_low,
    )
}

struct Seeds(u64);

impl Seeds {
    fn new(seed: u64) -> Self {
        Self(0x9e37_79b9_7f4a_7c15 ^ seed.wrapping_mul(0xd134_2543_de82_ef95))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn scaled(&mut self, low: i32, span: u64) -> f64 {
        let bits = self.next();
        let mantissa = 1.0 + (bits >> 12) as f64 / (1u64 << 52) as f64;
        let sign = if bits & 1 == 0 { 1.0 } else { -1.0 };
        sign * mantissa * 2f64.powi(low + (self.next() % span) as i32)
    }

    fn value(&mut self) -> f64 {
        match self.next() % 10 {
            0 => 0.0,
            1 => -0.0,
            2 => {
                let bits = self.next();
                let sign = if bits & 1 == 0 { 1.0 } else { -1.0 };
                sign * f64::from_bits(bits >> 13)
            }
            3 => self.scaled(300, 600),
            4 => self.scaled(-1000, 900),
            _ => self.scaled(-40, 80),
        }
    }
}

fn fsum(values: &[f64]) -> f64 {
    let mut partials: Vec<f64> = Vec::new();
    for &value in values {
        let mut x = value;
        let mut kept = 0;
        for index in 0..partials.len() {
            let mut y = partials[index];
            if x.abs() < y.abs() {
                std::mem::swap(&mut x, &mut y);
            }
            let high = x + y;
            let low = y - (high - x);
            if low != 0.0 {
                partials[kept] = low;
                kept += 1;
            }
            x = high;
        }
        partials.truncate(kept);
        partials.push(x);
    }
    let Some(mut count) = partials.len().checked_sub(1) else {
        return 0.0;
    };
    let mut high = partials[count];
    let mut low = 0.0;
    while count > 0 {
        let x = high;
        count -= 1;
        let y = partials[count];
        high = x + y;
        low = y - (high - x);
        if low != 0.0 {
            break;
        }
    }
    if count > 0
        && ((low < 0.0 && partials[count - 1] < 0.0) || (low > 0.0 && partials[count - 1] > 0.0))
    {
        let y = low * 2.0;
        let x = high + y;
        if y == x - high {
            high = x;
        }
    }
    high + 0.0
}

fn rounded<const N: usize>(exact: &mut Exact<N>, scale: i64) -> (Wide, f64) {
    let mut wide = Wide::default();
    exact.wide(scale, &mut wide);
    let value = wide.rounded();
    (wide, value)
}

#[test]
fn a_state_that_takes_rows_away_equals_the_state_built_from_the_rows_that_stay() {
    for seed in 1..=8 {
        let mut seeds = Seeds::new(seed);
        let series: Vec<f64> = (0..900).map(|_| seeds.value()).collect();
        let mut slid = Exact::<SUM_CELLS>::default();
        let (mut start, mut end) = (0, 0);
        for _ in 0..500 {
            let next_end = (end + (seeds.next() % 9) as usize).min(series.len());
            let next_start = (start + (seeds.next() % 8) as usize).min(next_end);
            for value in &series[end..next_end] {
                slid.add(*value, false);
            }
            for value in &series[start..next_start] {
                slid.add(*value, true);
            }
            (start, end) = (next_start, next_end);
            let mut fresh = Exact::<SUM_CELLS>::default();
            for value in &series[start..end] {
                fresh.add(*value, false);
            }
            let (slid_wide, slid_value) = rounded(&mut slid, SUM_SCALE);
            let (fresh_wide, fresh_value) = rounded(&mut fresh, SUM_SCALE);
            assert_eq!(slid_wide, fresh_wide, "seed {seed} frame {start}..{end}");
            assert_eq!(slid_value.to_bits(), fresh_value.to_bits());
            assert_eq!(
                slid_value.to_bits(),
                fsum(&series[start..end]).to_bits(),
                "seed {seed} frame {start}..{end}: {slid_value:e}"
            );
        }
    }
}

fn merged<const N: usize>(mut left: Exact<N>, right: &Exact<N>) -> Exact<N> {
    for (cell, other) in left.cells.iter_mut().zip(&right.cells) {
        *cell += *other;
    }
    left.low = left.low.min(right.low);
    left.high = left.high.max(right.high);
    left
}

#[test]
fn the_merge_of_two_states_equals_the_state_of_their_rows_together() {
    for seed in 1..=8 {
        let mut seeds = Seeds::new(seed + 100);
        let first: Vec<f64> = (0..400).map(|_| seeds.value()).collect();
        let second: Vec<f64> = (0..400).map(|_| seeds.value()).collect();
        let mut left = Exact::<SUM_CELLS>::default();
        let mut right = Exact::<SUM_CELLS>::default();
        let mut together = Exact::<SUM_CELLS>::default();
        let mut left_products = Exact::<PRODUCT_CELLS>::default();
        let mut right_products = Exact::<PRODUCT_CELLS>::default();
        let mut together_products = Exact::<PRODUCT_CELLS>::default();
        for (value, other) in first.iter().zip(&second) {
            left.add(*value, false);
            left_products.add_product(*value, *other, false);
            together.add(*value, false);
            together_products.add_product(*value, *other, false);
        }
        for (value, other) in second.iter().zip(&first) {
            right.add(*value, false);
            right_products.add_product(*value, *other, false);
            together.add(*value, false);
            together_products.add_product(*value, *other, false);
        }
        let mut whole = merged(left, &right);
        assert_eq!(
            rounded(&mut whole, SUM_SCALE).0,
            rounded(&mut together, SUM_SCALE).0
        );
        let mut whole_products = merged(left_products, &right_products);
        assert_eq!(
            rounded(&mut whole_products, PRODUCT_SCALE).0,
            rounded(&mut together_products, PRODUCT_SCALE).0
        );
        let rows: Vec<f64> = first.iter().chain(&second).copied().collect();
        assert_eq!(
            rounded(&mut whole, SUM_SCALE).1.to_bits(),
            fsum(&rows).to_bits()
        );
    }
}

#[test]
fn a_sum_of_products_taken_away_and_added_is_exact() {
    for seed in 1..=8 {
        let mut seeds = Seeds::new(seed + 200);
        let pairs: Vec<(f64, f64)> = (0..600)
            .map(|_| (seeds.scaled(-300, 600), seeds.scaled(-300, 600)))
            .collect();
        let mut products = Exact::<PRODUCT_CELLS>::default();
        let mut parts = Vec::new();
        for (index, (left, right)) in pairs.iter().enumerate() {
            products.add_product(*left, *right, false);
            let (product, error) = two_product(*left, *right);
            parts.extend([product, error]);
            if index % 3 == 0 {
                products.add_product(*left, *right, true);
                parts.extend([-product, -error]);
            }
        }
        assert_eq!(
            rounded(&mut products, PRODUCT_SCALE).1.to_bits(),
            fsum(&parts).to_bits(),
            "seed {seed}"
        );
        let mut errors = Exact::<PRODUCT_CELLS>::default();
        let mut lows = Vec::new();
        for (left, right) in &pairs {
            let (product, error) = two_product(*left, *right);
            errors.add_product(*left, *right, false);
            errors.add_product(-product, 1.0, false);
            lows.push(error);
        }
        assert_eq!(
            rounded(&mut errors, PRODUCT_SCALE).1.to_bits(),
            fsum(&lows).to_bits(),
            "seed {seed}: the low parts of the products"
        );
    }
}

#[test]
fn a_quotient_of_an_exact_sum_rounds_once() {
    let mut work = Wide::default();
    for seed in 1..=8 {
        let mut seeds = Seeds::new(seed + 300);
        for _ in 0..200 {
            let rows = 1 + seeds.next() % 997;
            let mut sum = Exact::<SUM_CELLS>::default();
            let mut total: i64 = 0;
            for _ in 0..rows {
                let value = (seeds.next() % (1 << 41)) as i64 - (1 << 40);
                total += value;
                sum.add(value as f64, false);
            }
            let (wide, _) = rounded(&mut sum, SUM_SCALE);
            let found = wide.quotient(rows, &mut work);
            let expected = total as f64 / rows as f64;
            assert_eq!(
                found.to_bits(),
                (expected + 0.0).to_bits(),
                "{total} / {rows}"
            );
            let mut tiny = Exact::<SUM_CELLS>::default();
            let mut units: u64 = 0;
            for _ in 0..rows {
                let unit = seeds.next() % (1 << 20);
                units += unit;
                tiny.add(f64::from_bits(unit), false);
            }
            let (wide, _) = rounded(&mut tiny, SUM_SCALE);
            let (quotient, remainder) = (units / rows, units % rows);
            let up = 2 * remainder > rows || (2 * remainder == rows && quotient % 2 == 1);
            let expected = f64::from_bits(quotient + u64::from(up));
            assert_eq!(
                wide.quotient(rows, &mut work).to_bits(),
                expected.to_bits(),
                "{units} units / {rows}"
            );
        }
    }
}
