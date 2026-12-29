#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::float_cmp
)]

use super::{
    Bounds, Exact, Near, NearBounds, PRODUCT_CELLS, PRODUCT_SCALE, SUM_CELLS, SUM_SCALE, Wide,
    comoment_bounds, comoment_window, near_bounds, near_comoment, near_value,
};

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

fn decoded(value: f64) -> (bool, u64, usize) {
    let bits = value.to_bits();
    let biased = (bits >> 52) & 0x7ff;
    let fraction = bits & ((1u64 << 52) - 1);
    if biased == 0 {
        (bits >> 63 == 1, fraction, 0)
    } else {
        (
            bits >> 63 == 1,
            fraction | (1u64 << 52),
            biased as usize - 1,
        )
    }
}

#[derive(Default)]
struct Ledger {
    limbs: Vec<i64>,
}

impl Ledger {
    fn put(&mut self, magnitude: u128, position: usize, negative: bool) {
        let index = position / 32;
        let shift = position % 32;
        if self.limbs.len() < index + 6 {
            self.limbs.resize(index + 6, 0);
        }
        let sign = if negative { -1 } else { 1 };
        for chunk in 0..4 {
            let part = (((magnitude >> (32 * chunk)) as u64) & 0xffff_ffff) << shift;
            self.limbs[index + chunk] += sign * (part & 0xffff_ffff) as i64;
            self.limbs[index + chunk + 1] += sign * (part >> 32) as i64;
        }
    }

    fn value(&mut self, value: f64) {
        let (negative, mantissa, position) = decoded(value);
        self.put(u128::from(mantissa), position, negative);
    }

    fn product(&mut self, left: f64, right: f64) {
        let (left_negative, left_mantissa, left_position) = decoded(left);
        let (right_negative, right_mantissa, right_position) = decoded(right);
        self.put(
            u128::from(left_mantissa) * u128::from(right_mantissa),
            left_position + right_position,
            left_negative != right_negative,
        );
    }

    fn wide(&self, scale: i64) -> Wide {
        let mut limbs = self.limbs.clone();
        limbs.push(0);
        let mut carry = 0i64;
        for limb in &mut limbs {
            let value = *limb + carry;
            *limb = value & 0xffff_ffff;
            carry = value >> 32;
        }
        let negative = carry < 0;
        if negative {
            let mut borrow = 1i64;
            for limb in &mut limbs {
                let value = (!*limb & 0xffff_ffff) + borrow;
                *limb = value & 0xffff_ffff;
                borrow = value >> 32;
            }
        }
        if limbs.len() % 2 == 1 {
            limbs.push(0);
        }
        let mut words: Vec<u64> = limbs
            .chunks(2)
            .map(|pair| pair[0] as u64 | ((pair[1] as u64) << 32))
            .collect();
        while words.last() == Some(&0) {
            words.pop();
        }
        let low = words.iter().take_while(|word| **word == 0).count();
        words.drain(..low);
        Wide {
            negative: negative && !words.is_empty(),
            exponent: scale + 64 * low as i64,
            words,
        }
    }
}

#[test]
fn the_merge_of_two_states_equals_the_state_of_their_rows_together() {
    for seed in 1..=8 {
        let mut seeds = Seeds::new(seed + 100);
        let first: Vec<f64> = (0..400).map(|_| seeds.value()).collect();
        let second: Vec<f64> = (0..400).map(|_| seeds.value()).collect();
        let mut left = Exact::<SUM_CELLS>::default();
        let mut right = Exact::<SUM_CELLS>::default();
        let mut left_products = Exact::<PRODUCT_CELLS>::default();
        let mut right_products = Exact::<PRODUCT_CELLS>::default();
        let mut sums = Ledger::default();
        let mut products = Ledger::default();
        for (value, other) in first.iter().zip(&second) {
            left.add(*value, false);
            left_products.add_product(*value, *other, false);
        }
        for (value, other) in second.iter().zip(&first) {
            right.add(*value, false);
            right_products.add_product(*value, *other, false);
        }
        let rows: Vec<f64> = first.iter().chain(&second).copied().collect();
        let others: Vec<f64> = second.iter().chain(&first).copied().collect();
        for (value, other) in rows.iter().zip(&others) {
            sums.value(*value);
            products.product(*value, *other);
        }
        let mut whole = merged(left, &right);
        let (whole_wide, whole_value) = rounded(&mut whole, SUM_SCALE);
        let ledger = sums.wide(SUM_SCALE);
        assert!(!ledger.is_zero(), "seed {seed}");
        assert_eq!(whole_wide, ledger, "seed {seed}: the merged sum");
        assert_eq!(whole_value.to_bits(), ledger.rounded().to_bits());
        assert_eq!(whole_value.to_bits(), fsum(&rows).to_bits(), "seed {seed}");
        let mut whole_products = merged(left_products, &right_products);
        let (products_wide, products_value) = rounded(&mut whole_products, PRODUCT_SCALE);
        let ledger = products.wide(PRODUCT_SCALE);
        assert!(!ledger.is_zero(), "seed {seed}");
        assert_eq!(products_wide, ledger, "seed {seed}: the merged products");
        assert_eq!(products_value.to_bits(), ledger.rounded().to_bits());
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

fn at(value: i128, exponent: i64) -> Wide {
    let offset = (exponent - PRODUCT_SCALE).rem_euclid(64) as u32;
    let magnitude = value.unsigned_abs();
    let low = magnitude << offset;
    let high = if offset == 0 {
        0
    } else {
        magnitude >> (128 - offset)
    };
    let mut wide = Wide {
        negative: value < 0,
        words: vec![low as u64, (low >> 64) as u64, high as u64],
        exponent: exponent - i64::from(offset),
    };
    wide.trim();
    wide
}

fn exact_spread(
    rows: u64,
    left: &mut Exact<SUM_CELLS>,
    right: &mut Exact<SUM_CELLS>,
    products: &mut Exact<PRODUCT_CELLS>,
) -> Wide {
    let (mut first, mut second, mut summed) = (Wide::default(), Wide::default(), Wide::default());
    left.wide(SUM_SCALE, &mut first);
    right.wide(SUM_SCALE, &mut second);
    products.wide(PRODUCT_SCALE, &mut summed);
    let (mut square, mut scaled, mut spread) = (Wide::default(), Wide::default(), Wide::default());
    square.product(&first, &second);
    scaled.scaled(&summed, rows);
    spread.difference(&scaled, &square);
    spread
}

fn sign_of(left: &Wide, right: &Wide) -> i32 {
    let mut difference = Wide::default();
    difference.difference(left, right);
    difference.signum()
}

#[derive(Default)]
struct Reach {
    frames: usize,
    decided: usize,
    above: bool,
    below: bool,
}

impl Reach {
    fn check(
        &mut self,
        rows: u64,
        left: &mut Exact<SUM_CELLS>,
        right: &mut Exact<SUM_CELLS>,
        products: &mut Exact<PRODUCT_CELLS>,
        label: &str,
    ) {
        let (Some(first), Some(second), Some(summed)) = (
            left.window(SUM_SCALE),
            right.window(SUM_SCALE),
            products.window(PRODUCT_SCALE),
        ) else {
            panic!("{label}: no window");
        };
        let Bounds {
            low,
            middle,
            high,
            exponent,
        } = comoment_bounds(rows, first, second, summed);
        let exact = exact_spread(rows, left, right, products);
        assert!(low <= middle && middle <= high, "{label}");
        assert!(
            sign_of(&exact, &at(low, exponent)) >= 0,
            "{label}: below the bound"
        );
        assert!(
            sign_of(&at(high, exponent), &exact) >= 0,
            "{label}: above the bound"
        );
        let mut doubled = Wide::default();
        doubled.scaled(&exact, 2);
        self.above |= high > middle && sign_of(&doubled, &at(middle + high, exponent)) > 0;
        self.below |= low < middle && sign_of(&doubled, &at(middle + low, exponent)) < 0;
        self.frames += 1;
        if let Some(spread) = comoment_window(rows, first, second, summed) {
            assert_eq!(spread, exact.scale(), "{label}");
            self.decided += 1;
        }
    }
}

type Pick = fn(&mut Seeds) -> f64;

fn narrow(seeds: &mut Seeds) -> f64 {
    seeds.scaled(0, 2)
}

fn far(seeds: &mut Seeds) -> f64 {
    1e9 + seeds.scaled(-30, 20)
}

fn stamp(seeds: &mut Seeds) -> f64 {
    1.7e15 + (seeds.next() % 1_000_000) as f64 * 1e3
}

fn spanning(seeds: &mut Seeds) -> f64 {
    seeds.scaled(-200, 400)
}

fn anything(seeds: &mut Seeds) -> f64 {
    seeds.value()
}

fn slid(reach: &mut Reach, seed: u64, pick: Pick, other: Pick, label: &str) {
    let mut seeds = Seeds::new(seed);
    let firsts: Vec<f64> = (0..1200).map(|_| pick(&mut seeds)).collect();
    let seconds: Vec<f64> = (0..1200).map(|_| other(&mut seeds)).collect();
    let mut sum = Exact::<SUM_CELLS>::default();
    let mut squares = Exact::<PRODUCT_CELLS>::default();
    let mut other_sum = Exact::<SUM_CELLS>::default();
    let mut cross = Exact::<PRODUCT_CELLS>::default();
    let (mut start, mut end) = (0, 0);
    for _ in 0..400 {
        let next_end = (end + 1 + (seeds.next() % 9) as usize).min(firsts.len());
        let next_start = (start + (seeds.next() % 8) as usize).min(next_end - 1);
        for (index, taken) in (end..next_end)
            .map(|index| (index, false))
            .chain((start..next_start).map(|index| (index, true)))
        {
            let (value, paired) = (firsts[index], seconds[index]);
            sum.add(value, taken);
            squares.add_product(value, value, taken);
            other_sum.add(paired, taken);
            cross.add_product(paired, value, taken);
        }
        (start, end) = (next_start, next_end);
        let rows = (end - start) as u64;
        let label = format!("{label} seed {seed} frame {start}..{end}");
        let mut same = sum.clone();
        reach.check(rows, &mut sum, &mut same, &mut squares, &label);
        reach.check(rows, &mut other_sum, &mut sum, &mut cross, &label);
    }
}

#[test]
fn the_bound_of_a_filtered_spread_holds_the_exact_spread_and_is_reached_past_its_half() {
    let mut reach = Reach::default();
    let kinds: [(Pick, &str); 5] = [
        (narrow, "narrow"),
        (far, "far"),
        (stamp, "stamp"),
        (spanning, "spanning"),
        (anything, "anything"),
    ];
    for seed in 1..=6 {
        for (pick, label) in kinds {
            for (other, _) in kinds {
                slid(&mut reach, seed, pick, other, label);
            }
        }
    }
    assert!(
        reach.above && reach.below,
        "the bound is never reached past its half"
    );
    assert!(
        reach.decided * 100 >= reach.frames * 99,
        "{} of {} frames decided",
        reach.decided,
        reach.frames
    );
}

#[test]
fn a_filtered_spread_that_cannot_tell_its_sign_leaves_the_frame_to_the_exact_finish() {
    let mut seeds = Seeds::new(7);
    let mut first = Exact::<SUM_CELLS>::default();
    let mut second = Exact::<SUM_CELLS>::default();
    let mut cross = Exact::<PRODUCT_CELLS>::default();
    let constant = 3.0f64.sqrt();
    for _ in 0..300 {
        let value = seeds.scaled(-300, 600);
        first.add(value, false);
        second.add(constant, false);
        cross.add_product(constant, value, false);
    }
    let (Some(left), Some(right), Some(products)) = (
        second.window(SUM_SCALE),
        first.window(SUM_SCALE),
        cross.window(PRODUCT_SCALE),
    ) else {
        panic!("no window");
    };
    let bounds = comoment_bounds(300, left, right, products);
    assert!(bounds.low < 0 && bounds.high > 0, "{bounds:?}");
    assert_eq!(comoment_window(300, left, right, products), None);
    let exact = exact_spread(300, &mut second, &mut first, &mut cross);
    assert!(exact.is_zero());
}

fn at_products(values: &[f64]) -> Wide {
    let mut exact = Exact::<PRODUCT_CELLS>::default();
    for &value in values {
        exact.add_product(value, 1.0, false);
    }
    let mut wide = Wide::default();
    exact.wide(PRODUCT_SCALE, &mut wide);
    wide
}

fn at_sums(values: &[f64]) -> Wide {
    let mut exact = Exact::<SUM_CELLS>::default();
    for &value in values {
        exact.add(value, false);
    }
    let mut wide = Wide::default();
    exact.wide(SUM_SCALE, &mut wide);
    wide
}

fn magnitude(mut wide: Wide) -> Wide {
    wide.negative = false;
    wide
}

fn near_holds<const N: usize>(near: Near, exact: &mut Exact<N>, scale: i64, label: &str) {
    let mut held = Wide::default();
    exact.wide(scale, &mut held);
    let mut gap = Wide::default();
    if scale == SUM_SCALE {
        gap.difference(&held, &at_sums(&[near.high, near.low]));
        assert!(
            sign_of(&at_sums(&[near.error()]), &magnitude(gap)) >= 0,
            "{label}: a near sum outside its bound"
        );
    } else {
        gap.difference(&held, &at_products(&[near.high, near.low]));
        assert!(
            sign_of(&at_products(&[near.error()]), &magnitude(gap)) >= 0,
            "{label}: a near sum of products outside its bound"
        );
    }
}

#[derive(Default)]
struct NearReach {
    frames: usize,
    decided: usize,
    reseeded: usize,
    past_half: bool,
    worst: f64,
}

impl NearReach {
    fn check(
        &mut self,
        rows: u64,
        sums: [&mut Exact<SUM_CELLS>; 2],
        products: &mut Exact<PRODUCT_CELLS>,
        [near_left, near_right, near_products]: [Near; 3],
        label: &str,
    ) -> bool {
        let NearBounds {
            middle,
            rest,
            bound,
        } = near_bounds(rows, near_left, near_right, near_products);
        let [left, right] = sums;
        let exact = exact_spread(rows, left, right, products);
        let mut gap = Wide::default();
        gap.difference(&exact, &at_products(&[middle, rest]));
        let gap = magnitude(gap);
        let bound_wide = at_products(&[bound]);
        assert!(
            sign_of(&bound_wide, &gap) >= 0,
            "{label}: the exact spread is outside the bound"
        );
        let mut doubled = Wide::default();
        doubled.scaled(&gap, 2);
        self.past_half |= sign_of(&doubled, &bound_wide) > 0;
        self.worst = self.worst.max(gap.rounded() / bound);
        self.frames += 1;
        match near_comoment(rows, near_left, near_right, near_products) {
            Some(spread) => {
                assert_eq!(spread, exact.scale(), "{label}");
                self.decided += 1;
                true
            }
            None => false,
        }
    }
}

fn decimal(seeds: &mut Seeds) -> f64 {
    let thousandths = 288_000.0 + (seeds.next() % 12_000) as f64;
    thousandths / 1000.0
}

fn hundredths(seeds: &mut Seeds) -> f64 {
    (100 + seeds.next() % 100) as f64 / 100.0
}

fn reseeded<const N: usize>(exact: &mut Exact<N>, scale: i64) -> Near {
    exact
        .window(scale)
        .and_then(super::Window::near)
        .expect("a window of a sum of values near enough")
}

fn near_slid(reach: &mut NearReach, seed: u64, pick: Pick, other: Pick, label: &str) {
    let mut seeds = Seeds::new(seed);
    let firsts: Vec<f64> = (0..1200).map(|_| pick(&mut seeds)).collect();
    let seconds: Vec<f64> = (0..1200).map(|_| other(&mut seeds)).collect();
    let frames = schedule(&mut seeds, firsts.len(), 0);
    near_frames(
        reach,
        &frames,
        &firsts,
        &seconds,
        &format!("{label} seed {seed}"),
    );
}

fn schedule(seeds: &mut Seeds, rows: usize, width: usize) -> Vec<(usize, usize)> {
    match width {
        0 => {
            let (mut start, mut end) = (0, 0);
            (0..400)
                .map(|_| {
                    end = (end + 1 + (seeds.next() % 9) as usize).min(rows);
                    start = (start + (seeds.next() % 8) as usize).min(end - 1);
                    (start, end)
                })
                .collect()
        }
        usize::MAX => (0..rows).map(|start| (start, rows)).collect(),
        width => (1..=rows)
            .map(|end| (end.saturating_sub(width), end))
            .collect(),
    }
}

fn near_spiked(reach: &mut NearReach, seed: u64, spike: f64) {
    let mut seeds = Seeds::new(seed);
    let mut firsts: Vec<f64> = (0..1200).map(|_| hundredths(&mut seeds)).collect();
    let mut seconds: Vec<f64> = (0..1200).map(|_| hundredths(&mut seeds)).collect();
    firsts[100] = spike;
    seconds[150] = spike;
    for width in [0, 2, 5, 7, 60, 200, usize::MAX] {
        let frames = schedule(&mut seeds, firsts.len(), width);
        near_frames(
            reach,
            &frames,
            &firsts,
            &seconds,
            &format!("spike {spike:e} seed {seed} width {width}"),
        );
    }
}

fn near_frames(
    reach: &mut NearReach,
    frames: &[(usize, usize)],
    firsts: &[f64],
    seconds: &[f64],
    label: &str,
) {
    if !firsts.iter().chain(seconds).all(|value| near_value(*value)) {
        return;
    }
    let mut sum = Exact::<SUM_CELLS>::default();
    let mut squares = Exact::<PRODUCT_CELLS>::default();
    let mut other_sum = Exact::<SUM_CELLS>::default();
    let mut cross = Exact::<PRODUCT_CELLS>::default();
    let (mut near_sum, mut near_squares, mut near_other, mut near_cross) = (
        Near::default(),
        Near::default(),
        Near::default(),
        Near::default(),
    );
    let (mut start, mut end) = (0, 0);
    for &(next_start, next_end) in frames {
        for (index, taken) in (end..next_end)
            .map(|index| (index, false))
            .chain((start..next_start).map(|index| (index, true)))
        {
            let (value, paired) = (firsts[index], seconds[index]);
            sum.add(value, taken);
            squares.add_product(value, value, taken);
            other_sum.add(paired, taken);
            cross.add_product(paired, value, taken);
            near_sum.add(value, taken);
            near_squares.add_square(value, taken);
            near_other.add(paired, taken);
            near_cross.add_product(paired, value, taken);
        }
        (start, end) = (next_start, next_end);
        let rows = (end - start) as u64;
        let label = format!("{label} frame {start}..{end}");
        near_holds(near_sum, &mut sum, SUM_SCALE, &label);
        near_holds(near_squares, &mut squares, PRODUCT_SCALE, &label);
        near_holds(near_other, &mut other_sum, SUM_SCALE, &label);
        near_holds(near_cross, &mut cross, PRODUCT_SCALE, &label);
        let mut same = sum.clone();
        let moment = reach.check(
            rows,
            [&mut sum, &mut same],
            &mut squares,
            [near_sum, near_sum, near_squares],
            &label,
        );
        let paired = reach.check(
            rows,
            [&mut other_sum, &mut sum],
            &mut cross,
            [near_other, near_sum, near_cross],
            &label,
        );
        if !(moment && paired) {
            near_sum = reseeded(&mut sum, SUM_SCALE);
            near_squares = reseeded(&mut squares, PRODUCT_SCALE);
            near_other = reseeded(&mut other_sum, SUM_SCALE);
            near_cross = reseeded(&mut cross, PRODUCT_SCALE);
            reach.reseeded += 1;
        }
    }
}

#[test]
fn the_bound_of_a_near_spread_holds_the_exact_spread_and_is_reached_past_its_half() {
    let mut reach = NearReach::default();
    let kinds: [(Pick, &str); 7] = [
        (narrow, "narrow"),
        (far, "far"),
        (stamp, "stamp"),
        (spanning, "spanning"),
        (anything, "anything"),
        (decimal, "decimal"),
        (hundredths, "hundredths"),
    ];
    for seed in 1..=6 {
        for (pick, label) in kinds {
            for (other, _) in kinds {
                near_slid(&mut reach, seed, pick, other, label);
            }
        }
        for spike in [1e9, 1e15] {
            near_spiked(&mut reach, seed, spike);
        }
    }
    assert!(
        reach.past_half,
        "the bound is never reached past its half: at most {}",
        reach.worst
    );
    assert!(
        reach.decided * 10 >= reach.frames * 7,
        "{} of {} frames decided",
        reach.decided,
        reach.frames
    );
    assert!(reach.reseeded > 0, "no frame was re-seeded");
}

#[test]
fn a_value_enters_a_near_sum_only_where_no_rounding_of_it_can_be_subnormal_or_overflow() {
    for value in [0.0, -0.0, 1.0, -3.5, 2f64.powi(-400), -2f64.powi(399) * 1.5] {
        assert!(near_value(value), "{value:e}");
    }
    for value in [
        2f64.powi(-401),
        f64::MIN_POSITIVE,
        f64::from_bits(1),
        2f64.powi(400),
        1e150,
        f64::INFINITY,
        f64::NAN,
    ] {
        assert!(!near_value(value), "{value:e}");
    }
}
