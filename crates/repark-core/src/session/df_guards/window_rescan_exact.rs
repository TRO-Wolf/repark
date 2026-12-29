#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss
)]

pub(super) const SUM_CELLS: usize = 36;
pub(super) const PRODUCT_CELLS: usize = 70;
pub(super) const SUM_SCALE: i64 = -1074;
pub(super) const PRODUCT_SCALE: i64 = -2148;
const LOW_WORD: i128 = (1i128 << 64) - 1;
const HALF_UNIT: f64 = 1.0 / 9_007_199_254_740_992.0;
const SPILL_SLACK: f64 = 1.0 + 1.0 / 1_048_576.0;
const BOUND_SLACK: f64 = 1.0 + 1.0 / 1_099_511_627_776.0;
const FLOOR: f64 = f64::from_bits(23 << 52);
const SPLITTER: f64 = 134_217_729.0;
pub(super) const NEAR_STEPS: u64 = 1 << 31;

#[inline]
fn parts(value: f64) -> (bool, u64, u32) {
    let bits = value.to_bits();
    let negative = bits >> 63 != 0;
    let exponent = ((bits >> 52) & 0x7ff) as u32;
    let fraction = bits & ((1u64 << 52) - 1);
    if exponent == 0 {
        (negative, fraction, 0)
    } else {
        (negative, fraction | (1u64 << 52), exponent - 1)
    }
}

#[inline]
fn signed(word: u128, negative: bool) -> i128 {
    let mask: i128 = if negative { -1 } else { 0 };
    (word as i128 ^ mask) - mask
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Exact<const N: usize> {
    cells: [i128; N],
    low: usize,
    high: usize,
}

impl<const N: usize> Default for Exact<N> {
    fn default() -> Self {
        Self {
            cells: [0; N],
            low: N,
            high: 0,
        }
    }
}

impl<const N: usize> Exact<N> {
    pub(super) fn clear(&mut self) {
        if self.low <= self.high {
            self.cells[self.low..=self.high].fill(0);
        }
        self.low = N;
        self.high = 0;
    }

    #[inline]
    fn touch(&mut self, first: usize, top: usize) {
        if first < self.low {
            self.low = first;
        }
        if top > self.high {
            self.high = top;
        }
    }

    #[inline]
    pub(super) fn add(&mut self, value: f64, taken: bool) {
        let (negative, mantissa, position) = parts(value);
        if mantissa == 0 {
            return;
        }
        let shifted = u128::from(mantissa) << (position & 63);
        let index = (position >> 6) as usize;
        let negative = negative ^ taken;
        self.cells[index] += signed(shifted & LOW_WORD as u128, negative);
        self.cells[index + 1] += signed(shifted >> 64, negative);
        self.touch(index, index + 2);
    }

    #[inline]
    pub(super) fn add_product(&mut self, left: f64, right: f64, taken: bool) {
        let (left_negative, left_mantissa, left_position) = parts(left);
        let (right_negative, right_mantissa, right_position) = parts(right);
        if left_mantissa == 0 || right_mantissa == 0 {
            return;
        }
        let product = u128::from(left_mantissa) * u128::from(right_mantissa);
        let position = left_position + right_position;
        let index = (position >> 6) as usize;
        let shift = position & 63;
        let negative = left_negative ^ right_negative ^ taken;
        let low = (product & LOW_WORD as u128) << shift;
        let high = (product >> 64) << shift;
        self.cells[index] += signed(low & LOW_WORD as u128, negative);
        self.cells[index + 1] += signed((low >> 64) + (high & LOW_WORD as u128), negative);
        self.cells[index + 2] += signed(high >> 64, negative);
        self.touch(index, index + 3);
    }

    fn settle(&mut self) {
        if self.low > self.high {
            return;
        }
        let mut carry: i128 = 0;
        for cell in &mut self.cells[self.low..self.high] {
            let value = *cell + carry;
            carry = value >> 64;
            *cell = value & LOW_WORD;
        }
        self.cells[self.high] += carry;
        while self.high > self.low && matches!(self.cells[self.high], 0 | -1) {
            let top = self.cells[self.high];
            self.cells[self.high] = 0;
            self.high -= 1;
            self.cells[self.high] += top << 64;
        }
        while self.low < self.high && self.cells[self.low] == 0 {
            self.low += 1;
        }
        if self.low == self.high && self.cells[self.low] == 0 {
            self.low = N;
            self.high = 0;
        }
    }

    pub(super) fn window(&mut self, scale: i64) -> Option<Window> {
        self.settle();
        if self.low > self.high {
            return Some(Window::ZERO);
        }
        let high = self.high;
        let top = self.cells[high];
        let first = if high >= 1 {
            self.cells[high - 1] as u64
        } else {
            0
        };
        let second = if high >= 2 {
            self.cells[high - 2] as u64
        } else {
            0
        };
        let sticky = self.low + 2 < high;
        let below = (u128::from(first) << 64) | u128::from(second);
        let (upper, lower) = if top >= 0 {
            (top as u128, below)
        } else if sticky {
            (!(top as u128), !below)
        } else {
            let (lower, carry) = (!below).overflowing_add(1);
            ((!(top as u128)).wrapping_add(u128::from(carry)), lower)
        };
        if upper == 0 {
            return None;
        }
        let width = 128 - upper.leading_zeros();
        let (mantissa, dropped) = if width == 128 {
            (upper, lower != 0)
        } else {
            (
                (upper << (128 - width)) | (lower >> width),
                lower & ((1u128 << width) - 1) != 0,
            )
        };
        Some(Window {
            negative: top < 0,
            mantissa,
            exponent: scale + 64 * (high as i64 - 2) + i64::from(width),
            inexact: sticky || dropped,
        })
    }

    pub(super) fn wide(&mut self, scale: i64, out: &mut Wide) {
        out.words.clear();
        out.negative = false;
        out.exponent = scale;
        self.settle();
        if self.low > self.high {
            return;
        }
        out.exponent = scale + 64 * self.low as i64;
        let top = self.cells[self.high];
        out.negative = top < 0;
        out.words.extend(
            self.cells[self.low..self.high]
                .iter()
                .map(|cell| *cell as u64),
        );
        let mut top = top;
        if out.negative {
            let mut carry = true;
            for word in &mut out.words {
                let (value, overflow) = (!*word).overflowing_add(u64::from(carry));
                *word = value;
                carry = overflow;
            }
            top = !top + i128::from(carry);
        }
        let top = top as u128;
        out.words.push(top as u64);
        out.words.push((top >> 64) as u64);
        out.trim();
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Wide {
    negative: bool,
    words: Vec<u64>,
    exponent: i64,
}

impl Wide {
    fn trim(&mut self) {
        while self.words.last() == Some(&0) {
            self.words.pop();
        }
        let leading = self.words.iter().take_while(|word| **word == 0).count();
        if leading > 0 {
            self.words.drain(..leading);
            self.exponent += 64 * leading as i64;
        }
        if self.words.is_empty() {
            self.negative = false;
        }
    }

    pub(super) fn is_zero(&self) -> bool {
        self.words.is_empty()
    }

    pub(super) fn signum(&self) -> i32 {
        if self.is_zero() {
            0
        } else if self.negative {
            -1
        } else {
            1
        }
    }

    pub(super) fn product(&mut self, left: &Wide, right: &Wide) {
        self.words.clear();
        self.words.resize(left.words.len() + right.words.len(), 0);
        for (index, &word) in left.words.iter().enumerate() {
            let mut carry: u128 = 0;
            for (offset, &other) in right.words.iter().enumerate() {
                let value = u128::from(word) * u128::from(other)
                    + u128::from(self.words[index + offset])
                    + carry;
                self.words[index + offset] = value as u64;
                carry = value >> 64;
            }
            self.words[index + right.words.len()] = carry as u64;
        }
        self.negative = left.negative != right.negative;
        self.exponent = left.exponent + right.exponent;
        self.trim();
    }

    pub(super) fn scaled(&mut self, source: &Wide, factor: u64) {
        self.words.clear();
        let mut carry: u128 = 0;
        for &word in &source.words {
            let value = u128::from(word) * u128::from(factor) + carry;
            self.words.push(value as u64);
            carry = value >> 64;
        }
        self.words.push(carry as u64);
        self.negative = source.negative;
        self.exponent = source.exponent;
        self.trim();
    }

    pub(super) fn difference(&mut self, left: &Wide, right: &Wide) {
        self.combine(left, right, true);
    }

    fn combine(&mut self, left: &Wide, right: &Wide, subtract: bool) {
        let right_negative = right.negative != subtract;
        if left.is_zero() {
            self.words.clone_from(&right.words);
            self.exponent = right.exponent;
            self.negative = right_negative;
            self.trim();
            return;
        }
        if right.is_zero() {
            self.clone_from(left);
            return;
        }
        let exponent = left.exponent.min(right.exponent);
        let left_shift = ((left.exponent - exponent) / 64) as usize;
        let right_shift = ((right.exponent - exponent) / 64) as usize;
        let length = (left.words.len() + left_shift).max(right.words.len() + right_shift) + 1;
        self.words.clear();
        self.words.resize(length, 0);
        let mut carry: i128 = 0;
        for index in 0..length {
            let pick = |words: &[u64], shift: usize| -> i128 {
                index
                    .checked_sub(shift)
                    .and_then(|at| words.get(at))
                    .map_or(0, |word| i128::from(*word))
            };
            let mut value = carry;
            value += if left.negative {
                -pick(&left.words, left_shift)
            } else {
                pick(&left.words, left_shift)
            };
            value += if right_negative {
                -pick(&right.words, right_shift)
            } else {
                pick(&right.words, right_shift)
            };
            self.words[index] = value as u64;
            carry = value >> 64;
        }
        self.negative = carry < 0;
        if self.negative {
            let mut carry = true;
            for word in &mut self.words {
                let (value, overflow) = (!*word).overflowing_add(u64::from(carry));
                *word = value;
                carry = overflow;
            }
        }
        self.exponent = exponent;
        self.trim();
    }

    fn window(&self) -> Option<(u128, bool, i64)> {
        let top_index = self.words.len().checked_sub(1)?;
        let top = self.words[top_index];
        let leading = top.leading_zeros();
        let middle = top_index
            .checked_sub(1)
            .map_or(0, |index| self.words[index]);
        let below = top_index
            .checked_sub(2)
            .map_or(0, |index| self.words[index]);
        let mut window = (u128::from(top) << 64) | u128::from(middle);
        let mut sticky = false;
        if leading > 0 {
            window = (window << leading) | u128::from(below >> (64 - leading));
            sticky |= (below << leading) != 0;
        } else {
            sticky |= below != 0;
        }
        if top_index >= 3 {
            sticky |= self.words[..top_index - 2].iter().any(|word| *word != 0);
        }
        let exponent = self.exponent + 64 * top_index as i64 + 63 - i64::from(leading);
        Some((window, sticky, exponent))
    }

    pub(super) fn rounded(&self) -> f64 {
        self.rounded_with(false)
    }

    fn rounded_with(&self, inexact: bool) -> f64 {
        let Some((window, sticky, exponent)) = self.window() else {
            return 0.0;
        };
        let value = round_window(window, sticky || inexact, exponent);
        if self.negative { -value } else { value }
    }

    pub(super) fn quotient(&self, divisor: u64, work: &mut Wide) -> f64 {
        if self.is_zero() || divisor == 0 {
            return 0.0;
        }
        work.words.clear();
        work.words.resize(2, 0);
        work.words.extend_from_slice(&self.words);
        let wide = u128::from(divisor);
        let mut remainder: u128 = 0;
        for word in work.words.iter_mut().rev() {
            let current = (remainder << 64) | u128::from(*word);
            let quotient = current / wide;
            remainder = current - quotient * wide;
            *word = quotient as u64;
        }
        work.negative = self.negative;
        work.exponent = self.exponent - 128;
        work.trim();
        work.rounded_with(remainder != 0)
    }

    pub(super) fn scale(&self) -> Scaled {
        let Some((window, sticky, exponent)) = self.window() else {
            return Scaled::ZERO;
        };
        Scaled::rounded(window, sticky, exponent, self.negative)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Window {
    negative: bool,
    mantissa: u128,
    exponent: i64,
    inexact: bool,
}

impl Window {
    const ZERO: Window = Window {
        negative: false,
        mantissa: 0,
        exponent: 0,
        inexact: false,
    };

    pub(super) fn near(self) -> Option<Near> {
        if self.mantissa == 0 {
            return Some(Near::default());
        }
        if !(-1033..=880).contains(&self.exponent) {
            return None;
        }
        let truncated = (self.mantissa >> 11) as i128;
        let high = truncated as f64;
        let low = (truncated - high as i128) as f64;
        let unit = power_of_two(self.exponent + 11);
        let sign = if self.negative { -1.0 } else { 1.0 };
        Some(Near {
            high: sign * (high * unit),
            low: sign * (low * unit),
            spill: power_of_two(self.exponent + 75),
        })
    }
}

#[inline]
fn two_sum(left: f64, right: f64) -> (f64, f64) {
    let sum = left + right;
    let back = sum - left;
    (sum, (left - (sum - back)) + (right - back))
}

#[inline]
fn halves(value: f64) -> (f64, f64) {
    let spread = SPLITTER * value;
    let high = spread - (spread - value);
    (high, value - high)
}

#[inline]
fn two_product(left: f64, right: f64) -> (f64, f64) {
    let product = left * right;
    let (left_high, left_low) = halves(left);
    let (right_high, right_low) = halves(right);
    (
        product,
        ((left_high * right_high - product) + left_high * right_low + left_low * right_high)
            + left_low * right_low,
    )
}

#[inline]
fn two_square(value: f64) -> (f64, f64) {
    let product = value * value;
    let (high, low) = halves(value);
    (
        product,
        ((high * high - product) + 2.0 * (high * low)) + low * low,
    )
}

#[inline]
pub(super) fn near_value(value: f64) -> bool {
    ((value.to_bits() >> 52) & 0x7ff).wrapping_sub(623) < 800 || value == 0.0
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Near {
    high: f64,
    low: f64,
    spill: f64,
}

impl Near {
    #[inline]
    pub(super) fn add(&mut self, value: f64, taken: bool) {
        let (sum, error) = two_sum(self.high, if taken { -value } else { value });
        self.high = sum;
        self.low += error;
        self.spill += self.low.abs();
    }

    #[inline]
    pub(super) fn add_square(&mut self, value: f64, taken: bool) {
        let (product, residue) = two_square(value);
        self.carry(product, residue, taken);
    }

    #[inline]
    pub(super) fn add_product(&mut self, left: f64, right: f64, taken: bool) {
        let (product, residue) = two_product(left, right);
        self.carry(product, residue, taken);
    }

    #[inline]
    fn carry(&mut self, product: f64, residue: f64, taken: bool) {
        let (product, residue) = if taken {
            (-product, -residue)
        } else {
            (product, residue)
        };
        let (sum, error) = two_sum(self.high, product);
        self.high = sum;
        let carried = error + residue;
        self.low += carried;
        self.spill += carried.abs() + self.low.abs();
    }

    #[inline]
    fn error(self) -> f64 {
        self.spill * HALF_UNIT * SPILL_SLACK
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct NearBounds {
    pub(super) middle: f64,
    pub(super) rest: f64,
    pub(super) bound: f64,
}

#[inline]
pub(super) fn near_bounds(rows: u64, left: Near, right: Near, products: Near) -> NearBounds {
    let count = rows as f64;
    let (left_high, left_low) = two_sum(left.high, left.low);
    let (right_high, right_low) = two_sum(right.high, right.low);
    let (products_high, products_low) = two_sum(products.high, products.low);
    let (scaled, scaled_error) = two_product(count, products_high);
    let scaled_low = count * products_low;
    let (square, square_error) = two_product(left_high, right_high);
    let first_cross = left_high * right_low;
    let second_cross = left_low * right_high;
    let cross = first_cross + second_cross;
    let (middle, middle_error) = two_sum(scaled, -square);
    let minuend = scaled_error + scaled_low;
    let subtrahend = square_error + cross;
    let lower = minuend - subtrahend;
    let rest = middle_error + lower;
    let (left_error, right_error) = (left.error(), right.error());
    let rounded = scaled_low.abs()
        + first_cross.abs()
        + second_cross.abs()
        + cross.abs()
        + minuend.abs()
        + subtrahend.abs()
        + lower.abs()
        + rest.abs();
    let carried = count * products.error()
        + left_error * (right_high.abs() + right_low.abs() + right_error)
        + right_error * (left_high.abs() + left_low.abs());
    NearBounds {
        middle,
        rest,
        bound: (rounded * HALF_UNIT + left_low.abs() * right_low.abs() + carried + FLOOR)
            * BOUND_SLACK,
    }
}

#[inline]
pub(super) fn near_comoment(rows: u64, left: Near, right: Near, products: Near) -> Option<Scaled> {
    let NearBounds {
        middle,
        rest,
        bound,
    } = near_bounds(rows, left, right, products);
    let (value, residue) = two_sum(middle, rest);
    let bits = value.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as i64 - 1023;
    if !(-800..1000).contains(&exponent) || !bound.is_finite() {
        return None;
    }
    let away = power_of_two(exponent - 53);
    let toward = if bits & ((1u64 << 52) - 1) == 0 {
        0.5 * away
    } else {
        away
    };
    let outward = if value > 0.0 { residue } else { -residue };
    (outward + bound < away && bound - outward < toward).then(|| Scaled::normal(value, 0))
}

#[derive(Debug, Clone, Copy)]
struct Term {
    negative: bool,
    magnitude: u128,
    exponent: i64,
    error: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Bounds {
    pub(super) low: i128,
    pub(super) middle: i128,
    pub(super) high: i128,
    pub(super) exponent: i64,
}

#[inline]
fn bound(dropped: bool, spill: bool) -> u128 {
    u128::from(dropped) + u128::from(spill)
}

#[inline]
fn times(left: u128, right: u64) -> (u128, u128) {
    let low = u128::from(left as u64) * u128::from(right);
    let high = u128::from((left >> 64) as u64) * u128::from(right);
    let (sum, carry) = low.overflowing_add(high << 64);
    ((high >> 64) + u128::from(carry), sum)
}

#[inline]
fn product(left: u128, right: u128) -> (u128, u128) {
    let (left_low, left_high) = (u128::from(left as u64), left >> 64);
    let (right_low, right_high) = (u128::from(right as u64), right >> 64);
    let (middle, middle_carry) = (left_low * right_high).overflowing_add(left_high * right_low);
    let (low, low_carry) = (left_low * right_low).overflowing_add(middle << 64);
    let high = left_high * right_high
        + (middle >> 64)
        + (u128::from(middle_carry) << 64)
        + u128::from(low_carry);
    (high, low)
}

#[inline]
fn narrowed(negative: bool, high: u128, low: u128, exponent: i64, spill: bool) -> Term {
    let bits = if high != 0 {
        256 - high.leading_zeros()
    } else {
        128 - low.leading_zeros()
    };
    let shift = bits.saturating_sub(125);
    let (magnitude, dropped) = if shift == 0 {
        (low, false)
    } else if shift < 128 {
        (
            (high << (128 - shift)) | (low >> shift),
            low & ((1u128 << shift) - 1) != 0,
        )
    } else if shift == 128 {
        (high, low != 0)
    } else {
        (
            high >> (shift - 128),
            low != 0 || high & ((1u128 << (shift - 128)) - 1) != 0,
        )
    };
    Term {
        negative,
        magnitude,
        exponent: exponent + i64::from(shift),
        error: bound(dropped, spill),
    }
}

#[inline]
fn aligned(term: Term, exponent: i64) -> (i128, u128) {
    let shift = exponent - term.exponent;
    let (magnitude, error) = if shift == 0 {
        (term.magnitude, term.error)
    } else if shift >= 128 {
        (
            0,
            u128::from(term.error != 0) + u128::from(term.magnitude != 0),
        )
    } else {
        let mask = (1u128 << shift) - 1;
        (
            term.magnitude >> shift,
            (term.error >> shift)
                + u128::from(term.error & mask != 0)
                + u128::from(term.magnitude & mask != 0),
        )
    };
    let signed = magnitude as i128;
    (if term.negative { -signed } else { signed }, error)
}

pub(super) fn comoment_bounds(rows: u64, left: Window, right: Window, products: Window) -> Bounds {
    let scaled = (products.mantissa != 0).then(|| {
        let (high, low) = times(products.mantissa, rows);
        narrowed(
            products.negative,
            high,
            low,
            products.exponent,
            products.inexact,
        )
    });
    let square = (left.mantissa != 0 && right.mantissa != 0).then(|| {
        let (high, low) = product(left.mantissa, right.mantissa);
        narrowed(
            left.negative != right.negative,
            high,
            low,
            left.exponent + right.exponent,
            left.inexact || right.inexact,
        )
    });
    let exponent = match (scaled, square) {
        (Some(scaled), Some(square)) => scaled.exponent.max(square.exponent),
        (Some(term), None) | (None, Some(term)) => term.exponent,
        (None, None) => 0,
    };
    let (minuend, minuend_error) = scaled.map_or((0, 0), |term| aligned(term, exponent));
    let (subtrahend, subtrahend_error) = square.map_or((0, 0), |term| aligned(term, exponent));
    let middle = minuend - subtrahend;
    let (up, down) = (minuend_error as i128, subtrahend_error as i128);
    let minuend_negative = scaled.is_some_and(|term| term.negative);
    let subtrahend_negative = square.is_some_and(|term| term.negative);
    Bounds {
        low: middle
            - if minuend_negative { up } else { 0 }
            - if subtrahend_negative { 0 } else { down },
        middle,
        high: middle
            + if minuend_negative { 0 } else { up }
            + if subtrahend_negative { down } else { 0 },
        exponent,
    }
}

pub(super) fn comoment_window(
    rows: u64,
    left: Window,
    right: Window,
    products: Window,
) -> Option<Scaled> {
    let bounds = comoment_bounds(rows, left, right, products);
    let low = Scaled::integer(bounds.low, bounds.exponent);
    (low == Scaled::integer(bounds.high, bounds.exponent)).then_some(low)
}

fn round_window(window: u128, sticky: bool, exponent: i64) -> f64 {
    if exponent >= 1024 {
        return f64::INFINITY;
    }
    let shift = if exponent >= -1022 {
        75
    } else {
        75 + (-1022 - exponent)
    };
    if shift >= 129 {
        return 0.0;
    }
    let shift = shift as u32;
    let mut mantissa = if shift >= 128 {
        0
    } else {
        (window >> shift) as u64
    };
    let guard = (window >> (shift - 1)) & 1 == 1;
    let rest = sticky || (window & ((1u128 << (shift - 1)) - 1)) != 0;
    if guard && (rest || mantissa & 1 == 1) {
        mantissa += 1;
    }
    if exponent < -1022 {
        return f64::from_bits(mantissa);
    }
    let mut exponent = exponent;
    if mantissa == 1u64 << 53 {
        mantissa >>= 1;
        exponent += 1;
        if exponent >= 1024 {
            return f64::INFINITY;
        }
    }
    f64::from_bits((((exponent + 1023) as u64) << 52) | (mantissa & ((1u64 << 52) - 1)))
}

fn power_of_two(exponent: i64) -> f64 {
    f64::from_bits(((exponent + 1023) as u64) << 52)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Scaled {
    mantissa: f64,
    exponent: i64,
}

impl Scaled {
    pub(super) const ZERO: Scaled = Scaled {
        mantissa: 0.0,
        exponent: 0,
    };

    pub(super) fn count(value: u64) -> Scaled {
        Scaled::normal(value as f64, 0)
    }

    pub(super) fn is_zero(self) -> bool {
        self.mantissa == 0.0
    }

    fn rounded(window: u128, sticky: bool, exponent: i64, negative: bool) -> Scaled {
        let mut mantissa = (window >> 75) as u64;
        let guard = (window >> 74) & 1 == 1;
        let rest = sticky || window & ((1u128 << 74) - 1) != 0;
        let mut exponent = exponent;
        if guard && (rest || mantissa & 1 == 1) {
            mantissa += 1;
            if mantissa == 1u64 << 53 {
                mantissa >>= 1;
                exponent += 1;
            }
        }
        let value = f64::from_bits((1023u64 << 52) | (mantissa & ((1u64 << 52) - 1)));
        Scaled {
            mantissa: if negative { -value } else { value },
            exponent,
        }
    }

    pub(super) fn integer(value: i128, exponent: i64) -> Scaled {
        if value == 0 {
            return Scaled::ZERO;
        }
        let magnitude = value.unsigned_abs();
        let leading = magnitude.leading_zeros();
        Scaled::rounded(
            magnitude << leading,
            false,
            exponent + 127 - i64::from(leading),
            value < 0,
        )
    }

    #[inline]
    fn normal(value: f64, exponent: i64) -> Scaled {
        if value == 0.0 || !value.is_finite() {
            return Scaled {
                mantissa: value,
                exponent: 0,
            };
        }
        let bits = value.to_bits();
        let own = ((bits >> 52) & 0x7ff) as i64 - 1023;
        Scaled {
            mantissa: f64::from_bits((bits & !(0x7ffu64 << 52)) | (1023u64 << 52)),
            exponent: exponent + own,
        }
    }

    #[inline]
    pub(super) fn times(self, other: Scaled) -> Scaled {
        Scaled::normal(
            self.mantissa * other.mantissa,
            self.exponent + other.exponent,
        )
    }

    #[inline]
    pub(super) fn over(self, other: Scaled) -> Scaled {
        Scaled::normal(
            self.mantissa / other.mantissa,
            self.exponent - other.exponent,
        )
    }

    #[inline]
    pub(super) fn root(self) -> Scaled {
        if self.mantissa <= 0.0 {
            return Scaled::ZERO;
        }
        if self.exponent % 2 == 0 {
            Scaled::normal(self.mantissa.sqrt(), self.exponent / 2)
        } else {
            Scaled::normal((2.0 * self.mantissa).sqrt(), (self.exponent - 1) / 2)
        }
    }

    pub(super) fn value(self) -> f64 {
        if self.mantissa == 0.0 || !self.mantissa.is_finite() {
            return self.mantissa + 0.0;
        }
        if self.exponent > 1023 {
            return f64::INFINITY.copysign(self.mantissa);
        }
        if self.exponent >= -1022 {
            return self.mantissa * power_of_two(self.exponent);
        }
        if self.exponent < -1076 {
            return 0.0;
        }
        self.mantissa * power_of_two(self.exponent + 1022) * power_of_two(-1022) + 0.0
    }
}

#[cfg(test)]
#[path = "window_rescan_exact_tests.rs"]
mod tests;
