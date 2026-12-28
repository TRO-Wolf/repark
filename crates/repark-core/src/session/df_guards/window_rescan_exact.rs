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
            mantissa: if self.negative { -value } else { value },
            exponent,
        }
    }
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
