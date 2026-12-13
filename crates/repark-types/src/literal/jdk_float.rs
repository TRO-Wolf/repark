use std::cmp::Ordering;

const EXP_SHIFT: i32 = 52;
const FRACT_HOB: u64 = 1 << 52;
const SIGNIF_MASK: u64 = FRACT_HOB - 1;
const MAX_SMALL_BIN_EXP: i32 = 62;
const MIN_SMALL_BIN_EXP: i32 = -21;
const N_5_BITS: [i32; 27] = [
    0, 3, 5, 7, 10, 12, 14, 17, 19, 21, 24, 26, 28, 31, 33, 35, 38, 40, 42, 45, 47, 49, 52, 54, 56,
    59, 61,
];
const INSIGNIFICANT: [i32; 64] = [
    0, 0, 0, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 5, 5, 5, 6, 6, 6, 6, 7, 7, 7, 8, 8, 8, 9, 9,
    9, 9, 10, 10, 10, 11, 11, 11, 12, 12, 12, 12, 13, 13, 13, 14, 14, 14, 15, 15, 15, 15, 16, 16,
    16, 17, 17, 17, 18, 18, 18, 19,
];

#[derive(Clone, PartialEq, Eq)]
struct Big(Vec<u32>);

impl Big {
    fn from_u64(v: u64) -> Self {
        let mut out = Big(vec![low32(v), low32(v >> 32)]);
        out.trim();
        out
    }

    fn trim(&mut self) {
        while self.0.last() == Some(&0) {
            self.0.pop();
        }
    }

    fn mul_small(&mut self, m: u32) {
        let mut carry = 0u64;
        for limb in &mut self.0 {
            let v = u64::from(*limb) * u64::from(m) + carry;
            *limb = low32(v);
            carry = v >> 32;
        }
        if carry > 0 {
            self.0.push(low32(carry));
        }
    }

    fn shl(&mut self, bits: i32) {
        for _ in 0..bits.max(0) {
            self.mul_small(2);
        }
    }

    fn pow52(base: u64, p5: i32, p2: i32) -> Self {
        let mut out = Big::from_u64(base);
        for _ in 0..p5.max(0) {
            out.mul_small(5);
        }
        out.shl(p2);
        out
    }

    fn cmp(&self, other: &Big) -> Ordering {
        let (a, b) = (self.0.len(), other.0.len());
        if a != b {
            return a.cmp(&b);
        }
        for (x, y) in self.0.iter().rev().zip(other.0.iter().rev()) {
            if x != y {
                return x.cmp(y);
            }
        }
        Ordering::Equal
    }

    fn add(&self, other: &Big) -> Big {
        let mut out = Vec::new();
        let mut carry = 0u64;
        for i in 0..self.0.len().max(other.0.len()) {
            let v = u64::from(*self.0.get(i).unwrap_or(&0))
                + u64::from(*other.0.get(i).unwrap_or(&0))
                + carry;
            out.push(low32(v));
            carry = v >> 32;
        }
        if carry > 0 {
            out.push(low32(carry));
        }
        let mut big = Big(out);
        big.trim();
        big
    }

    fn sub(&mut self, other: &Big) {
        let mut borrow = 0i64;
        for i in 0..self.0.len() {
            let v = i64::from(self.0[i]) - i64::from(*other.0.get(i).unwrap_or(&0)) - borrow;
            borrow = i64::from(v < 0);
            self.0[i] = low32(u64::try_from(v + (borrow << 32)).unwrap_or(0));
        }
        self.trim();
    }

    fn quo_rem_times_ten(&mut self, divisor: &Big) -> i32 {
        let mut q = 0;
        while self.cmp(divisor) != Ordering::Less {
            self.sub(divisor);
            q += 1;
        }
        self.mul_small(10);
        q
    }
}

fn low32(v: u64) -> u32 {
    u32::try_from(v & 0xffff_ffff).unwrap_or(0)
}

struct Digits {
    digits: Vec<u8>,
    dec_exponent: i32,
}

impl Digits {
    fn roundup(&mut self) {
        let mut i = self.digits.len();
        while i > 0 {
            i -= 1;
            if self.digits[i] == 9 && i > 0 {
                self.digits[i] = 0;
            } else if self.digits[i] == 9 {
                self.digits[i] = 1;
                self.dec_exponent += 1;
                return;
            } else {
                self.digits[i] += 1;
                return;
            }
        }
    }
}

#[expect(
    clippy::approx_constant,
    reason = "JDK 17 FloatingDecimal.estimateDecExp uses this truncated literal; LOG10_2 would move the estimate"
)]
fn estimate_dec_exp(fract_bits: u64, bin_exp: i32) -> i32 {
    let d2 = f64::from_bits(0x3ff0_0000_0000_0000 | (fract_bits & SIGNIF_MASK));
    let d = (d2 - 1.5) * 0.289_529_654 + 0.176_091_259 + f64::from(bin_exp) * 0.301_029_995_663_981;
    let floor = d.floor();
    if floor < f64::from(i32::MIN) || floor > f64::from(i32::MAX) {
        return 0;
    }
    format!("{floor:.0}").parse().unwrap_or(0)
}

fn develop_long(mut value: u64, insignificant: i32) -> Digits {
    let mut dec_exponent = 0;
    if insignificant != 0 {
        let pow10 = 10u64.pow(u32::try_from(insignificant).unwrap_or(0));
        let residue = value % pow10;
        value /= pow10;
        dec_exponent += insignificant;
        if residue >= pow10 >> 1 {
            value += 1;
        }
    }
    let mut text = value.to_string().into_bytes();
    while text.len() > 1 && text.last() == Some(&b'0') {
        text.pop();
        dec_exponent += 1;
    }
    let count = i32::try_from(text.len()).unwrap_or(0);
    Digits {
        digits: text.iter().map(|c| c - b'0').collect(),
        dec_exponent: dec_exponent + count,
    }
}

struct State {
    digits: Vec<u8>,
    dec_exp: i32,
    low: bool,
    high: bool,
}

fn first_digit(state: &mut State, q: i32, compatible_window: bool) {
    if q == 0 && !state.high {
        state.dec_exp -= 1;
    } else {
        state.digits.push(u8::try_from(q).unwrap_or(0));
    }
    if !compatible_window || state.dec_exp < -3 || state.dec_exp >= 8 {
        state.high = false;
        state.low = false;
    }
}

macro_rules! small_loop {
    ($ty:ty, $fract:expr, $b5:expr, $b2:expr, $s5:expr, $s2:expr, $m5:expr, $m2:expr, $state:expr) => {{
        let pow5 = |n: i32| -> $ty { <$ty>::from(5u8).wrapping_pow(u32::try_from(n).unwrap_or(0)) };
        let mut b: $ty = (<$ty>::try_from($fract).unwrap_or(0).wrapping_mul(pow5($b5)))
            .wrapping_shl(u32::try_from($b2).unwrap_or(0));
        let s: $ty = pow5($s5).wrapping_shl(u32::try_from($s2).unwrap_or(0));
        let mut m: $ty = pow5($m5).wrapping_shl(u32::try_from($m2).unwrap_or(0));
        let tens: $ty = s.wrapping_mul(10);
        let q = b / s;
        b = (b % s).wrapping_mul(10);
        m = m.wrapping_mul(10);
        $state.low = b < m;
        $state.high = b.wrapping_add(m) > tens;
        first_digit(&mut $state, i32::try_from(q).unwrap_or(0), true);
        while !$state.low && !$state.high {
            let q = b / s;
            b = (b % s).wrapping_mul(10);
            m = m.wrapping_mul(10);
            if m > 0 {
                $state.low = b < m;
                $state.high = b.wrapping_add(m) > tens;
            } else {
                $state.low = true;
                $state.high = true;
            }
            $state.digits.push(u8::try_from(q).unwrap_or(0));
        }
        let diff = (b.wrapping_shl(1)).wrapping_sub(tens);
        if diff > 0 {
            Ordering::Greater
        } else if diff == 0 {
            Ordering::Equal
        } else {
            Ordering::Less
        }
    }};
}

fn dtoa(bin_exp: i32, fract_bits: u64, n_significant: i32) -> Digits {
    let tail_zeros = i32::try_from(fract_bits.trailing_zeros()).unwrap_or(0);
    let n_fract_bits = EXP_SHIFT + 1 - tail_zeros;
    let n_tiny_bits = (n_fract_bits - bin_exp - 1).max(0);
    if (MIN_SMALL_BIN_EXP..=MAX_SMALL_BIN_EXP).contains(&bin_exp)
        && n_tiny_bits < 27
        && n_fract_bits + N_5_BITS[usize::try_from(n_tiny_bits).unwrap_or(0)] < 64
        && n_tiny_bits == 0
    {
        let insignificant = if bin_exp > n_significant {
            let p2 = bin_exp - n_significant - 1;
            if p2 > 1 && p2 < 64 {
                INSIGNIFICANT[usize::try_from(p2).unwrap_or(0)]
            } else {
                0
            }
        } else {
            0
        };
        let value = if bin_exp >= EXP_SHIFT {
            fract_bits << (bin_exp - EXP_SHIFT)
        } else {
            fract_bits >> (EXP_SHIFT - bin_exp)
        };
        return develop_long(value, insignificant);
    }
    let mut dec_exp = estimate_dec_exp(fract_bits, bin_exp);
    let b5 = (-dec_exp).max(0);
    let mut b2 = b5 + n_tiny_bits + bin_exp;
    let s5 = dec_exp.max(0);
    let mut s2 = s5 + n_tiny_bits;
    let m5 = b5;
    let mut m2 = b2 - n_significant;
    let fract = fract_bits >> tail_zeros;
    b2 -= n_fract_bits - 1;
    let common = b2.min(s2);
    b2 -= common;
    s2 -= common;
    m2 -= common;
    if n_fract_bits == 1 {
        m2 -= 1;
    }
    if m2 < 0 {
        b2 -= m2;
        s2 -= m2;
        m2 = 0;
    }
    let bits5 = |n: i32| -> i32 {
        N_5_BITS
            .get(usize::try_from(n).unwrap_or(99))
            .copied()
            .unwrap_or(n * 3)
    };
    let b_bits = n_fract_bits + b2 + bits5(b5);
    let ten_s_bits = s2 + 1 + bits5(s5 + 1);
    let mut state = State {
        digits: Vec::new(),
        dec_exp,
        low: false,
        high: false,
    };
    let low_diff = if b_bits < 32 && ten_s_bits < 32 {
        small_loop!(i32, fract, b5, b2, s5, s2, m5, m2, state)
    } else if b_bits < 64 && ten_s_bits < 64 {
        small_loop!(i64, fract, b5, b2, s5, s2, m5, m2, state)
    } else {
        big_loop(fract, (b5, b2), (s5, s2), (m5, m2), &mut state)
    };
    dec_exp = state.dec_exp;
    let mut out = Digits {
        digits: state.digits,
        dec_exponent: dec_exp + 1,
    };
    if state.high {
        let up = if state.low {
            match low_diff {
                Ordering::Equal => out.digits.last().is_some_and(|d| d % 2 == 1),
                Ordering::Greater => true,
                Ordering::Less => false,
            }
        } else {
            true
        };
        if up {
            out.roundup();
        }
    }
    out
}

fn big_loop(
    fract: u64,
    b: (i32, i32),
    s: (i32, i32),
    m: (i32, i32),
    state: &mut State,
) -> Ordering {
    let sval = Big::pow52(1, s.0, s.1);
    let mut bval = Big::pow52(fract, b.0, b.1);
    let mut mval = Big::pow52(1, m.0 + 1, m.1 + 1);
    let ten_s = Big::pow52(1, s.0 + 1, s.1 + 1);
    let q = bval.quo_rem_times_ten(&sval);
    state.low = bval.cmp(&mval) == Ordering::Less;
    state.high = ten_s.cmp(&bval.add(&mval)) != Ordering::Greater;
    first_digit(state, q, true);
    while !state.low && !state.high {
        let q = bval.quo_rem_times_ten(&sval);
        mval.mul_small(10);
        state.low = bval.cmp(&mval) == Ordering::Less;
        state.high = ten_s.cmp(&bval.add(&mval)) != Ordering::Greater;
        state.digits.push(u8::try_from(q).unwrap_or(0));
    }
    if state.high && state.low {
        let mut twice = bval.clone();
        twice.mul_small(2);
        twice.cmp(&ten_s)
    } else {
        Ordering::Equal
    }
}

fn render(negative: bool, digits: &Digits) -> String {
    let text: String = digits.digits.iter().map(|d| char::from(b'0' + d)).collect();
    let n = text.len();
    let e = digits.dec_exponent;
    let mut out = String::from(if negative { "-" } else { "" });
    if e > 0 && e < 8 {
        let whole = usize::try_from(e).unwrap_or(0);
        if n <= whole {
            out.push_str(&text);
            out.push_str(&"0".repeat(whole - n));
            out.push_str(".0");
        } else {
            out.push_str(&text[..whole]);
            out.push('.');
            out.push_str(&text[whole..]);
        }
    } else if e <= 0 && e > -3 {
        out.push_str("0.");
        out.push_str(&"0".repeat(usize::try_from(-e).unwrap_or(0)));
        out.push_str(&text);
    } else {
        out.push_str(&text[..1]);
        out.push('.');
        out.push_str(if n > 1 { &text[1..] } else { "0" });
        out.push('E');
        out.push_str(&(e - 1).to_string());
    }
    out
}

pub(crate) fn double_text(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    let bits = value.to_bits();
    let negative = bits >> 63 == 1;
    let mut fract = bits & SIGNIF_MASK;
    let mut bin_exp = i32::try_from((bits >> 52) & 0x7ff).unwrap_or(0);
    if bin_exp == 0 && fract == 0 {
        return if negative { "-0.0" } else { "0.0" }.to_string();
    }
    let n_significant;
    if bin_exp == 0 {
        let leading = i32::try_from(fract.leading_zeros()).unwrap_or(0);
        let shift = leading - (63 - EXP_SHIFT);
        fract <<= shift;
        bin_exp = 1 - shift;
        n_significant = 64 - leading;
    } else {
        fract |= FRACT_HOB;
        n_significant = EXP_SHIFT + 1;
    }
    render(negative, &dtoa(bin_exp - 1023, fract, n_significant))
}

pub(crate) fn float_text(value: f32) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    let bits = value.to_bits();
    let negative = bits >> 31 == 1;
    let mut fract = bits & 0x007f_ffff;
    let mut bin_exp = i32::try_from((bits >> 23) & 0xff).unwrap_or(0);
    if bin_exp == 0 && fract == 0 {
        return if negative { "-0.0" } else { "0.0" }.to_string();
    }
    let n_significant;
    if bin_exp == 0 {
        let leading = i32::try_from(fract.leading_zeros()).unwrap_or(0);
        let shift = leading - (31 - 23);
        fract <<= shift;
        bin_exp = 1 - shift;
        n_significant = 32 - leading;
    } else {
        fract |= 0x0080_0000;
        n_significant = 24;
    }
    let wide = u64::from(fract) << (EXP_SHIFT - 23);
    render(negative, &dtoa(bin_exp - 127, wide, n_significant))
}

#[cfg(test)]
mod tests;
