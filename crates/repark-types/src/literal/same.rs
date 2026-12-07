use super::Scalar;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Floats {
    Bits,
    Normalized,
}

fn f64_key(v: f64, floats: Floats) -> u64 {
    match floats {
        Floats::Normalized if v.is_nan() => f64::NAN.to_bits(),
        Floats::Normalized if v.to_bits() << 1 == 0 => 0,
        Floats::Bits | Floats::Normalized => v.to_bits(),
    }
}

fn f64_same(a: f64, b: f64, floats: Floats) -> bool {
    f64_key(a, floats) == f64_key(b, floats)
}

fn f32_same(a: f32, b: f32, floats: Floats) -> bool {
    f64_same(f64::from(a), f64::from(b), floats)
}

fn all_same(a: &[Scalar], b: &[Scalar], floats: Floats) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same(x, y, floats))
}

fn same(a: &Scalar, b: &Scalar, floats: Floats) -> bool {
    if !a.data_type().equals_ignore_field_ids(&b.data_type()) {
        return false;
    }
    match (a, b) {
        (Scalar::Null(_), Scalar::Null(_)) => true,
        (Scalar::Boolean(x), Scalar::Boolean(y)) => x == y,
        (Scalar::Byte(x), Scalar::Byte(y)) => x == y,
        (Scalar::Short(x), Scalar::Short(y)) => x == y,
        (Scalar::Integer(x), Scalar::Integer(y)) | (Scalar::Date(x), Scalar::Date(y)) => x == y,
        (Scalar::Long(x), Scalar::Long(y))
        | (Scalar::Timestamp(x), Scalar::Timestamp(y))
        | (Scalar::TimestampNtz(x), Scalar::TimestampNtz(y)) => x == y,
        (Scalar::Float(x), Scalar::Float(y)) => f32_same(*x, *y, floats),
        (Scalar::Double(x), Scalar::Double(y)) => f64_same(*x, *y, floats),
        (Scalar::Decimal(x), Scalar::Decimal(y)) => x == y,
        (Scalar::String(x, _), Scalar::String(y, _)) => x == y,
        (Scalar::Char(x), Scalar::Char(y)) => x == y,
        (Scalar::Binary(x), Scalar::Binary(y)) => x == y,
        (Scalar::Time(x), Scalar::Time(y)) => x == y,
        (Scalar::CalendarInterval(x), Scalar::CalendarInterval(y)) => x == y,
        (Scalar::YearMonthInterval(x), Scalar::YearMonthInterval(y)) => x == y,
        (Scalar::DayTimeInterval(x), Scalar::DayTimeInterval(y)) => x == y,
        (Scalar::Array(x), Scalar::Array(y)) => all_same(&x.elements, &y.elements, floats),
        (Scalar::Struct(x), Scalar::Struct(y)) => all_same(&x.values, &y.values, floats),
        (Scalar::Map(x), Scalar::Map(y)) => {
            x.entries.len() == y.entries.len()
                && x.entries
                    .iter()
                    .zip(&y.entries)
                    .all(|((kx, vx), (ky, vy))| same(kx, ky, floats) && same(vx, vy, floats))
        }
        (
            Scalar::Null(_)
            | Scalar::Boolean(_)
            | Scalar::Byte(_)
            | Scalar::Short(_)
            | Scalar::Integer(_)
            | Scalar::Long(_)
            | Scalar::Float(_)
            | Scalar::Double(_)
            | Scalar::Decimal(_)
            | Scalar::String(..)
            | Scalar::Char(_)
            | Scalar::Binary(_)
            | Scalar::Date(_)
            | Scalar::Timestamp(_)
            | Scalar::TimestampNtz(_)
            | Scalar::Time(_)
            | Scalar::CalendarInterval(_)
            | Scalar::YearMonthInterval(_)
            | Scalar::DayTimeInterval(_)
            | Scalar::Array(_)
            | Scalar::Map(_)
            | Scalar::Struct(_),
            _,
        ) => false,
    }
}

impl Scalar {
    #[must_use]
    pub fn equals_exact(&self, other: &Scalar) -> bool {
        same(self, other, Floats::Bits)
    }

    #[must_use]
    pub fn equals_null_safe(&self, other: &Scalar) -> bool {
        same(self, other, Floats::Normalized)
    }

    #[must_use]
    pub fn equals_sql(&self, other: &Scalar) -> Option<bool> {
        if self.is_null() || other.is_null() {
            return None;
        }
        Some(self.equals_null_safe(other))
    }
}

impl PartialEq for Scalar {
    fn eq(&self, other: &Self) -> bool {
        self.equals_exact(other)
    }
}
