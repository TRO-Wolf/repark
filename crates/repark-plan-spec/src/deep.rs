use std::fmt;

use repark_error::stack::Depth;
use repark_types::{DataType, Metadata, Scalar};

use crate::origin::Origin;
use crate::payload::Payload;
use crate::written::ExtensionType;

pub(crate) trait Deep: Sized {
    fn clone_at(&self, depth: Depth) -> Self;
    fn eq_at(&self, other: &Self, depth: Depth) -> bool;
    fn debug_at(&self, f: &mut fmt::Formatter<'_>, depth: Depth) -> fmt::Result;
}

pub(crate) struct At<'a, T>(pub(crate) &'a T, pub(crate) Depth);

impl<T: Deep> fmt::Debug for At<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.debug_at(f, self.1)
    }
}

macro_rules! leaf_deep {
    ($($t:ty),*) => {
        $(impl Deep for $t {
            fn clone_at(&self, _depth: Depth) -> Self {
                self.clone()
            }

            fn eq_at(&self, other: &Self, _depth: Depth) -> bool {
                self == other
            }

            fn debug_at(&self, f: &mut fmt::Formatter<'_>, _depth: Depth) -> fmt::Result {
                fmt::Debug::fmt(self, f)
            }
        })*
    };
}

leaf_deep!(
    bool,
    i32,
    i64,
    u32,
    u64,
    f64,
    char,
    String,
    Scalar,
    DataType,
    Metadata,
    Origin,
    Payload,
    ExtensionType
);

impl<T: Deep> Deep for Box<T> {
    fn clone_at(&self, depth: Depth) -> Self {
        Box::new(self.as_ref().clone_at(depth))
    }

    fn eq_at(&self, other: &Self, depth: Depth) -> bool {
        self.as_ref().eq_at(other, depth)
    }

    fn debug_at(&self, f: &mut fmt::Formatter<'_>, depth: Depth) -> fmt::Result {
        self.as_ref().debug_at(f, depth)
    }
}

impl<T: Deep> Deep for Option<T> {
    fn clone_at(&self, depth: Depth) -> Self {
        self.as_ref().map(|value| value.clone_at(depth))
    }

    fn eq_at(&self, other: &Self, depth: Depth) -> bool {
        match (self, other) {
            (Some(left), Some(right)) => left.eq_at(right, depth),
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        }
    }

    fn debug_at(&self, f: &mut fmt::Formatter<'_>, depth: Depth) -> fmt::Result {
        match self {
            Some(value) => f.debug_tuple("Some").field(&At(value, depth)).finish(),
            None => f.write_str("None"),
        }
    }
}

impl<T: Deep> Deep for Vec<T> {
    fn clone_at(&self, depth: Depth) -> Self {
        let mut copy = Vec::with_capacity(self.len());
        for value in self {
            copy.push(value.clone_at(depth));
        }
        copy
    }

    fn eq_at(&self, other: &Self, depth: Depth) -> bool {
        if self.len() != other.len() {
            return false;
        }
        for (left, right) in self.iter().zip(other) {
            if !left.eq_at(right, depth) {
                return false;
            }
        }
        true
    }

    fn debug_at(&self, f: &mut fmt::Formatter<'_>, depth: Depth) -> fmt::Result {
        f.debug_list()
            .entries(self.iter().map(|value| At(value, depth)))
            .finish()
    }
}

pub(crate) trait Fields {
    fn eq_fields(&self, other: &Self, depth: Depth) -> bool;
}

macro_rules! fields_tuple {
    ($($t:ident $i:tt),*) => {
        impl<'a, $($t: Deep),*> Fields for ($(&'a $t,)*) {
            fn eq_fields(&self, other: &Self, depth: Depth) -> bool {
                $( self.$i.eq_at(other.$i, depth) )&&*
            }
        }
    };
}

fields_tuple!(A 0);
fields_tuple!(A 0, B 1);
fields_tuple!(A 0, B 1, C 2);
fields_tuple!(A 0, B 1, C 2, D 3);
fields_tuple!(A 0, B 1, C 2, D 3, E 4);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15, Q 16);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15, Q 16, R 17);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15, Q 16, R 17, S 18);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15, Q 16, R 17, S 18, T 19);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15, Q 16, R 17, S 18, T 19, U 20);
fields_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15, Q 16, R 17, S 18, T 19, U 20, V 21);
