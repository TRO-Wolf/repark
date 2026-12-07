use std::fmt;

use super::Depth;

pub trait Deep: Sized {
    #[must_use]
    fn clone_at(&self, depth: Depth) -> Self;
    fn eq_at(&self, other: &Self, depth: Depth) -> bool;
    fn debug_at(&self, f: &mut fmt::Formatter<'_>, depth: Depth) -> fmt::Result;
}

pub struct At<'a, T>(pub &'a T, pub Depth);

impl<T: Deep> fmt::Debug for At<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.debug_at(f, self.1)
    }
}

#[macro_export]
macro_rules! deep_leaf {
    ($($t:ty),* $(,)?) => {
        $(impl $crate::stack::Deep for $t {
            fn clone_at(&self, _depth: $crate::stack::Depth) -> Self {
                ::core::clone::Clone::clone(self)
            }

            fn eq_at(&self, other: &Self, _depth: $crate::stack::Depth) -> bool {
                self == other
            }

            fn debug_at(
                &self,
                f: &mut ::core::fmt::Formatter<'_>,
                _depth: $crate::stack::Depth,
            ) -> ::core::fmt::Result {
                ::core::fmt::Debug::fmt(self, f)
            }
        })*
    };
}

crate::deep_leaf!(bool, i32, i64, u32, u64, f64, char, String);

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

pub trait Fields {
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

#[macro_export]
macro_rules! deep_entry {
    ($name:ident) => {
        impl ::core::clone::Clone for $name {
            fn clone(&self) -> Self {
                $crate::stack::Deep::clone_at(self, $crate::stack::Depth::START)
            }
        }

        impl ::core::cmp::PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                $crate::stack::Deep::eq_at(self, other, $crate::stack::Depth::START)
            }
        }

        impl ::core::fmt::Debug for $name {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                $crate::stack::Deep::debug_at(self, f, $crate::stack::Depth::START)
            }
        }
    };
}

#[macro_export]
macro_rules! deep_struct {
    ($name:ident { $($field:ident),* }) => {
        impl $crate::stack::Deep for $name {
            fn clone_at(&self, depth: $crate::stack::Depth) -> Self {
                let Some(depth) = depth.next() else {
                    return $crate::stack::moved(|depth| $crate::stack::Deep::clone_at(self, depth));
                };
                Self { $( $field: $crate::stack::Deep::clone_at(&self.$field, depth) ),* }
            }

            fn eq_at(&self, other: &Self, depth: $crate::stack::Depth) -> bool {
                let Some(depth) = depth.next() else {
                    return $crate::stack::moved(|depth| $crate::stack::Deep::eq_at(self, other, depth));
                };
                $( $crate::stack::Deep::eq_at(&self.$field, &other.$field, depth) )&&*
            }

            fn debug_at(
                &self,
                f: &mut ::core::fmt::Formatter<'_>,
                depth: $crate::stack::Depth,
            ) -> ::core::fmt::Result {
                let Some(depth) = depth.next() else {
                    return $crate::stack::moved_fmt(f, &|f, depth| $crate::stack::Deep::debug_at(self, f, depth));
                };
                f.debug_struct(stringify!($name))
                    $( .field(stringify!($field), &$crate::stack::At(&self.$field, depth)) )*
                    .finish()
            }
        }

        $crate::deep_entry!($name);
    };
}

#[macro_export]
macro_rules! deep_enum {
    (@clone $depth:ident, $variant:ident) => { Self::$variant };
    (@clone $depth:ident, $variant:ident { $($field:ident),* }) => {
        Self::$variant { $( $field: $crate::stack::Deep::clone_at($field, $depth) ),* }
    };
    (@clone $depth:ident, $variant:ident ( $($part:ident),* )) => {
        Self::$variant ( $( $crate::stack::Deep::clone_at($part, $depth) ),* )
    };
    (@eq $depth:ident, $other:ident, $variant:ident) => { ::core::matches!($other, Self::$variant) };
    (@eq $depth:ident, $other:ident, $variant:ident { }) => { ::core::matches!($other, Self::$variant {}) };
    (@eq $depth:ident, $other:ident, $variant:ident { $($field:ident),* }) => {{
        let left = ($($field,)*);
        if let Self::$variant { $($field),* } = $other {
            $crate::stack::Fields::eq_fields(&left, &($($field,)*), $depth)
        } else {
            false
        }
    }};
    (@eq $depth:ident, $other:ident, $variant:ident ( $($part:ident),* )) => {{
        let left = ($($part,)*);
        if let Self::$variant ( $($part),* ) = $other {
            $crate::stack::Fields::eq_fields(&left, &($($part,)*), $depth)
        } else {
            false
        }
    }};
    (@debug $f:ident, $depth:ident, $variant:ident) => { $f.write_str(stringify!($variant)) };
    (@debug $f:ident, $depth:ident, $variant:ident { $($field:ident),* }) => {
        $f.debug_struct(stringify!($variant))
            $( .field(stringify!($field), &$crate::stack::At($field, $depth)) )*
            .finish()
    };
    (@debug $f:ident, $depth:ident, $variant:ident ( $($part:ident),* )) => {
        $f.debug_tuple(stringify!($variant))
            $( .field(&$crate::stack::At($part, $depth)) )*
            .finish()
    };
    ($name:ident { $( $variant:ident $({ $($field:ident),* })? $(( $($part:ident),* ))? ),* $(,)? }) => {
        impl $crate::stack::Deep for $name {
            fn clone_at(&self, depth: $crate::stack::Depth) -> Self {
                let Some(depth) = depth.next() else {
                    return $crate::stack::moved(|depth| $crate::stack::Deep::clone_at(self, depth));
                };
                let _ = &depth;
                match self {
                    $( Self::$variant $({ $($field),* })? $(( $($part),* ))? => {
                        $crate::deep_enum!(@clone depth, $variant $({ $($field),* })? $(( $($part),* ))?)
                    } )*
                }
            }

            fn eq_at(&self, other: &Self, depth: $crate::stack::Depth) -> bool {
                let Some(depth) = depth.next() else {
                    return $crate::stack::moved(|depth| $crate::stack::Deep::eq_at(self, other, depth));
                };
                let _ = &depth;
                match self {
                    $( Self::$variant $({ $($field),* })? $(( $($part),* ))? => {
                        $crate::deep_enum!(@eq depth, other, $variant $({ $($field),* })? $(( $($part),* ))?)
                    } )*
                }
            }

            fn debug_at(
                &self,
                f: &mut ::core::fmt::Formatter<'_>,
                depth: $crate::stack::Depth,
            ) -> ::core::fmt::Result {
                let Some(depth) = depth.next() else {
                    return $crate::stack::moved_fmt(f, &|f, depth| $crate::stack::Deep::debug_at(self, f, depth));
                };
                let _ = &depth;
                match self {
                    $( Self::$variant $({ $($field),* })? $(( $($part),* ))? => {
                        $crate::deep_enum!(@debug f, depth, $variant $({ $($field),* })? $(( $($part),* ))?)
                    } )*
                }
            }
        }

        $crate::deep_entry!($name);
    };
}
