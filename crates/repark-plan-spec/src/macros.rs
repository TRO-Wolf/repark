macro_rules! deep_entry {
    ($name:ident) => {
        impl Clone for $name {
            fn clone(&self) -> Self {
                $crate::deep::Deep::clone_at(self, repark_error::stack::Depth::START)
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                $crate::deep::Deep::eq_at(self, other, repark_error::stack::Depth::START)
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                $crate::deep::Deep::debug_at(self, f, repark_error::stack::Depth::START)
            }
        }
    };
}

macro_rules! deep_struct {
    ($name:ident { $($field:ident),* }) => {
        impl $crate::deep::Deep for $name {
            fn clone_at(&self, depth: repark_error::stack::Depth) -> Self {
                let Some(depth) = depth.next() else {
                    return repark_error::stack::moved(|depth| $crate::deep::Deep::clone_at(self, depth));
                };
                Self { $( $field: $crate::deep::Deep::clone_at(&self.$field, depth) ),* }
            }

            fn eq_at(&self, other: &Self, depth: repark_error::stack::Depth) -> bool {
                let Some(depth) = depth.next() else {
                    return repark_error::stack::moved(|depth| $crate::deep::Deep::eq_at(self, other, depth));
                };
                $( $crate::deep::Deep::eq_at(&self.$field, &other.$field, depth) )&&*
            }

            fn debug_at(
                &self,
                f: &mut std::fmt::Formatter<'_>,
                depth: repark_error::stack::Depth,
            ) -> std::fmt::Result {
                let Some(depth) = depth.next() else {
                    return repark_error::stack::moved_fmt(f, &|f, depth| $crate::deep::Deep::debug_at(self, f, depth));
                };
                f.debug_struct(stringify!($name))
                    $( .field(stringify!($field), &$crate::deep::At(&self.$field, depth)) )*
                    .finish()
            }
        }

        deep_entry!($name);
    };
}

macro_rules! deep_enum {
    (@clone $depth:ident, $variant:ident) => { Self::$variant };
    (@clone $depth:ident, $variant:ident { $($field:ident),* }) => {
        Self::$variant { $( $field: $crate::deep::Deep::clone_at($field, $depth) ),* }
    };
    (@clone $depth:ident, $variant:ident ( $($part:ident),* )) => {
        Self::$variant ( $( $crate::deep::Deep::clone_at($part, $depth) ),* )
    };
    (@eq $depth:ident, $other:ident, $variant:ident) => { matches!($other, Self::$variant) };
    (@eq $depth:ident, $other:ident, $variant:ident { }) => { matches!($other, Self::$variant {}) };
    (@eq $depth:ident, $other:ident, $variant:ident { $($field:ident),* }) => {{
        let left = ($($field,)*);
        if let Self::$variant { $($field),* } = $other {
            $crate::deep::Fields::eq_fields(&left, &($($field,)*), $depth)
        } else {
            false
        }
    }};
    (@eq $depth:ident, $other:ident, $variant:ident ( $($part:ident),* )) => {{
        let left = ($($part,)*);
        if let Self::$variant ( $($part),* ) = $other {
            $crate::deep::Fields::eq_fields(&left, &($($part,)*), $depth)
        } else {
            false
        }
    }};
    (@debug $f:ident, $depth:ident, $variant:ident) => { $f.write_str(stringify!($variant)) };
    (@debug $f:ident, $depth:ident, $variant:ident { $($field:ident),* }) => {
        $f.debug_struct(stringify!($variant))
            $( .field(stringify!($field), &$crate::deep::At($field, $depth)) )*
            .finish()
    };
    (@debug $f:ident, $depth:ident, $variant:ident ( $($part:ident),* )) => {
        $f.debug_tuple(stringify!($variant))
            $( .field(&$crate::deep::At($part, $depth)) )*
            .finish()
    };
    ($name:ident { $( $variant:ident $({ $($field:ident),* })? $(( $($part:ident),* ))? ),* $(,)? }) => {
        impl $crate::deep::Deep for $name {
            fn clone_at(&self, depth: repark_error::stack::Depth) -> Self {
                let Some(depth) = depth.next() else {
                    return repark_error::stack::moved(|depth| $crate::deep::Deep::clone_at(self, depth));
                };
                let _ = &depth;
                match self {
                    $( Self::$variant $({ $($field),* })? $(( $($part),* ))? => {
                        deep_enum!(@clone depth, $variant $({ $($field),* })? $(( $($part),* ))?)
                    } )*
                }
            }

            fn eq_at(&self, other: &Self, depth: repark_error::stack::Depth) -> bool {
                let Some(depth) = depth.next() else {
                    return repark_error::stack::moved(|depth| $crate::deep::Deep::eq_at(self, other, depth));
                };
                let _ = &depth;
                match self {
                    $( Self::$variant $({ $($field),* })? $(( $($part),* ))? => {
                        deep_enum!(@eq depth, other, $variant $({ $($field),* })? $(( $($part),* ))?)
                    } )*
                }
            }

            fn debug_at(
                &self,
                f: &mut std::fmt::Formatter<'_>,
                depth: repark_error::stack::Depth,
            ) -> std::fmt::Result {
                let Some(depth) = depth.next() else {
                    return repark_error::stack::moved_fmt(f, &|f, depth| $crate::deep::Deep::debug_at(self, f, depth));
                };
                let _ = &depth;
                match self {
                    $( Self::$variant $({ $($field),* })? $(( $($part),* ))? => {
                        deep_enum!(@debug f, depth, $variant $({ $($field),* })? $(( $($part),* ))?)
                    } )*
                }
            }
        }

        deep_entry!($name);
    };
}

macro_rules! value_enum {
    (@write $w:ident, $variant:ident) => {
        $w.atom(stringify!($variant))
    };
    (@write $w:ident, $variant:ident, $($field:ident),*) => {{
        $w.open(stringify!($variant));
        $( $w.field(stringify!($field)); $crate::text::Text::write($field, $w); )*
        $w.close();
    }};
    (@unit $atom:ident, $variant:ident) => {
        if $atom == stringify!($variant) {
            return Ok(Self::$variant);
        }
    };
    (@unit $atom:ident, $variant:ident { $($field:ident : $ty:ty),* }) => {};
    (@reader $name:ident, $variant:ident) => { None };
    (@reader $name:ident, $variant:ident { $($field:ident : $ty:ty),* }) => {
        Some(|r: &mut $crate::text::Reader| -> Result<$name, repark_error::Error> {
            $( r.field(stringify!($field))?; let $field = <$ty as $crate::text::Text>::read(r)?; )*
            r.close()?;
            Ok($name::$variant { $($field),* })
        })
    };
    (@walk $pending:ident) => {};
    (@walk $pending:ident, $($field:ident),*) => {{
        let start = $pending.len();
        $( $pending.push($field); )*
        if let Some(fields) = $pending.get_mut(start..) {
            fields.reverse();
        }
    }};
    (
        $(#[$meta:meta])*
        pub enum $name:ident {
            $( $variant:ident $({ $($field:ident : $ty:ty),* $(,)? })? ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        pub enum $name {
            $( $variant $({ $($field: $ty),* })? ),*
        }

        deep_enum!($name { $( $variant $({ $($field),* })? ),* });

        impl $name {
            #[cfg(test)]
            pub(crate) const VARIANTS: &'static [&'static str] = &[$(stringify!($variant)),*];
        }

        impl $crate::text::Text for $name {
            const MAX_DEPTH: usize = $crate::text::MAX_PLAN_DEPTH;

            fn write(&self, w: &mut $crate::text::Writer) {
                if w.is_cut() {
                    return;
                }
                match self {
                    $( Self::$variant $({ $($field),* })? => value_enum!(@write w, $variant $(, $($field),*)?), )*
                }
            }

            fn read(r: &mut $crate::text::Reader) -> Result<Self, repark_error::Error> {
                if matches!(r.peek(), Some($crate::text::Token::Atom(_))) {
                    let atom = r.atom()?;
                    $( value_enum!(@unit atom, $variant $({ $($field : $ty),* })?); )*
                    return Err(r.error(&format!("unknown {} {atom}", stringify!($name))));
                }
                let tag = r.open_any()?;
                let readers: &[(&str, Option<$crate::text::ReadFn<$name>>)] = &[
                    $( (stringify!($variant), value_enum!(@reader $name, $variant $({ $($field : $ty),* })?)), )*
                ];
                match readers.iter().find(|(name, _)| *name == tag) {
                    Some((_, Some(read))) => read(r),
                    Some((_, None)) | None => Err(r.error(&format!("unknown {} ({tag}", stringify!($name)))),
                }
            }
        }

        impl $crate::walk::Walk for $name {
            fn step<'a>(
                &'a self,
                _f: &mut dyn FnMut($crate::walk::Visit<'a>),
                pending: &mut Vec<&'a dyn $crate::walk::Walk>,
            ) {
                let _ = &pending;
                match self {
                    $( Self::$variant $({ $($field),* })? => { value_enum!(@walk pending $(, $($field),*)?); } )*
                }
            }
        }
    };
}

macro_rules! value_struct {
    (
        $(#[$meta:meta])*
        pub struct $name:ident { $( $field:ident : $ty:ty ),* $(,)? }
    ) => {
        $(#[$meta])*
        pub struct $name {
            $( pub $field: $ty ),*
        }

        deep_struct!($name { $($field),* });

        impl $crate::text::Text for $name {
            const MAX_DEPTH: usize = $crate::text::MAX_PLAN_DEPTH;

            fn write(&self, w: &mut $crate::text::Writer) {
                if w.is_cut() {
                    return;
                }
                w.open(stringify!($name));
                $( w.field(stringify!($field)); $crate::text::Text::write(&self.$field, w); )*
                w.close();
            }

            fn read(r: &mut $crate::text::Reader) -> Result<Self, repark_error::Error> {
                r.open(stringify!($name))?;
                $( r.field(stringify!($field))?; let $field = <$ty as $crate::text::Text>::read(r)?; )*
                r.close()?;
                Ok(Self { $($field),* })
            }
        }

        impl $crate::walk::Walk for $name {
            fn step<'a>(
                &'a self,
                _f: &mut dyn FnMut($crate::walk::Visit<'a>),
                pending: &mut Vec<&'a dyn $crate::walk::Walk>,
            ) {
                $crate::walk::push_fields(pending, &[$( &self.$field ),*]);
            }
        }
    };
}

macro_rules! node_struct {
    (
        $(#[$meta:meta])*
        pub struct $name:ident { $( $field:ident : $ty:ty ),* $(,)? }
    ) => {
        $(#[$meta])*
        pub struct $name {
            pub origin: $crate::origin::Origin,
            $( pub $field: $ty ),*
        }

        deep_struct!($name { origin $(, $field)* });

        impl $crate::text::Text for $name {
            const MAX_DEPTH: usize = $crate::text::MAX_PLAN_DEPTH;

            fn write(&self, w: &mut $crate::text::Writer) {
                if w.is_cut() {
                    return;
                }
                $crate::text::write_head(w, stringify!($name), &self.origin, None);
                $( w.field(stringify!($field)); $crate::text::Text::write(&self.$field, w); )*
                w.close();
            }

            fn read(r: &mut $crate::text::Reader) -> Result<Self, repark_error::Error> {
                r.open(stringify!($name))?;
                let origin = <$crate::origin::Origin as $crate::text::Text>::read(r)?;
                $( r.field(stringify!($field))?; let $field = <$ty as $crate::text::Text>::read(r)?; )*
                r.close()?;
                Ok(Self { origin, $($field),* })
            }
        }

        impl $crate::walk::Walk for $name {
            fn step<'a>(
                &'a self,
                f: &mut dyn FnMut($crate::walk::Visit<'a>),
                pending: &mut Vec<&'a dyn $crate::walk::Walk>,
            ) {
                f($crate::walk::Visit::$name(self));
                $crate::walk::push_fields(pending, &[$( &self.$field ),*]);
            }
        }
    };
}

macro_rules! node_kinds {
    (
        $(#[$meta:meta])*
        pub enum $name:ident {
            $( $variant:ident { $($field:ident : $ty:ty),* $(,)? } ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        pub enum $name {
            $( $variant { $($field: $ty),* } ),*
        }

        deep_enum!($name { $( $variant { $($field),* } ),* });

        impl $name {
            #[cfg(test)]
            pub(crate) const VARIANTS: &'static [&'static str] = &[$(stringify!($variant)),*];

            #[must_use]
            pub fn tag(&self) -> &'static str {
                match self {
                    $( Self::$variant { .. } => stringify!($variant), )*
                }
            }

            pub(crate) fn write_node(
                &self,
                w: &mut $crate::text::Writer,
                origin: &$crate::origin::Origin,
                plan_id: Option<i64>,
            ) {
                if w.is_cut() {
                    return;
                }
                match self {
                    $( Self::$variant { $($field),* } => {
                        $crate::text::write_head(w, stringify!($variant), origin, plan_id);
                        $( w.field(stringify!($field)); $crate::text::Text::write($field, w); )*
                        w.close();
                    } )*
                }
            }

            pub(crate) fn read_node(
                r: &mut $crate::text::Reader,
            ) -> Result<($crate::origin::Origin, Option<i64>, Self), repark_error::Error> {
                let readers: &[(&str, $crate::text::ReadFn<$name>)] = &[
                    $( (stringify!($variant), |r: &mut $crate::text::Reader| -> Result<$name, repark_error::Error> {
                        $( r.field(stringify!($field))?; let $field = <$ty as $crate::text::Text>::read(r)?; )*
                        r.close()?;
                        Ok($name::$variant { $($field),* })
                    }), )*
                ];
                let tag = r.open_any()?;
                let origin = <$crate::origin::Origin as $crate::text::Text>::read(r)?;
                let plan_id = $crate::text::read_plan_id(r)?;
                let Some((_, read)) = readers.iter().find(|(name, _)| *name == tag) else {
                    return Err(r.error(&format!("unknown {} ({tag}", stringify!($name))));
                };
                Ok((origin, plan_id, read(r)?))
            }
        }

        impl $crate::walk::Walk for $name {
            fn step<'a>(
                &'a self,
                _f: &mut dyn FnMut($crate::walk::Visit<'a>),
                pending: &mut Vec<&'a dyn $crate::walk::Walk>,
            ) {
                match self {
                    $( Self::$variant { $($field),* } => {
                        $crate::walk::push_fields(pending, &[$( $field as &dyn $crate::walk::Walk ),*]);
                    } )*
                }
            }
        }
    };
}
