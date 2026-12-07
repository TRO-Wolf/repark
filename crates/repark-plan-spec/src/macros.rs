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
    (@walk $f:ident) => {};
    (@walk $f:ident, $($field:ident),*) => {
        $( $crate::walk::Walk::walk($field, $f); )*
    };
    (
        $(#[$meta:meta])*
        pub enum $name:ident {
            $( $variant:ident $({ $($field:ident : $ty:ty),* $(,)? })? ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq)]
        pub enum $name {
            $( $variant $({ $($field: $ty),* })? ),*
        }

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
            fn walk<'a>(&'a self, f: &mut dyn FnMut($crate::walk::Visit<'a>)) {
                let _ = &f;
                match self {
                    $( Self::$variant $({ $($field),* })? => { value_enum!(@walk f $(, $($field),*)?); } )*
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
        #[derive(Debug, Clone, PartialEq)]
        pub struct $name {
            $( pub $field: $ty ),*
        }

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
            fn walk<'a>(&'a self, f: &mut dyn FnMut($crate::walk::Visit<'a>)) {
                $( $crate::walk::Walk::walk(&self.$field, f); )*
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
        #[derive(Debug, Clone, PartialEq)]
        pub struct $name {
            pub origin: $crate::origin::Origin,
            $( pub $field: $ty ),*
        }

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
            fn walk<'a>(&'a self, f: &mut dyn FnMut($crate::walk::Visit<'a>)) {
                f($crate::walk::Visit::$name(self));
                $( $crate::walk::Walk::walk(&self.$field, f); )*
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
        #[derive(Debug, Clone, PartialEq)]
        pub enum $name {
            $( $variant { $($field: $ty),* } ),*
        }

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
            fn walk<'a>(&'a self, f: &mut dyn FnMut($crate::walk::Visit<'a>)) {
                let _ = &f;
                match self {
                    $( Self::$variant { $($field),* } => { $( $crate::walk::Walk::walk($field, f); )* } )*
                }
            }
        }
    };
}
