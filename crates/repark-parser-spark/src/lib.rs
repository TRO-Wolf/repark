#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod keyword;
mod lexer;
mod options;
mod token;
mod value;

pub use keyword::{Keyword, Reservation};
pub use lexer::{Lexed, tokenize};
pub use options::{LexOptions, StringLiterals};
pub use token::{Channel, Token, TokenKind};
pub use value::{identifier_value, string_value};
