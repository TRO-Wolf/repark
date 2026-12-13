#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod keyword;
mod lexer;
mod options;
mod parse;
mod token;
mod value;

pub use keyword::{Keyword, Reservation};
pub use lexer::{Lexed, tokenize};
pub use options::{LexOptions, ParseOptions, StringLiterals, SuppliedRules};
pub use parse::{
    DEPTH_LIMIT, Measured, OUTSIDE_GRAMMAR, parse_data_type, parse_ddl, parse_expression,
    parse_function_identifier, parse_measured, parse_multipart_identifier, parse_query,
    parse_statement, parse_table_identifier, parse_table_schema,
};
pub use token::{Channel, Token, TokenKind};
pub use value::{identifier_value, string_value};
