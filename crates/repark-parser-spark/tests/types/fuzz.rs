use std::panic::catch_unwind;

use repark_parser_spark::ParseOptions;

use super::support::{read_ddl, read_schema, read_type};

const PIECES: [&str; 64] = [
    "int",
    "string",
    "array",
    "map",
    "struct",
    "<",
    ">",
    ",",
    ":",
    "(",
    ")",
    "decimal",
    "char",
    "varchar",
    "interval",
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "to",
    "time",
    "timestamp",
    "without",
    "zone",
    "collate",
    "UTF8_LCASE",
    "unicode_ci",
    "not",
    "null",
    "comment",
    "'x'",
    "\"y\"",
    "`q`",
    "-",
    "--",
    "\r",
    "\n",
    "/*",
    "*/",
    "/*+",
    " ",
    "\u{3000}",
    "1",
    "38",
    "39",
    "2147483648",
    "-1",
    "a",
    "b",
    "ı",
    "ſ",
    "Ⅻ",
    "\\",
    "'",
    "`",
    "geometry",
    "geography",
    "any",
    "4326",
    "variant",
    "void",
    "binary",
];

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound.max(1)).unwrap_or(1)).unwrap_or(0)
    }

    fn text(&mut self) -> String {
        let mut text = String::new();
        for _ in 0..self.below(24) {
            match self.below(10) {
                0 => text.push(
                    char::from_u32(u32::try_from(self.next() % 0x11_0000).unwrap_or(0))
                        .unwrap_or('?'),
                ),
                1 => text.push(char::from(u8::try_from(self.next() % 128).unwrap_or(0))),
                _ => text.push_str(PIECES[self.below(PIECES.len())]),
            }
        }
        text
    }
}

fn one_text(random: &mut Random) -> usize {
    let text = random.text();
    let options = ParseOptions::default();
    let mut read = 0;
    for result in [
        read_type(&text, &options).map(|t| t.sql()),
        read_schema(&text, &options).map(|s| s.to_struct().catalog_string()),
        read_ddl(&text, &options).map(|t| t.simple_string()),
    ] {
        read += usize::from(result.is_ok());
    }
    read
}

#[test]
fn generated_type_texts_never_panic() {
    let cases: usize = std::env::var("REPARK_FUZZ_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(20_000);
    let seed: u64 = std::env::var("REPARK_FUZZ_SEED")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0x5eed_f2d1);
    let outcome = catch_unwind(move || {
        let mut random = Random(seed | 1);
        let mut accepted = 0usize;
        for _ in 0..cases {
            accepted += one_text(&mut random);
        }
        accepted
    });
    let accepted = outcome.expect("no panic on any generated text");
    eprintln!("fuzz: {cases} texts, {accepted} accepted");
    assert!(accepted > 0);
}
