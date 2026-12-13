use crate::Span;
use crate::text::{Text, print_value, read_value};

const ACCEPTED: usize = 100_000;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        let bound = u64::try_from(bound).unwrap_or(u64::MAX);
        usize::try_from(self.next() % bound).unwrap_or_default()
    }

    fn wide(&mut self) -> u64 {
        let shift = self.next() % 64;
        self.next() >> shift
    }

    fn low(&mut self) -> u32 {
        u32::try_from(self.wide() & u64::from(u32::MAX)).unwrap_or_default()
    }

    fn signed(&mut self) -> i64 {
        let value = i64::from_le_bytes(self.wide().to_le_bytes());
        if self.below(2) == 0 {
            value.wrapping_neg()
        } else {
            value
        }
    }

    fn pick<'a>(&mut self, words: &[&'a str]) -> &'a str {
        words
            .get(self.below(words.len()))
            .copied()
            .unwrap_or_default()
    }
}

const NOISE: [&str; 24] = [
    "+", "-", "0", "00", "1", "9", "e", "E", "e400", ".", "_", "inf", "nan:", "NaN", "a", "F", "x",
    "@", "/", ":", "\\u{41}", "\\u{0}", "\\u{7F}", "\\x",
];

fn mutate(rng: &mut Rng, text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let at = rng.below(chars.len() + 1);
    let (head, tail) = chars.split_at(at);
    let skip = usize::from(rng.below(2) == 0 && !tail.is_empty());
    let mut out: String = head.iter().collect();
    out.push_str(rng.pick(&NOISE));
    out.extend(tail.iter().skip(skip));
    out
}

fn reprints<T: Text>(rng: &mut Rng, make: impl Fn(&mut Rng) -> T) -> (usize, usize) {
    let mut accepted = 0;
    let mut refused = 0;
    while accepted < ACCEPTED {
        let written = print_value(&make(rng)).expect("a stored text");
        let written = written.trim_end();
        let text = if rng.below(2) == 0 {
            written.to_string()
        } else {
            mutate(rng, written)
        };
        match read_value::<T>(&text) {
            Ok(value) => {
                assert_eq!(
                    print_value(&value).expect("a stored text").trim_end(),
                    text,
                    "read {text:?}"
                );
                accepted += 1;
            }
            Err(_) => refused += 1,
        }
    }
    (accepted, refused)
}

fn string(rng: &mut Rng) -> String {
    const PARTS: [&str; 12] = [
        "a", " ", "\"", "\\", "\n", "\t", "\r", "\u{1}", "\u{7f}", "\u{85}", "é", "🦀",
    ];
    (0..rng.below(8)).map(|_| rng.pick(&PARTS)).collect()
}

#[test]
fn every_accepted_primitive_text_prints_back_byte_for_byte() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut runs = Vec::new();
    runs.push(("bool", reprints(&mut rng, |rng| rng.below(2) == 0)));
    runs.push((
        "i32",
        reprints(&mut rng, |rng| {
            let value = i32::from_le_bytes(rng.low().to_le_bytes());
            if rng.below(2) == 0 {
                value.wrapping_neg()
            } else {
                value
            }
        }),
    ));
    runs.push(("i64", reprints(&mut rng, Rng::signed)));
    runs.push(("u32", reprints(&mut rng, Rng::low)));
    runs.push(("u64", reprints(&mut rng, Rng::wide)));
    runs.push(("f64", reprints(&mut rng, |rng| f64::from_bits(rng.next()))));
    runs.push(("String", reprints(&mut rng, string)));
    runs.push((
        "char",
        reprints(&mut rng, |rng| string(rng).chars().next().unwrap_or('q')),
    ));
    runs.push((
        "Span",
        reprints(&mut rng, |rng| Span {
            start: rng.below(1 << 20),
            stop: usize::try_from(rng.wide()).unwrap_or_default(),
            line: rng.below(9),
            column: rng.below(300),
        }),
    ));
    for (form, (accepted, refused)) in &runs {
        println!("{form}: accepted={accepted} refused={refused}");
        assert!(*refused > 0, "{form} refused nothing");
    }
}

#[test]
fn spellings_the_writer_never_writes_are_refused() {
    for bad in ["+5", "05", "-0", "00", "-05", "1_000", " +0"] {
        assert!(read_value::<i64>(bad).is_err(), "i64 {bad}");
        assert!(read_value::<i32>(bad).is_err(), "i32 {bad}");
        assert!(read_value::<u64>(bad).is_err(), "u64 {bad}");
        assert!(read_value::<u32>(bad).is_err(), "u32 {bad}");
    }
    for bad in [
        "1e400",
        "-1e400",
        "infinity",
        "+inf",
        "NaN",
        "nan",
        "1.50",
        "1E5",
        ".5",
        "5.",
        "+1.0",
        "nan:00000001",
        "nan:0000000000000001",
        "nan:7FF8000000000000",
        "nan:+7ff800000000000",
        "nan:07ff8000000000000",
    ] {
        assert!(read_value::<f64>(bad).is_err(), "f64 {bad}");
    }
    for good in ["inf", "-inf", "-0.0", "1e300", "nan:7ff8000000000000"] {
        let value = read_value::<f64>(good).expect(good);
        assert_eq!(print_value(&value).expect("a stored text").trim_end(), good);
    }
    for bad in [
        "\"\\u{000000000000000041}\"",
        "\"\\u{41}\"",
        "\"\\u{01}\"",
        "\"\\u{7F}\"",
        "\"\\u{a}\"",
        "\"\\u{+1}\"",
        "\"raw\ttab\"",
        "\"raw\nline\"",
        "\"raw\u{1}control\"",
    ] {
        assert!(read_value::<String>(bad).is_err(), "string {bad}");
    }
    assert_eq!(
        read_value::<String>("\"\\u{0}\\u{7f}\\u{85}\"").expect("written escapes"),
        "\u{0}\u{7f}\u{85}"
    );
    for bad in ["@+3-9/2:1", "@03-9/2:1", "@3-9/02:1", "@3-+9/2:1"] {
        assert!(read_value::<Span>(bad).is_err(), "span {bad}");
    }
}
