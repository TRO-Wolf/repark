use crate::text::{Reader, Text, Writer};
use crate::walk::{Visit, Walk};
use repark_error::Error;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Payload(pub Vec<u8>);

impl Text for Payload {
    fn write(&self, w: &mut Writer) {
        let mut hex = String::with_capacity(self.0.len() * 2);
        for byte in &self.0 {
            hex.push(char::from_digit(u32::from(byte >> 4), 16).unwrap_or('0'));
            hex.push(char::from_digit(u32::from(byte & 15), 16).unwrap_or('0'));
        }
        w.open("bytes");
        w.string(&hex);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("bytes")?;
        let hex = r.string()?;
        r.close()?;
        let digits: Vec<char> = hex.chars().collect();
        if !digits.len().is_multiple_of(2) {
            return Err(r.error("odd hex length"));
        }
        digits
            .chunks(2)
            .map(|pair| {
                let high = pair[0].to_digit(16);
                let low = pair[1].to_digit(16);
                high.zip(low)
                    .and_then(|(high, low)| u8::try_from(high * 16 + low).ok())
                    .ok_or_else(|| r.error("bad hex"))
            })
            .collect::<Result<Vec<u8>, Error>>()
            .map(Self)
    }
}

impl Walk for Payload {
    fn step<'a>(&'a self, _f: &mut dyn FnMut(Visit<'a>), _pending: &mut Vec<&'a dyn Walk>) {}
}

repark_error::deep_leaf!(Payload);
