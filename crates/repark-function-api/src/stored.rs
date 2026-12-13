use repark_error::Error;
use repark_error::text::{Reader, Text, Writer};
use repark_types::DataType;

use crate::id::{FunctionId, Origin};
use crate::mode::{Mode, Setting, TimestampKind};
use crate::rule::{Column, Output};
use crate::signature::ResolvedSignature;

fn refused(r: &Reader, what: &str, cause: Error) -> Error {
    r.error(&format!("invalid {what}: {}", cause.message()))
        .with_cause(cause)
}

impl Text for Origin {
    fn write(&self, w: &mut Writer) {
        match self {
            Origin::Builtin => w.atom("builtin"),
            Origin::Session(generation) => {
                w.open("session");
                generation.write(w);
                w.close();
            }
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        if r.peek_tag().is_none() {
            let atom = r.atom()?;
            return match atom.as_str() {
                "builtin" => Ok(Origin::Builtin),
                other => Err(r.error(&format!("expected an origin, found {other}"))),
            };
        }
        r.open("session")?;
        let generation = u64::read(r)?;
        r.close()?;
        Ok(Origin::Session(generation))
    }
}

impl Text for FunctionId {
    fn write(&self, w: &mut Writer) {
        w.open("function");
        self.origin().write(w);
        w.string(self.name());
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("function")?;
        let origin = Origin::read(r)?;
        let name = r.string()?;
        r.close()?;
        FunctionId::new(origin, &name).map_err(|e| refused(r, "function id", e))
    }
}

fn timestamp_word(kind: TimestampKind) -> &'static str {
    match kind {
        TimestampKind::Ltz => "ltz",
        TimestampKind::Ntz => "ntz",
    }
}

impl Text for Setting {
    fn write(&self, w: &mut Writer) {
        match self {
            Setting::Ansi(on) => {
                w.open("ansi");
                on.write(w);
            }
            Setting::TimeZone(zone) => {
                w.open("time_zone");
                zone.write(w);
            }
            Setting::TimestampType(kind) => {
                w.open("timestamp_type");
                w.atom(timestamp_word(*kind));
            }
            Setting::DecimalPrecisionLoss(on) => {
                w.open("decimal_precision_loss");
                on.write(w);
            }
            Setting::LegacySizeOfNull(on) => {
                w.open("legacy_size_of_null");
                on.write(w);
            }
            Setting::LegacyStatisticalAggregate(on) => {
                w.open("legacy_statistical_aggregate");
                on.write(w);
            }
        }
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let tag = r.open_any()?;
        let setting = match tag.as_str() {
            "ansi" => Setting::Ansi(bool::read(r)?),
            "time_zone" => Setting::TimeZone(String::read(r)?),
            "timestamp_type" => match r.atom()?.as_str() {
                "ltz" => Setting::TimestampType(TimestampKind::Ltz),
                "ntz" => Setting::TimestampType(TimestampKind::Ntz),
                other => return Err(r.error(&format!("expected ltz or ntz, found {other}"))),
            },
            "decimal_precision_loss" => Setting::DecimalPrecisionLoss(bool::read(r)?),
            "legacy_size_of_null" => Setting::LegacySizeOfNull(bool::read(r)?),
            "legacy_statistical_aggregate" => Setting::LegacyStatisticalAggregate(bool::read(r)?),
            other => return Err(r.error(&format!("unknown setting {other}"))),
        };
        r.close()?;
        Ok(setting)
    }
}

impl Text for Mode {
    fn write(&self, w: &mut Writer) {
        w.open("mode");
        w.open_list();
        for setting in self.settings() {
            setting.write(w);
        }
        w.close();
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("mode")?;
        let settings = Vec::<Setting>::read(r)?;
        r.close()?;
        Mode::new(settings).map_err(|e| refused(r, "mode", e))
    }
}

impl Text for Column {
    fn write(&self, w: &mut Writer) {
        w.open("column");
        w.string(&self.name);
        self.data_type.write(w);
        self.nullable.write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("column")?;
        let name = r.string()?;
        let data_type = DataType::read(r)?;
        let nullable = bool::read(r)?;
        r.close()?;
        Ok(Column {
            name,
            data_type,
            nullable,
        })
    }
}

impl Text for Output {
    fn write(&self, w: &mut Writer) {
        match self {
            Output::Value {
                data_type,
                nullable,
            } => {
                w.open("value");
                data_type.write(w);
                nullable.write(w);
            }
            Output::Columns(columns) => {
                w.open("columns");
                columns.write(w);
            }
        }
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let tag = r.open_any()?;
        let output = match tag.as_str() {
            "value" => Output::Value {
                data_type: DataType::read(r)?,
                nullable: bool::read(r)?,
            },
            "columns" => Output::Columns(Vec::<Column>::read(r)?),
            other => return Err(r.error(&format!("expected value or columns, found {other}"))),
        };
        r.close()?;
        Ok(output)
    }
}

impl Text for ResolvedSignature {
    fn write(&self, w: &mut Writer) {
        w.open("signature");
        w.field("id");
        self.id().write(w);
        w.field("arguments");
        w.open_list();
        for argument in self.arguments() {
            argument.write(w);
        }
        w.close();
        w.field("output");
        self.output().write(w);
        w.field("mode");
        self.mode().write(w);
        w.field("can_fail");
        self.can_fail().write(w);
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("signature")?;
        r.field("id")?;
        let id = FunctionId::read(r)?;
        r.field("arguments")?;
        let arguments = Vec::<DataType>::read(r)?;
        r.field("output")?;
        let output = Output::read(r)?;
        r.field("mode")?;
        let mode = Mode::read(r)?;
        r.field("can_fail")?;
        let can_fail = bool::read(r)?;
        r.close()?;
        ResolvedSignature::new(id, arguments, output, mode, can_fail)
            .map_err(|e| refused(r, "resolved signature", e))
    }
}

repark_error::deep_leaf!(FunctionId, Mode, ResolvedSignature);

#[cfg(test)]
mod tests;
