use repark_error::Error;
use repark_function_api::{Argument, Bound, FunctionId, Mode, Refusal, RuleInput};
use repark_types::DataType;

use super::SetOperation;
use crate::output::{CollationOrigin, Shape};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastForm {
    Cast,
    Try,
}

pub struct Operand<'a> {
    pub data_type: &'a DataType,
    pub nullable: bool,
    pub sql: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Strength {
    Default,
    Implicit,
    Explicit,
}

#[derive(Clone, Copy, Debug)]
pub enum Collating<'a> {
    Call(&'a FunctionId),
    Case,
}

pub struct Branches<'a> {
    pub conditions: &'a [DataType],
    pub condition_sql: &'a [String],
    pub values: &'a [DataType],
    pub sql: &'a str,
}

pub enum Nanos<'a> {
    Read,
    Literal,
    Cast {
        from: DataType,
        to: &'a DataType,
        implicit: bool,
    },
    Call {
        function: &'a FunctionId,
        arguments: Vec<DataType>,
        result: DataType,
    },
    Case {
        arguments: Vec<DataType>,
        result: DataType,
    },
    Kind(&'static str),
}

pub trait TypeRules {
    fn written(&self, written: &DataType) -> Result<DataType, Error>;

    fn cast(
        &self,
        input: &Operand<'_>,
        to: &DataType,
        form: CastForm,
        mode: &Mode,
    ) -> Result<bool, Error>;

    fn case(&self, branches: &Branches<'_>, mode: &Mode) -> Result<DataType, Error>;

    fn element(
        &self,
        container: &Operand<'_>,
        key: &Operand<'_>,
        mode: &Mode,
    ) -> Result<Option<DataType>, Error>;

    fn may_be_null(&self, from: &DataType, to: &DataType, mode: &Mode) -> bool;

    fn chained(
        &self,
        function: &FunctionId,
        arguments: &[Argument],
        mode: &Mode,
    ) -> Vec<Option<DataType>>;

    fn spelled(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<String>;

    fn fails(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<bool>;

    fn try_temporal(
        &self,
        _function: &FunctionId,
        _input: &RuleInput<'_>,
    ) -> Option<Result<Bound, Refusal>> {
        None
    }

    fn collate(&self, input: &Operand<'_>, collation: &str) -> Result<DataType, Error>;

    fn collated(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error>;

    fn collated_origins(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        origins: &[Option<CollationOrigin>],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error> {
        let _ = origins;
        self.collated(site, strengths, types)
    }

    fn inline_column(&self, types: &[DataType], name: &str, mode: &Mode)
    -> Result<DataType, Error>;

    fn set_column(
        &self,
        operation: SetOperation,
        position: usize,
        types: &[DataType],
        mode: &Mode,
    ) -> Result<DataType, Error>;

    fn set_output(
        &self,
        operation: SetOperation,
        names: &[String],
        types: &[DataType],
    ) -> Result<(), Error>;

    fn set_merged(&self, operation: SetOperation, left: &DataType, right: &DataType) -> DataType;

    fn set_resolved(&self, operation: SetOperation, types: &[DataType]) -> bool;

    fn implicit_cast(&self, _to: &DataType) -> Result<(), Error> {
        Ok(())
    }

    fn check_call(
        &self,
        _function: &FunctionId,
        _arguments: &[Argument],
        _mode: &Mode,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn allow_cast(&self, _to: &DataType) -> bool {
        true
    }

    fn allow_call(&self, _function: &FunctionId, _arguments: &[Argument], _mode: &Mode) -> bool {
        true
    }

    fn nanos(&self, _site: &Nanos<'_>) -> Option<&'static str> {
        Some("a value")
    }

    fn nanos_name(&self, _shape: &Shape) -> Option<&'static str> {
        Some("the output name of an expression")
    }
}
