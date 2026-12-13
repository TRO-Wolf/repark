use repark_analyzer::{Branches, CastForm, Collating, Operand, SetOperation, Strength, TypeRules};
use repark_error::{Condition, Error};
use repark_function_api::{
    Argument, Coercion, CommonKind, Converted, Expect, FunctionId, Mode, Site,
};
use repark_types::DataType;

pub struct ToyCoercion;
pub struct ToyTypes;

fn refused(what: &str) -> Error {
    Error::new(
        Condition::ReparkNotSupportedYet,
        [("construct", what.to_string()), ("unit", "A2".to_string())],
    )
    .unwrap_or_else(Error::from)
}

impl Coercion for ToyCoercion {
    fn implicit(
        &self,
        _from: &DataType,
        _to: &Expect,
        _site: Site,
        _mode: &Mode,
    ) -> Option<Converted> {
        None
    }

    fn common(&self, types: &[DataType], _kind: CommonKind, _mode: &Mode) -> Option<DataType> {
        let (first, rest) = types.split_first()?;
        rest.iter()
            .all(|other| other == first)
            .then(|| first.clone())
    }

    fn may_be_null(&self, _from: &DataType, _to: &DataType, _mode: &Mode) -> bool {
        true
    }
}

impl TypeRules for ToyTypes {
    fn written(&self, written: &DataType) -> Result<DataType, Error> {
        Ok(written.clone())
    }

    fn cast(
        &self,
        input: &Operand<'_>,
        to: &DataType,
        _form: CastForm,
        _mode: &Mode,
    ) -> Result<bool, Error> {
        if input.data_type == to {
            Ok(input.nullable)
        } else {
            Err(refused("a toy cast"))
        }
    }

    fn case(&self, branches: &Branches<'_>, mode: &Mode) -> Result<DataType, Error> {
        ToyCoercion
            .common(branches.values, CommonKind::Wider, mode)
            .ok_or_else(|| refused("a toy CASE"))
    }

    fn element(
        &self,
        _container: &Operand<'_>,
        _key: &Operand<'_>,
        _mode: &Mode,
    ) -> Result<Option<DataType>, Error> {
        Ok(None)
    }

    fn may_be_null(&self, _from: &DataType, _to: &DataType, _mode: &Mode) -> bool {
        true
    }

    fn chained(
        &self,
        _function: &FunctionId,
        arguments: &[Argument],
        _mode: &Mode,
    ) -> Vec<Option<DataType>> {
        vec![None; arguments.len()]
    }

    fn spelled(&self, _function: &FunctionId, _types: &[DataType], _mode: &Mode) -> Option<String> {
        None
    }

    fn fails(&self, _function: &FunctionId, _types: &[DataType], _mode: &Mode) -> Option<bool> {
        None
    }

    fn collate(&self, _input: &Operand<'_>, _collation: &str) -> Result<DataType, Error> {
        Err(refused("COLLATE"))
    }

    fn collated(
        &self,
        _site: Collating<'_>,
        _strengths: &[Strength],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error> {
        Ok(vec![None; types.len()])
    }

    fn inline_column(
        &self,
        types: &[DataType],
        _name: &str,
        _mode: &Mode,
    ) -> Result<DataType, Error> {
        let (first, rest) = types
            .split_first()
            .ok_or_else(|| refused("an inline table with no row"))?;
        if rest.iter().all(|other| other == first) {
            return Ok(first.clone());
        }
        Err(refused("an inline table whose rows differ in type"))
    }

    fn set_column(
        &self,
        _operation: SetOperation,
        _position: usize,
        types: &[DataType],
        mode: &Mode,
    ) -> Result<DataType, Error> {
        self.inline_column(types, "", mode)
    }

    fn set_output(
        &self,
        _operation: SetOperation,
        _names: &[String],
        _types: &[DataType],
    ) -> Result<(), Error> {
        Ok(())
    }

    fn set_merged(&self, _operation: SetOperation, left: &DataType, _right: &DataType) -> DataType {
        left.clone()
    }

    fn set_resolved(&self, _operation: SetOperation, types: &[DataType]) -> bool {
        types.windows(2).all(|pair| pair[0] == pair[1])
    }
}
