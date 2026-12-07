use repark_analyzer::{Dialect, Identifiers, NameRules, Operators, OutputNames, TypeRules};
use repark_function_api::Coercion;

use crate::coercion::SparkCoercion;
use crate::types::SparkTypes;

use crate::identifiers::SparkIdentifiers;
use crate::names::SPARK_NAMES;
use crate::operators::SparkOperators;
use crate::output::SparkOutputNames;

pub struct Spark;

impl Dialect for Spark {
    fn names(&self) -> &dyn NameRules {
        &SPARK_NAMES
    }

    fn identifiers(&self) -> &dyn Identifiers {
        &SparkIdentifiers
    }

    fn output(&self) -> &dyn OutputNames {
        &SparkOutputNames
    }

    fn operators(&self) -> &dyn Operators {
        &SparkOperators
    }

    fn coercion(&self) -> &dyn Coercion {
        &SparkCoercion
    }

    fn types(&self) -> &dyn TypeRules {
        &SparkTypes
    }
}
