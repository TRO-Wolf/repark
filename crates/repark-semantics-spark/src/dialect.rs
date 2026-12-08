use repark_analyzer::{Dialect, Identifiers, NameRules, Operators, OutputNames};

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
}
