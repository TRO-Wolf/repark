use repark_analyzer::{
    AggregateRules, Dialect, Identifiers, JoinRules, NameRules, Operators, OutputNames,
    RelationRules, Rules, SortRules, Unsupported, WindowRules,
};
use repark_conf::Snapshot;

use crate::aggregates::SPARK_AGGREGATES;
use crate::generators::SPARK_GENERATORS;
use crate::identifiers::SparkIdentifiers;
use crate::joins::SPARK_JOINS;
use crate::names::SPARK_NAMES;
use crate::operators::SparkOperators;
use crate::output::SparkOutputNames;
use crate::relations::SPARK_RELATIONS;
use crate::sorts::SPARK_SORTS;
use crate::subqueries::SPARK_SUBQUERIES;
use crate::windows::SPARK_WINDOWS;

pub struct Spark;

impl Dialect for Spark {
    fn joins(&self) -> &dyn JoinRules {
        &SPARK_JOINS
    }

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

    fn relations(&self) -> &dyn RelationRules {
        &SPARK_RELATIONS
    }

    fn sorts(&self) -> &dyn SortRules {
        &SPARK_SORTS
    }

    fn aggregates(&self) -> &dyn AggregateRules {
        &SPARK_AGGREGATES
    }

    fn windows(&self) -> &dyn WindowRules {
        &SPARK_WINDOWS
    }

    fn subqueries(&self) -> &dyn repark_analyzer::SubqueryRules {
        &SPARK_SUBQUERIES
    }

    fn generators(&self) -> &dyn repark_analyzer::GeneratorRules {
        &SPARK_GENERATORS
    }

    fn changes(&self) -> &dyn repark_analyzer::ChangeRules {
        &crate::changes::SPARK_CHANGES
    }

    fn precedence(&self) -> &dyn repark_analyzer::Precedence {
        &crate::precedence::SPARK_PRECEDENCE
    }

    fn rules(&self, settings: &Snapshot) -> Result<Rules<'_>, Unsupported> {
        crate::settings::rules(settings)
    }
}
