use repark_analyzer::{
    Branches, CastForm, Collating, Dialect, Operand, Operators, OutputNames, Shape, Strength,
    TypeRules,
};
use repark_conf::Settings;
use repark_function_api::{
    Argument, Coercion, CommonKind, Expect, FunctionId, Mode, Setting, Site,
};
use repark_parser_spark::DEPTH_LIMIT;
use repark_semantics_spark::{
    Context, Merge, Spark, SparkCoercion, SparkOperators, SparkOutputNames, SparkTypes, Width,
    can_cast, can_fail, class_of, force_nullable, implicit_type, tightest, up_cast, wider,
    wider_common,
};
use repark_types::{DataType, Field, MAX_NESTING, Scalar};

const SMALL_STACK: usize = 2 << 20;

fn nested(depth: usize, leaf: DataType, nullable: bool) -> DataType {
    let mut built = leaf;
    for level in 0..depth {
        built = match level % 3 {
            0 => DataType::array(built, nullable),
            1 => DataType::Struct(vec![Field::new("a", built, nullable)]),
            _ => DataType::map(DataType::Integer, built, nullable),
        };
    }
    built
}

fn on_small_stack(work: impl FnOnce() -> usize + Send + 'static) -> usize {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .unwrap()
        .join()
        .unwrap()
}

fn mode(ansi: bool) -> Mode {
    Mode::new(vec![Setting::Ansi(ansi)]).unwrap()
}

struct Pair {
    narrow: DataType,
    wide: DataType,
}

fn pair(depth: usize) -> Pair {
    Pair {
        narrow: nested(depth, DataType::Integer, false),
        wide: nested(depth, DataType::Long, true),
    }
}

type Entry = fn(&Pair) -> usize;

fn casts(found: &Pair) -> usize {
    [Context::Ansi, Context::Legacy, Context::Try]
        .into_iter()
        .map(|context| usize::from(can_cast(&found.narrow, &found.wide, context)))
        .sum::<usize>()
        + usize::from(class_of(&found.narrow) == class_of(&found.wide))
}

fn failures(found: &Pair) -> usize {
    usize::from(can_fail(&found.narrow, &found.wide, false, true))
        + usize::from(can_fail(&found.narrow, &found.wide, false, false))
}

fn nullability(found: &Pair) -> usize {
    usize::from(force_nullable(&found.narrow, &found.wide))
}

fn upcasts(found: &Pair) -> usize {
    usize::from(up_cast(&found.narrow, &found.wide))
}

fn common_types(found: &Pair) -> usize {
    let mut answered = 0;
    for ansi in [true, false] {
        let merge = Merge::new(ansi, false);
        answered += usize::from(tightest(&found.narrow, &found.wide, merge).is_some());
        for width in [Width::Tightest, Width::Wider, Width::WiderWithoutStrings] {
            answered += usize::from(wider(&found.narrow, &found.wide, width, merge).is_some());
        }
        let both = [found.narrow.clone(), found.wide.clone()];
        answered += usize::from(wider_common(&both, Width::Wider, merge).is_some());
    }
    answered
}

fn implicit_types(found: &Pair) -> usize {
    [true, false]
        .into_iter()
        .map(|ansi| {
            usize::from(
                implicit_type(&found.narrow, &Expect::Exact(found.wide.clone()), ansi).is_some(),
            )
        })
        .sum()
}

fn coercion(found: &Pair) -> usize {
    let coercion = SparkCoercion::default();
    let mut answered = 0;
    for ansi in [true, false] {
        let mode = mode(ansi);
        let expect = Expect::Exact(found.wide.clone());
        answered += usize::from(
            coercion
                .implicit(&found.narrow, &expect, Site::Implicit, &mode)
                .is_some(),
        );
        let both = [found.narrow.clone(), found.wide.clone()];
        answered += usize::from(coercion.common(&both, CommonKind::Wider, &mode).is_some());
        answered += usize::from(coercion.may_be_null(&found.narrow, &found.wide, &mode));
    }
    answered
}

fn type_rules(found: &Pair) -> usize {
    let types = SparkTypes::default();
    let mut answered = 0;
    for ansi in [true, false] {
        let mode = mode(ansi);
        let operand = Operand {
            data_type: &found.narrow,
            nullable: true,
            sql: "c",
        };
        answered += usize::from(types.written(&found.narrow).is_ok());
        answered += usize::from(
            types
                .cast(&operand, &found.wide, CastForm::Cast, &mode)
                .is_ok(),
        );
        let values = [found.narrow.clone(), found.wide.clone()];
        let branches = Branches {
            conditions: &[DataType::Boolean],
            condition_sql: &["c".to_string()],
            values: &values,
            sql: "CASE",
        };
        answered += usize::from(types.case(&branches, &mode).is_ok());
        answered += usize::from(types.element(&operand, &operand, &mode).is_ok());
        answered += usize::from(types.may_be_null(&found.narrow, &found.wide, &mode));
        answered += usize::from(types.collate(&operand, "UTF8_LCASE").is_ok());
        answered += types
            .collated(
                Collating::Case,
                &[Strength::Implicit, Strength::Implicit],
                &values,
            )
            .map_or(0, |found| found.len());
    }
    answered
}

fn calls(found: &Pair) -> usize {
    let types = SparkTypes::default();
    let equal = FunctionId::builtin("=").unwrap();
    let arguments = [
        Argument::column(found.narrow.clone(), true),
        Argument::column(found.wide.clone(), true),
    ];
    let values = [found.narrow.clone(), found.wide.clone()];
    let mut answered = 0;
    for ansi in [true, false] {
        let mode = mode(ansi);
        answered += types.chained(&equal, &arguments, &mode).len();
        answered += usize::from(types.spelled(&equal, &values, &mode).is_some());
        answered += usize::from(types.fails(&equal, &values, &mode).is_some());
        answered += usize::from(SparkOperators.replaced(&equal, &arguments, &mode).is_some());
    }
    answered + 1
}

const ENTRIES: &[(&str, Entry)] = &[
    ("can_cast and class_of", casts),
    ("can_fail", failures),
    ("force_nullable", nullability),
    ("up_cast", upcasts),
    ("tightest, wider, wider_common", common_types),
    ("implicit_type", implicit_types),
    ("SparkCoercion", coercion),
    ("SparkTypes", type_rules),
    ("chained, spelled, fails, replaced", calls),
];

fn every_entry_at(depth: usize) -> usize {
    let mut total = 0;
    for (name, entry) in ENTRIES {
        let entry = *entry;
        let answered = on_small_stack(move || entry(&pair(depth)));
        eprintln!("depth {depth}: {name} answered {answered}");
        total += answered;
    }
    total
}

fn deep_shape(depth: usize) -> Shape {
    let not = FunctionId::builtin("not").unwrap();
    let mut shape = Shape::Literal(Scalar::Boolean(true));
    for _ in 0..depth {
        shape = Shape::Call {
            function: not.clone(),
            arguments: vec![shape],
            spelled: None,
        };
    }
    shape
}

#[test]
fn every_public_type_entry_survives_the_parser_limit_on_a_small_stack() {
    assert!(every_entry_at(DEPTH_LIMIT) > 20);
}

#[test]
fn every_public_type_entry_survives_the_types_limit_on_a_small_stack() {
    assert!(every_entry_at(MAX_NESTING - 2) > 20);
}

#[test]
fn output_names_survive_the_parser_limit_on_a_small_stack() {
    let printed = on_small_stack(|| {
        let shape = deep_shape(DEPTH_LIMIT);
        let named = SparkOutputNames.name(&shape).map_or(0, |name| name.len());
        let sql = SparkOutputNames.sql(&shape).map_or(0, |text| text.len());
        let bound = repark_plan_logical::Expr::Literal(repark_types::Scalar::Null(
            repark_types::DataType::Null,
        ));
        let strength = usize::from(shape.strength(&bound) == Strength::Default);
        let nullable = usize::from(SparkOperators.case_nullable(&[Some(true)], &[false], None));
        let spark = Spark;
        let mut settings = Settings::new();
        settings.set("spark.sql.caseSensitive", "true").unwrap();
        let rules = usize::from(spark.rules(&settings.snapshot()).is_ok());
        named + sql + strength + nullable + rules
    });
    assert!(printed > DEPTH_LIMIT);
}

fn arrays(depth: usize, leaf: DataType) -> DataType {
    let mut built = leaf;
    for _ in 0..depth {
        built = DataType::array(built, true);
    }
    built
}

const DEEP_TEXTS: &[&str] = &[
    "SELECT c0 = c1 FROM p",
    "SELECT c0 || c1 FROM p",
    "SELECT CASE WHEN c3 THEN c0 ELSE c1 END FROM p",
    "SELECT c0 IN (c1) FROM p",
    "SELECT CAST(c0 AS STRING) FROM p",
    "SELECT c2 = c2 FROM p",
    "SELECT c0 < c1 FROM p",
];

fn analyzed(depth: usize) -> usize {
    use repark_analyzer::{Inputs, analyze};
    use repark_connector_api::{Context as Relations, RelationName, TableDescription};
    use repark_testkit::catalog_lookup::{MemoryCatalog, Style};
    use repark_types::Schema;
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    let schema = Schema::new(vec![
        Field::new("c0", arrays(depth, DataType::Integer), true),
        Field::new("c1", arrays(depth, DataType::Long), true),
        Field::new("c2", arrays(depth, DataType::string()), true),
        Field::new("c3", DataType::Boolean, true),
    ]);
    let table = TableDescription::new(
        RelationName::named("spark_catalog", &["default"], "p"),
        "uuid-p",
        schema,
    );
    catalog.table(table, 0).unwrap();
    let world = crate::support::World {
        catalog,
        context: Relations::spark(&[]),
    };
    let mine = crate::typing::harness::Mine::new();
    let mut bound = 0;
    for text in DEEP_TEXTS {
        let statement = crate::support::parse(text).unwrap();
        let loaded = crate::support::loaded(&world, &world.context, &statement);
        let settings = crate::typing::harness::snapshot(true);
        let inputs = Inputs {
            relations: &loaded.descriptions,
            context: &world.context,
            views: &loaded.views,
            functions: &mine.functions,
            dialect: &Spark,
            settings: &settings,
            variables: &[],
            text: Some(text),
        };
        bound += usize::from(analyze(&statement, &inputs).is_ok());
    }
    bound
}

#[test]
fn the_reviewers_deep_arrays_answer_on_a_small_stack() {
    for depth in [DEPTH_LIMIT, repark_error::stack::PLAN_NESTING_LIMIT] {
        let answered = on_small_stack(move || {
            let narrow = arrays(depth, DataType::Integer);
            let wide = arrays(depth, DataType::Long);
            let merge = Merge::new(true, false);
            usize::from(can_cast(&narrow, &wide, Context::Ansi))
                + usize::from(force_nullable(&narrow, &wide))
                + usize::from(up_cast(&narrow, &wide))
                + usize::from(wider(&narrow, &wide, Width::Wider, merge).is_some())
                + analyzed(depth)
        });
        assert!(answered >= 3, "depth {depth}");
    }
}
