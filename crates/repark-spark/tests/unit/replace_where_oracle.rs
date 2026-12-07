use serde_json::Value as Json;

use repark_common::ErrorClass;

use super::super::*;
use super::accept_any_refusals::refusal;
use super::common::*;

const ORACLE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../python/repark/tests/writes/u8_write_sql_spark_oracle.json"
));

const REPLAYED: [&str; 26] = [
    "r1/S1-",
    "r1/S2-",
    "r1/S3-",
    "r1/S4-",
    "r1/S5-",
    "r2/C-",
    "r2/I-",
    "r2/O-",
    "r2/A-",
    "r2b/O-",
    "r2fix/L-",
    "r2fix/IN-",
    "r2fix/SM-",
    "r2fix/IO-",
    "r2fix/QI-",
    "r2fix/Q-",
    "r2fix/CN-",
    "r2fix/P-",
    "r2fix/A-",
    "r3/",
    "r3b/",
    "r3c/",
    "r3d/",
    "r3e/",
    "r3fix/",
    "r4/",
];

fn json_cell(column: &dyn Array, index: usize) -> Json {
    if column.is_null(index) {
        return Json::Null;
    }
    if column.data_type().is_integer()
        && let Ok(numbers) = datafusion::arrow::compute::cast(column, &DataType::Int64)
        && let Some(numbers) = numbers.as_any().downcast_ref::<Int64Array>()
    {
        return Json::from(numbers.value(index));
    }
    let text = datafusion::arrow::compute::cast(column, &DataType::Utf8).unwrap();
    let text = text.as_any().downcast_ref::<StringArray>().unwrap();
    Json::from(text.value(index))
}

fn exception_class(spark_type: &str) -> ErrorClass {
    match spark_type {
        "IllegalArgumentException" => ErrorClass::IllegalArgument,
        "AnalysisException" => ErrorClass::Analysis,
        "ParseException" => ErrorClass::Parse,
        "NumberFormatException" => ErrorClass::NumberFormat,
        _ => ErrorClass::Base,
    }
}

fn sorted(mut rows: Vec<Json>) -> Vec<Json> {
    rows.sort_by_key(ToString::to_string);
    rows
}

async fn table_rows(ctx: &SessionContext, catalogs: &CatalogRegistry) -> Vec<Json> {
    let batches = execute(ctx, catalogs, "SELECT * FROM ice.sales.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for index in 0..batch.num_rows() {
            rows.push(Json::Array(
                batch
                    .columns()
                    .iter()
                    .map(|column| json_cell(column.as_ref(), index))
                    .collect(),
            ));
        }
    }
    sorted(rows)
}

fn normalized(message: &str) -> String {
    message
        .strip_prefix("Error during planning: ")
        .unwrap_or(message)
        .replace("`ice`.`sales`.`t`", "`sc`.`ns`.`<t>`")
}

async fn replay(key: &str, case: &Json) {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let columns = case["columns"].as_str().unwrap();
    let partitioned_by = case["partitioned_by"].as_str().unwrap_or("");
    run(
        &ctx,
        &catalogs,
        &format!("CREATE TABLE ice.sales.t ({columns}) USING iceberg {partitioned_by}"),
    )
    .await;
    if case["default_seed"].as_bool().unwrap() {
        run(&ctx, &catalogs, super::replace_where::SEED).await;
    }
    let statements: Vec<String> = case["statements"]
        .as_array()
        .unwrap()
        .iter()
        .map(|statement| statement.as_str().unwrap().replace("{T}", "ice.sales.t"))
        .collect();
    let (last, setup_statements) = statements.split_last().unwrap();
    for statement in setup_statements {
        run(&ctx, &catalogs, statement).await;
    }
    let residue = case.get("residue");
    let expected = residue.map_or_else(
        || serde_json::json!({"step": case["steps"].as_array().unwrap().last().unwrap(), "rows": case["rows"]}),
        |residue| residue["repark"].clone(),
    );
    let step = &expected["step"];
    if step == "ok" {
        run(&ctx, &catalogs, last).await;
    } else {
        let mapped = refusal(&ctx, &catalogs, last).await;
        let actual = normalized(&mapped.to_string());
        let spark_type = step["type"].as_str().unwrap();
        assert_eq!(
            mapped.exception_class(),
            exception_class(spark_type),
            "{key}: {mapped:?}"
        );
        if spark_type == "Py4JJavaError" {
            assert!(
                actual.contains("Cannot delete file where some, but not all, rows match filter"),
                "{key}: {actual}"
            );
        } else {
            assert_eq!(actual, step["message"].as_str().unwrap(), "{key}");
            if let Some(condition) = step["condition"].as_str() {
                assert!(
                    actual.starts_with(&format!("[{condition}]")),
                    "{key}: {actual}"
                );
            }
        }
    }
    let rows = table_rows(&ctx, &catalogs).await;
    assert_eq!(
        rows,
        sorted(expected["rows"].as_array().unwrap().clone()),
        "{key}"
    );
    if residue.is_some_and(|residue| residue["id"] == "R-2") {
        assert_eq!(
            rows,
            sorted(case["rows"].as_array().unwrap().clone()),
            "{key}"
        );
    }
}

fn replays(key: &str) -> bool {
    REPLAYED.iter().any(|prefix| key.starts_with(prefix))
}

fn part_of(len: usize, part: usize, parts: &[usize]) -> Vec<usize> {
    (0..len)
        .filter(|index| index % parts.len() == part)
        .collect()
}

fn owners(len: usize, parts: &[usize]) -> Vec<usize> {
    let mut owners = vec![0; len];
    for &part in parts {
        for index in part_of(len, part, parts) {
            owners[index] += 1;
        }
    }
    owners
}

#[test]
fn every_replayed_spark_measurement_answers_as_spark_did() {
    let oracle: Json = serde_json::from_str(ORACLE).unwrap();
    let cases: Vec<(&String, &Json)> = oracle["cases"].as_object().unwrap().iter().collect();
    let owners = owners(cases.len(), PARTS);
    let replayed: usize = (0..cases.len())
        .filter(|index| replays(cases[*index].0))
        .map(|index| owners[index])
        .sum();
    let stray: Vec<&String> = (0..cases.len())
        .filter(|index| owners[*index] != 1)
        .map(|index| cases[index].0)
        .collect();
    assert!(stray.is_empty(), "cases in no part or in two: {stray:?}");
    assert_eq!(replayed, 450, "{replayed} cases replayed");
}

async fn run_part(part: usize) {
    let oracle: Json = serde_json::from_str(ORACLE).unwrap();
    let cases: Vec<(&String, &Json)> = oracle["cases"].as_object().unwrap().iter().collect();
    let cases: Vec<(&String, &Json)> = part_of(cases.len(), part, PARTS)
        .into_iter()
        .map(|index| cases[index])
        .collect();
    let want = cases.iter().filter(|(key, _)| replays(key)).count();
    let mut replayed = 0;
    for (key, case) in cases {
        if !REPLAYED.iter().any(|prefix| key.starts_with(prefix)) {
            continue;
        }
        replay(key, case).await;
        replayed += 1;
    }
    println!("part {part}: {replayed} cases replayed");
    assert_eq!(replayed, want, "part {part}: cases replayed");
}

macro_rules! parts {
    ($list:ident, $run:ident, $($name:ident = $part:literal),+ $(,)?) => {
        const $list: &[usize] = &[$($part),+];
        $(
            #[tokio::test]
            async fn $name() {
                $run($part).await;
            }
        )+
    };
}

parts!(
    PARTS,
    run_part,
    every_replayed_spark_measurement_answers_as_spark_did_part_0 = 0,
    every_replayed_spark_measurement_answers_as_spark_did_part_1 = 1,
    every_replayed_spark_measurement_answers_as_spark_did_part_2 = 2,
    every_replayed_spark_measurement_answers_as_spark_did_part_3 = 3,
);
