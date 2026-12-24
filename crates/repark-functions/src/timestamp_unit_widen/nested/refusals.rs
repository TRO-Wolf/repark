use datafusion::arrow::datatypes::DataType;
use datafusion::common::DataFusionError;

use super::{Shape, map_entry};

pub(super) fn spark_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Date32 | DataType::Date64 => "DATE".to_owned(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_owned(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".to_owned(),
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            format!("ARRAY<{}>", spark_name(field.data_type()))
        }
        DataType::Struct(fields) => {
            let named: Vec<String> = fields
                .iter()
                .map(|field| format!("{}: {}", field.name(), spark_name(field.data_type())))
                .collect();
            format!("STRUCT<{}>", named.join(", "))
        }
        DataType::Map(_, _) => match map_entry(data_type) {
            Some((key, value)) => format!(
                "MAP<{}, {}>",
                spark_name(key.data_type()),
                spark_name(value.data_type())
            ),
            None => data_type.to_string(),
        },
        other => crate::collection::spark_type_name(other),
    }
}

pub(super) fn mismatch(
    condition: &str,
    call: &str,
    detail: &str,
    types: &[&DataType],
) -> DataFusionError {
    let named: Vec<String> = types
        .iter()
        .map(|data_type| format!("\"{}\"", spark_name(data_type)))
        .collect();
    DataFusionError::Plan(format!(
        "[DATATYPE_MISMATCH.{condition}] Cannot resolve \"{call}\" due to data type mismatch: \
         {detail}, but it's [{}]. SQLSTATE: 42K09",
        named.join(", ")
    ))
}

pub(super) fn unordered_comparison(shape: &Shape, types: &[DataType]) -> DataFusionError {
    let named: Vec<String> = types
        .iter()
        .map(|data_type| format!("\"{}\"", spark_name(data_type)))
        .collect();
    if shape.clashes() {
        return DataFusionError::Plan(format!(
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(<expr> = <expr>)\" due to \
             data type mismatch: the left and right operands of the binary operator have \
             incompatible types ({}). SQLSTATE: 42K09",
            named.join(" and ")
        ));
    }
    let compared = types
        .first()
        .map(|data_type| shape.apply(data_type).unwrap_or_else(|| data_type.clone()))
        .unwrap_or(DataType::Null);
    DataFusionError::Plan(format!(
        "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(<expr> = <expr>)\" due to data \
         type mismatch: The `=` does not support ordering on type \"{}\". SQLSTATE: 42K09",
        spark_name(&compared)
    ))
}

pub(super) fn data_diff_types(label: &str, types: &[DataType]) -> DataFusionError {
    mismatch(
        "DATA_DIFF_TYPES",
        &format!("{label}(...)"),
        &format!("Input to `{label}` should all be the same type"),
        &types.iter().collect::<Vec<_>>(),
    )
}
