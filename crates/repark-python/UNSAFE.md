# `unsafe` code in repark-python

The Python binding may use `unsafe` code, at the CPython C API and at the Arrow C data interface.
This register lists every `unsafe` block and function outside test code, with the condition it
relies on. [`scripts/check_unsafe_register.py`](../../scripts/check_unsafe_register.py) compares the
register with the code in `make ci` and in CI: each function holds as many `unsafe` blocks as it has
rows, and each row points at a function that holds one. The macros of PyO3 expand to `unsafe` code of
their own, which the register does not list.

| File | Function | Condition |
|---|---|---|
| `src/arrow_export.rs` | `drain_arrow_c_stream` | `pointer` comes from `pointer_checked` on a capsule named `arrow_array_stream`, so it is non-null and points to an initialized `FFI_ArrowArrayStream` that the capsule owns. `from_raw` moves the stream out and leaves a released one behind, so the capsule's destructor does not release it a second time. |
| `src/cdf_infer.rs` | `read_schema` | `pointer` comes from `pointer_checked` on a capsule named `arrow_schema`, so it is non-null and points to an `FFI_ArrowSchema` that the capsule owns. The capsule is bound for the whole function, so the borrowed schema does not outlive it. |
| `src/collect_rows.rs` | `owned` | `pointer` is either null with a Python exception set, or a new reference that the caller owns and hands over. The `py` token proves that the thread holds the GIL. |
| `src/collect_rows.rs` | `int_cell` | The GIL is held, as `py` proves. `PyLong_FromLongLong` takes any `i64`. |
| `src/collect_rows.rs` | `uint_cell` | The GIL is held, as `py` proves. `PyLong_FromUnsignedLongLong` takes any `u64`. |
| `src/collect_rows.rs` | `float_cell` | The GIL is held, as `py` proves. `PyFloat_FromDouble` takes any `f64`. |
| `src/collect_rows.rs` | `bool_cell` | The GIL is held, as `py` proves. `PyBool_FromLong` takes any `c_long`. |
| `src/collect_rows.rs` | `text_cell` | The GIL is held. The pointer and `length` describe the bytes of `value`, a `&str`, so they are valid UTF-8 and stay alive for the call. `length` fits `Py_ssize_t`, as the conversion before the call checks. |
| `src/collect_rows.rs` | `bytes_cell` | The GIL is held. The pointer and `length` describe the bytes of `value`, which stay alive for the call. `length` fits `Py_ssize_t`, as the conversion before the call checks. |
| `src/collect_rows.rs` | `import_record_batch` | `schema_pointer` and `array_pointer` come from `pointer_checked` on capsules named `arrow_schema` and `arrow_array`, so they are non-null and point to structures that the capsules own. `std::ptr::replace` moves each structure out and leaves an empty one, so the capsules' destructors release nothing a second time. |
| `src/collect_rows.rs` | `import_record_batch` | `array` and `schema` were exported together by one `__arrow_c_array__` call, so `schema` describes `array` as the Arrow C data interface requires, and both are owned here. |
| `src/collect_rows.rs` | `row_tuple` | The GIL is held. `width` is not negative, since `slot` converted it from a `usize`. |
| `src/collect_rows.rs` | `row_tuple` | `tuple` is the new tuple of `width` slots made above and not yet shared, `position` is below `width`, and `cell.into_ptr()` hands over a reference that `PyTuple_SetItem` takes. |
| `src/collect_rows.rs` | `rows_from_record_batch` | The GIL is held. The length is not negative, since `slot` converted it from a `usize`. |
| `src/collect_rows.rs` | `rows_from_record_batch` | `rows` is the new list of `row_count` slots made above and not yet shared, `index` is below `row_count`, and `row.into_ptr()` hands over a reference that `PyList_SetItem` takes. |
| `src/dataframe/mod.rs` | `drop` | `Drop::drop` runs once per value, and nothing reads `self.df` after it, so the `ManuallyDrop` field is dropped exactly once. |
| `src/type_bridge.rs` | `arrow_type_from_capsule` | `pointer` comes from `pointer_checked` on a capsule named `arrow_schema`, so it is non-null and points to an `FFI_ArrowSchema` that the capsule owns. The capsule is borrowed for the whole function, so the borrowed schema does not outlive it. |
| `src/type_bridge.rs` | `arrow_schema_from_capsule` | As for `arrow_type_from_capsule`. |
