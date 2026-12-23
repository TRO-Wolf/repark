use pyo3::prelude::*;

#[pyclass(unsendable, module = "repark._native")]
pub struct StatementScope {
    entered: Option<repark_core::statement::StatementGuard>,
}

#[pymethods]
impl StatementScope {
    #[new]
    fn new() -> Self {
        Self { entered: None }
    }

    fn __enter__(mut slf: PyRefMut<'_, Self>) -> PyRefMut<'_, Self> {
        if slf.entered.is_none() {
            slf.entered = repark_core::statement::enter_spanning_statement();
        }
        slf
    }

    #[pyo3(signature = (*_details))]
    fn __exit__(&mut self, _details: &Bound<'_, pyo3::types::PyTuple>) -> bool {
        drop(self.entered.take());
        false
    }
}
