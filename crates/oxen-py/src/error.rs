use liboxen::error::OxenError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

pub struct PyOxenError(OxenError);

/// The exception's message is the error's, then its hint on a line of its own when it has one.
impl From<PyOxenError> for PyErr {
    fn from(error: PyOxenError) -> Self {
        let message = match error.0.hint() {
            Some(hint) => format!("{}\n{hint}", error.0),
            None => error.0.to_string(),
        };
        PyValueError::new_err(message)
    }
}

impl From<OxenError> for PyOxenError {
    fn from(other: OxenError) -> Self {
        Self(other)
    }
}
