use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KitError {
    message: String,
}

impl KitError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    #[must_use]
    pub fn in_cell(cell: &str, message: impl fmt::Display) -> Self {
        Self::new(format!("cell {cell}: {message}"))
    }

    #[must_use]
    pub fn in_file(self, file: &str) -> Self {
        Self::new(format!("{file}: {}", self.message))
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for KitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for KitError {}
