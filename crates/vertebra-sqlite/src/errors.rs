//! Error mapping for `vertebra-sqlite`, translating rusqlite and SQLite FFI errors
//! into `vertebra._vertebra` exception types with canonical SQLSTATE and transience metadata.

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
use thiserror::Error;
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{instantiate_db_exc, resolve_db_exceptions};

/// Classified error emitted by the SQLite client.
#[derive(Debug, Error)]
pub enum SqliteClientError {
    /// Invalid configuration, argument, or parameter.
    #[error("{0}")]
    InvalidInput(String),

    /// Operational error (connection, locked, busy, interrupt, disk I/O).
    #[error("{message}")]
    Operational {
        message: String,
        code: Option<i32>,
        sqlstate: Option<&'static str>,
        is_transient: bool,
    },

    /// Constraint violation (unique, primary key, foreign key, not null, check).
    #[error("{message}")]
    Integrity {
        message: String,
        code: Option<i32>,
        sqlstate: Option<&'static str>,
    },

    /// SQL syntax, missing table/column, or invalid SQL command.
    #[error("{message}")]
    Programming {
        message: String,
        code: Option<i32>,
        sqlstate: Option<&'static str>,
    },

    /// Value conversion, type mismatch, or range error.
    #[error("{message}")]
    Data {
        message: String,
        code: Option<i32>,
        sqlstate: Option<&'static str>,
    },

    /// Query returned no rows when exactly one was expected.
    #[error("{0}")]
    NotFound(String),

    /// Shared-memory Arrow IPC streaming error.
    #[error("Arrow SHM error: {0}")]
    ShmArrow(String),

    /// Query or operation cancelled out of band.
    #[error("query cancelled: {0}")]
    Cancelled(String),
}

impl SqliteClientError {
    /// Build a data error without a vendor code using default SQLSTATE `22000`.
    #[must_use]
    pub fn data(message: impl Into<String>) -> Self {
        Self::data_with_state(message, "22000")
    }

    /// Build a data error without a vendor code using a specific SQLSTATE.
    #[must_use]
    pub fn data_with_state(message: impl Into<String>, sqlstate: &'static str) -> Self {
        Self::Data {
            message: message.into(),
            code: None,
            sqlstate: Some(sqlstate),
        }
    }

    /// Build a programming error without a vendor code using default SQLSTATE `42000`.
    #[must_use]
    pub fn programming(message: impl Into<String>) -> Self {
        Self::programming_with_state(message, Some("42000"))
    }

    /// Build a programming error without a vendor code and an optional SQLSTATE.
    #[must_use]
    pub fn programming_with_state(
        message: impl Into<String>,
        sqlstate: Option<&'static str>,
    ) -> Self {
        Self::Programming {
            message: message.into(),
            code: None,
            sqlstate,
        }
    }

    /// Build a non-transient operational error without a vendor code using SQLSTATE `08000`.
    #[must_use]
    pub fn operational(message: impl Into<String>) -> Self {
        Self::Operational {
            message: message.into(),
            code: None,
            sqlstate: Some("08000"),
            is_transient: false,
        }
    }

    /// Return the canonical SQLSTATE code associated with this error variant.
    #[must_use]
    pub const fn sqlstate(&self) -> Option<&'static str> {
        match self {
            Self::InvalidInput(_) => Some("HY000"),
            Self::Operational { sqlstate, .. } => *sqlstate,
            Self::Integrity { sqlstate, .. } => *sqlstate,
            Self::Programming { sqlstate, .. } => *sqlstate,
            Self::Data { sqlstate, .. } => *sqlstate,
            Self::NotFound(_) => Some("02000"),
            Self::ShmArrow(_) => Some("08000"),
            Self::Cancelled(_) => Some("57014"),
        }
    }

    /// Return the vendor-specific SQLite error code if available.
    #[must_use]
    pub const fn vendor_code(&self) -> Option<i32> {
        match self {
            Self::Operational { code, .. }
            | Self::Integrity { code, .. }
            | Self::Programming { code, .. }
            | Self::Data { code, .. } => *code,
            _ => None,
        }
    }

    /// Return whether the error represents a transient condition eligible for retry.
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::Operational { is_transient, .. } => *is_transient,
            _ => false,
        }
    }

    /// Classify a [`rusqlite::Error`] into a [`SqliteClientError`].
    #[must_use]
    pub fn from_rusqlite(err: rusqlite::Error) -> Self {
        match err {
            rusqlite::Error::SqliteFailure(ffi_err, msg_opt) => {
                let code = ffi_err.extended_code.get();
                let message = msg_opt.unwrap_or_else(|| ffi_err.to_string());
                Self::from_extended_code(code, message)
            }
            rusqlite::Error::SqlInputError { error, msg, .. } => {
                Self::from_extended_code(error.extended_code.get(), msg)
            }
            rusqlite::Error::FromSqlConversionFailure(_, _, inner) => {
                Self::data(format!("SQL conversion failure: {inner}"))
            }
            rusqlite::Error::IntegralValueOutOfRange(col, val) => {
                Self::data(format!("integral value {val} out of range at column {col}"))
            }
            rusqlite::Error::Utf8Error(col, e) => {
                Self::data(format!("invalid UTF-8 sequence at column {col}: {e}"))
            }
            rusqlite::Error::NulError(e) => {
                Self::InvalidInput(format!("string contains interior NUL: {e}"))
            }
            rusqlite::Error::InvalidParameterName(name) => {
                Self::programming(format!("invalid SQL parameter name `{name}`"))
            }
            rusqlite::Error::InvalidPath(path) => {
                Self::operational(format!("invalid database file path `{}`", path.display()))
            }
            rusqlite::Error::ExecuteReturnedResults => Self::programming(
                "execute() called on a statement that returns rows; use fetch_all or select_to_arrow instead",
            ),
            rusqlite::Error::QueryReturnedNoRows => {
                Self::NotFound("query returned no rows".to_string())
            }
            rusqlite::Error::InvalidColumnIndex(idx) => {
                Self::programming(format!("invalid column index {idx}"))
            }
            rusqlite::Error::InvalidColumnName(name) => {
                Self::programming(format!("invalid column name `{name}`"))
            }
            rusqlite::Error::InvalidColumnType(idx, name, ty) => Self::data(format!(
                "invalid column type {ty} for column {idx} ({name})"
            )),
            other => Self::operational(other.to_string()),
        }
    }

    /// Classify an extended SQLite error code and message.
    #[must_use]
    pub fn from_extended_code(code: i32, message: String) -> Self {
        match code {
            // Unique / primary key / rowid constraint violations
            2067 /* SQLITE_CONSTRAINT_UNIQUE */
            | 1555 /* SQLITE_CONSTRAINT_PRIMARYKEY */
            | 2579 /* SQLITE_CONSTRAINT_ROWID */ => Self::Integrity {
                message,
                code: Some(code),
                sqlstate: Some("23505"),
            },
            // Foreign key constraint violation
            787 /* SQLITE_CONSTRAINT_FOREIGNKEY */ => Self::Integrity {
                message,
                code: Some(code),
                sqlstate: Some("23503"),
            },
            // Not null constraint violation
            1299 /* SQLITE_CONSTRAINT_NOTNULL */ => Self::Integrity {
                message,
                code: Some(code),
                sqlstate: Some("23502"),
            },
            // Check constraint violation
            275 /* SQLITE_CONSTRAINT_CHECK */ => Self::Integrity {
                message,
                code: Some(code),
                sqlstate: Some("23514"),
            },
            // Busy / lock conditions (transient)
            5 /* SQLITE_BUSY */
            | 261 /* SQLITE_BUSY_RECOVERY */
            | 517 /* SQLITE_BUSY_SNAPSHOT */
            | 6 /* SQLITE_LOCKED */ => Self::Operational {
                message,
                code: Some(code),
                sqlstate: Some("55P03"),
                is_transient: true,
            },
            // Interrupt / query cancel (transient)
            9 /* SQLITE_INTERRUPT */ => Self::Operational {
                message,
                code: Some(code),
                sqlstate: Some("57014"),
                is_transient: true,
            },
            // Generic SQLite error (syntax / unknown table / etc)
            1 /* SQLITE_ERROR */ => Self::Programming {
                message,
                code: Some(code),
                sqlstate: Some("42000"),
            },
            // Data type mismatch
            20 /* SQLITE_DATATYPE */ => Self::Data {
                message,
                code: Some(code),
                sqlstate: Some("22000"),
            },
            // Any other constraint error
            c if (c & 0xFF) == 19 /* SQLITE_CONSTRAINT */ => Self::Integrity {
                message,
                code: Some(code),
                sqlstate: Some("23000"),
            },
            _ => Self::Operational {
                message,
                code: Some(code),
                sqlstate: Some("08000"),
                is_transient: false,
            },
        }
    }

    /// Convert this error into a Python `DatabaseError` subclass instance.
    #[cfg(feature = "pyo3")]
    #[must_use]
    pub fn into_py_err(self, py: Python<'_>) -> PyErr {
        let msg = self.to_string();
        let sqlstate = self.sqlstate();
        let vendor_code = self.vendor_code().map(i64::from);
        let is_transient = self.is_transient();

        let Ok(types) = resolve_db_exceptions(py) else {
            return pyo3::exceptions::PyRuntimeError::new_err(msg);
        };

        let ty = match self {
            Self::InvalidInput(_) => &types.interface,
            Self::Programming { .. } => &types.programming,
            Self::Operational { .. } | Self::ShmArrow(_) => &types.operational,
            Self::Integrity { .. } => &types.integrity,
            Self::Data { .. } => &types.data,
            Self::NotFound(_) => &types.not_found,
            Self::Cancelled(_) => &types.query_cancelled,
        };

        instantiate_db_exc(py, ty, &msg, sqlstate, vendor_code, is_transient)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extended_error_codes() {
        let uq = SqliteClientError::from_extended_code(
            2067,
            "UNIQUE constraint failed: t.a".to_string(),
        );
        assert!(matches!(uq, SqliteClientError::Integrity { .. }));
        assert_eq!(uq.sqlstate(), Some("23505"));
        assert_eq!(uq.vendor_code(), Some(2067));
        assert!(!uq.is_transient());

        let pk =
            SqliteClientError::from_extended_code(1555, "PRIMARY KEY must be unique".to_string());
        assert!(matches!(pk, SqliteClientError::Integrity { .. }));
        assert_eq!(pk.sqlstate(), Some("23505"));

        let fk =
            SqliteClientError::from_extended_code(787, "FOREIGN KEY constraint failed".to_string());
        assert!(matches!(fk, SqliteClientError::Integrity { .. }));
        assert_eq!(fk.sqlstate(), Some("23503"));

        let nn =
            SqliteClientError::from_extended_code(1299, "NOT NULL constraint failed".to_string());
        assert!(matches!(nn, SqliteClientError::Integrity { .. }));
        assert_eq!(nn.sqlstate(), Some("23502"));

        let chk = SqliteClientError::from_extended_code(275, "CHECK constraint failed".to_string());
        assert!(matches!(chk, SqliteClientError::Integrity { .. }));
        assert_eq!(chk.sqlstate(), Some("23514"));

        let busy = SqliteClientError::from_extended_code(5, "database is locked".to_string());
        assert!(matches!(busy, SqliteClientError::Operational { .. }));
        assert_eq!(busy.sqlstate(), Some("55P03"));
        assert!(busy.is_transient());

        let interrupt = SqliteClientError::from_extended_code(9, "interrupted".to_string());
        assert!(matches!(interrupt, SqliteClientError::Operational { .. }));
        assert_eq!(interrupt.sqlstate(), Some("57014"));
        assert!(interrupt.is_transient());

        let syntax =
            SqliteClientError::from_extended_code(1, "near \"SELEC\": syntax error".to_string());
        assert!(matches!(syntax, SqliteClientError::Programming { .. }));
        assert_eq!(syntax.sqlstate(), Some("42000"));

        let datatype = SqliteClientError::from_extended_code(20, "datatype mismatch".to_string());
        assert!(matches!(datatype, SqliteClientError::Data { .. }));
        assert_eq!(datatype.sqlstate(), Some("22000"));
    }

    #[test]
    fn test_constructors() {
        let data = SqliteClientError::data("bad value");
        assert!(matches!(data, SqliteClientError::Data { .. }));
        assert_eq!(data.to_string(), "bad value");
        assert_eq!(data.vendor_code(), None);
        assert_eq!(data.sqlstate(), Some("22000"));

        let data_state = SqliteClientError::data_with_state("overflow", "22003");
        assert!(matches!(data_state, SqliteClientError::Data { .. }));
        assert_eq!(data_state.to_string(), "overflow");
        assert_eq!(data_state.vendor_code(), None);
        assert_eq!(data_state.sqlstate(), Some("22003"));

        let prog = SqliteClientError::programming("bad sql");
        assert!(matches!(prog, SqliteClientError::Programming { .. }));
        assert_eq!(prog.to_string(), "bad sql");
        assert_eq!(prog.vendor_code(), None);
        assert_eq!(prog.sqlstate(), Some("42000"));

        let prog_none = SqliteClientError::programming_with_state("bad arraysize", None);
        assert!(matches!(prog_none, SqliteClientError::Programming { .. }));
        assert_eq!(prog_none.to_string(), "bad arraysize");
        assert_eq!(prog_none.vendor_code(), None);
        assert_eq!(prog_none.sqlstate(), None);

        let op = SqliteClientError::operational("closed");
        assert!(matches!(op, SqliteClientError::Operational { .. }));
        assert_eq!(op.to_string(), "closed");
        assert_eq!(op.vendor_code(), None);
        assert_eq!(op.sqlstate(), Some("08000"));
        assert!(!op.is_transient());
    }
}
