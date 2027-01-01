//! Pure-Rust database error classification and SQLSTATE routing shared across driver crates.

/// Canonical database exception class shared by native driver crates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DbErrorClass {
    Database,
    Interface,
    Data,
    NotFound,
    Operational,
    ConnectionFailure,
    PoolExhausted,
    QueryCancelled,
    SerializationFailure,
    Integrity,
    Internal,
    Programming,
    NotSupported,
    ImproperConfiguration,
}

impl DbErrorClass {
    /// Return the Python exception class name exported by `vertebra._vertebra` / `vertebra.typing`.
    #[must_use]
    pub const fn class_name(self) -> &'static str {
        match self {
            Self::Database => "DatabaseError",
            Self::Interface => "InterfaceError",
            Self::Data => "DataError",
            Self::NotFound => "NotFoundError",
            Self::Operational => "OperationalError",
            Self::ConnectionFailure => "ConnectionFailure",
            Self::PoolExhausted => "PoolExhaustedError",
            Self::QueryCancelled => "QueryCancelledError",
            Self::SerializationFailure => "SerializationFailure",
            Self::Integrity => "IntegrityError",
            Self::Internal => "InternalError",
            Self::Programming => "ProgrammingError",
            Self::NotSupported => "NotSupportedError",
            Self::ImproperConfiguration => "ImproperConfigurationError",
        }
    }
}

/// Canonical PEP 249 / Vertebra exception category derived from a 5-character SQLSTATE code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlStateCategory {
    SerializationFailure,
    QueryCancelled,
    NotSupported,
    ConnectionFailure,
    Data,
    Integrity,
    Programming,
    Operational,
    Database,
}

/// Classify a 5-character SQLSTATE code into a canonical [`SqlStateCategory`].
#[must_use]
pub fn classify_sqlstate(code: &str) -> SqlStateCategory {
    match code {
        "40001" | "40P01" => SqlStateCategory::SerializationFailure,
        "57014" => SqlStateCategory::QueryCancelled,
        "28000" | "28P01" => SqlStateCategory::Database,
        "08P01" | "26000" => SqlStateCategory::Programming,
        c if c.starts_with("0A") => SqlStateCategory::NotSupported,
        c if c.starts_with("08") => SqlStateCategory::ConnectionFailure,
        c if c.starts_with("22") => SqlStateCategory::Data,
        c if c.starts_with("23") => SqlStateCategory::Integrity,
        c if c.starts_with("42") => SqlStateCategory::Programming,
        c if c.starts_with("53") || c.starts_with("57P") => SqlStateCategory::Operational,
        _ => SqlStateCategory::Database,
    }
}

#[cfg(test)]
mod tests {
    use super::{SqlStateCategory, classify_sqlstate};

    #[test]
    fn classify_sqlstate_routes_standard_classes() {
        assert_eq!(
            classify_sqlstate("40001"),
            SqlStateCategory::SerializationFailure
        );
        assert_eq!(
            classify_sqlstate("40P01"),
            SqlStateCategory::SerializationFailure
        );
        assert_eq!(classify_sqlstate("57014"), SqlStateCategory::QueryCancelled);
        assert_eq!(classify_sqlstate("0A000"), SqlStateCategory::NotSupported);
        assert_eq!(
            classify_sqlstate("08006"),
            SqlStateCategory::ConnectionFailure
        );
        assert_eq!(classify_sqlstate("08P01"), SqlStateCategory::Programming);
        assert_eq!(classify_sqlstate("22012"), SqlStateCategory::Data);
        assert_eq!(classify_sqlstate("23505"), SqlStateCategory::Integrity);
        assert_eq!(classify_sqlstate("42601"), SqlStateCategory::Programming);
        assert_eq!(classify_sqlstate("53300"), SqlStateCategory::Operational);
        assert_eq!(classify_sqlstate("57P01"), SqlStateCategory::Operational);
        assert_eq!(classify_sqlstate("28P01"), SqlStateCategory::Database);
        assert_eq!(classify_sqlstate("XX000"), SqlStateCategory::Database);
    }
}
