//! TLS CA temporary file wrapper and runtime AWS RDS root CA lookup.

use std::path::Path;

use pyo3::prelude::*;
use vertebra_db::TempSecretFile;

use crate::error::MongoError;

const TEMP_CA_PREFIX: &str = "vtb-mg-ca-";
const TEMP_CA_SUFFIX: &str = ".pem";

/// Owner-only (`0o600` on Unix) temporary PEM CA file backed by [`vertebra_db::TempSecretFile`].
///
/// The underlying file is overwritten with zeros and unlinked when dropped.
#[derive(Debug)]
pub struct TempCaFile(TempSecretFile);

impl TempCaFile {
    /// Validate that `pem` contains a PEM certificate block and write it to a restricted-mode
    /// temporary file.
    pub fn write_pem(pem: &str) -> Result<Self, MongoError> {
        if pem.trim().is_empty() || !pem.contains("BEGIN CERTIFICATE") {
            return Err(MongoError::config(
                "tls_ca_pem must contain at least one PEM certificate (`BEGIN CERTIFICATE`)",
            ));
        }
        TempSecretFile::new(TEMP_CA_PREFIX, TEMP_CA_SUFFIX, pem.as_bytes())
            .map(Self)
            .map_err(|err| {
                MongoError::config(format!("failed to create temporary TLS CA PEM file: {err}"))
            })
    }

    /// Return the filesystem path of the temporary PEM CA file.
    #[inline]
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

/// Load the bundled AWS RDS Global Root CA PEM string at runtime from `vertebra._vertebra`.
///
/// Resolving at runtime keeps `vertebra-mongodb` isolated from `vertebra-db/dialer` (and its
/// transitive `rcgen`/`ring` dependency graph).
pub fn resolve_bundled_aws_rds_ca_pem(py: Python<'_>) -> Result<String, MongoError> {
    let module = py.import("vertebra._vertebra").map_err(|err| {
        MongoError::config(format!(
            "bundled AWS RDS root CA requires vertebra-core (`vertebra._vertebra` unavailable: {err})"
        ))
    })?;
    let func = module.getattr("aws_rds_root_ca_pem").map_err(|err| {
        MongoError::config(format!(
            "vertebra-core extension `vertebra._vertebra` is missing `aws_rds_root_ca_pem`: {err}"
        ))
    })?;
    let pem: String = func.call0().and_then(|res| res.extract()).map_err(|err| {
        MongoError::config(format!(
            "failed to resolve bundled AWS RDS root CA PEM from vertebra-core: {err}"
        ))
    })?;
    if !pem.contains("BEGIN CERTIFICATE") {
        return Err(MongoError::config(
            "bundled AWS RDS root CA PEM from vertebra-core does not contain a PEM certificate",
        ));
    }
    Ok(pem)
}

/// Return whether the compiled `vertebra._vertebra` extension is importable.
///
/// Without a compiled extension, the `vertebra/_vertebra/` stub directory imports as an empty
/// namespace package with no `__file__`, so a successful import alone proves nothing.
#[cfg(test)]
pub(crate) fn native_core_is_built(py: Python<'_>) -> bool {
    py.import("vertebra._vertebra")
        .and_then(|core| core.getattr("__file__"))
        .is_ok_and(|file| !file.is_none())
}

#[cfg(test)]
mod tests {
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    const SAMPLE_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n";

    #[test]
    fn test_temp_ca_file_permissions_and_drop_cleanup() {
        let ca = TempCaFile::write_pem(SAMPLE_PEM).expect("write temp CA PEM");
        let path = ca.path().to_path_buf();

        assert!(path.exists(), "temp CA file must exist while guard lives");
        assert_eq!(
            fs::read_to_string(&path).expect("read temp CA PEM"),
            SAMPLE_PEM
        );

        #[cfg(unix)]
        {
            let mode = fs::metadata(&path)
                .expect("stat temp CA PEM")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "temp CA PEM file must have mode 0o600");
        }

        let dbg = format!("{ca:?}");
        assert!(
            !dbg.contains("MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A"),
            "Debug output must not leak PEM contents"
        );

        drop(ca);
        assert!(!path.exists(), "temp CA file must be unlinked on Drop");
    }

    #[test]
    fn test_temp_ca_file_rejects_non_pem() {
        for invalid in ["", "   \n\t ", "not a certificate"] {
            let err = TempCaFile::write_pem(invalid).expect_err("non-PEM input must fail");
            assert!(
                matches!(err, MongoError::ImproperConfiguration { .. }),
                "expected ImproperConfiguration for {invalid:?}, got {err:?}"
            );
        }
    }

    #[test]
    fn test_resolve_bundled_aws_rds_ca_pem() {
        Python::attach(|py| {
            if !native_core_is_built(py) {
                return;
            }
            let pem = resolve_bundled_aws_rds_ca_pem(py).expect("resolve bundled AWS RDS CA PEM");
            assert!(
                pem.contains("BEGIN CERTIFICATE"),
                "resolved RDS CA bundle must contain PEM certificates"
            );
        });
    }
}
