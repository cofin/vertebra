//! Staged `0o600` temporary secret files for Db2 TLS CA bundles and GSSAPI tokens.
//!
//! Reuses [`vertebra_db::temp_secret::TempSecretFile`] so sensitive files are created with
//! `O_CREAT | O_EXCL` (`0o600` on Unix) and zeroized before unlinking on [`Drop`].

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use vertebra_db::temp_secret::TempSecretFile;

use crate::config::{Db2AuthMethod, Db2ClientConfig, Db2TokenSource};
use crate::errors::Db2Error;

/// Shared staged CA certificate and optional static GSSAPI token files kept alive by an `Arc`
/// across clients, pools, connections, and cancel/interrupt handles.
pub struct Db2StagedSecrets {
    ca: Option<TempSecretFile>,
    static_token: Option<TempSecretFile>,
}

impl Db2StagedSecrets {
    /// Stage any configured `ca_pem` and static GSSAPI token onto disk (`0o600`) for the
    /// lifetime of the returned `Arc<Db2StagedSecrets>`.
    pub fn stage(cfg: &Db2ClientConfig) -> Result<Arc<Self>, Db2Error> {
        let ca = match cfg.ca_pem.as_deref() {
            Some(bytes) => {
                if bytes.is_empty() {
                    return Err(Db2Error::config("ca_pem must not be empty"));
                }
                Some(TempSecretFile::new("vtb-db2-ca-", ".pem", bytes)?)
            }
            None => None,
        };

        let static_token = match &cfg.auth {
            Db2AuthMethod::Gssapi {
                token: Db2TokenSource::Static(bytes),
                ..
            } => {
                if bytes.is_empty() {
                    return Err(Db2Error::auth("GSSAPI static token must not be empty"));
                }
                Some(TempSecretFile::new("vtb-db2-tok-", ".bin", bytes)?)
            }
            Db2AuthMethod::Gssapi {
                token: Db2TokenSource::Provider(_),
                ..
            }
            | Db2AuthMethod::Password { .. } => None,
        };

        Ok(Arc::new(Self { ca, static_token }))
    }

    /// Return the path to the staged TLS CA PEM file, if configured.
    pub fn ca_path(&self) -> Option<&Path> {
        self.ca.as_ref().map(TempSecretFile::path)
    }

    /// Return the path to the staged static GSSAPI token file, if configured.
    pub fn static_token_path(&self) -> Option<&Path> {
        self.static_token.as_ref().map(TempSecretFile::path)
    }
}

impl fmt::Debug for Db2StagedSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db2StagedSecrets")
            .field("ca_path", &self.ca_path())
            .field("static_token_path", &self.static_token_path())
            .finish()
    }
}

/// Stage a per-connect ephemeral GSSAPI token returned by a [`crate::config::Db2TokenProvider`].
pub(crate) fn stage_ephemeral_token(bytes: &[u8]) -> Result<TempSecretFile, Db2Error> {
    if bytes.is_empty() {
        return Err(Db2Error::auth("GSSAPI token_provider returned empty bytes"));
    }
    TempSecretFile::new("vtb-db2-ptok-", ".bin", bytes).map_err(Db2Error::from)
}

#[cfg(test)]
mod tests {
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::config::{parse_db2_dsn, parse_db2_dsn_unvalidated};
    use crate::errors::Db2ErrorKind;

    const TEST_CA_PEM: &[u8] = b"-----BEGIN CERTIFICATE-----\n\
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA0Z3VS5JJcds3xfn/ygWy\n\
F8PbnGy0AHB7MhgJ2b6z5v0J7z9m9eG6q1Y0e6W9vN0eK4w4e7Z7vN0eK4w4e7Z7\n\
-----END CERTIFICATE-----\n";

    #[test]
    fn test_staged_file_mode_and_shared_lifetime() {
        let mut cfg = parse_db2_dsn("db2s://u:p@h/DB").expect("base");
        cfg.ca_pem = Some(TEST_CA_PEM.to_vec());
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(Arc::from(b"super-secret-token-bytes".as_slice())),
            principal: None,
        };

        let staged = Db2StagedSecrets::stage(&cfg).expect("stage secrets");
        let ca_path = staged.ca_path().expect("ca path").to_path_buf();
        let tok_path = staged
            .static_token_path()
            .expect("token path")
            .to_path_buf();

        assert!(ca_path.exists());
        assert!(tok_path.exists());
        assert_eq!(fs::read(&ca_path).expect("read ca"), TEST_CA_PEM);
        assert_eq!(
            fs::read(&tok_path).expect("read tok"),
            b"super-secret-token-bytes"
        );

        #[cfg(unix)]
        {
            let ca_mode = fs::metadata(&ca_path).expect("stat").permissions().mode() & 0o777;
            let tok_mode = fs::metadata(&tok_path).expect("stat").permissions().mode() & 0o777;
            assert_eq!(ca_mode, 0o600);
            assert_eq!(tok_mode, 0o600);
        }

        let dbg = format!("{staged:?}");
        assert!(dbg.contains(&ca_path.to_string_lossy().into_owned()));
        assert!(!dbg.contains("super-secret-token-bytes"));

        let clone = Arc::clone(&staged);
        drop(staged);
        assert!(ca_path.exists(), "ca file must survive while clone lives");
        assert!(
            tok_path.exists(),
            "token file must survive while clone lives"
        );

        drop(clone);
        assert!(!ca_path.exists(), "ca file must unlink after last drop");
        assert!(!tok_path.exists(), "token file must unlink after last drop");
    }

    #[test]
    fn test_provider_token_not_staged_statically_and_empty_token_rejected() {
        let mut prov_cfg = parse_db2_dsn("db2://u:p@h/DB").expect("base");
        prov_cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Provider(Arc::new(|| Ok(b"fresh".to_vec()))),
            principal: None,
        };
        let staged = Db2StagedSecrets::stage(&prov_cfg).expect("stage provider cfg");
        assert!(staged.ca_path().is_none());
        assert!(staged.static_token_path().is_none());

        let mut empty_cfg = parse_db2_dsn_unvalidated("db2://h/DB?security=kerberos").expect("u");
        empty_cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(Arc::from(b"".as_slice())),
            principal: None,
        };
        let err = Db2StagedSecrets::stage(&empty_cfg).expect_err("empty static token");
        assert_eq!(err.kind, Db2ErrorKind::Interface);
        assert_eq!(err.sqlstate.as_deref(), Some("28000"));
    }
}
