//! Restricted-permission temporary secret file helper shared across database drivers.
//!
//! Creates `0o600` (on Unix) temporary files with `O_CREAT | O_EXCL` (`create_new`),
//! redacts contents from [`fmt::Debug`], and overwrites file bytes with zeros before
//! unlinking on [`Drop`].

use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TEMP_SECRET_SEQ: AtomicU64 = AtomicU64::new(0);
const MAX_CREATE_ATTEMPTS: usize = 128;
const ZERO_CHUNK_LEN: usize = 4096;

/// Temporary file holding sensitive material (such as TLS CA bundles or key material)
/// with owner-only permissions on Unix and zeroize-before-unlink cleanup on [`Drop`].
pub struct TempSecretFile {
    path: PathBuf,
    len: usize,
}

impl TempSecretFile {
    /// Create a unique file in [`std::env::temp_dir`] using `create_new(true)` (mode `0o600` on
    /// Unix), write `bytes`, and flush before returning.
    ///
    /// If writing or flushing fails after the file is created, the file is zeroed and unlinked
    /// before returning the I/O error.
    pub fn new(prefix: &str, suffix: &str, bytes: &[u8]) -> io::Result<Self> {
        let dir = std::env::temp_dir();
        let pid = std::process::id();

        let (path, mut file) = create_unique_file(&dir, pid, prefix, suffix)?;
        let guard = Self {
            path,
            len: bytes.len(),
        };

        let write_result = file.write_all(bytes).and_then(|()| file.flush());
        drop(file);
        write_result?;

        Ok(guard)
    }

    /// Return the filesystem path of the temporary secret file.
    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl fmt::Debug for TempSecretFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TempSecretFile")
            .field("path", &self.path)
            .finish()
    }
}

impl Drop for TempSecretFile {
    fn drop(&mut self) {
        zeroize_and_unlink(&self.path, self.len);
    }
}

fn create_unique_file(
    dir: &Path,
    pid: u32,
    prefix: &str,
    suffix: &str,
) -> io::Result<(PathBuf, fs::File)> {
    let mut last_err = None;
    for _ in 0..MAX_CREATE_ATTEMPTS {
        let seq = TEMP_SECRET_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let file_name = format!("{prefix}{pid:x}-{nanos:x}-{seq:x}{suffix}");
        let path = dir.join(file_name);

        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);

        match opts.open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }

    Err(last_err.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "failed to allocate a unique temporary secret file path",
        )
    }))
}

fn zeroize_and_unlink(path: &Path, len: usize) {
    if let Ok(mut file) = OpenOptions::new().write(true).open(path) {
        let zeros = [0u8; ZERO_CHUNK_LEN];
        let mut remaining = len;
        while remaining > 0 {
            let chunk = remaining.min(zeros.len());
            if file.write_all(&zeros[..chunk]).is_err() {
                break;
            }
            remaining -= chunk;
        }
        let _ = file.sync_all();
    }
    let _ = fs::remove_file(path);
}

#[cfg(test)]
mod tests {
    use super::{TempSecretFile, ZERO_CHUNK_LEN};
    use std::collections::HashSet;
    use std::fs;
    #[cfg(unix)]
    use std::io::{Read, Seek, SeekFrom};
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::thread;

    #[test]
    fn test_temp_secret_file_mode_zeroize_and_unlink() {
        let secret =
            b"-----BEGIN CERTIFICATE-----\nSUPER_SECRET_KEY_MATERIAL\n-----END CERTIFICATE-----\n";
        let temp = TempSecretFile::new("vtb-test-secret-", ".pem", secret)
            .expect("create temp secret file");
        let path = temp.path().to_path_buf();

        assert!(path.exists(), "temp secret file should exist on disk");
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("utf-8 filename");
        assert!(file_name.starts_with("vtb-test-secret-"));
        assert!(file_name.ends_with(".pem"));

        #[cfg(unix)]
        {
            let mode = fs::metadata(&path)
                .expect("stat temp secret file")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "temp secret file mode must be 0o600");
        }

        let content = fs::read(&path).expect("read temp secret file");
        assert_eq!(content.as_slice(), secret);

        let debug_repr = format!("{temp:?}");
        assert!(
            debug_repr.contains(&path.to_string_lossy().into_owned()),
            "Debug output should contain the path"
        );
        assert!(
            !debug_repr.contains("SUPER_SECRET_KEY_MATERIAL"),
            "Debug output must never leak secret bytes"
        );

        #[cfg(unix)]
        let mut inode_reader = fs::File::open(&path).expect("open inode handle before drop");

        drop(temp);

        assert!(!path.exists(), "temp secret file must be unlinked on Drop");

        #[cfg(unix)]
        {
            inode_reader
                .seek(SeekFrom::Start(0))
                .expect("seek held inode handle");
            let mut after_drop = Vec::new();
            inode_reader
                .read_to_end(&mut after_drop)
                .expect("read zeroed inode bytes");
            assert_eq!(
                after_drop,
                vec![0u8; secret.len()],
                "Drop must overwrite file bytes with zeros before unlinking"
            );
        }
    }

    #[test]
    fn test_temp_secret_file_large_multi_chunk_zeroize() {
        let payload = vec![0xA5u8; ZERO_CHUNK_LEN * 2 + 137];
        let temp = TempSecretFile::new("vtb-test-large-", ".bin", &payload)
            .expect("create large temp secret file");
        let path = temp.path().to_path_buf();

        assert_eq!(fs::read(&path).expect("read large file"), payload);

        #[cfg(unix)]
        let mut inode_reader = fs::File::open(&path).expect("open inode handle before drop");

        drop(temp);

        assert!(!path.exists(), "large temp secret file must be unlinked");

        #[cfg(unix)]
        {
            inode_reader
                .seek(SeekFrom::Start(0))
                .expect("seek held inode handle");
            let mut after_drop = Vec::new();
            inode_reader
                .read_to_end(&mut after_drop)
                .expect("read zeroed large inode bytes");
            assert_eq!(after_drop, vec![0u8; payload.len()]);
        }
    }

    #[test]
    fn test_temp_secret_file_empty_payload() {
        let temp = TempSecretFile::new("vtb-test-empty-", ".tmp", b"")
            .expect("create empty temp secret file");
        let path = temp.path().to_path_buf();

        assert!(path.exists());
        assert!(fs::read(&path).expect("read empty file").is_empty());

        #[cfg(unix)]
        {
            let mode = fs::metadata(&path)
                .expect("stat empty file")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        drop(temp);
        assert!(!path.exists());
    }

    #[test]
    fn test_temp_secret_file_concurrent_creation_unique_paths() {
        let handles: Vec<_> = (0..8)
            .map(|tid| {
                thread::spawn(move || {
                    let mut created = Vec::with_capacity(8);
                    for i in 0..8 {
                        let body = format!("thread-{tid}-item-{i}");
                        let file = TempSecretFile::new("vtb-test-conc-", ".sec", body.as_bytes())
                            .expect("concurrent create");
                        assert_eq!(
                            fs::read(file.path()).expect("read concurrent file"),
                            body.as_bytes()
                        );
                        created.push(file);
                    }
                    created
                })
            })
            .collect();

        let mut all_files = Vec::with_capacity(64);
        for handle in handles {
            all_files.extend(handle.join().expect("thread join"));
        }

        let paths: Vec<_> = all_files.iter().map(|f| f.path().to_path_buf()).collect();
        let unique: HashSet<_> = paths.iter().cloned().collect();
        assert_eq!(
            unique.len(),
            64,
            "all concurrent temp files must have unique paths"
        );

        drop(all_files);

        for path in paths {
            assert!(!path.exists(), "concurrent temp file should be unlinked");
        }
    }

    #[test]
    fn test_temp_secret_file_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<TempSecretFile>();
    }
}
