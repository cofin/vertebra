use bytes::Bytes;
use futures::stream::BoxStream;
use md5::Md5;
use sha2::{Digest, Sha256};

use super::config::PutConditionalOptions;
use super::error::StorageError;

const CRC32C_TABLES: [[u32; 256]; 8] = {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut slice = 1;
    while slice < 8 {
        let mut j = 0;
        while j < 256 {
            let prev = tables[slice - 1][j];
            tables[slice][j] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            j += 1;
        }
        slice += 1;
    }
    tables
};

#[derive(Clone, Copy, Debug)]
struct Crc32cHasher {
    state: u32,
}

impl Crc32cHasher {
    const fn new() -> Self {
        Self { state: !0u32 }
    }

    fn update(&mut self, mut bytes: &[u8]) {
        let mut crc = self.state;
        while bytes.len() >= 8 {
            let lo = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) ^ crc;
            let hi = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
            crc = CRC32C_TABLES[7][(lo & 0xFF) as usize]
                ^ CRC32C_TABLES[6][((lo >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[5][((lo >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[4][(lo >> 24) as usize]
                ^ CRC32C_TABLES[3][(hi & 0xFF) as usize]
                ^ CRC32C_TABLES[2][((hi >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[1][((hi >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[0][(hi >> 24) as usize];
            bytes = &bytes[8..];
        }
        for &b in bytes {
            crc = (crc >> 8) ^ CRC32C_TABLES[0][((crc ^ u32::from(b)) & 0xFF) as usize];
        }
        self.state = crc;
    }

    const fn finalize(self) -> u32 {
        !self.state
    }

    fn finalize_hex(self) -> String {
        format!("{:08x}", self.finalize())
    }
}

pub(crate) fn validate_expected_hex(
    field: &'static str,
    raw: &str,
    expected_len: usize,
) -> Result<(), StorageError> {
    if raw.len() != expected_len || !raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(StorageError::InvalidInput(format!(
            "{field} must be {expected_len} lowercase hexadecimal characters, got '{raw}'"
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub(super) struct DigestReceipts {
    pub(super) sha256: Option<String>,
    pub(super) crc32c: Option<String>,
    pub(super) md5: Option<String>,
}

#[derive(Clone, Default)]
pub(super) struct DigestAccumulator {
    sha256: Option<Sha256>,
    crc32c: Option<Crc32cHasher>,
    md5: Option<Md5>,
    expected_sha256: Option<String>,
    expected_crc32c: Option<String>,
    expected_md5: Option<String>,
}

impl DigestAccumulator {
    pub(super) fn from_options(opts: &PutConditionalOptions) -> Result<Self, StorageError> {
        opts.validate_expected_digests()?;
        let want_sha256 = opts.checksum || opts.expected_sha256.is_some();
        let want_crc32c = opts.checksum || opts.expected_crc32c.is_some();
        let want_md5 = opts.checksum || opts.expected_md5.is_some();
        Ok(Self {
            sha256: want_sha256.then(Sha256::new),
            crc32c: want_crc32c.then(Crc32cHasher::new),
            md5: want_md5.then(Md5::new),
            expected_sha256: opts.expected_sha256.clone(),
            expected_crc32c: opts.expected_crc32c.clone(),
            expected_md5: opts.expected_md5.clone(),
        })
    }

    pub(super) fn update(&mut self, bytes: &[u8]) {
        if let Some(ref mut hasher) = self.sha256 {
            hasher.update(bytes);
        }
        if let Some(ref mut hasher) = self.crc32c {
            hasher.update(bytes);
        }
        if let Some(ref mut hasher) = self.md5 {
            hasher.update(bytes);
        }
    }

    pub(super) fn finalize_and_verify(self, path: &str) -> Result<DigestReceipts, StorageError> {
        let sha256 = self.sha256.map(|h| hex::encode(h.finalize()));
        let crc32c = self.crc32c.map(Crc32cHasher::finalize_hex);
        let md5 = self.md5.map(|h| hex::encode(h.finalize()));

        if let (Some(expected), Some(actual)) = (&self.expected_sha256, &sha256)
            && actual != expected
        {
            return Err(StorageError::Integrity {
                path: path.to_string(),
                algorithm: "sha256",
                expected: expected.clone(),
                actual: actual.clone(),
            });
        }
        if let (Some(expected), Some(actual)) = (&self.expected_crc32c, &crc32c)
            && actual != expected
        {
            return Err(StorageError::Integrity {
                path: path.to_string(),
                algorithm: "crc32c",
                expected: expected.clone(),
                actual: actual.clone(),
            });
        }
        if let (Some(expected), Some(actual)) = (&self.expected_md5, &md5)
            && actual != expected
        {
            return Err(StorageError::Integrity {
                path: path.to_string(),
                algorithm: "md5",
                expected: expected.clone(),
                actual: actual.clone(),
            });
        }
        Ok(DigestReceipts {
            sha256,
            crc32c,
            md5,
        })
    }
}

pub(super) struct VerifyingStream {
    pub(super) inner: BoxStream<'static, object_store::Result<Bytes>>,
    pub(super) path: String,
    pub(super) expected_sha256: String,
    pub(super) hasher: Option<Sha256>,
}

impl futures::Stream for VerifyingStream {
    type Item = Result<Bytes, StorageError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        let Some(ref mut hasher) = this.hasher else {
            return std::task::Poll::Ready(None);
        };
        match this.inner.as_mut().poll_next(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Some(Ok(chunk))) => {
                hasher.update(&chunk);
                std::task::Poll::Ready(Some(Ok(chunk)))
            }
            std::task::Poll::Ready(Some(Err(err))) => {
                this.hasher = None;
                std::task::Poll::Ready(Some(Err(StorageError::from(err))))
            }
            std::task::Poll::Ready(None) => {
                let finalized = this
                    .hasher
                    .take()
                    .expect("hasher checked Some above")
                    .finalize();
                let actual = hex::encode(finalized);
                if actual == this.expected_sha256 {
                    std::task::Poll::Ready(None)
                } else {
                    std::task::Poll::Ready(Some(Err(StorageError::Integrity {
                        path: this.path.clone(),
                        algorithm: "sha256",
                        expected: this.expected_sha256.clone(),
                        actual,
                    })))
                }
            }
        }
    }
}
