use bytes::Bytes;
use futures_util::stream::BoxStream;
use md5::Md5;
use sha2::{Digest, Sha256};

use super::StorageError;
use super::config::PutConditionalOptions;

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

    fn update_sw(mut crc: u32, mut bytes: &[u8]) -> u32 {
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
        crc
    }

    /// # Safety
    ///
    /// Callers must ensure the CPU supports the `sse4.2` target feature (for example via
    /// `std::arch::is_x86_feature_detected!("sse4.2")`).
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "sse4.2")]
    unsafe fn update_sse42(mut crc: u32, mut bytes: &[u8]) -> u32 {
        use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
        while bytes.len() >= 8 {
            let word = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            crc = _mm_crc32_u64(u64::from(crc), word) as u32;
            bytes = &bytes[8..];
        }
        for &b in bytes {
            crc = _mm_crc32_u8(crc, b);
        }
        crc
    }

    /// # Safety
    ///
    /// Callers must ensure the CPU supports the `crc` target feature (for example via
    /// `std::arch::is_aarch64_feature_detected!("crc")`).
    #[cfg(target_arch = "aarch64")]
    #[target_feature(enable = "crc")]
    unsafe fn update_aarch64_crc(mut crc: u32, mut bytes: &[u8]) -> u32 {
        use std::arch::aarch64::{__crc32cb, __crc32cd};
        while bytes.len() >= 8 {
            let word = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            crc = __crc32cd(crc, word);
            bytes = &bytes[8..];
        }
        for &b in bytes {
            crc = __crc32cb(crc, b);
        }
        crc
    }

    fn update(&mut self, bytes: &[u8]) {
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("sse4.2") {
            // SAFETY: Runtime feature check confirmed SSE4.2 support.
            self.state = unsafe { Self::update_sse42(self.state, bytes) };
            return;
        }
        #[cfg(target_arch = "aarch64")]
        if std::arch::is_aarch64_feature_detected!("crc") {
            // SAFETY: Runtime feature check confirmed AArch64 CRC32 support.
            self.state = unsafe { Self::update_aarch64_crc(self.state, bytes) };
            return;
        }
        self.state = Self::update_sw(self.state, bytes);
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

        for (algorithm, expected, actual) in [
            ("sha256", &self.expected_sha256, &sha256),
            ("crc32c", &self.expected_crc32c, &crc32c),
            ("md5", &self.expected_md5, &md5),
        ] {
            if let (Some(expected), Some(actual)) = (expected, actual)
                && actual != expected
            {
                return Err(StorageError::Integrity {
                    path: path.to_string(),
                    algorithm,
                    expected: expected.clone(),
                    actual: actual.clone(),
                });
            }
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

impl futures_util::Stream for VerifyingStream {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn crc32c_sw(bytes: &[u8]) -> u32 {
        !Crc32cHasher::update_sw(!0u32, bytes)
    }

    #[test]
    fn crc32c_hw_matches_sw_across_sizes_alignments_and_splits() {
        let mut h_empty = Crc32cHasher::new();
        h_empty.update(b"");
        assert_eq!(h_empty.finalize(), 0);
        assert_eq!(crc32c_sw(b""), 0);

        let mut h_vec = Crc32cHasher::new();
        h_vec.update(b"123456789");
        assert_eq!(h_vec.finalize(), 0xe306_9283);
        assert_eq!(crc32c_sw(b"123456789"), 0xe306_9283);

        let buf: Vec<u8> = (0..(64 * 1024 + 17))
            .map(|i| ((i * 131 + 17) & 0xFF) as u8)
            .collect();
        for len in [
            0usize, 1, 2, 3, 7, 8, 9, 15, 16, 31, 63, 64, 127, 4097, 65536,
        ] {
            for offset in [0usize, 1, 2, 3, 5, 7] {
                let slice = &buf[offset..offset + len];
                let mut h = Crc32cHasher::new();
                h.update(slice);
                assert_eq!(
                    h.finalize(),
                    crc32c_sw(slice),
                    "mismatch for offset={offset}, len={len}"
                );
            }
        }

        let large: Vec<u8> = (0usize..(1024 * 1024 + 137))
            .map(|i| ((i.wrapping_mul(251) ^ (i >> 7)) & 0xFF) as u8)
            .collect();
        let expected_large = crc32c_sw(&large);
        let mut h_full = Crc32cHasher::new();
        h_full.update(&large);
        assert_eq!(h_full.finalize(), expected_large);

        let mut h_split = Crc32cHasher::new();
        let mut pos = 0;
        for step in [1usize, 7, 13, 64, 1021, 8192, 65537] {
            while pos < large.len() {
                let end = (pos + step).min(large.len());
                h_split.update(&large[pos..end]);
                pos = end;
                if pos > 100_000 && step < 1000 {
                    break;
                }
            }
        }
        assert_eq!(h_split.finalize(), expected_large);
    }
}
