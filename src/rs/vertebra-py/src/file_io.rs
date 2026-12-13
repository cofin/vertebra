//! File range reads shared by HTTP response adapters.

use std::io::{Read, Seek, SeekFrom};

pub fn read_file_range_sync(
    path: &str,
    start: Option<u64>,
    end: Option<u64>,
) -> std::io::Result<bytes::Bytes> {
    let mut file = std::fs::File::open(path)?;
    let total_len = file.metadata()?.len();
    let s = start.unwrap_or(0);
    let e = end.unwrap_or(total_len).min(total_len);
    if s > 0 {
        file.seek(SeekFrom::Start(s))?;
    }
    let len = e.saturating_sub(s) as usize;
    let mut buf = vec![0u8; len];
    file.read_exact(&mut buf)?;
    Ok(bytes::Bytes::from(buf))
}

#[cfg(test)]
mod tests {
    use super::read_file_range_sync;

    #[test]
    fn file_reads_respect_exclusive_end_and_clamp_to_eof() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let data = include_bytes!("../Cargo.toml");
        assert_eq!(read_file_range_sync(path, None, None).unwrap(), &data[..]);
        assert_eq!(
            read_file_range_sync(path, Some(3), Some(7)).unwrap(),
            &data[3..7]
        );
        assert_eq!(
            read_file_range_sync(path, Some(12), Some(u64::MAX)).unwrap(),
            &data[12..]
        );
    }
}
