//! Verify a cached Tauri sidecar tree against its linked manifest, extracting the linked payload
//! when no cache exists, before replacing the launcher with CPython.

use std::env;
use std::ffi::OsStr;
use std::fs::{self, DirBuilder, File, Metadata, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::thread;

use flate2::read::ZlibDecoder;
use sha2::{Digest, Sha256};

const PAYLOAD: &[u8] = include_bytes!(env!("VERTEBRA_SIDECAR_PAYLOAD"));
const CHECKSUM: &str = env!("VERTEBRA_SIDECAR_SHA256");
const TREE: &[u8] = include_bytes!(env!("VERTEBRA_SIDECAR_TREE"));
const TREE_CHECKSUM: &str = env!("VERTEBRA_SIDECAR_TREE_SHA256");
const TREE_MAGIC: &[u8; 8] = b"VTBTREE1";
const TREE_DIRECTORY: u8 = 0x64;
const TREE_FILE: u8 = 0x66;
const MAX_HASH_WORKERS: usize = 8;
const COMPLETE: &str = ".vertebra-sidecar-complete";
const PYTHON: &str = "runtime/bin/python3";
const BOOTSTRAP: &str = "__main__.py";
const SERVER: &str = "bin/vertebra-server";
const BUFFER_SIZE: usize = 64 * 1024;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message.into())
}

fn user_id() -> u32 {
    // SAFETY: geteuid takes no pointers and returns the current process's effective uid.
    unsafe { libc::geteuid() }
}

fn cache_location() -> PathBuf {
    if let Some(base) = env::var_os("VERTEBRA_CACHE_DIR").filter(|value| !value.is_empty()) {
        return PathBuf::from(base).join("sidecar");
    }
    if let Some(base) = env::var_os("XDG_CACHE_HOME").filter(|value| !value.is_empty()) {
        return PathBuf::from(base).join("vertebra/sidecar");
    }
    if let Some(home) = env::var_os("HOME").filter(|value| !value.is_empty()) {
        #[cfg(target_os = "macos")]
        let default_cache = "Library/Caches/vertebra/sidecar";
        #[cfg(not(target_os = "macos"))]
        let default_cache = ".cache/vertebra/sidecar";
        return PathBuf::from(home).join(default_cache);
    }
    env::temp_dir().join(format!("vertebra-sidecar-{}", user_id()))
}

fn private_directory(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.uid() != user_id() || metadata.mode() & 0o077 != 0 {
        return Err(invalid(format!(
            "cache directory is not private: {}",
            path.display()
        )));
    }
    Ok(())
}

fn safe_cache_ancestors(path: &Path) -> io::Result<()> {
    for predecessor in path.ancestors() {
        let metadata = fs::symlink_metadata(predecessor)?;
        if !metadata.is_dir()
            || metadata.uid() != 0 && metadata.uid() != user_id()
            || metadata.mode() & 0o022 != 0 && metadata.mode() & 0o1000 == 0
        {
            return Err(invalid(format!(
                "unsafe cache parent: {}",
                predecessor.display()
            )));
        }
    }
    Ok(())
}

fn cache_directory() -> io::Result<PathBuf> {
    let location = cache_location();
    if !location.is_absolute() {
        return Err(invalid("cache location must be absolute"));
    }
    let mut ancestor = location.as_path();
    loop {
        match fs::symlink_metadata(ancestor) {
            Ok(metadata) => {
                if ancestor == location && !metadata.is_dir() {
                    return Err(invalid("cache location is not a directory"));
                }
                break;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                ancestor = ancestor
                    .parent()
                    .ok_or_else(|| invalid("cache root is unavailable"))?;
            }
            Err(error) => return Err(error),
        }
    }
    let physical_ancestor = ancestor.canonicalize()?;
    safe_cache_ancestors(&physical_ancestor)?;
    let missing = location
        .strip_prefix(ancestor)
        .map_err(|_| invalid("invalid cache root"))?;
    let physical = physical_ancestor.join(missing);
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&physical)?;
    private_directory(&physical)?;
    Ok(physical)
}

fn checked_member(path: &Path) -> io::Result<PathBuf> {
    let mut relative = PathBuf::new();
    for part in path.components() {
        match part {
            Component::Normal(name) => relative.push(name),
            _ => return Err(invalid(format!("unsafe archive path: {}", path.display()))),
        }
    }
    if relative.as_os_str().is_empty() || relative.starts_with(COMPLETE) {
        return Err(invalid(format!("unsafe archive path: {}", path.display())));
    }
    Ok(relative)
}

fn read_regular(path: &Path) -> io::Result<(File, Metadata)> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.nlink() != 1
        || metadata.uid() != user_id()
        || metadata.mode() & 0o077 != 0
    {
        return Err(invalid(format!(
            "cache file is not private: {}",
            path.display()
        )));
    }
    Ok((file, metadata))
}

fn copy_hashed(mut reader: impl Read, mut writer: impl Write) -> io::Result<(u64, [u8; 32])> {
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; BUFFER_SIZE];
    let mut total = 0;
    loop {
        let count = match reader.read(&mut buffer) {
            Ok(0) => return Ok((total, hasher.finalize().into())),
            Ok(count) => count,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        hasher.update(&buffer[..count]);
        writer.write_all(&buffer[..count])?;
        total += count as u64;
    }
}

fn digest(stream: impl Read) -> io::Result<[u8; 32]> {
    copy_hashed(stream, io::sink()).map(|(_, digest)| digest)
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    text
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntryKind<'a> {
    Directory,
    File { size: u64, digest: &'a [u8; 32] },
}

struct TreeEntry<'a> {
    path: &'a Path,
    kind: EntryKind<'a>,
    mode: u32,
}

impl TreeEntry<'_> {
    fn is_file(&self) -> bool {
        matches!(self.kind, EntryKind::File { .. })
    }
}

struct Tree<'a> {
    entries: Vec<TreeEntry<'a>>,
}

fn malformed() -> io::Error {
    invalid("invalid linked tree manifest")
}

fn take<'a>(bytes: &mut &'a [u8], count: usize) -> io::Result<&'a [u8]> {
    let (head, rest) = bytes.split_at_checked(count).ok_or_else(malformed)?;
    *bytes = rest;
    Ok(head)
}

fn take_array<'a, const N: usize>(bytes: &mut &'a [u8]) -> io::Result<&'a [u8; N]> {
    take(bytes, N)?.try_into().map_err(|_| malformed())
}

impl<'a> Tree<'a> {
    fn parse(bytes: &'a [u8]) -> io::Result<Self> {
        let mut rest = bytes;
        if take_array::<8>(&mut rest)? != TREE_MAGIC {
            return Err(malformed());
        }
        let count = u32::from_le_bytes(*take_array::<4>(&mut rest)?) as usize;
        let mut tree = Tree {
            entries: Vec::with_capacity(count.min(rest.len() / 5)),
        };
        for _ in 0..count {
            let kind = take_array::<1>(&mut rest)?[0];
            let mode = u32::from(u16::from_le_bytes(*take_array::<2>(&mut rest)?));
            let length = usize::from(u16::from_le_bytes(*take_array::<2>(&mut rest)?));
            let raw = take(&mut rest, length)?;
            let path = Path::new(OsStr::from_bytes(raw));
            if checked_member(path)?.as_os_str().as_bytes() != raw {
                return Err(malformed());
            }
            if tree
                .entries
                .last()
                .is_some_and(|previous| previous.path.as_os_str().as_bytes() >= raw)
            {
                return Err(malformed());
            }
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty());
            if parent.is_some_and(|parent| {
                tree.position(parent)
                    .is_none_or(|index| tree.entries[index].kind != EntryKind::Directory)
            }) {
                return Err(malformed());
            }
            let entry = match (kind, mode) {
                (TREE_DIRECTORY, 0o700) => TreeEntry {
                    path,
                    kind: EntryKind::Directory,
                    mode,
                },
                (TREE_FILE, 0o600 | 0o700) => TreeEntry {
                    path,
                    kind: EntryKind::File {
                        size: u64::from_le_bytes(*take_array::<8>(&mut rest)?),
                        digest: take_array::<32>(&mut rest)?,
                    },
                    mode,
                },
                _ => return Err(malformed()),
            };
            tree.entries.push(entry);
        }
        if !rest.is_empty() {
            return Err(malformed());
        }
        Ok(tree)
    }

    fn position(&self, path: &Path) -> Option<usize> {
        let wanted = path.as_os_str().as_bytes();
        self.entries
            .binary_search_by(|entry| entry.path.as_os_str().as_bytes().cmp(wanted))
            .ok()
    }

    fn require_runtime(&self) -> io::Result<()> {
        for required in [PYTHON, BOOTSTRAP, SERVER] {
            if self
                .position(Path::new(required))
                .is_none_or(|index| !self.entries[index].is_file())
            {
                return Err(invalid(format!(
                    "missing required archive file: {required}"
                )));
            }
        }
        Ok(())
    }
}

fn embedded_tree() -> io::Result<Tree<'static>> {
    if hex(&digest(TREE)?) != TREE_CHECKSUM {
        return Err(invalid("linked tree manifest integrity check failed"));
    }
    let tree = Tree::parse(TREE)?;
    tree.require_runtime()?;
    Ok(tree)
}

fn hash_workers(files: usize) -> usize {
    thread::available_parallelism()
        .map_or(1, usize::from)
        .min(MAX_HASH_WORKERS)
        .min(files)
        .max(1)
}

fn verify_file(root: &Path, entry: &TreeEntry<'_>) -> io::Result<()> {
    let EntryKind::File {
        size,
        digest: expected,
    } = entry.kind
    else {
        return Ok(());
    };
    let (file, metadata) = read_regular(&root.join(entry.path))?;
    if metadata.len() != size || metadata.mode() & 0o777 != entry.mode || digest(file)? != *expected
    {
        return Err(invalid(format!(
            "cache integrity check failed: {}",
            entry.path.display()
        )));
    }
    Ok(())
}

fn verify_files(root: &Path, tree: &Tree<'_>, files: &[usize], workers: usize) -> io::Result<()> {
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let failure: Mutex<Option<(usize, io::Error)>> = Mutex::new(None);
    let work = || {
        while !failed.load(Ordering::Relaxed) {
            let Some(&index) = files.get(next.fetch_add(1, Ordering::Relaxed)) else {
                return;
            };
            if let Err(error) = verify_file(root, &tree.entries[index]) {
                let mut stored = failure.lock().unwrap_or_else(PoisonError::into_inner);
                if stored.as_ref().is_none_or(|(lowest, _)| index < *lowest) {
                    *stored = Some((index, error));
                }
                failed.store(true, Ordering::Relaxed);
            }
        }
    };
    thread::scope(|scope| {
        for _ in 1..workers {
            if thread::Builder::new().spawn_scoped(scope, work).is_err() {
                break;
            }
        }
        work();
    });
    match failure.into_inner().unwrap_or_else(PoisonError::into_inner) {
        Some((_, error)) => Err(error),
        None => Ok(()),
    }
}

fn verify_cache(root: &Path, tree: &Tree<'_>) -> io::Result<()> {
    let mut matched = 0;
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .map_err(|_| invalid("invalid cache path"))?;
            if relative == Path::new(COMPLETE) {
                continue;
            }
            let index = tree
                .position(relative)
                .ok_or_else(|| invalid(format!("unexpected cache path: {}", relative.display())))?;
            let kind = entry.file_type()?;
            match tree.entries[index].kind {
                EntryKind::Directory if kind.is_dir() => {
                    private_directory(&path)?;
                    directories.push(path);
                }
                EntryKind::File { .. } if kind.is_file() => {}
                _ => {
                    return Err(invalid(format!(
                        "unsafe cache file type: {}",
                        relative.display()
                    )));
                }
            }
            matched += 1;
        }
    }
    if matched < tree.entries.len() {
        return Err(invalid("missing expected cache path"));
    }
    let files: Vec<usize> = (0..tree.entries.len())
        .filter(|&index| tree.entries[index].is_file())
        .collect();
    verify_files(root, tree, &files, hash_workers(files.len()))
}

fn write_member(
    member: impl Read,
    destination: &Path,
    mode: u32,
    size: u64,
    expected: &[u8; 32],
    relative: &Path,
) -> io::Result<()> {
    let output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(destination)?;
    let result = copy_hashed(member, output).and_then(|(count, actual)| {
        if count != size {
            Err(invalid("truncated archive file"))
        } else if actual != *expected {
            Err(invalid(format!(
                "archive integrity check failed: {}",
                relative.display()
            )))
        } else {
            Ok(())
        }
    });
    if result.is_err() {
        let _ = fs::remove_file(destination);
    }
    result
}

fn extract_tree(reader: impl Read, root: &Path, tree: &Tree<'_>) -> io::Result<()> {
    let mut archive = tar::Archive::new(reader);
    let mut visited = vec![false; tree.entries.len()];
    for member in archive.entries()? {
        let member = member?;
        let relative = checked_member(&member.path()?)?;
        let kind = member.header().entry_type();
        if !kind.is_dir() && !kind.is_file() {
            return Err(invalid(format!(
                "unsafe archive file type for {}",
                relative.display()
            )));
        }
        let unlisted = || {
            invalid(format!(
                "archive path is not in the tree manifest: {}",
                relative.display()
            ))
        };
        let index = tree.position(&relative).ok_or_else(unlisted)?;
        if visited[index] {
            return Err(invalid(format!(
                "duplicate archive path: {}",
                relative.display()
            )));
        }
        let entry = &tree.entries[index];
        let destination = root.join(&relative);
        if kind.is_dir() {
            if entry.kind != EntryKind::Directory {
                return Err(unlisted());
            }
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&destination)?;
        } else {
            let mode = if member.header().mode()? & 0o111 == 0 {
                0o600
            } else {
                0o700
            };
            let EntryKind::File {
                size,
                digest: expected,
            } = entry.kind
            else {
                return Err(unlisted());
            };
            if entry.mode != mode || size != member.size() {
                return Err(unlisted());
            }
            let parent = destination
                .parent()
                .ok_or_else(|| invalid("missing archive parent"))?;
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
            write_member(member, &destination, mode, size, expected, &relative)?;
        }
        visited[index] = true;
    }
    for index in 0..tree.entries.len() {
        if visited[index] {
            for ancestor in tree.entries[index].path.ancestors().skip(1) {
                if let Some(parent) = tree.position(ancestor) {
                    visited[parent] = true;
                }
            }
        }
    }
    if visited.contains(&false) {
        return Err(invalid("missing expected archive path"));
    }
    Ok(())
}

fn materialize(root: &Path, tree: &Tree<'_>) -> io::Result<()> {
    let (tag, body) = PAYLOAD
        .split_at_checked(4)
        .ok_or_else(|| invalid("invalid linked payload header"))?;
    match tag {
        b"ZLIB" => extract_tree(ZlibDecoder::new(body), root, tree),
        #[cfg(feature = "zstd")]
        b"ZSTD" => extract_tree(zstd::Decoder::new(body)?, root, tree),
        _ => Err(invalid("unsupported linked payload compression")),
    }
}

fn validate_cache(extracted: &Path, tree: &Tree<'_>) -> io::Result<()> {
    private_directory(extracted)?;
    let (marker, metadata) = read_regular(&extracted.join(COMPLETE))?;
    let mut contents = String::new();
    marker
        .take(CHECKSUM.len() as u64 + 1)
        .read_to_string(&mut contents)?;
    if metadata.len() != CHECKSUM.len() as u64 || contents != CHECKSUM {
        return Err(invalid("cache integrity marker mismatch"));
    }
    verify_cache(extracted, tree)
        .map_err(|error| invalid(format!("cache integrity check failed: {error}")))
}

fn extracted_runtime() -> io::Result<PathBuf> {
    let tree = embedded_tree()?;
    let root = cache_directory()?;
    let extracted = root.join(CHECKSUM);
    match fs::symlink_metadata(&extracted) {
        Ok(_) => validate_cache(&extracted, &tree)?,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if hex(&digest(PAYLOAD)?) != CHECKSUM {
                return Err(invalid("linked payload integrity check failed"));
            }
            let temporary = tempfile::Builder::new()
                .prefix(".stage-")
                .permissions(fs::Permissions::from_mode(0o700))
                .tempdir_in(&root)?;
            materialize(temporary.path(), &tree)?;
            let mut marker = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(temporary.path().join(COMPLETE))?;
            marker.write_all(CHECKSUM.as_bytes())?;
            marker.sync_all()?;
            if let Err(error) = fs::rename(temporary.path(), &extracted) {
                if !extracted.exists() {
                    return Err(error);
                }
                validate_cache(&extracted, &tree)?;
            }
        }
        Err(error) => return Err(error),
    }
    Ok(extracted)
}

fn run() -> io::Result<()> {
    let runtime = extracted_runtime()?;
    let mut command = Command::new(runtime.join(PYTHON));
    command
        .current_dir(&runtime)
        .args(["-I", "-S", "-B"])
        .arg(runtime.join(BOOTSTRAP))
        .args(env::args_os().skip(1));
    for (name, _) in env::vars_os() {
        if name.to_string_lossy().starts_with("DYLD_") || name.to_string_lossy().starts_with("LD_")
        {
            command.env_remove(name);
        }
    }
    Err(command.exec())
}

fn main() -> ExitCode {
    if let Err(error) = run() {
        eprintln!("Vertebra Tauri sidecar: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Kind {
        Directory,
        File,
    }

    type Spec<'a> = (&'a str, Kind, u32, &'a [u8]);
    type Tamper = fn(&Path, &Path);

    const FIXTURE: [Spec<'static>; 9] = [
        (BOOTSTRAP, Kind::File, 0o600, b"print('bootstrap')\n"),
        ("app", Kind::Directory, 0o700, b""),
        ("app/app.py", Kind::File, 0o600, b"VALUE = 1\n"),
        ("bin", Kind::Directory, 0o700, b""),
        (SERVER, Kind::File, 0o700, b"server bytes"),
        ("empty", Kind::Directory, 0o700, b""),
        ("runtime", Kind::Directory, 0o700, b""),
        ("runtime/bin", Kind::Directory, 0o700, b""),
        (PYTHON, Kind::File, 0o700, b"python bytes"),
    ];

    fn tree_bytes(entries: &[Spec<'_>]) -> Vec<u8> {
        let mut bytes = TREE_MAGIC.to_vec();
        bytes.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (path, kind, mode, content) in entries {
            let tag = match kind {
                Kind::Directory => TREE_DIRECTORY,
                Kind::File => TREE_FILE,
            };
            bytes.push(tag);
            bytes.extend_from_slice(&(*mode as u16).to_le_bytes());
            bytes.extend_from_slice(&(path.len() as u16).to_le_bytes());
            bytes.extend_from_slice(path.as_bytes());
            if *kind == Kind::File {
                bytes.extend_from_slice(&(content.len() as u64).to_le_bytes());
                bytes.extend_from_slice(&digest(*content).unwrap());
            }
        }
        bytes
    }

    fn archive(entries: &[Spec<'_>]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for (path, kind, mode, content) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_mode(*mode);
            match kind {
                Kind::Directory if *path == "empty" => {
                    header.set_size(0);
                    header.set_entry_type(tar::EntryType::Directory);
                    builder.append_data(&mut header, path, io::empty()).unwrap();
                }
                Kind::Directory => {}
                Kind::File => {
                    header.set_size(content.len() as u64);
                    header.set_entry_type(tar::EntryType::Regular);
                    builder.append_data(&mut header, path, *content).unwrap();
                }
            }
        }
        builder.into_inner().unwrap()
    }

    fn member_archive(name: &[u8], kind: tar::EntryType) -> Vec<u8> {
        let mut archive = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.as_mut_bytes()[..name.len()].copy_from_slice(name);
        header.set_mode(0o600);
        header.set_size(0);
        header.set_entry_type(kind);
        header.set_cksum();
        archive.append(&header, io::empty()).unwrap();
        archive.into_inner().unwrap()
    }

    fn extracted(manifest: &[u8]) -> tempfile::TempDir {
        let tree = Tree::parse(manifest).unwrap();
        let stage = tempfile::tempdir().unwrap();
        extract_tree(archive(&FIXTURE).as_slice(), stage.path(), &tree).unwrap();
        fs::write(stage.path().join(COMPLETE), CHECKSUM).unwrap();
        stage
    }

    #[test]
    fn digest_matches_known_vector() {
        assert_eq!(
            hex(&digest(&b"abc"[..]).unwrap()),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn parses_sorted_manifest_and_finds_paths() {
        let bytes = tree_bytes(&[
            ("a", Kind::Directory, 0o700, b""),
            ("a/b", Kind::File, 0o700, b"run"),
            ("c", Kind::File, 0o600, b"data"),
        ]);
        let tree = Tree::parse(&bytes).unwrap();
        assert_eq!(tree.entries.len(), 3);
        for (index, path) in ["a", "a/b", "c"].into_iter().enumerate() {
            assert_eq!(tree.position(Path::new(path)), Some(index));
        }
        assert_eq!(tree.position(Path::new("b")), None);
        assert!(matches!(
            tree.entries[1].kind,
            EntryKind::File { size: 3, .. }
        ));
        assert_eq!(tree.entries[2].mode, 0o600);
        assert_eq!(
            tree.entries[2].kind,
            EntryKind::File {
                size: 4,
                digest: &digest(&b"data"[..]).unwrap(),
            }
        );
        assert!(tree.require_runtime().is_err());
        Tree::parse(&tree_bytes(&FIXTURE))
            .unwrap()
            .require_runtime()
            .unwrap();
    }

    #[test]
    fn rejects_malformed_manifests() {
        let file = |path| (path, Kind::File, 0o600, &b"x"[..]);
        let valid = tree_bytes(&[file("a")]);
        let mut bad_magic = valid.clone();
        bad_magic[7] = b'2';
        let mut trailing = valid.clone();
        trailing.push(0);
        let mut bad_kind = valid.clone();
        bad_kind[12] = b'l';
        for bytes in [
            bad_magic,
            valid[..valid.len() - 1].to_vec(),
            trailing,
            bad_kind,
            tree_bytes(&[file("b"), file("a")]),
            tree_bytes(&[file("a"), file("a")]),
            tree_bytes(&[file("../x")]),
            tree_bytes(&[file("a//b")]),
            tree_bytes(&[file("a/b")]),
            tree_bytes(&[file("a"), file("a/b")]),
            tree_bytes(&[("a", Kind::File, 0o644, b"x")]),
            tree_bytes(&[("a", Kind::Directory, 0o600, b"")]),
            tree_bytes(&[file(COMPLETE)]),
        ] {
            assert!(Tree::parse(&bytes).is_err());
        }
    }

    #[test]
    fn rejects_paths_and_links_without_writing_outside_stage() {
        let manifest = tree_bytes(&FIXTURE);
        let tree = Tree::parse(&manifest).unwrap();
        let owner = tempfile::tempdir().unwrap();
        let stage = owner.path().join("stage");
        fs::create_dir(&stage).unwrap();
        for (name, kind, message) in [
            (
                &b"../outside"[..],
                tar::EntryType::Regular,
                "unsafe archive path",
            ),
            (
                &b"link"[..],
                tar::EntryType::Symlink,
                "unsafe archive file type",
            ),
        ] {
            let archive = member_archive(name, kind);
            let error = extract_tree(archive.as_slice(), &stage, &tree).unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        assert!(!owner.path().join("outside").exists());
        assert_eq!(fs::read_dir(stage).unwrap().count(), 0);
    }

    #[test]
    fn extracts_and_verifies_matching_archive() {
        let manifest = tree_bytes(&FIXTURE);
        let tree = Tree::parse(&manifest).unwrap();
        let stage = extracted(&manifest);
        verify_cache(stage.path(), &tree).unwrap();
        assert!(stage.path().join("empty").is_dir());
        let partial = tempfile::tempdir().unwrap();
        let error = extract_tree(archive(&FIXTURE[..3]).as_slice(), partial.path(), &tree);
        assert!(
            error
                .unwrap_err()
                .to_string()
                .contains("missing expected archive path")
        );
    }

    #[test]
    fn rejects_archive_member_that_differs_from_manifest() {
        let manifest = tree_bytes(&FIXTURE);
        let tree = Tree::parse(&manifest).unwrap();
        for (replacement, message) in [
            (
                ("app/app.py", Kind::File, 0o600, &b"VALUE = 2\n"[..]),
                "archive integrity check failed: app/app.py",
            ),
            (
                ("app/app.py", Kind::File, 0o600, &b"VALUE = 22\n"[..]),
                "archive path is not in the tree manifest: app/app.py",
            ),
            (
                ("app/app.py", Kind::File, 0o700, &b"VALUE = 1\n"[..]),
                "archive path is not in the tree manifest: app/app.py",
            ),
            (
                ("app/extra.py", Kind::File, 0o600, &b"VALUE = 1\n"[..]),
                "archive path is not in the tree manifest: app/extra.py",
            ),
        ] {
            let mut entries = FIXTURE.to_vec();
            entries[2] = replacement;
            let stage = tempfile::tempdir().unwrap();
            let error =
                extract_tree(archive(&entries).as_slice(), stage.path(), &tree).unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
            assert!(!stage.path().join(replacement.0).exists());
        }
    }

    #[test]
    fn verify_cache_rejects_each_tamper_case() {
        let manifest = tree_bytes(&FIXTURE);
        let tree = Tree::parse(&manifest).unwrap();
        let outside = tempfile::tempdir().unwrap();
        let cases: [(&str, Tamper); 12] = [
            ("cache integrity check failed: app/app.py", |root, _| {
                fs::write(root.join("app/app.py"), b"VALUE = 2\n").unwrap()
            }),
            ("cache integrity check failed: app/app.py", |root, _| {
                fs::write(root.join("app/app.py"), b"VALUE = 22\n").unwrap()
            }),
            ("cache file is not private", |root, _| {
                fs::set_permissions(root.join("app/app.py"), fs::Permissions::from_mode(0o644))
                    .unwrap()
            }),
            ("cache integrity check failed: app/app.py", |root, _| {
                fs::set_permissions(root.join("app/app.py"), fs::Permissions::from_mode(0o700))
                    .unwrap()
            }),
            ("unexpected cache path: app/extra.py", |root, _| {
                fs::write(root.join("app/extra.py"), b"").unwrap()
            }),
            ("unexpected cache path: extra", |root, _| {
                fs::create_dir(root.join("extra")).unwrap()
            }),
            ("unexpected cache path: runtime/link", |root, outside| {
                std::os::unix::fs::symlink(outside, root.join("runtime/link")).unwrap()
            }),
            ("missing expected cache path", |root, _| {
                fs::remove_file(root.join("app/app.py")).unwrap()
            }),
            ("unsafe cache file type: app/app.py", |root, outside| {
                fs::remove_file(root.join("app/app.py")).unwrap();
                std::os::unix::fs::symlink(outside, root.join("app/app.py")).unwrap();
            }),
            ("cache file is not private", |root, outside| {
                fs::hard_link(root.join(BOOTSTRAP), outside.join("linked")).unwrap()
            }),
            ("cache directory is not private", |root, _| {
                fs::set_permissions(root.join("app"), fs::Permissions::from_mode(0o755)).unwrap()
            }),
            ("unsafe cache file type: empty", |root, _| {
                fs::remove_dir(root.join("empty")).unwrap();
                fs::write(root.join("empty"), b"").unwrap();
            }),
        ];
        for (message, tamper) in cases {
            let stage = extracted(&manifest);
            tamper(stage.path(), outside.path());
            let error = verify_cache(stage.path(), &tree).unwrap_err();
            assert!(error.to_string().contains(message), "{message}: {error}");
            let _ = fs::remove_file(outside.path().join("linked"));
        }
    }

    #[test]
    fn verify_cache_reports_lowest_failing_entry() {
        let manifest = tree_bytes(&FIXTURE);
        let tree = Tree::parse(&manifest).unwrap();
        let stage = extracted(&manifest);
        fs::write(stage.path().join(PYTHON), b"python bytez").unwrap();
        fs::write(stage.path().join("app/app.py"), b"VALUE = 2\n").unwrap();
        let files: Vec<usize> = (0..tree.entries.len())
            .filter(|&index| tree.entries[index].is_file())
            .collect();
        for workers in [1, 8] {
            let error = verify_files(stage.path(), &tree, &files, workers).unwrap_err();
            assert!(error.to_string().ends_with("app/app.py"), "{error}");
        }
        let error = verify_cache(stage.path(), &tree).unwrap_err();
        assert!(error.to_string().ends_with("app/app.py"), "{error}");
        assert_eq!(hash_workers(0), 1);
        assert_eq!(hash_workers(1), 1);
        assert!(hash_workers(100) <= MAX_HASH_WORKERS);
    }
}
