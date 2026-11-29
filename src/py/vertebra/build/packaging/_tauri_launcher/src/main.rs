//! Verify and extract a linked Tauri sidecar payload before replacing the launcher with CPython.

use std::collections::HashSet;
use std::env;
use std::fs::{self, DirBuilder, File, Metadata, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitCode};

use flate2::read::ZlibDecoder;
use sha2::{Digest, Sha256};

const PAYLOAD: &[u8] = include_bytes!(env!("VERTEBRA_SIDECAR_PAYLOAD"));
const CHECKSUM: &str = env!("VERTEBRA_SIDECAR_SHA256");
const COMPLETE: &str = ".vertebra-sidecar-complete";
const PYTHON: &str = "runtime/bin/python3";
const BOOTSTRAP: &str = "__main__.py";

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

fn digest(mut stream: impl Read) -> io::Result<[u8; 32]> {
    let mut hasher = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let count = stream.read(&mut buffer)?;
        if count == 0 {
            return Ok(hasher.finalize().into());
        }
        hasher.update(&buffer[..count]);
    }
}

fn verify_parents(root: &Path, file: &Path) -> io::Result<()> {
    let parent = file
        .parent()
        .and_then(|directory| directory.strip_prefix(root).ok())
        .ok_or_else(|| invalid("missing cache parent"))?;
    let mut directory = root.to_path_buf();
    for component in parent.components() {
        directory.push(component);
        private_directory(&directory)?;
    }
    Ok(())
}

fn verify_cache_paths(root: &Path, members: &HashSet<PathBuf>) -> io::Result<()> {
    let mut expected: HashSet<&Path> = members
        .iter()
        .flat_map(|path| path.ancestors())
        .filter(|path| !path.as_os_str().is_empty())
        .collect();
    expected.insert(Path::new(COMPLETE));

    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .map_err(|_| invalid("invalid cache path"))?;
            if !expected.remove(relative) {
                return Err(invalid(format!(
                    "unexpected cache path: {}",
                    relative.display()
                )));
            }
            let kind = entry.file_type()?;
            if kind.is_dir() {
                private_directory(&path)?;
                directories.push(path);
            } else if !kind.is_file() {
                return Err(invalid(format!(
                    "unsafe cache file type: {}",
                    relative.display()
                )));
            }
        }
    }
    if !expected.is_empty() {
        return Err(invalid("missing expected cache path"));
    }
    Ok(())
}

fn transfer_tree(reader: impl Read, root: &Path, extract: bool) -> io::Result<()> {
    let mut archive = tar::Archive::new(reader);
    let mut visited = HashSet::new();
    for member in archive.entries()? {
        let mut member = member?;
        let relative = checked_member(&member.path()?)?;
        let destination = root.join(&relative);
        if !visited.insert(relative.clone()) {
            return Err(invalid(format!(
                "duplicate archive path: {}",
                relative.display()
            )));
        }
        let kind = member.header().entry_type();
        if kind.is_dir() {
            if extract {
                DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(&destination)?;
            } else {
                verify_parents(root, &destination)?;
                private_directory(&destination)?;
            }
            continue;
        }
        if !kind.is_file() {
            return Err(invalid(format!(
                "unsafe archive file type for {}",
                relative.display()
            )));
        }
        let mode = if member.header().mode()? & 0o111 == 0 {
            0o600
        } else {
            0o700
        };
        if extract {
            let parent = destination
                .parent()
                .ok_or_else(|| invalid("missing archive parent"))?;
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
            let mut output = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(mode)
                .open(destination)?;
            if io::copy(&mut member, &mut output)? != member.size() {
                return Err(invalid("truncated archive file"));
            }
        } else {
            verify_parents(root, &destination)?;
            let (file, metadata) = read_regular(&destination)?;
            if metadata.len() != member.size()
                || metadata.mode() & 0o777 != mode
                || digest(file)? != digest(&mut member)?
            {
                return Err(invalid(format!(
                    "cache integrity check failed: {}",
                    relative.display()
                )));
            }
        }
    }
    for required in [PYTHON, BOOTSTRAP, "bin/vertebra-server"] {
        if !visited.contains(Path::new(required)) || !root.join(required).is_file() {
            return Err(invalid(format!(
                "missing required archive file: {required}"
            )));
        }
    }
    if !extract {
        verify_cache_paths(root, &visited)?;
    }
    Ok(())
}

fn materialize(root: &Path, extract: bool) -> io::Result<()> {
    let (tag, body) = PAYLOAD
        .split_at_checked(4)
        .ok_or_else(|| invalid("invalid linked payload header"))?;
    match tag {
        b"ZLIB" => transfer_tree(ZlibDecoder::new(body), root, extract),
        #[cfg(feature = "zstd")]
        b"ZSTD" => transfer_tree(zstd::Decoder::new(body)?, root, extract),
        _ => Err(invalid("unsupported linked payload compression")),
    }
}

fn validate_cache(extracted: &Path) -> io::Result<()> {
    private_directory(extracted)?;
    let (marker, metadata) = read_regular(&extracted.join(COMPLETE))?;
    let mut contents = String::new();
    marker
        .take(CHECKSUM.len() as u64 + 1)
        .read_to_string(&mut contents)?;
    if metadata.len() != CHECKSUM.len() as u64 || contents != CHECKSUM {
        return Err(invalid("cache integrity marker mismatch"));
    }
    materialize(extracted, false)
        .map_err(|error| invalid(format!("cache integrity check failed: {error}")))
}

fn extracted_runtime() -> io::Result<PathBuf> {
    if format!("{:x}", Sha256::digest(PAYLOAD)) != CHECKSUM {
        return Err(invalid("linked payload integrity check failed"));
    }
    let root = cache_directory()?;
    let extracted = root.join(CHECKSUM);
    match fs::symlink_metadata(&extracted) {
        Ok(_) => validate_cache(&extracted)?,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let temporary = tempfile::Builder::new()
                .prefix(".stage-")
                .permissions(fs::Permissions::from_mode(0o700))
                .tempdir_in(&root)?;
            materialize(temporary.path(), true)?;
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
                validate_cache(&extracted)?;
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

    #[test]
    fn rejects_paths_and_links_without_writing_outside_stage() {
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
            let error = transfer_tree(archive.as_slice(), &stage, true).unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        assert!(!owner.path().join("outside").exists());
        assert_eq!(fs::read_dir(stage).unwrap().count(), 0);
    }

    #[test]
    fn verifies_implicit_cache_parents_and_rejects_extra_directories() {
        let stage = tempfile::tempdir().unwrap();
        let mut archive = tar::Builder::new(Vec::new());
        for path in [PYTHON, BOOTSTRAP, "bin/vertebra-server"] {
            let mut header = tar::Header::new_gnu();
            header.set_mode(0o600);
            header.set_size(0);
            header.set_entry_type(tar::EntryType::Regular);
            archive.append_data(&mut header, path, io::empty()).unwrap();
        }
        let payload = archive.into_inner().unwrap();
        transfer_tree(payload.as_slice(), stage.path(), true).unwrap();
        fs::write(stage.path().join(COMPLETE), []).unwrap();
        transfer_tree(payload.as_slice(), stage.path(), false).unwrap();

        fs::create_dir(stage.path().join("runtime/bin/extra")).unwrap();
        let error = transfer_tree(payload.as_slice(), stage.path(), false).unwrap_err();
        assert!(error.to_string().contains("unexpected cache path"));
    }
}
