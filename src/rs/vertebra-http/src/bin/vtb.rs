//! Thin CLI launcher for `vtb` packaged inside `vertebra-server`.
//!
//! Maturin's `bindings = "bin"` wheels forbid `[project.scripts]`, so `vtb` is
//! shipped alongside `vertebra-server` in `.data/scripts/` and delegates
//! directly to the sibling environment's Python interpreter (`python -m vertebra`).

use std::env;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

#[cfg(unix)]
use std::os::unix::process::CommandExt;

#[cfg(windows)]
const PYTHON_CANDIDATES: &[&str] = &["python.exe"];
#[cfg(not(windows))]
const PYTHON_CANDIDATES: &[&str] = &["python", "python3"];

#[cfg(windows)]
const VENV_BIN_DIR: &str = "Scripts";
#[cfg(not(windows))]
const VENV_BIN_DIR: &str = "bin";

fn find_in_dir(dir: &Path) -> Option<PathBuf> {
    PYTHON_CANDIDATES
        .iter()
        .map(|name| dir.join(name))
        .find(|candidate| candidate.is_file())
}

fn resolve_python() -> OsString {
    if let Ok(exe) = env::current_exe()
        && let Some(dir) = exe.parent()
        && let Some(python) = find_in_dir(dir)
    {
        return python.into_os_string();
    }
    if let Some(venv) = env::var_os("VIRTUAL_ENV")
        && let Some(python) = find_in_dir(&PathBuf::from(venv).join(VENV_BIN_DIR))
    {
        return python.into_os_string();
    }
    #[cfg(windows)]
    {
        OsString::from("python.exe")
    }
    #[cfg(not(windows))]
    {
        OsString::from("python3")
    }
}

fn main() -> ExitCode {
    let python = resolve_python();
    let mut cmd = Command::new(&python);
    cmd.arg("-m").arg("vertebra").args(env::args_os().skip(1));

    #[cfg(unix)]
    {
        let err = cmd.exec();
        eprintln!(
            "vtb: failed to execute `{}`: {err}",
            Path::new(&python).display()
        );
        ExitCode::from(127)
    }

    #[cfg(not(unix))]
    {
        match cmd.status() {
            Ok(status) => match status.code() {
                Some(code) => ExitCode::from(u8::try_from(code).unwrap_or(1)),
                None => ExitCode::FAILURE,
            },
            Err(err) => {
                eprintln!(
                    "vtb: failed to execute `{}`: {err}",
                    Path::new(&python).display()
                );
                ExitCode::from(127)
            }
        }
    }
}
