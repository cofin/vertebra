use std::io::ErrorKind;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::{
    ACK_STATUS_OK, ACK_STATUS_REJECTED, AttachError, AttachServerHandle, BrokerAttachClient,
    BrokerAttachServer, HANDSHAKE_MAGIC, HANDSHAKE_VERSION, MAX_SECRET_BYTES, PeerAuthPolicy,
    RedactedSecret, validate_timeout,
};

struct LocalSecurityDescriptor(windows_sys::Win32::Security::PSECURITY_DESCRIPTOR);

impl Drop for LocalSecurityDescriptor {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was allocated by `ConvertStringSecurityDescriptorToSecurityDescriptorW`
            // or `GetSecurityInfo`.
            unsafe {
                windows_sys::Win32::Foundation::LocalFree(self.0);
            }
        }
    }
}

struct PipeConnectionGuard(RawHandle);

impl Drop for PipeConnectionGuard {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an open server named pipe handle.
        unsafe {
            let _ = windows_sys::Win32::System::Pipes::DisconnectNamedPipe(self.0);
        }
    }
}

pub(super) fn derive_pipe_name(socket_path: &Path) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    let raw = socket_path.to_string_lossy();
    let pipe_str = if raw.starts_with(r"\\.\pipe\") {
        raw.into_owned()
    } else {
        let hash = crate::broker::stable_hash64(raw.as_bytes());
        format!(r"\\.\pipe\vtb-attach-{hash:016x}")
    };
    std::ffi::OsStr::new(&pipe_str)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn current_process_user_token_buf() -> Result<Vec<usize>, AttachError> {
    use windows_sys::Win32::Security::{GetTokenInformation, TOKEN_QUERY, TokenUser};
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    let mut token_raw = std::ptr::null_mut();
    // SAFETY: `GetCurrentProcess()` returns a pseudo-handle; `token_raw` receives the token handle.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token_raw) } == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `token_raw` was just opened by `OpenProcessToken`.
    let token = unsafe { OwnedHandle::from_raw_handle(token_raw) };

    let mut needed: u32 = 0;
    // SAFETY: Querying required buffer length for `TokenUser`.
    unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            std::ptr::null_mut(),
            0,
            &mut needed,
        );
    }
    if needed == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    let word_count = (needed as usize).div_ceil(std::mem::size_of::<usize>());
    let mut buf = vec![0usize; word_count];
    let buf_bytes = (word_count * std::mem::size_of::<usize>()) as u32;
    // SAFETY: `buf` is `usize`-aligned and holds at least `needed` bytes.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buf.as_mut_ptr().cast(),
            buf_bytes,
            &mut needed,
        )
    } == 0
    {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    Ok(buf)
}

fn build_current_user_dacl() -> Result<LocalSecurityDescriptor, AttachError> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        SDDL_REVISION_1,
    };
    use windows_sys::Win32::Security::{PSECURITY_DESCRIPTOR, TOKEN_USER};

    let buf = current_process_user_token_buf()?;
    // SAFETY: `current_process_user_token_buf` initializes `TOKEN_USER` at the start of `buf`.
    let token_user = unsafe { &*(buf.as_ptr().cast::<TOKEN_USER>()) };

    let mut sid_wide: windows_sys::core::PWSTR = std::ptr::null_mut();
    // SAFETY: `token_user.User.Sid` points to a valid SID within `buf`.
    if unsafe { ConvertSidToStringSidW(token_user.User.Sid, &mut sid_wide) } == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    let sid_string = {
        let mut len = 0usize;
        // SAFETY: `sid_wide` is NUL-terminated by `ConvertSidToStringSidW`.
        while unsafe { *sid_wide.add(len) } != 0 {
            len += 1;
        }
        // SAFETY: `sid_wide` holds `len` UTF-16 code units.
        let slice = unsafe { std::slice::from_raw_parts(sid_wide, len) };
        let s = String::from_utf16_lossy(slice);
        // SAFETY: `sid_wide` was allocated by `ConvertSidToStringSidW`.
        unsafe { LocalFree(sid_wide.cast()) };
        s
    };

    // Set both owner (`O:`) and DACL (`D:`) to `TokenUser` so elevated Administrator tokens
    // (whose default `TokenOwner` is `BUILTIN\Administrators`) still own the pipe as `TokenUser`.
    let sddl = format!("O:{sid_string}D:(A;;GA;;;{sid_string})");
    let sddl_wide: Vec<u16> = std::ffi::OsStr::new(&sddl)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
    // SAFETY: `sddl_wide` is a NUL-terminated UTF-16 SDDL string.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl_wide.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    Ok(LocalSecurityDescriptor(sd))
}

fn verify_win_pipe_owner(pipe_handle: RawHandle) -> Result<(), AttachError> {
    use windows_sys::Win32::Foundation::ERROR_SUCCESS;
    use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_KERNEL_OBJECT};
    use windows_sys::Win32::Security::{
        EqualSid, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID, TOKEN_USER,
    };

    let mut owner_sid: PSID = std::ptr::null_mut();
    let mut sd_raw: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
    // SAFETY: `pipe_handle` is an open named pipe kernel handle; `GetSecurityInfo` allocates
    // `sd_raw` via `LocalAlloc` and populates `owner_sid` pointing inside it.
    let status = unsafe {
        GetSecurityInfo(
            pipe_handle,
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner_sid,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut sd_raw,
        )
    };
    let _sd = LocalSecurityDescriptor(sd_raw);
    if status != ERROR_SUCCESS {
        return Err(AttachError::Io(std::io::Error::from_raw_os_error(
            status as i32,
        )));
    }
    if owner_sid.is_null() {
        return Err(AttachError::InsecurePermissions(
            "named pipe has no owner SID".to_string(),
        ));
    }

    let user_buf = current_process_user_token_buf()?;
    // SAFETY: `current_process_user_token_buf` initializes `TOKEN_USER` at the start of `user_buf`.
    let token_user = unsafe { &*(user_buf.as_ptr().cast::<TOKEN_USER>()) };
    // SAFETY: `owner_sid` (within `_sd`) and `token_user.User.Sid` (within `user_buf`) are valid SIDs.
    if unsafe { EqualSid(owner_sid, token_user.User.Sid) } == 0 {
        return Err(AttachError::InsecurePermissions(
            "named pipe owner SID does not match current user".to_string(),
        ));
    }
    Ok(())
}

fn create_manual_reset_event() -> Result<OwnedHandle, AttachError> {
    use windows_sys::Win32::Foundation::{FALSE, TRUE};
    use windows_sys::Win32::System::Threading::CreateEventW;

    // SAFETY: Creating an unnamed manual-reset initially non-signaled Event.
    let raw = unsafe { CreateEventW(std::ptr::null(), TRUE, FALSE, std::ptr::null()) };
    if raw.is_null() {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `raw` is a newly created valid Event handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

fn cancel_pending_overlapped(
    handle: RawHandle,
    overlapped: &mut windows_sys::Win32::System::IO::OVERLAPPED,
) {
    use windows_sys::Win32::Foundation::TRUE;
    use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult};

    // SAFETY: `handle` is open and `overlapped` points to the pending `OVERLAPPED` structure.
    unsafe {
        let _ = CancelIoEx(handle, overlapped);
        let mut transferred: u32 = 0;
        let _ = GetOverlappedResult(handle, overlapped, &mut transferred, TRUE);
    }
}

fn connect_named_pipe_overlapped(
    pipe_handle: RawHandle,
    connect_event: RawHandle,
    stop_event: RawHandle,
    deadline: Option<Instant>,
) -> Result<bool, AttachError> {
    use windows_sys::Win32::Foundation::{
        ERROR_IO_PENDING, ERROR_NO_DATA, ERROR_PIPE_CONNECTED, FALSE, GetLastError, WAIT_FAILED,
        WAIT_OBJECT_0, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::System::IO::{GetOverlappedResult, OVERLAPPED};
    use windows_sys::Win32::System::Pipes::{ConnectNamedPipe, DisconnectNamedPipe};
    use windows_sys::Win32::System::Threading::{
        INFINITE, ResetEvent, WaitForMultipleObjects, WaitForSingleObject,
    };

    loop {
        // SAFETY: `stop_event` is an open Event handle.
        if unsafe { WaitForSingleObject(stop_event, 0) } == WAIT_OBJECT_0 {
            return Ok(false);
        }
        if let Some(dl) = deadline
            && Instant::now() >= dl
        {
            return Err(AttachError::Timeout(
                "timed out waiting for named pipe attach connection".to_string(),
            ));
        }

        // SAFETY: `connect_event` is an open manual-reset Event handle.
        unsafe {
            let _ = ResetEvent(connect_event);
        }
        // SAFETY: Zeroed `OVERLAPPED` is valid with `hEvent` initialized before `ConnectNamedPipe`.
        let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
        overlapped.hEvent = connect_event;

        // SAFETY: `pipe_handle` is an overlapped named pipe handle and `overlapped` lives until completion/cancel.
        let ok = unsafe { ConnectNamedPipe(pipe_handle, &mut overlapped) };
        if ok != 0 {
            return Ok(true);
        }
        // SAFETY: `GetLastError` reads the calling thread's last-error value.
        let err = unsafe { GetLastError() };
        if err == ERROR_PIPE_CONNECTED {
            return Ok(true);
        }
        if err == ERROR_NO_DATA {
            // SAFETY: Client closed before `ConnectNamedPipe`; reset the single-instance pipe and retry.
            unsafe {
                let _ = DisconnectNamedPipe(pipe_handle);
            }
            std::thread::yield_now();
            continue;
        }
        if err != ERROR_IO_PENDING {
            return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                err as i32,
            )));
        }

        let timeout_ms = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    cancel_pending_overlapped(pipe_handle, &mut overlapped);
                    return Err(AttachError::Timeout(
                        "timed out waiting for named pipe attach connection".to_string(),
                    ));
                }
                dl.saturating_duration_since(now)
                    .as_millis()
                    .clamp(1, (u32::MAX - 1) as u128) as u32
            }
            None => INFINITE,
        };

        let handles = [connect_event, stop_event];
        // SAFETY: Both handles in `handles` are open waitable Event handles.
        let wait_rc = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), FALSE, timeout_ms) };
        match wait_rc {
            WAIT_OBJECT_0 => {
                let mut transferred: u32 = 0;
                // SAFETY: `connect_event` signaled completion of `overlapped`.
                if unsafe { GetOverlappedResult(pipe_handle, &overlapped, &mut transferred, FALSE) }
                    == 0
                {
                    // SAFETY: `GetLastError` reads the calling thread's last-error value.
                    let ov_err = unsafe { GetLastError() };
                    if ov_err == ERROR_NO_DATA {
                        // SAFETY: Client disconnected prematurely; reset the pipe instance and retry.
                        unsafe {
                            let _ = DisconnectNamedPipe(pipe_handle);
                        }
                        continue;
                    }
                    return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                        ov_err as i32,
                    )));
                }
                return Ok(true);
            }
            rc if rc == WAIT_OBJECT_0 + 1 => {
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Ok(false);
            }
            WAIT_TIMEOUT => {
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Err(AttachError::Timeout(
                    "timed out waiting for named pipe attach connection".to_string(),
                ));
            }
            WAIT_FAILED => {
                let io_err = std::io::Error::last_os_error();
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Err(AttachError::Io(io_err));
            }
            other => {
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Err(AttachError::Io(std::io::Error::other(format!(
                    "WaitForMultipleObjects returned unexpected status {other}"
                ))));
            }
        }
    }
}

fn wait_overlapped_io(
    handle: RawHandle,
    overlapped: &mut windows_sys::Win32::System::IO::OVERLAPPED,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    deadline: Instant,
    timeout_msg: &str,
) -> Result<u32, AttachError> {
    use windows_sys::Win32::Foundation::{
        ERROR_BROKEN_PIPE, FALSE, GetLastError, WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::System::IO::GetOverlappedResult;
    use windows_sys::Win32::System::Threading::{WaitForMultipleObjects, WaitForSingleObject};

    let now = Instant::now();
    if now >= deadline {
        cancel_pending_overlapped(handle, overlapped);
        return Err(AttachError::Timeout(timeout_msg.to_string()));
    }
    let timeout_ms = deadline
        .saturating_duration_since(now)
        .as_millis()
        .clamp(1, (u32::MAX - 1) as u128) as u32;

    let wait_rc = if let Some(stop) = stop_event {
        let handles = [io_event, stop];
        // SAFETY: Both `io_event` and `stop` are open Event handles.
        unsafe { WaitForMultipleObjects(2, handles.as_ptr(), FALSE, timeout_ms) }
    } else {
        // SAFETY: `io_event` is an open Event handle.
        unsafe { WaitForSingleObject(io_event, timeout_ms) }
    };

    match wait_rc {
        WAIT_OBJECT_0 => {
            let mut transferred: u32 = 0;
            // SAFETY: `io_event` signaled completion of `overlapped`.
            if unsafe { GetOverlappedResult(handle, overlapped, &mut transferred, FALSE) } == 0 {
                // SAFETY: `GetLastError` reads the calling thread's last-error value.
                let err = unsafe { GetLastError() };
                if err == ERROR_BROKEN_PIPE {
                    return Ok(0);
                }
                return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                    err as i32,
                )));
            }
            Ok(transferred)
        }
        rc if stop_event.is_some() && rc == WAIT_OBJECT_0 + 1 => {
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Timeout("attach server stopping".to_string()))
        }
        WAIT_TIMEOUT => {
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Timeout(timeout_msg.to_string()))
        }
        WAIT_FAILED => {
            let io_err = std::io::Error::last_os_error();
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Io(io_err))
        }
        other => {
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Io(std::io::Error::other(format!(
                "WaitForMultipleObjects returned unexpected status {other}"
            ))))
        }
    }
}

fn read_some_overlapped(
    handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    buf: &mut [u8],
    deadline: Instant,
    timeout_msg: &str,
) -> Result<usize, AttachError> {
    use windows_sys::Win32::Foundation::{ERROR_BROKEN_PIPE, ERROR_IO_PENDING, GetLastError};
    use windows_sys::Win32::Storage::FileSystem::ReadFile;
    use windows_sys::Win32::System::IO::OVERLAPPED;
    use windows_sys::Win32::System::Threading::ResetEvent;

    // SAFETY: `io_event` is an open manual-reset Event handle.
    unsafe {
        let _ = ResetEvent(io_event);
    }
    // SAFETY: Zeroed `OVERLAPPED` is valid with `hEvent` set before `ReadFile`.
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    overlapped.hEvent = io_event;
    let to_read = buf.len().min(u32::MAX as usize) as u32;
    let mut bytes_read: u32 = 0;

    // SAFETY: `handle` is an overlapped pipe handle and `buf` is valid writable storage for `to_read` bytes.
    let ok = unsafe {
        ReadFile(
            handle,
            buf.as_mut_ptr(),
            to_read,
            &mut bytes_read,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(bytes_read as usize);
    }
    // SAFETY: `GetLastError` reads the calling thread's last-error value.
    let err = unsafe { GetLastError() };
    if err == ERROR_BROKEN_PIPE {
        return Ok(0);
    }
    if err == ERROR_IO_PENDING {
        let transferred = wait_overlapped_io(
            handle,
            &mut overlapped,
            io_event,
            stop_event,
            deadline,
            timeout_msg,
        )?;
        return Ok(transferred as usize);
    }
    Err(AttachError::Io(std::io::Error::from_raw_os_error(
        err as i32,
    )))
}

fn read_exact_overlapped(
    handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    buf: &mut [u8],
    deadline: Instant,
    timeout_msg: &str,
    eof_prefix: &str,
) -> Result<(), AttachError> {
    let mut offset = 0usize;
    while offset < buf.len() {
        let n = read_some_overlapped(
            handle,
            io_event,
            stop_event,
            &mut buf[offset..],
            deadline,
            timeout_msg,
        )?;
        if n == 0 {
            return Err(AttachError::Protocol(format!(
                "{eof_prefix}: unexpected EOF after {offset} of {} bytes",
                buf.len()
            )));
        }
        offset += n;
    }
    Ok(())
}

fn write_all_overlapped(
    handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    buf: &[u8],
    deadline: Instant,
    timeout_msg: &str,
) -> Result<(), AttachError> {
    use windows_sys::Win32::Foundation::{ERROR_IO_PENDING, GetLastError};
    use windows_sys::Win32::Storage::FileSystem::WriteFile;
    use windows_sys::Win32::System::IO::OVERLAPPED;
    use windows_sys::Win32::System::Threading::ResetEvent;

    let mut offset = 0usize;
    while offset < buf.len() {
        // SAFETY: `io_event` is an open manual-reset Event handle.
        unsafe {
            let _ = ResetEvent(io_event);
        }
        // SAFETY: Zeroed `OVERLAPPED` is valid with `hEvent` set before `WriteFile`.
        let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
        overlapped.hEvent = io_event;
        let to_write = (buf.len() - offset).min(u32::MAX as usize) as u32;
        let mut written: u32 = 0;

        // SAFETY: `handle` is an overlapped pipe handle and `buf[offset..]` has `to_write` readable bytes.
        let ok = unsafe {
            WriteFile(
                handle,
                buf[offset..].as_ptr(),
                to_write,
                &mut written,
                &mut overlapped,
            )
        };
        let chunk_written = if ok != 0 {
            written as usize
        } else {
            // SAFETY: `GetLastError` reads the calling thread's last-error value.
            let err = unsafe { GetLastError() };
            if err == ERROR_IO_PENDING {
                wait_overlapped_io(
                    handle,
                    &mut overlapped,
                    io_event,
                    stop_event,
                    deadline,
                    timeout_msg,
                )? as usize
            } else {
                return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                    err as i32,
                )));
            }
        };
        if chunk_written == 0 {
            return Err(AttachError::Protocol(
                "zero-byte write while sending named pipe attach frame".to_string(),
            ));
        }
        offset += chunk_written;
    }
    Ok(())
}

fn wait_pipe_client_eof(
    pipe_handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    deadline: Instant,
) {
    let eof_deadline = deadline.min(Instant::now() + Duration::from_millis(250));
    let mut drain = [0u8; 16];
    while Instant::now() < eof_deadline {
        match read_some_overlapped(
            pipe_handle,
            io_event,
            stop_event,
            &mut drain,
            eof_deadline,
            "timed out waiting for client pipe close",
        ) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
}

fn handle_win_client_connection(
    pipe_handle: RawHandle,
    secret: &RedactedSecret,
    shm_handle: RawHandle,
    shm_size: u64,
    timeout: Duration,
    stop_event: &OwnedHandle,
) -> Result<(), AttachError> {
    use windows_sys::Win32::Foundation::{
        DUPLICATE_CLOSE_SOURCE, DUPLICATE_SAME_ACCESS, DuplicateHandle, FALSE, HANDLE,
    };
    use windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId;
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, OpenProcess, PROCESS_DUP_HANDLE,
    };

    validate_timeout(timeout)?;
    let deadline = Instant::now() + timeout;
    let io_event = create_manual_reset_event()?;
    let stop_raw = Some(stop_event.as_raw_handle());

    let mut header = [0u8; 8];
    read_exact_overlapped(
        pipe_handle,
        io_event.as_raw_handle(),
        stop_raw,
        &mut header,
        deadline,
        "timed out reading attach handshake header",
        "truncated attach handshake header",
    )?;
    if header[0..4] != HANDSHAKE_MAGIC {
        return Err(AttachError::Protocol(
            "invalid attach handshake magic".to_string(),
        ));
    }
    let version = u16::from_le_bytes([header[4], header[5]]);
    if version != HANDSHAKE_VERSION {
        return Err(AttachError::Protocol(format!(
            "unsupported attach handshake version {version}"
        )));
    }
    let secret_len = usize::from(u16::from_le_bytes([header[6], header[7]]));
    if secret_len == 0 || secret_len > MAX_SECRET_BYTES {
        let _ = write_all_overlapped(
            pipe_handle,
            io_event.as_raw_handle(),
            stop_raw,
            &[ACK_STATUS_REJECTED],
            deadline.max(Instant::now() + Duration::from_millis(1)),
            "timed out writing rejection",
        );
        wait_pipe_client_eof(pipe_handle, io_event.as_raw_handle(), stop_raw, deadline);
        return Err(AttachError::AuthFailed("invalid attach secret length"));
    }

    let mut candidate = vec![0u8; secret_len];
    read_exact_overlapped(
        pipe_handle,
        io_event.as_raw_handle(),
        stop_raw,
        &mut candidate,
        deadline,
        "timed out reading attach secret payload",
        "truncated attach secret payload",
    )?;

    if !secret.matches_constant_time(&candidate) {
        let _ = write_all_overlapped(
            pipe_handle,
            io_event.as_raw_handle(),
            stop_raw,
            &[ACK_STATUS_REJECTED],
            deadline.max(Instant::now() + Duration::from_millis(1)),
            "timed out writing rejection",
        );
        wait_pipe_client_eof(pipe_handle, io_event.as_raw_handle(), stop_raw, deadline);
        return Err(AttachError::AuthFailed("attach secret verification failed"));
    }

    let mut client_pid: u32 = 0;
    // SAFETY: `pipe_handle` is a connected server named pipe handle.
    if unsafe { GetNamedPipeClientProcessId(pipe_handle, &mut client_pid) } == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `OpenProcess` opens the connected client with `PROCESS_DUP_HANDLE` access.
    let client_proc_raw = unsafe { OpenProcess(PROCESS_DUP_HANDLE, FALSE, client_pid) };
    if client_proc_raw.is_null() {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `client_proc_raw` was returned by `OpenProcess`.
    let client_proc = unsafe { OwnedHandle::from_raw_handle(client_proc_raw) };

    let mut dup_for_client: HANDLE = std::ptr::null_mut();
    // SAFETY: Duplicating `shm_handle` from the server process into `client_proc`'s handle table.
    let dup_ok = unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            shm_handle,
            client_proc.as_raw_handle(),
            &mut dup_for_client,
            0,
            FALSE,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if dup_ok == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }

    let mut ack = [0u8; 18];
    ack[0] = ACK_STATUS_OK;
    ack[1] = 0;
    ack[2..10].copy_from_slice(&shm_size.to_le_bytes());
    ack[10..18].copy_from_slice(&(dup_for_client as usize as u64).to_le_bytes());

    if let Err(err) = write_all_overlapped(
        pipe_handle,
        io_event.as_raw_handle(),
        stop_raw,
        &ack,
        deadline,
        "timed out writing attach handshake response",
    ) {
        // SAFETY: `client_proc` is open with `PROCESS_DUP_HANDLE` and `dup_for_client` was
        // just duplicated into `client_proc`; close it remotely so it cannot leak.
        unsafe {
            let _ = DuplicateHandle(
                client_proc.as_raw_handle(),
                dup_for_client,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                0,
                FALSE,
                DUPLICATE_CLOSE_SOURCE,
            );
        }
        return Err(err);
    }
    wait_pipe_client_eof(pipe_handle, io_event.as_raw_handle(), stop_raw, deadline);
    Ok(())
}

impl BrokerAttachServer {
    /// Bind a current-user-SID Named Pipe broker attach server enforcing `policy`.
    ///
    /// Windows Named Pipe attachment enforces a current-user-SID SDDL DACL (`TokenUser`) and
    /// supports only [`PeerAuthPolicy::SameUid`]; Unix-only [`PeerAuthPolicy::AllowGid`] and
    /// [`PeerAuthPolicy::AllowUids`] return [`AttachError::UnsupportedPlatform`].
    #[allow(
        clippy::not_unsafe_ptr_arg_deref,
        reason = "RawHandle is *mut c_void on Windows; callers pass an open file-mapping handle"
    )]
    pub fn bind_with_policy(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        shm_handle: RawHandle,
        shm_size: usize,
        policy: PeerAuthPolicy,
    ) -> Result<Self, AttachError> {
        match policy {
            PeerAuthPolicy::SameUid => Self::bind(socket_path, secret, shm_handle, shm_size),
            PeerAuthPolicy::AllowGid(_) | PeerAuthPolicy::AllowUids(_) => {
                Err(AttachError::UnsupportedPlatform)
            }
        }
    }

    #[allow(
        clippy::not_unsafe_ptr_arg_deref,
        reason = "RawHandle is *mut c_void on Windows; callers pass an open file-mapping handle"
    )]
    pub fn bind(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        shm_handle: RawHandle,
        shm_size: usize,
    ) -> Result<Self, AttachError> {
        use windows_sys::Win32::Foundation::{
            DUPLICATE_SAME_ACCESS, DuplicateHandle, FALSE, HANDLE, INVALID_HANDLE_VALUE,
        };
        use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX,
        };
        use windows_sys::Win32::System::Pipes::{
            CreateNamedPipeW, PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE,
            PIPE_WAIT,
        };
        use windows_sys::Win32::System::Threading::GetCurrentProcess;

        let path = socket_path.as_ref().to_path_buf();
        let redacted = RedactedSecret::new(secret.to_vec())?;
        if shm_handle.is_null() || shm_handle == INVALID_HANDLE_VALUE {
            return Err(AttachError::Io(std::io::Error::from(
                ErrorKind::InvalidInput,
            )));
        }

        let sd = build_current_user_dacl()?;
        let sa = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd.0,
            bInheritHandle: FALSE,
        };

        let mut dup_raw: HANDLE = std::ptr::null_mut();
        // SAFETY: `shm_handle` is a caller-supplied open handle duplicated within the current process.
        if unsafe {
            let cur_proc = GetCurrentProcess();
            DuplicateHandle(
                cur_proc,
                shm_handle,
                cur_proc,
                &mut dup_raw,
                0,
                FALSE,
                DUPLICATE_SAME_ACCESS,
            )
        } == 0
        {
            return Err(AttachError::Io(std::io::Error::last_os_error()));
        }
        // SAFETY: `dup_raw` was just produced by `DuplicateHandle`.
        let owned_shm = unsafe { OwnedHandle::from_raw_handle(dup_raw) };

        let effective_size = if shm_size > 0 {
            shm_size as u64
        } else {
            // SAFETY: `owned_shm` is a valid file-mapping handle duplicated above.
            unsafe { crate::shm::WinReadOnlyView::map(owned_shm.as_raw_handle()) }
                .map_or(0, |view| view.len() as u64)
        };

        let pipe_name = derive_pipe_name(&path);
        // SAFETY: `pipe_name` is NUL-terminated UTF-16 and `sa` points to a valid `SECURITY_ATTRIBUTES`.
        let pipe_raw = unsafe {
            CreateNamedPipeW(
                pipe_name.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                4096,
                4096,
                5000,
                &sa,
            )
        };
        if pipe_raw == INVALID_HANDLE_VALUE {
            return Err(AttachError::Io(std::io::Error::last_os_error()));
        }
        // SAFETY: `pipe_raw` is a newly created valid named pipe handle.
        let pipe_handle = unsafe { OwnedHandle::from_raw_handle(pipe_raw) };
        let stop_event = Arc::new(create_manual_reset_event()?);

        Ok(Self {
            socket_path: path,
            pipe_handle,
            shm_handle: owned_shm,
            stop_event,
            shm_size: effective_size,
            secret: redacted,
        })
    }

    pub fn serve_one(&self, timeout: Duration) -> Result<(), AttachError> {
        validate_timeout(timeout)?;
        let deadline = Instant::now() + timeout;
        let connect_event = create_manual_reset_event()?;
        let connected = connect_named_pipe_overlapped(
            self.pipe_handle.as_raw_handle(),
            connect_event.as_raw_handle(),
            self.stop_event.as_raw_handle(),
            Some(deadline),
        )?;
        if !connected {
            return Err(AttachError::Timeout("attach server stopping".to_string()));
        }
        let _guard = PipeConnectionGuard(self.pipe_handle.as_raw_handle());
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(AttachError::Timeout(
                "timed out before reading attach handshake".to_string(),
            ));
        }
        handle_win_client_connection(
            self.pipe_handle.as_raw_handle(),
            &self.secret,
            self.shm_handle.as_raw_handle(),
            self.shm_size,
            rem,
            &self.stop_event,
        )
    }

    pub fn start_background(self) -> Result<AttachServerHandle, AttachError> {
        use windows_sys::Win32::Foundation::WAIT_OBJECT_0;
        use windows_sys::Win32::System::Threading::WaitForSingleObject;

        let stop_event = Arc::clone(&self.stop_event);
        #[cfg(test)]
        let accepted_count = Arc::new(AtomicUsize::new(0));
        #[cfg(test)]
        let accepted_worker = Arc::clone(&accepted_count);
        let socket_path = self.socket_path.clone();
        let connect_event = create_manual_reset_event()?;

        let handle = std::thread::Builder::new()
            .name("vtb-broker-pipe".to_string())
            .spawn(move || {
                loop {
                    // SAFETY: `self.stop_event` is an open Event handle.
                    if unsafe { WaitForSingleObject(self.stop_event.as_raw_handle(), 0) }
                        == WAIT_OBJECT_0
                    {
                        break;
                    }
                    match connect_named_pipe_overlapped(
                        self.pipe_handle.as_raw_handle(),
                        connect_event.as_raw_handle(),
                        self.stop_event.as_raw_handle(),
                        None,
                    ) {
                        Ok(true) => {
                            #[cfg(test)]
                            accepted_worker.fetch_add(1, Ordering::Release);
                            let _guard = PipeConnectionGuard(self.pipe_handle.as_raw_handle());
                            let _ = handle_win_client_connection(
                                self.pipe_handle.as_raw_handle(),
                                &self.secret,
                                self.shm_handle.as_raw_handle(),
                                self.shm_size,
                                Duration::from_secs(5),
                                &self.stop_event,
                            );
                        }
                        Ok(false) => break,
                        Err(_) => {
                            // SAFETY: `self.stop_event` is an open Event handle.
                            if unsafe { WaitForSingleObject(self.stop_event.as_raw_handle(), 0) }
                                == WAIT_OBJECT_0
                            {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                }
            })?;

        Ok(AttachServerHandle {
            socket_path,
            stop_event,
            #[cfg(test)]
            accepted_count,
            thread: Mutex::new(Some(handle)),
        })
    }
}

impl BrokerAttachClient {
    /// Attach to a current-user-SID Named Pipe broker server enforcing `policy`.
    ///
    /// Windows Named Pipe attachment verifies current-user-SID ownership and supports only
    /// [`PeerAuthPolicy::SameUid`]; Unix-only [`PeerAuthPolicy::AllowGid`] and
    /// [`PeerAuthPolicy::AllowUids`] return [`AttachError::UnsupportedPlatform`].
    pub fn attach_with_policy(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        policy: PeerAuthPolicy,
        timeout: Duration,
    ) -> Result<(OwnedHandle, usize), AttachError> {
        match policy {
            PeerAuthPolicy::SameUid => Self::attach(socket_path, secret, timeout),
            PeerAuthPolicy::AllowGid(_) | PeerAuthPolicy::AllowUids(_) => {
                Err(AttachError::UnsupportedPlatform)
            }
        }
    }

    pub fn attach(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        timeout: Duration,
    ) -> Result<(OwnedHandle, usize), AttachError> {
        use windows_sys::Win32::Foundation::{
            ERROR_PIPE_BUSY, ERROR_SEM_TIMEOUT, GENERIC_READ, GENERIC_WRITE, GetLastError,
            INVALID_HANDLE_VALUE,
        };
        use windows_sys::Win32::Storage::FileSystem::{
            CreateFileW, FILE_FLAG_OVERLAPPED, OPEN_EXISTING, SECURITY_ANONYMOUS,
            SECURITY_SQOS_PRESENT,
        };
        use windows_sys::Win32::System::Pipes::WaitNamedPipeW;

        validate_timeout(timeout)?;
        let redacted = RedactedSecret::new(secret.to_vec())?;
        let pipe_name = derive_pipe_name(socket_path.as_ref());
        let deadline = Instant::now() + timeout;

        let pipe_handle = loop {
            // SAFETY: `pipe_name` is a NUL-terminated UTF-16 pipe name.
            let raw = unsafe {
                CreateFileW(
                    pipe_name.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    0,
                    std::ptr::null(),
                    OPEN_EXISTING,
                    FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS,
                    std::ptr::null_mut(),
                )
            };
            if raw != INVALID_HANDLE_VALUE {
                // SAFETY: `raw` is a newly opened named pipe handle.
                break unsafe { OwnedHandle::from_raw_handle(raw) };
            }
            // SAFETY: `GetLastError` reads the calling thread's last-error value.
            let err = unsafe { GetLastError() };
            if err == ERROR_PIPE_BUSY {
                let now = Instant::now();
                if now >= deadline {
                    return Err(AttachError::Timeout(
                        "timed out waiting for busy broker named pipe".to_string(),
                    ));
                }
                let rem_ms = deadline
                    .saturating_duration_since(now)
                    .as_millis()
                    .clamp(1, (u32::MAX - 1) as u128) as u32;
                // SAFETY: `pipe_name` is a NUL-terminated UTF-16 pipe name.
                if unsafe { WaitNamedPipeW(pipe_name.as_ptr(), rem_ms) } == 0 {
                    // SAFETY: `GetLastError` reads the calling thread's last-error value.
                    let wait_err = unsafe { GetLastError() };
                    if wait_err == ERROR_SEM_TIMEOUT {
                        return Err(AttachError::Timeout(
                            "timed out waiting for busy broker named pipe".to_string(),
                        ));
                    }
                    return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                        wait_err as i32,
                    )));
                }
                continue;
            }
            return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                err as i32,
            )));
        };

        let io_event = create_manual_reset_event()?;
        verify_win_pipe_owner(pipe_handle.as_raw_handle())?;
        let mut frame = Vec::with_capacity(8 + redacted.bytes.len());
        frame.extend_from_slice(&HANDSHAKE_MAGIC);
        frame.extend_from_slice(&HANDSHAKE_VERSION.to_le_bytes());
        frame.extend_from_slice(&(redacted.bytes.len() as u16).to_le_bytes());
        frame.extend_from_slice(&redacted.bytes);

        write_all_overlapped(
            pipe_handle.as_raw_handle(),
            io_event.as_raw_handle(),
            None,
            &frame,
            deadline,
            "timed out sending attach handshake",
        )?;

        let mut payload = [0u8; 18];
        let mut offset = 0usize;
        while offset < payload.len() {
            let n = read_some_overlapped(
                pipe_handle.as_raw_handle(),
                io_event.as_raw_handle(),
                None,
                &mut payload[offset..],
                deadline,
                "timed out receiving attach response frame",
            )?;
            if n == 0 {
                if offset >= 1 && payload[0] != ACK_STATUS_OK {
                    return Err(AttachError::AuthFailed("attach secret verification failed"));
                }
                return Err(AttachError::Protocol(format!(
                    "truncated attach response frame after {offset} of {} bytes",
                    payload.len()
                )));
            }
            offset += n;
            if offset >= 1 && payload[0] != ACK_STATUS_OK {
                return Err(AttachError::AuthFailed("attach secret verification failed"));
            }
        }

        let shm_size_u64 = crate::util::read_u64_le(&payload, 2)
            .ok_or_else(|| AttachError::Protocol("attach ack payload truncated".to_string()))?;
        let shm_size = usize::try_from(shm_size_u64)
            .map_err(|_| AttachError::Protocol("SHM size overflows usize".to_string()))?;
        let raw_handle_u64 = crate::util::read_u64_le(&payload, 10)
            .ok_or_else(|| AttachError::Protocol("attach ack payload truncated".to_string()))?;
        let raw_handle_usize = usize::try_from(raw_handle_u64)
            .map_err(|_| AttachError::Protocol("SHM handle overflows usize".to_string()))?;
        let raw_handle = raw_handle_usize as RawHandle;
        if raw_handle.is_null() || raw_handle == INVALID_HANDLE_VALUE {
            return Err(AttachError::Protocol(
                "server response contained invalid SHM handle".to_string(),
            ));
        }
        // SAFETY: `raw_handle` was duplicated into this process by `BrokerAttachServer`.
        let owned = unsafe { OwnedHandle::from_raw_handle(raw_handle) };
        Ok((owned, shm_size))
    }
}
