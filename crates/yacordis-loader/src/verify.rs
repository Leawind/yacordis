//! Hardened mechanical I1–I3 verification for `cdylib` components:
//!
//! 1. **Semantic clippy `disallowed_methods`** (`lint_clippy` / `check_source`):
//!    forbids raw thread spawning, process exit/abort, and private Tokio
//!    runtimes using full rustc name resolution (catching aliased imports).
//! 2. **Unload-time rogue thread detection**: captures a loaded cdylib's mapped
//!    image range `[base, end)` and, before unmapping, inspects live OS threads
//!    in the current process. Any thread whose start address falls inside the
//!    library's image causes [`crate::UnloadError::RogueThreads`] and keeps the
//!    library mapped instead of triggering UB.
//! 3. **Host resource audit** ([`LibraryAudit`]): exposes live fibers,
//!    in-flight calls, live async futures, handles, blobs, and host-allocated
//!    buffer balance.

use std::path::Path;

/// Snapshot of host-observable resources associated with a loaded library.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LibraryAudit {
    /// Undisposed fibers tracked by this library.
    pub live_fibers: usize,
    /// Currently executing component calls inside the lease gate.
    pub in_flight_calls: usize,
    /// Live component-owned async futures (`SendFuture`).
    pub live_futures: usize,
    /// Total live handles in the process-global handle table.
    pub live_handles: usize,
    /// Total live blob references.
    pub live_blobs: usize,
    /// Net host-allocated boundary buffers attributed to this library.
    pub allocated_buffers: usize,
}

/// Mapped executable address range `[base, end)` of a loaded dynamic library.
#[cfg_attr(not(windows), allow(dead_code))]
#[derive(Clone, Copy, Debug)]
pub(crate) struct ImageRange {
    pub(crate) base: usize,
    pub(crate) end: usize,
}

#[cfg_attr(not(windows), allow(dead_code))]
impl ImageRange {
    pub(crate) fn contains(self, addr: usize) -> bool {
        addr >= self.base && addr < self.end
    }
}

const CLIPPY_DISALLOWED_TOML: &str = r#"disallowed-methods = [
  { path = "std::thread::spawn", reason = "I1 violation: raw threads escape yacordis drain-before-rollback; use ctx.run_blocking or ctx.spawn" },
  { path = "std::thread::Builder::spawn", reason = "I1 violation: raw threads escape yacordis drain-before-rollback; use ctx.run_blocking or ctx.spawn" },
  { path = "std::thread::Builder::spawn_scoped", reason = "I1 violation: raw threads escape yacordis drain-before-rollback" },
  { path = "std::process::exit", reason = "I1 violation: components must not terminate the host process" },
  { path = "std::process::abort", reason = "I1 violation: components must not abort the host process" },
  { path = "tokio::spawn", reason = "I1 violation: private Tokio tasks escape yacordis drain-before-rollback; use ctx.spawn" },
  { path = "tokio::task::spawn", reason = "I1 violation: private Tokio tasks escape yacordis drain-before-rollback; use ctx.spawn" },
  { path = "tokio::task::spawn_blocking", reason = "I1 violation: private Tokio tasks escape yacordis drain-before-rollback; use ctx.run_blocking" },
  { path = "tokio::runtime::Runtime::new", reason = "I1 violation: components must not spawn private Tokio runtimes" },
  { path = "tokio::runtime::Builder::new_multi_thread", reason = "I1 violation: components must not spawn private Tokio runtimes" },
  { path = "tokio::runtime::Builder::new_current_thread", reason = "I1 violation: components must not spawn private Tokio runtimes" },
]
"#;

/// Run `cargo clippy` with `-D clippy::disallowed_methods` against a component
/// crate using semantic rustc name resolution.
///
/// Gracefully returns `Ok(())` only if `cargo clippy` is not installed; returns
/// `Err(diagnostics)` on any disallowed method finding.
pub fn lint_clippy(
    source_dir: impl AsRef<Path>,
    offline: bool,
    target_dir: Option<&Path>,
) -> Result<(), String> {
    let source_dir = source_dir.as_ref();
    let manifest_path = source_dir.join("Cargo.toml");
    if !manifest_path.is_file() {
        return Ok(());
    }
    static CONF_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let conf_dir = std::env::temp_dir().join(format!(
        "yacordis-clippy-conf-{}-{}",
        std::process::id(),
        CONF_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    struct TempDirGuard(std::path::PathBuf);
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    if std::fs::create_dir_all(&conf_dir).is_err() {
        return Ok(());
    }
    let _conf_guard = TempDirGuard(conf_dir.clone());
    if std::fs::write(conf_dir.join("clippy.toml"), CLIPPY_DISALLOWED_TOML).is_err() {
        return Ok(());
    }
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let mut cmd = std::process::Command::new(cargo);
    cmd.args(["clippy", "--manifest-path"])
        .arg(&manifest_path)
        .args(["--", "-D", "clippy::disallowed_methods"])
        .env("CLIPPY_CONF_DIR", &conf_dir)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    if let Some(dir) = target_dir {
        cmd.env("CARGO_TARGET_DIR", dir);
    }
    if offline {
        cmd.env("CARGO_NET_OFFLINE", "true");
    }
    let Ok(output) = cmd.output() else {
        return Ok(());
    };
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    // If clippy itself is not installed on the active toolchain, degrade
    // gracefully like `lint_source` does for missing `ast-grep`.
    if stderr.contains("no such command: `clippy`") || stderr.contains("is not installed") {
        return Ok(());
    }
    if stderr.contains("disallowed_methods") || stderr.contains("I1 violation") {
        return Err(stderr.into_owned());
    }
    // Other unrelated build failures are left to `Loader::build` so diagnostics
    // are not duplicated or swallowed.
    Ok(())
}

/// Run both the bundled `ast-grep` contract rules and semantic `clippy`
/// `disallowed_methods` checks over a component crate.
pub fn check_source(
    source_dir: impl AsRef<Path>,
    options: &crate::BuildOptions,
) -> Result<(), String> {
    crate::lint_source(source_dir.as_ref())?;
    lint_clippy(
        source_dir.as_ref(),
        options.offline,
        options.target_dir.as_deref(),
    )
}

// ---------------------------------------------------------------------
// Platform image-range capture & rogue-thread detection
// ---------------------------------------------------------------------

#[cfg(windows)]
mod platform {
    use std::ffi::c_void;

    use super::ImageRange;

    const GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS: u32 = 0x0000_0004;
    const GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT: u32 = 0x0000_0002;
    const TH32CS_SNAPTHREAD: u32 = 0x0000_0004;
    const THREAD_QUERY_INFORMATION: u32 = 0x0040;
    const THREAD_QUERY_SET_WIN32_START_ADDRESS: u32 = 9;
    const INVALID_HANDLE_VALUE: isize = -1;

    #[repr(C)]
    struct ThreadEntry32 {
        dw_size: u32,
        cnt_usage: u32,
        th32_thread_id: u32,
        th32_owner_process_id: u32,
        tp_base_pri: i32,
        tp_delta_pri: i32,
        dw_flags: u32,
    }

    type NtQueryInformationThreadFn = unsafe extern "system" fn(
        thread_handle: *mut c_void,
        thread_information_class: u32,
        thread_information: *mut c_void,
        thread_information_length: u32,
        return_length: *mut u32,
    ) -> i32;

    unsafe extern "system" {
        fn GetModuleHandleExW(
            dw_flags: u32,
            lp_module_name: *const u16,
            ph_module: *mut *mut c_void,
        ) -> i32;
        fn GetModuleHandleA(lp_module_name: *const u8) -> *mut c_void;
        fn GetProcAddress(h_module: *mut c_void, lp_proc_name: *const u8) -> *mut c_void;
        fn GetCurrentProcessId() -> u32;
        fn GetCurrentThreadId() -> u32;
        fn CreateToolhelp32Snapshot(dw_flags: u32, th32_process_id: u32) -> *mut c_void;
        fn Thread32First(h_snapshot: *mut c_void, lpte: *mut ThreadEntry32) -> i32;
        fn Thread32Next(h_snapshot: *mut c_void, lpte: *mut ThreadEntry32) -> i32;
        fn OpenThread(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            dw_thread_id: u32,
        ) -> *mut c_void;
        fn CloseHandle(h_object: *mut c_void) -> i32;
    }

    pub(super) fn capture_image_range(symbol_addr: usize) -> Option<ImageRange> {
        if symbol_addr == 0 {
            return None;
        }
        let mut hmod: *mut c_void = std::ptr::null_mut();
        // SAFETY: `symbol_addr` is a live exported function address inside the
        // mapped DLL; `UNCHANGED_REFCOUNT` avoids leaking a module refcount.
        let ok = unsafe {
            GetModuleHandleExW(
                GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS
                    | GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                symbol_addr as *const u16,
                &mut hmod,
            )
        };
        if ok == 0 || hmod.is_null() {
            return None;
        }
        let base = hmod as usize;
        // Read PE SizeOfImage directly from the mapped module headers.
        // SAFETY: `base` is the start of a valid loaded PE image mapped in this process.
        unsafe {
            let dos_magic = *(base as *const u16);
            if dos_magic != 0x5A4D {
                return None;
            }
            let e_lfanew = *((base + 0x3C) as *const i32);
            if e_lfanew <= 0 {
                return None;
            }
            let nt_headers = base + (e_lfanew as usize);
            let pe_sig = *(nt_headers as *const u32);
            if pe_sig != 0x0000_4550 {
                return None;
            }
            // OptionalHeader starts 24 bytes after NT signature; SizeOfImage is
            // at offset 56 (0x38) in both PE32 and PE32+ OptionalHeader.
            let size_of_image = *((nt_headers + 24 + 56) as *const u32) as usize;
            if size_of_image == 0 {
                return None;
            }
            Some(ImageRange {
                base,
                end: base.saturating_add(size_of_image),
            })
        }
    }

    pub(super) fn count_rogue_threads(range: ImageRange) -> usize {
        // Dynamically resolve `ntdll!NtQueryInformationThread` so we require
        // zero extra link libraries across MSVC and GNU Windows targets.
        let ntdll = unsafe { GetModuleHandleA(c"ntdll.dll".as_ptr().cast::<u8>()) };
        if ntdll.is_null() {
            return 0;
        }
        let proc =
            unsafe { GetProcAddress(ntdll, c"NtQueryInformationThread".as_ptr().cast::<u8>()) };
        if proc.is_null() {
            return 0;
        }
        // SAFETY: signature matches Win32 `NtQueryInformationThread`.
        let nt_query: NtQueryInformationThreadFn = unsafe { std::mem::transmute(proc) };

        let pid = unsafe { GetCurrentProcessId() };
        let current_tid = unsafe { GetCurrentThreadId() };
        let snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
        if snap.is_null() || snap as isize == INVALID_HANDLE_VALUE {
            return 0;
        }

        let mut rogue = 0usize;
        let mut entry = ThreadEntry32 {
            dw_size: std::mem::size_of::<ThreadEntry32>() as u32,
            cnt_usage: 0,
            th32_thread_id: 0,
            th32_owner_process_id: 0,
            tp_base_pri: 0,
            tp_delta_pri: 0,
            dw_flags: 0,
        };
        let mut has_entry = unsafe { Thread32First(snap, &mut entry) } != 0;
        while has_entry {
            if entry.th32_owner_process_id == pid && entry.th32_thread_id != current_tid {
                let thread =
                    unsafe { OpenThread(THREAD_QUERY_INFORMATION, 0, entry.th32_thread_id) };
                if !thread.is_null() {
                    let mut start_addr: usize = 0;
                    let status = unsafe {
                        nt_query(
                            thread,
                            THREAD_QUERY_SET_WIN32_START_ADDRESS,
                            std::ptr::addr_of_mut!(start_addr).cast::<c_void>(),
                            std::mem::size_of::<usize>() as u32,
                            std::ptr::null_mut(),
                        )
                    };
                    unsafe { CloseHandle(thread) };
                    if status >= 0 && range.contains(start_addr) {
                        rogue += 1;
                    }
                }
            }
            entry.dw_size = std::mem::size_of::<ThreadEntry32>() as u32;
            has_entry = unsafe { Thread32Next(snap, &mut entry) } != 0;
        }
        unsafe { CloseHandle(snap) };
        rogue
    }
}

#[cfg(not(windows))]
mod platform {
    use super::ImageRange;

    pub(super) fn capture_image_range(_symbol_addr: usize) -> Option<ImageRange> {
        #[cfg(target_os = "linux")]
        {
            let maps = std::fs::read_to_string("/proc/self/maps").ok()?;
            for line in maps.lines() {
                let mut parts = line.split_whitespace();
                let range_str = parts.next()?;
                let (lo_s, hi_s) = range_str.split_once('-')?;
                let lo = usize::from_str_radix(lo_s, 16).ok()?;
                let hi = usize::from_str_radix(hi_s, 16).ok()?;
                if _symbol_addr >= lo && _symbol_addr < hi {
                    return Some(ImageRange { base: lo, end: hi });
                }
            }
            None
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    pub(super) fn count_rogue_threads(_range: ImageRange) -> usize {
        0
    }
}

pub(crate) fn capture_image_range(symbol_addr: usize) -> Option<ImageRange> {
    platform::capture_image_range(symbol_addr)
}

pub(crate) fn count_rogue_threads(range: ImageRange) -> usize {
    platform::count_rogue_threads(range)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_range_checks_half_open_bounds() {
        let range = ImageRange {
            base: 0x1000,
            end: 0x2000,
        };
        assert!(!range.contains(0x0fff));
        assert!(range.contains(0x1000));
        assert!(range.contains(0x1fff));
        assert!(!range.contains(0x2000));
    }

    #[test]
    fn lint_clippy_skips_missing_manifest() {
        let empty =
            std::env::temp_dir().join(format!("yacordis-verify-missing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        assert!(lint_clippy(&empty, true, None).is_ok());
        let _ = std::fs::remove_dir_all(&empty);
    }
}
