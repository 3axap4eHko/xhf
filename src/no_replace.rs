use std::io;
use std::path::Path;

#[cfg(unix)]
pub fn rename(source: &Path, destination: &Path) -> io::Result<()> {
    use std::fs;

    match rename_unix(source, destination) {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::Unsupported | io::ErrorKind::InvalidInput
            ) =>
        {
            fs::hard_link(source, destination)?;
            fs::remove_file(source)
        }
        result => result,
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_unix(source: &Path, destination: &Path) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let source = CString::new(source.as_os_str().as_bytes())?;
    let destination = CString::new(destination.as_os_str().as_bytes())?;
    rename_native(&source, &destination)
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn rename_unix(_source: &Path, _destination: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(target_os = "linux")]
fn rename_native(source: &std::ffi::CStr, destination: &std::ffi::CStr) -> io::Result<()> {
    use std::ffi::{c_long, c_ulong};

    unsafe extern "C" {
        fn syscall(number: c_long, ...) -> c_long;
    }

    const AT_FDCWD: c_long = -100;
    const RENAME_NOREPLACE: c_ulong = 1;
    let number = match std::env::consts::ARCH {
        "x86_64" if cfg!(target_pointer_width = "32") => 0x40000000 | 316,
        "x86_64" => 316,
        "x86" => 353,
        "arm" => 382,
        "aarch64" | "riscv64" => 276,
        _ => return Err(io::ErrorKind::Unsupported.into()),
    };

    // SAFETY: The selected syscall takes two directory descriptors, two live
    // pointers to NUL-terminated paths, and the rename flags, in this order.
    let result = unsafe {
        syscall(
            number,
            AT_FDCWD,
            source.as_ptr(),
            AT_FDCWD,
            destination.as_ptr(),
            RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(target_os = "macos")]
fn rename_native(source: &std::ffi::CStr, destination: &std::ffi::CStr) -> io::Result<()> {
    use std::ffi::{c_char, c_int, c_uint};

    unsafe extern "C" {
        fn renamex_np(source: *const c_char, destination: *const c_char, flags: c_uint) -> c_int;
    }

    const RENAME_EXCL: c_uint = 4;
    // SAFETY: Both pointers are valid NUL-terminated C strings for this call.
    if unsafe { renamex_np(source.as_ptr(), destination.as_ptr(), RENAME_EXCL) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(windows)]
pub fn rename(source: &Path, destination: &Path) -> io::Result<()> {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(source: *const u16, destination: *const u16, flags: u32) -> i32;
    }

    let source = windows_path(source)?;
    let destination = windows_path(destination)?;
    // SAFETY: Both pointers are valid NUL-terminated Windows paths for this call.
    if unsafe { MoveFileExW(source.as_ptr(), destination.as_ptr(), 0) } == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(windows)]
fn windows_path(path: &Path) -> io::Result<Vec<u16>> {
    use std::os::windows::ffi::OsStrExt;
    use std::path::{Component, Prefix};

    let absolute = std::path::absolute(path)?;
    let mut wide: Vec<u16> = absolute.as_os_str().encode_wide().collect();
    if wide.len() >= 248
        && let Some(Component::Prefix(component)) = absolute.components().next()
    {
        let (prefix, skip) = match component.kind() {
            Prefix::Disk(_) => (r"\\?\", 0),
            Prefix::UNC(_, _) => (r"\\?\UNC\", 2),
            _ => ("", 0),
        };
        wide = prefix
            .encode_utf16()
            .chain(wide.into_iter().skip(skip))
            .collect();
    }
    wide.push(0);
    Ok(wide)
}

#[cfg(not(any(unix, windows)))]
pub fn rename(_source: &Path, _destination: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}
