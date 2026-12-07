use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use serde::{Deserialize, Serialize};

use crate::cli::RepoType;
use crate::error::{AppError, AppResult};

const VERSION: u8 = 1;

pub struct BatchRetry {
    path: PathBuf,
    header: Vec<u8>,
    written: u64,
    receipts: Vec<Option<Receipt>>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Receipt {
    index: usize,
    file: Option<FileIdentity>,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
struct FileIdentity {
    volume: u64,
    id: u128,
    size: u64,
    modified_ns: i128,
}

impl BatchRetry {
    pub fn header(
        repo: &str,
        repo_type: RepoType,
        commit: &str,
        paths: &[&str],
    ) -> AppResult<Vec<u8>> {
        serde_json::to_vec(&(VERSION, repo, repo_type, commit, paths))
            .map_err(|error| AppError::json("could not encode batch identity", error))
    }

    pub fn load(path: PathBuf, header: Vec<u8>, count: usize) -> AppResult<Self> {
        let mut batch = Self {
            path,
            header,
            written: 0,
            receipts: vec![None; count],
        };
        let metadata = match fs::symlink_metadata(&batch.path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(batch),
            Err(error) => return Err(batch.io_error("inspect", error)),
        };
        if !metadata.is_file() {
            return Err(batch.invalid_record());
        }
        let bytes = fs::read(&batch.path).map_err(|error| batch.io_error("read", error))?;
        let mut lines = bytes.split_inclusive(|byte| *byte == b'\n');
        let first = lines.next().unwrap_or_default();
        let Some(header) = first.strip_suffix(b"\n") else {
            if batch.header.starts_with(first) {
                return Ok(batch);
            }
            return Err(batch.invalid_record());
        };
        if header != batch.header {
            return Err(batch.invalid_record());
        }
        batch.written = first.len() as u64;
        for line in lines {
            let Some(value) = line.strip_suffix(b"\n") else {
                // A partially written receipt cannot authorize skipping an installed file.
                break;
            };
            let receipt: Receipt =
                serde_json::from_slice(value).map_err(|_| batch.invalid_record())?;
            if receipt.index >= batch.receipts.len() {
                return Err(batch.invalid_record());
            }
            let index = receipt.index;
            batch.receipts[index] = Some(receipt);
            batch.written += line.len() as u64;
        }
        Ok(batch)
    }

    pub fn verify(&self, index: usize, destination: &Path) -> AppResult<Option<bool>> {
        let Some(receipt) = self.receipts.get(index).and_then(Option::as_ref) else {
            return Ok(None);
        };
        let Some(expected) = receipt.file.as_ref() else {
            return Ok(Some(false));
        };
        match fs::symlink_metadata(destination) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Ok(Some(false)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Some(false)),
            Err(error) => return Err(identity_error(destination, error)),
        }
        match File::open(destination).and_then(|file| FileIdentity::read(&file)) {
            Ok(actual) => Ok(Some(actual.as_ref() == Some(expected))),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) =>
            {
                Ok(Some(false))
            }
            Err(error) => Err(identity_error(destination, error)),
        }
    }

    pub fn has_receipt(&self, index: usize) -> bool {
        self.receipts.get(index).is_some_and(Option::is_some)
    }

    pub fn remember(&mut self, index: usize, path: &Path, file: &File) -> AppResult<()> {
        if index >= self.receipts.len() {
            return Err(self.invalid_record());
        }
        let receipt = Receipt {
            index,
            file: FileIdentity::read(file).map_err(|error| identity_error(path, error))?,
        };
        let mut line = serde_json::to_vec(&receipt).map_err(|error| {
            AppError::json("could not encode completed download receipt", error)
        })?;
        line.push(b'\n');
        let written = self
            .append(&line)
            .map_err(|error| self.io_error("write", error))?;
        self.written = written;
        self.receipts[index] = Some(receipt);
        Ok(())
    }

    fn append(&self, line: &[u8]) -> io::Result<u64> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(self.written == 0)
            .truncate(false)
            .open(&self.path)?;
        let length = file.metadata()?.len();
        if length < self.written {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "batch retry record shrank",
            ));
        }
        if length > self.written {
            file.set_len(self.written)?;
        }
        file.seek(SeekFrom::Start(self.written))?;
        if self.written == 0 {
            file.write_all(&self.header)?;
            file.write_all(b"\n")?;
        }
        file.write_all(line)?;
        file.sync_all()?;
        file.stream_position()
    }

    pub fn finish(&self) -> AppResult<()> {
        match fs::remove_file(&self.path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(self.io_error("remove", error)),
        }
    }

    fn invalid_record(&self) -> AppError {
        AppError::message(format!(
            "invalid batch retry record {}",
            self.path.display()
        ))
    }

    fn io_error(&self, action: &str, error: io::Error) -> AppError {
        AppError::io(
            format!(
                "could not {action} batch retry record {}",
                self.path.display()
            ),
            error,
        )
    }
}

fn identity_error(path: &Path, error: io::Error) -> AppError {
    AppError::io(
        format!("could not identify download {}", path.display()),
        error,
    )
}

impl FileIdentity {
    fn read(file: &File) -> io::Result<Option<Self>> {
        let metadata = file.metadata()?;
        let Some((volume, id)) = file_id(file, &metadata)? else {
            return Ok(None);
        };
        let modified = metadata.modified()?.duration_since(UNIX_EPOCH);
        let modified_ns = match modified {
            Ok(duration) => duration.as_nanos() as i128,
            Err(error) => -(error.duration().as_nanos() as i128),
        };
        Ok(Some(Self {
            volume,
            id,
            size: metadata.len(),
            modified_ns,
        }))
    }
}

#[cfg(unix)]
fn file_id(_file: &File, metadata: &Metadata) -> io::Result<Option<(u64, u128)>> {
    use std::os::unix::fs::MetadataExt;

    Ok((metadata.ino() != 0).then(|| (metadata.dev(), u128::from(metadata.ino()))))
}

#[cfg(windows)]
fn file_id(file: &File, _metadata: &Metadata) -> io::Result<Option<(u64, u128)>> {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;

    #[repr(C)]
    struct FileIdInfo {
        volume: u64,
        id: [u8; 16],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFileInformationByHandleEx(
            handle: *mut c_void,
            class: i32,
            out: *mut c_void,
            size: u32,
        ) -> i32;
    }

    const FILE_ID_INFO: i32 = 18;
    let mut info = FileIdInfo {
        volume: 0,
        id: [0; 16],
    };
    // SAFETY: The open handle and writable FILE_ID_INFO buffer are valid for the call.
    let success = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FILE_ID_INFO,
            (&raw mut info).cast(),
            size_of::<FileIdInfo>() as u32,
        )
    };
    if success == 0 {
        let error = io::Error::last_os_error();
        const ERROR_INVALID_FUNCTION: i32 = 1;
        const ERROR_NOT_SUPPORTED: i32 = 50;
        const ERROR_INVALID_PARAMETER: i32 = 87;
        return match error.raw_os_error() {
            Some(ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED | ERROR_INVALID_PARAMETER) => {
                Ok(None)
            }
            _ => Err(error),
        };
    }
    let id = u128::from_le_bytes(info.id);
    Ok((id != 0).then_some((info.volume, id)))
}

#[cfg(not(any(unix, windows)))]
fn file_id(_file: &File, _metadata: &Metadata) -> io::Result<Option<(u64, u128)>> {
    Ok(None)
}
