//! Shared, bounded file snapshots for initial loading and reload (#56).

use std::fs::{File, Metadata, OpenOptions};
use std::io::{self, Read};
use std::path::Path;
use std::time::Duration;

pub(crate) const READ_BUDGET: Duration = Duration::from_secs(2);
pub(crate) const MAX_CONFIG_BYTES: u64 = 4 * 1024 * 1024;

/// Call from a blocking worker: regular files on remote filesystems can still stall.
pub(crate) fn read_snapshot(path: &Path) -> io::Result<Vec<u8>> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let file = options.open(path)?;
    let before = file.metadata()?;
    if !before.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "configuration must be a regular file",
        ));
    }
    read_open_file(&file, before)
}

fn read_open_file(file: &File, before: Metadata) -> io::Result<Vec<u8>> {
    let too_large = || {
        io::Error::new(
            io::ErrorKind::FileTooLarge,
            "configuration exceeds the snapshot size limit",
        )
    };
    if before.len() > MAX_CONFIG_BYTES {
        return Err(too_large());
    }
    let mut raw = Vec::new();
    file.take(MAX_CONFIG_BYTES + 1).read_to_end(&mut raw)?;
    if raw.len() as u64 > MAX_CONFIG_BYTES {
        return Err(too_large());
    }
    let after = file.metadata()?;
    if before.len() != raw.len() as u64
        || before.len() != after.len()
        || before.modified().ok() != after.modified().ok()
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "configuration changed while reading",
        ));
    }
    Ok(raw)
}

#[cfg(test)]
#[path = "file_tests.rs"]
mod tests;
