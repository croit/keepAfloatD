use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture(std::path::PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "kaf-snapshot-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn file(&self) -> std::path::PathBuf {
        self.0.join("config.yaml")
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn snapshot_preserves_bytes_and_accepts_the_exact_size_limit() {
    let fixture = Fixture::new();
    for bytes in [
        Vec::new(),
        b"configuration\n".to_vec(),
        vec![b' '; MAX_CONFIG_BYTES as usize],
    ] {
        std::fs::write(fixture.file(), &bytes).unwrap();
        assert_eq!(read_snapshot(&fixture.file()).unwrap(), bytes);
    }
}

#[test]
fn snapshot_rejects_missing_directory_and_oversized_sources() {
    let fixture = Fixture::new();
    assert_eq!(
        read_snapshot(&fixture.file()).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(
        read_snapshot(&fixture.0).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    File::create(fixture.file())
        .unwrap()
        .set_len(MAX_CONFIG_BYTES + 1)
        .unwrap();
    assert_eq!(
        read_snapshot(&fixture.file()).unwrap_err().kind(),
        io::ErrorKind::FileTooLarge
    );
}

#[test]
fn snapshot_rejects_a_file_changed_after_its_initial_metadata() {
    let fixture = Fixture::new();
    for new_bytes in [b"".as_slice(), b"longer than the initial file"] {
        std::fs::write(fixture.file(), b"before").unwrap();
        let file = File::open(fixture.file()).unwrap();
        let before = file.metadata().unwrap();
        std::fs::write(fixture.file(), new_bytes).unwrap();
        assert_eq!(
            read_open_file(&file, before).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }
}

#[test]
fn snapshot_caps_growth_after_its_initial_size_check() {
    let fixture = Fixture::new();
    std::fs::write(fixture.file(), b"before").unwrap();
    let file = File::open(fixture.file()).unwrap();
    let before = file.metadata().unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(fixture.file())
        .unwrap()
        .set_len(MAX_CONFIG_BYTES + 1)
        .unwrap();
    assert_eq!(
        read_open_file(&file, before).unwrap_err().kind(),
        io::ErrorKind::FileTooLarge
    );
}

#[cfg(unix)]
#[test]
fn snapshot_accepts_regular_symlinks_and_rejects_device_sources() {
    let fixture = Fixture::new();
    std::fs::write(fixture.file(), b"before").unwrap();
    let link = fixture.0.join("link.yaml");
    std::os::unix::fs::symlink(fixture.file(), &link).unwrap();
    assert_eq!(read_snapshot(&link).unwrap(), b"before");
    assert_eq!(
        read_snapshot(Path::new("/dev/null")).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}
