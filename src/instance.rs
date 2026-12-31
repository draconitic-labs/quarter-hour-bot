//! Single-instance lock.

use std::{
    fs::{self, File, OpenOptions},
    io,
    path::Path,
};

use fs2::FileExt;

pub struct InstanceLock {
    file: File,
}

impl InstanceLock {
    pub fn acquire(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(dir.join("harvest.lock"))?;
        file.try_lock_exclusive()
            .map_err(|error| io::Error::new(io::ErrorKind::AlreadyExists, error))?;
        Ok(Self { file })
    }
}

impl Drop for InstanceLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}
