use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

pub(crate) struct DirectoryPermissions {
    path: PathBuf,
    original: Permissions,
}

impl DirectoryPermissions {
    pub(crate) fn set_mode(path: &Path, mode: u32) -> Self {
        let original = fs::metadata(path).unwrap().permissions();
        fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
        Self {
            path: path.to_path_buf(),
            original,
        }
    }
}

impl Drop for DirectoryPermissions {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.path, self.original.clone());
    }
}
