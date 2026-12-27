use std::io;
use std::path::{Path, PathBuf};

pub(crate) fn state_root_with(
    xdg_state_home: Option<&str>,
    home: Option<&str>,
) -> io::Result<PathBuf> {
    if let Some(xdg) = xdg_state_home
        && !xdg.is_empty()
    {
        return absolute_root("XDG_STATE_HOME", xdg).map(|path| path.join("hooklinesinker"));
    }
    home_root(home).map(|path| path.join(".local/state/hooklinesinker"))
}

pub(crate) fn state_root() -> io::Result<PathBuf> {
    state_root_with(
        std::env::var("XDG_STATE_HOME").ok().as_deref(),
        std::env::var("HOME").ok().as_deref(),
    )
}

pub(crate) fn data_root_with(
    xdg_data_home: Option<&str>,
    home: Option<&str>,
) -> io::Result<PathBuf> {
    if let Some(xdg) = xdg_data_home
        && !xdg.is_empty()
    {
        return absolute_root("XDG_DATA_HOME", xdg).map(|path| path.join("hooklinesinker"));
    }
    home_root(home).map(|path| path.join(".local/share/hooklinesinker"))
}

pub(crate) fn data_root() -> io::Result<PathBuf> {
    data_root_with(
        std::env::var("XDG_DATA_HOME").ok().as_deref(),
        std::env::var("HOME").ok().as_deref(),
    )
}

pub(crate) fn home_dir() -> io::Result<PathBuf> {
    home_root(std::env::var("HOME").ok().as_deref())
}

pub(crate) fn absolute_env_path(name: &str) -> io::Result<Option<PathBuf>> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .map(|value| absolute_root(name, &value))
        .transpose()
}

fn home_root(home: Option<&str>) -> io::Result<PathBuf> {
    let home = home.filter(|value| !value.is_empty()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "HOME must name an absolute directory",
        )
    })?;
    absolute_root("HOME", home)
}

fn absolute_root(name: &str, value: &str) -> io::Result<PathBuf> {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be an absolute path, got {value:?}"),
        ))
    }
}

pub(crate) fn ensure_private_dir(path: &Path) -> io::Result<()> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    match create_private_leaf(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{} must be a private directory, not a symlink or file",
                path.display()
            ),
        ));
    }
    set_private_dir_mode(path)
}

#[cfg(unix)]
fn create_private_leaf(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new().mode(0o700).create(path)
}

#[cfg(not(unix))]
fn create_private_leaf(path: &Path) -> io::Result<()> {
    std::fs::DirBuilder::new().create(path)
}

#[cfg(unix)]
fn set_private_dir_mode(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn set_private_dir_mode(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xdg_state_home_wins_when_set() {
        let root = state_root_with(Some("/custom/state"), Some("/home/user")).unwrap();
        assert_eq!(root, PathBuf::from("/custom/state/hooklinesinker"));
    }

    #[test]
    fn empty_xdg_state_home_falls_back_to_home() {
        let root = state_root_with(Some(""), Some("/home/user")).unwrap();
        assert_eq!(
            root,
            PathBuf::from("/home/user/.local/state/hooklinesinker")
        );
    }

    #[test]
    fn missing_xdg_state_home_falls_back_to_home() {
        let root = state_root_with(None, Some("/home/user")).unwrap();
        assert_eq!(
            root,
            PathBuf::from("/home/user/.local/state/hooklinesinker")
        );
    }

    #[test]
    fn xdg_data_home_wins_when_set() {
        let root = data_root_with(Some("/custom/data"), Some("/home/user")).unwrap();
        assert_eq!(root, PathBuf::from("/custom/data/hooklinesinker"));
    }

    #[test]
    fn empty_xdg_data_home_falls_back_to_home() {
        let root = data_root_with(Some(""), Some("/home/user")).unwrap();
        assert_eq!(
            root,
            PathBuf::from("/home/user/.local/share/hooklinesinker")
        );
    }

    #[test]
    fn missing_xdg_data_home_falls_back_to_home() {
        let root = data_root_with(None, Some("/home/user")).unwrap();
        assert_eq!(
            root,
            PathBuf::from("/home/user/.local/share/hooklinesinker")
        );
    }

    #[test]
    fn relative_xdg_roots_are_rejected() {
        let error = state_root_with(Some("relative/state"), Some("/home/user")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("XDG_STATE_HOME"));

        let error = data_root_with(Some("relative/data"), Some("/home/user")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("XDG_DATA_HOME"));
    }

    #[test]
    fn missing_or_relative_home_is_rejected() {
        assert_eq!(
            state_root_with(None, None).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            data_root_with(None, Some("relative/home"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[cfg(unix)]
    #[test]
    fn ensure_private_dir_creates_0700_leaf_and_rejects_symlinks_and_files() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::temp_dir().join(format!(
            "hooklinesinker-paths-test-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&base).unwrap();

        let leaf = base.join("nested").join("private");
        ensure_private_dir(&leaf).unwrap();
        let meta = std::fs::symlink_metadata(&leaf).unwrap();
        assert!(meta.file_type().is_dir());
        assert!(!meta.file_type().is_symlink());
        assert_eq!(meta.permissions().mode() & 0o777, 0o700);

        std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_dir(&leaf).unwrap();
        assert_eq!(
            std::fs::symlink_metadata(&leaf)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        let target = base.join("target-dir");
        std::fs::create_dir(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = base.join("symlink-dir");
        symlink(&target, &link).unwrap();
        let err = ensure_private_dir(&link).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            std::fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o755,
            "refused symlink must not chmod its target"
        );

        let file = base.join("regular-file");
        std::fs::write(&file, b"hi").unwrap();
        let err = ensure_private_dir(&file).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let _ = std::fs::remove_dir_all(&base);
    }
}
