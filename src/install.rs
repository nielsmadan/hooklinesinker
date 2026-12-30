use crate::consumers::{ConsumerStore, RemoveOutcome};
use crate::hooks::HookManager;
use crate::persistence::{LockGuard, read_json_file, write_json_private, write_private_atomic};
use crate::processes::wait_with_deadline;
#[cfg(test)]
use crate::protocol::Capability;
use crate::protocol::{Agent, Consumer, VersionResponse};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_OUTPUT_CAP: u64 = 64 * 1024;
pub(crate) const MAX_SYMLINK_HOPS: usize = 40;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SemVer {
    major: u64,
    minor: u64,
    patch: u64,
}

impl SemVer {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        let mut parts = value.split('.');
        let major = parts.next()?.parse().ok()?;
        let minor = parts.next()?.parse().ok()?;
        let patch = parts.next()?.parse().ok()?;
        if parts.next().is_some() {
            return None;
        }
        Some(Self {
            major,
            minor,
            patch,
        })
    }
}

impl std::fmt::Display for SemVer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

pub(crate) struct Candidate {
    pub version: SemVer,
    pub protocol_major: u16,
    pub binary_path: PathBuf,
}

impl Candidate {
    pub(crate) fn current(binary_path: PathBuf) -> io::Result<Self> {
        let version = SemVer::parse(env!("CARGO_PKG_VERSION")).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "hooklinesinker's own CARGO_PKG_VERSION is not a valid semver",
            )
        })?;
        Ok(Self {
            version,
            protocol_major: crate::protocol::PROTOCOL_VERSION,
            binary_path,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InstalledVersion {
    pub active_version: String,
    pub protocol_major: u16,
    pub executable: PathBuf,
    pub owner_uid: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExecutableSource {
    Declared(Option<u32>),
    Private,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ActiveExecutable {
    pub path: PathBuf,
    pub source: ExecutableSource,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HookExecutables {
    pub active: ActiveExecutable,
    pub prior: Vec<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ExecutableChoice {
    Keep,
    Declare(PathBuf),
    Private,
}

#[derive(Serialize, Deserialize)]
struct Declaration {
    executable: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_uid: Option<u32>,
}

#[derive(Default, Serialize, Deserialize)]
struct ExecutableHistory {
    executables: Vec<PathBuf>,
}

struct ActiveVersion {
    version: SemVer,
    version_str: String,
    protocol_major: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UninstallOutcome {
    pub was_last_consumer: bool,
    pub leftover_hooks: Vec<String>,
}

pub(crate) struct InstallRoots {
    pub data: PathBuf,
    pub state: PathBuf,
}

pub(crate) struct Installer {
    data_root: PathBuf,
    // In the state root, so deleting the private copy under the data root cannot revert to it.
    declaration_path: PathBuf,
    history_path: PathBuf,
}

impl Installer {
    pub(crate) fn open(roots: InstallRoots) -> io::Result<Self> {
        crate::paths::ensure_private_dir(&roots.data)?;
        Ok(Self {
            data_root: roots.data,
            declaration_path: roots.state.join("executable.json"),
            history_path: roots.state.join("executable-history.json"),
        })
    }

    fn versions_dir(&self) -> PathBuf {
        self.data_root.join("versions")
    }

    fn bin_dir(&self) -> PathBuf {
        self.data_root.join("bin")
    }

    pub(crate) fn private_binary_path(&self) -> PathBuf {
        self.bin_dir().join("hooklinesinker")
    }

    fn active_version(&self) -> io::Result<Option<ActiveVersion>> {
        let target = match fs::read_link(self.private_binary_path()) {
            Ok(target) => target,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let version_str = target
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("malformed active symlink target: {}", target.display()),
                )
            })?
            .to_string();
        let version = SemVer::parse(&version_str).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("malformed active version directory name: {version_str}"),
            )
        })?;
        let protocol_major = self.read_protocol(&version_str)?;
        Ok(Some(ActiveVersion {
            version,
            version_str,
            protocol_major,
        }))
    }

    fn active_binary_is_usable(&self, active: &ActiveVersion) -> bool {
        is_executable_file(
            &self
                .versions_dir()
                .join(&active.version_str)
                .join("hooklinesinker"),
        )
    }

    pub(crate) fn active_executable(&self) -> io::Result<ActiveExecutable> {
        Ok(self.declared_executable()?.map_or_else(
            || ActiveExecutable {
                path: self.private_binary_path(),
                source: ExecutableSource::Private,
            },
            |declaration| ActiveExecutable {
                path: declaration.executable,
                source: ExecutableSource::Declared(declaration.owner_uid),
            },
        ))
    }

    pub(crate) fn hook_executables(&self) -> io::Result<HookExecutables> {
        // Read active before history: switches record superseded paths before updating executable.json.
        let active = self.active_executable()?;
        let prior = self.read_history()?;
        Ok(HookExecutables { active, prior })
    }

    fn has_declaration(&self) -> io::Result<bool> {
        match fs::symlink_metadata(&self.declaration_path) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn declared_executable(&self) -> io::Result<Option<Declaration>> {
        let Some(declaration) = read_json_file::<Declaration>(&self.declaration_path)? else {
            return Ok(None);
        };
        self.check_declaration_path(&self.declaration_path)?;
        if !declaration.executable.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{} declares a relative executable {}",
                    self.declaration_path.display(),
                    declaration.executable.display()
                ),
            ));
        }
        Ok(Some(declaration))
    }

    fn check_declaration_path(&self, path: &Path) -> io::Result<()> {
        check_trusted_path(path, None).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "refusing the declaration in {}: {error}",
                    self.declaration_path.display()
                ),
            )
        })
    }

    fn remove_declaration(&self) -> io::Result<()> {
        match fs::remove_file(&self.declaration_path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn read_history(&self) -> io::Result<Vec<PathBuf>> {
        let Some(history) = read_json_file::<ExecutableHistory>(&self.history_path)? else {
            return Ok(Vec::new());
        };
        check_trusted_path(&self.history_path, None).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "refusing the executable history in {}: {error}",
                    self.history_path.display()
                ),
            )
        })?;
        for executable in &history.executables {
            if !executable.is_absolute() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{} records a relative executable {}",
                        self.history_path.display(),
                        executable.display()
                    ),
                ));
            }
        }
        Ok(history.executables)
    }

    fn record_prior_executable(&self, executable: &Path) -> io::Result<()> {
        let mut executables = self.read_history()?;
        if executables.iter().any(|existing| existing == executable) {
            return Ok(());
        }
        executables.push(executable.to_path_buf());
        if let Some(parent) = self.history_path.parent() {
            crate::paths::ensure_private_dir(parent)?;
        }
        write_json_private(&self.history_path, &ExecutableHistory { executables })
    }

    fn remove_history(&self) -> io::Result<()> {
        match fs::remove_file(&self.history_path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn declare_locked(&self, path: &Path, protocol_major: u16) -> io::Result<InstalledVersion> {
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "a declared executable must be an absolute path, got {}",
                    path.display()
                ),
            ));
        }
        if let Some(parent) = self.declaration_path.parent() {
            crate::paths::ensure_private_dir(parent)?;
            self.check_declaration_path(parent)?;
        }
        let previous = match self.declared_executable() {
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                self.check_declaration_path(&self.declaration_path)?;
                None
            }
            result => result?,
        };
        let recorded_owner = previous
            .as_ref()
            .filter(|previous| previous.executable == path)
            .and_then(|previous| previous.owner_uid);
        let owner_uid = match recorded_owner {
            Some(uid) => Some(uid),
            None => executable_metadata(path)
                .map(|metadata| metadata_uid(&metadata))
                .ok_or_else(|| unusable_declared_error(path, &missing_executable()))?,
        };
        let declaration = Declaration {
            executable: path.to_path_buf(),
            owner_uid,
        };
        let installed = compatible_declared(&declaration, protocol_major)?;
        if let Some(previous) = previous
            && previous.executable != path
        {
            self.record_prior_executable(&previous.executable)?;
        }
        write_json_private(&self.declaration_path, &declaration)?;
        Ok(installed)
    }

    fn read_protocol(&self, version_str: &str) -> io::Result<u16> {
        let path = self.versions_dir().join(version_str).join("protocol");
        let text = fs::read_to_string(path)?;
        text.trim().parse().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("malformed protocol marker for version {version_str}"),
            )
        })
    }

    pub(crate) fn active_version_summary(&self) -> io::Result<Option<InstalledVersion>> {
        let guard = self.lock()?;
        if let Some(declaration) = self.declared_executable()? {
            drop(guard);
            return probe_declared(&declaration).map(Some);
        }
        let Some(active) = self.active_version()? else {
            return Ok(None);
        };
        if !self.active_binary_is_usable(&active) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "active hooklinesinker {} is missing or not executable",
                    active.version_str
                ),
            ));
        }
        Ok(Some(self.private_installed(
            active.version_str,
            active.protocol_major,
        )))
    }

    fn private_installed(&self, active_version: String, protocol_major: u16) -> InstalledVersion {
        InstalledVersion {
            active_version,
            protocol_major,
            executable: self.private_binary_path(),
            owner_uid: None,
        }
    }

    fn lock(&self) -> io::Result<LockGuard> {
        LockGuard::acquire(&self.data_root.join("install.lock"))
    }

    #[cfg(test)]
    pub(crate) fn install_candidate(&self, candidate: &Candidate) -> io::Result<InstalledVersion> {
        let _guard = self.lock()?;
        self.install_candidate_locked(candidate)
    }

    fn active_version_for_install(&self) -> io::Result<Option<ActiveVersion>> {
        match self.active_version() {
            // A dangling bin/hooklinesinker whose versions/<ver>/ directory or protocol marker
            // was removed is damaged state that activation should repair rather than aborting.
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            result => result,
        }
    }

    fn install_candidate_locked(&self, candidate: &Candidate) -> io::Result<InstalledVersion> {
        match self.active_version_for_install()? {
            None => self.activate(candidate),
            Some(active) => {
                if candidate.protocol_major != active.protocol_major {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "candidate protocol {} is incompatible with active protocol {}",
                            candidate.protocol_major, active.protocol_major
                        ),
                    ));
                }
                if !self.active_binary_is_usable(&active) || candidate.version > active.version {
                    self.activate(candidate)
                } else {
                    Ok(self.private_installed(active.version_str, active.protocol_major))
                }
            }
        }
    }

    fn activate(&self, candidate: &Candidate) -> io::Result<InstalledVersion> {
        let version_str = candidate.version.to_string();
        let version_dir = self.versions_dir().join(&version_str);
        crate::paths::ensure_private_dir(&self.versions_dir())?;
        crate::paths::ensure_private_dir(&version_dir)?;

        let target_binary = version_dir.join("hooklinesinker");
        copy_executable_and_fsync(&candidate.binary_path, &target_binary)?;

        let protocol_path = version_dir.join("protocol");
        write_private_atomic(
            &protocol_path,
            candidate.protocol_major.to_string().as_bytes(),
        )?;

        self.switch_symlink(&version_str)?;

        Ok(self.private_installed(version_str, candidate.protocol_major))
    }

    fn switch_symlink(&self, version_str: &str) -> io::Result<()> {
        let bin_dir = self.bin_dir();
        crate::paths::ensure_private_dir(&bin_dir)?;
        let target = Path::new("..")
            .join("versions")
            .join(version_str)
            .join("hooklinesinker");
        let tmp_link = bin_dir.join(format!(".hooklinesinker.tmp-{}", std::process::id()));
        let _ = fs::remove_file(&tmp_link);
        symlink(&target, &tmp_link)?;
        fs::rename(&tmp_link, self.private_binary_path())?;
        Ok(())
    }

    pub(crate) fn install_current(
        &self,
        consumers: &ConsumerStore,
        consumer: &Consumer,
        executable: &ExecutableChoice,
    ) -> io::Result<InstalledVersion> {
        consumer.validate()?;
        let current_exe = std::env::current_exe()?;
        let candidate = Candidate::current(current_exe)?;
        self.install_and_register(&candidate, consumers, consumer, executable)
    }

    fn install_and_register(
        &self,
        candidate: &Candidate,
        consumers: &ConsumerStore,
        consumer: &Consumer,
        executable: &ExecutableChoice,
    ) -> io::Result<InstalledVersion> {
        let _guard = self.lock()?;
        let installed = self.select_executable_locked(candidate, executable, Some(consumers))?;
        consumers.register(consumer).map_err(|error| {
            if matches!(executable, ExecutableChoice::Declare(_))
                && let Some(uid) = installed.owner_uid
            {
                io::Error::new(
                    error.kind(),
                    format!(
                        "{} was declared with owner UID {uid}. {error}",
                        installed.executable.display()
                    ),
                )
            } else {
                error
            }
        })?;
        Ok(installed)
    }

    fn ensure_compatible_shared_installation(
        &self,
        candidate: &Candidate,
        executable: &ExecutableChoice,
        consumers: Option<&ConsumerStore>,
    ) -> io::Result<()> {
        if !self.has_declaration()? {
            if let Some(active) = self.active_version_for_install()? {
                if active.protocol_major != candidate.protocol_major {
                    return Err(incompatible_protocol_error(
                        candidate.protocol_major,
                        active.protocol_major,
                    ));
                }
                if matches!(executable, ExecutableChoice::Keep) {
                    // Ordinary private installs establish the shared major without locking consumers.lock.
                    return Ok(());
                }
            }
            return check_registered_consumer_protocols(candidate.protocol_major, consumers)
                .map(|_| ());
        }

        let has_consumers =
            check_registered_consumer_protocols(candidate.protocol_major, consumers)?;
        if !has_consumers
            && let Ok(Some(declaration)) = self.declared_executable()
            && let Ok(installed) = probe_declared(&declaration)
            && installed.protocol_major != candidate.protocol_major
        {
            return Err(incompatible_protocol_error(
                candidate.protocol_major,
                installed.protocol_major,
            ));
        }
        Ok(())
    }

    fn select_executable_locked(
        &self,
        candidate: &Candidate,
        executable: &ExecutableChoice,
        consumers: Option<&ConsumerStore>,
    ) -> io::Result<InstalledVersion> {
        self.ensure_compatible_shared_installation(candidate, executable, consumers)?;
        match executable {
            ExecutableChoice::Declare(path) => self.declare_locked(path, candidate.protocol_major),
            ExecutableChoice::Private => {
                let installed = if self.has_declaration()? {
                    match self.active_version_for_install()? {
                        Some(active)
                            if active.protocol_major == candidate.protocol_major
                                && self.active_binary_is_usable(&active)
                                && candidate.version <= active.version =>
                        {
                            self.private_installed(active.version_str, active.protocol_major)
                        }
                        _ => self.activate(candidate)?,
                    }
                } else {
                    self.install_candidate_locked(candidate)?
                };
                if let Ok(Some(previous)) = self.declared_executable() {
                    self.record_prior_executable(&previous.executable)?;
                }
                self.remove_declaration()?;
                Ok(installed)
            }
            ExecutableChoice::Keep => self.declared_executable()?.map_or_else(
                || self.install_candidate_locked(candidate),
                |declaration| compatible_declared(&declaration, candidate.protocol_major),
            ),
        }
    }

    pub(crate) fn uninstall_consumer_with(
        &self,
        consumers: &ConsumerStore,
        name: &str,
        make_hooks: impl FnOnce(PathBuf) -> io::Result<HookManager>,
    ) -> io::Result<UninstallOutcome> {
        let _guard = self.lock()?;
        let registered = consumers.list()?;
        if !registered.iter().any(|consumer| consumer.name == name) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("consumer {name} is not registered"),
            ));
        }
        if registered.len() > 1 {
            let removed = consumers.remove(name)?;
            debug_assert_eq!(removed, RemoveOutcome::Removed);
            return Ok(UninstallOutcome {
                was_last_consumer: false,
                leftover_hooks: Vec::new(),
            });
        }

        let binary_path = self
            .active_executable()
            .map_or_else(|_| self.private_binary_path(), |active| active.path);
        let hooks = make_hooks(binary_path)?.with_prior_executables(self.read_history()?);
        self.teardown_last_consumer_locked(consumers, &hooks, name)
    }

    #[cfg(test)]
    pub(crate) fn uninstall_consumer(
        &self,
        consumers: &ConsumerStore,
        hooks: &HookManager,
        name: &str,
    ) -> io::Result<UninstallOutcome> {
        let _guard = self.lock()?;
        let registered = consumers.list()?;
        if !registered.iter().any(|consumer| consumer.name == name) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("consumer {name} is not registered"),
            ));
        }
        if registered.len() > 1 {
            let removed = consumers.remove(name)?;
            debug_assert_eq!(removed, RemoveOutcome::Removed);
            return Ok(UninstallOutcome {
                was_last_consumer: false,
                leftover_hooks: Vec::new(),
            });
        }
        self.teardown_last_consumer_locked(consumers, hooks, name)
    }

    fn teardown_last_consumer_locked(
        &self,
        consumers: &ConsumerStore,
        hooks: &HookManager,
        name: &str,
    ) -> io::Result<UninstallOutcome> {
        // Aborting mid-loop would leave earlier agents torn down, the consumer registered,
        // and every retry failing at the same agent, so collect refusals and finish.
        let mut leftover_hooks = Vec::new();
        for agent in Agent::ALL {
            match hooks.uninstall(agent) {
                Ok(status) if status.state == crate::hooks::HookState::Missing => {}
                Ok(status) => {
                    let reason = status
                        .reason
                        .map_or_default(|reason| format!(" ({reason})"));
                    leftover_hooks.push(format!(
                        "{} hooks remain {}{reason} at {}",
                        agent.as_str(),
                        status.state.as_str(),
                        status.path.display()
                    ));
                }
                Err(e) => {
                    leftover_hooks.push(format!(
                        "{} hooks could not be removed: {e}",
                        agent.as_str()
                    ));
                }
            }
        }

        match fs::remove_file(self.private_binary_path()) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        self.remove_declaration()?;
        self.remove_history()?;
        let removed = consumers.remove(name)?;
        debug_assert_eq!(removed, RemoveOutcome::Removed);

        Ok(UninstallOutcome {
            was_last_consumer: true,
            leftover_hooks,
        })
    }
}

#[cfg(unix)]
fn symlink(target: &Path, link: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(not(unix))]
fn symlink(_target: &Path, _link: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "hooklinesinker self-install requires a unix symlink-capable filesystem",
    ))
}

pub(crate) fn is_executable_file(path: &Path) -> bool {
    executable_metadata(path).is_some()
}

fn executable_metadata(path: &Path) -> Option<fs::Metadata> {
    let metadata = fs::metadata(path).ok()?;
    if !metadata.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return None;
        }
    }
    Some(metadata)
}

fn incompatible_protocol_error(candidate_protocol: u16, active_protocol: u16) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "candidate protocol {candidate_protocol} is incompatible with active protocol {active_protocol}"
        ),
    )
}

fn check_registered_consumer_protocols(
    candidate_protocol: u16,
    consumers: Option<&ConsumerStore>,
) -> io::Result<bool> {
    let Some(consumers) = consumers else {
        return Ok(false);
    };
    let protocols = consumers.registered_protocols()?;
    if let Some(&protocol) = protocols
        .iter()
        .find(|&&protocol| protocol != candidate_protocol)
    {
        return Err(incompatible_protocol_error(candidate_protocol, protocol));
    }
    Ok(!protocols.is_empty())
}

fn compatible_declared(
    declaration: &Declaration,
    protocol_major: u16,
) -> io::Result<InstalledVersion> {
    let installed = probe_declared(declaration)?;
    if installed.protocol_major != protocol_major {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "declared executable {} speaks protocol {}, incompatible with protocol {protocol_major}",
                declaration.executable.display(),
                installed.protocol_major
            ),
        ));
    }
    Ok(installed)
}

enum PendingComponent {
    RootDir,
    ParentDir,
    Normal(std::ffi::OsString),
}

fn push_components(stack: &mut Vec<PendingComponent>, path: &Path) {
    for comp in path.components().rev() {
        match comp {
            std::path::Component::RootDir => stack.push(PendingComponent::RootDir),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => stack.push(PendingComponent::ParentDir),
            std::path::Component::Normal(name) => {
                stack.push(PendingComponent::Normal(name.to_os_string()));
            }
            std::path::Component::Prefix(prefix) => {
                stack.push(PendingComponent::Normal(prefix.as_os_str().to_os_string()));
            }
        }
    }
}

fn check_trusted_path(path: &Path, owner_uid: Option<u32>) -> io::Result<()> {
    let start = std::path::absolute(path)?;
    let current_uid = current_effective_uid();
    let mut pending = Vec::new();
    push_components(&mut pending, &start);

    let mut current = PathBuf::new();
    let mut hops = 0usize;

    while let Some(comp) = pending.pop() {
        match comp {
            PendingComponent::RootDir => {
                current.clear();
                current.push(Path::new("/"));
            }
            PendingComponent::ParentDir => {
                current.pop();
            }
            PendingComponent::Normal(name) => {
                current.push(name);
            }
        }

        let metadata = fs::symlink_metadata(&current)?;
        let is_symlink = metadata.file_type().is_symlink();
        if !is_symlink
            && pending.is_empty()
            && let (Some(expected), Some(actual)) = (owner_uid, metadata_uid(&metadata))
            && expected != actual
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "executable owner changed from UID {expected} to UID {actual}. Restore the recorded owner or run install --consumer NAME --no-executable before declaring the new owner"
                ),
            ));
        }
        check_path_entry(&current, &metadata, current_uid, owner_uid)?;

        if is_symlink {
            hops += 1;
            if hops > MAX_SYMLINK_HOPS {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("too many symlink hops at {}", current.display()),
                ));
            }
            let target = fs::read_link(&current)?;
            if target.is_absolute() {
                current.clear();
            } else {
                current.pop();
            }
            push_components(&mut pending, &target);
        }
    }

    Ok(())
}

#[cfg(unix)]
fn current_effective_uid() -> Option<u32> {
    use std::sync::OnceLock;
    use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};

    static CURRENT_UID: OnceLock<Option<u32>> = OnceLock::new();
    *CURRENT_UID.get_or_init(|| {
        let mut system = System::new().ok()?;
        let pid = Pid::from_u32(std::process::id());
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing().with_user(UpdateKind::Always),
        );
        let process = system.process(pid)?;
        process
            .effective_user_id()
            .or_else(|| process.user_id())
            .map(|uid| **uid)
    })
}

#[cfg(not(unix))]
fn current_effective_uid() -> Option<u32> {
    None
}

fn check_path_entry(
    path: &Path,
    metadata: &fs::Metadata,
    current_uid: Option<u32>,
    owner_uid: Option<u32>,
) -> io::Result<()> {
    if let Some(uid) = metadata_uid(metadata)
        && uid != 0
        && current_uid != Some(uid)
        && owner_uid != Some(uid)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} is owned by untrusted UID {uid}", path.display()),
        ));
    }
    if writable_by_others(metadata) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} is writable by other users", path.display()),
        ));
    }
    Ok(())
}

#[cfg(unix)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "other platforms have no Unix file owner"
)]
fn metadata_uid(metadata: &fs::Metadata) -> Option<u32> {
    use std::os::unix::fs::MetadataExt;
    Some(metadata.uid())
}

#[cfg(not(unix))]
fn metadata_uid(_metadata: &fs::Metadata) -> Option<u32> {
    None
}

#[cfg(unix)]
fn writable_by_others(metadata: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    let mode = metadata.permissions().mode();
    // Sticky directories restrict replacement to the directory and entry owners.
    !metadata.file_type().is_symlink()
        && mode & 0o022 != 0
        && !(metadata.is_dir() && mode & 0o1000 != 0)
}

#[cfg(not(unix))]
fn writable_by_others(_metadata: &fs::Metadata) -> bool {
    false
}

fn missing_executable() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "missing or not an executable file")
}

pub(crate) fn check_declared(path: &Path, owner_uid: Option<u32>) -> io::Result<()> {
    if !is_executable_file(path) {
        return Err(missing_executable());
    }
    check_trusted_path(path, owner_uid)
}

fn unusable_declared_error(path: &Path, error: &io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!(
            "declared executable {} is not usable: {error}",
            path.display()
        ),
    )
}

fn probe_declared(declaration: &Declaration) -> io::Result<InstalledVersion> {
    probe_declared_within(
        &declaration.executable,
        declaration.owner_uid,
        PROBE_TIMEOUT,
    )
}

fn probe_declared_within(
    path: &Path,
    owner_uid: Option<u32>,
    timeout: Duration,
) -> io::Result<InstalledVersion> {
    let response = probe_executable(path, owner_uid, timeout)
        .map_err(|error| unusable_declared_error(path, &error))?;
    Ok(InstalledVersion {
        active_version: response.version,
        protocol_major: response.protocol,
        executable: path.to_path_buf(),
        owner_uid,
    })
}

fn probe_executable(
    path: &Path,
    owner_uid: Option<u32>,
    timeout: Duration,
) -> io::Result<VersionResponse> {
    let deadline = Instant::now() + timeout;
    let child = loop {
        check_declared(path, owner_uid)?;
        match Command::new(path)
            .args(["version", "--json"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
        {
            Err(error) if error.kind() == io::ErrorKind::ExecutableFileBusy => {
                // A concurrent fork can retain a writable descriptor until exec.
                let remaining = deadline.saturating_duration_since(Instant::now());
                std::thread::sleep(Duration::from_millis(10).min(remaining));
                if Instant::now() >= deadline {
                    return Err(error);
                }
            }
            result => break result?,
        }
    };
    let output = wait_with_deadline(child, deadline, PROBE_OUTPUT_CAP)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "version --json did not finish within {}ms",
                timeout.as_millis()
            ),
        )
    })?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "version --json exited with {}",
            output.status
        )));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("version --json printed no version envelope: {e}"),
        )
    })
}

fn copy_executable_and_fsync(src: &Path, dst: &Path) -> io::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_COPY_ID: AtomicU64 = AtomicU64::new(0);

    let mut source = File::open(src)?;
    let parent = dst.parent().unwrap_or_else(|| Path::new("."));
    let file_name = dst
        .file_name()
        .unwrap_or_else(|| std::ffi::OsStr::new("hooklinesinker"));

    let (tmp_path, mut file) = (|| -> io::Result<(PathBuf, File)> {
        for _ in 0..100 {
            let id = NEXT_COPY_ID.fetch_add(1, Ordering::Relaxed);
            let mut tmp_name = std::ffi::OsString::from(".");
            tmp_name.push(file_name);
            tmp_name.push(format!(".tmp-{}-{id}", std::process::id()));
            let tmp_path = parent.join(tmp_name);
            let mut options = fs::OpenOptions::new();
            options.create_new(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o755);
            }
            match options.open(&tmp_path) {
                Ok(file) => return Ok((tmp_path, file)),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("could not allocate a temporary file for {}", dst.display()),
        ))
    })()?;

    let result = (|| -> io::Result<()> {
        io::copy(&mut source, &mut file)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o755))?;
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, dst)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::{HookManager, HookRoots, HookState};

    fn temp_root(fixture: &Path, label: &str) -> PathBuf {
        tempfile::Builder::new()
            .prefix(&format!("{label}-"))
            .tempdir_in(fixture)
            .unwrap()
            .keep()
            .join("root")
    }

    fn fake_binary(fixture: &Path, version: &str) -> PathBuf {
        let path = temp_root(fixture, &format!("candidate-{version}")).join("hooklinesinker-src");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, format!("#!/bin/sh\n# candidate {version}\n")).unwrap();
        path
    }

    fn candidate(fixture: &Path, version: &str, protocol_major: u16) -> Candidate {
        Candidate {
            version: SemVer::parse(version).unwrap(),
            protocol_major,
            binary_path: fake_binary(fixture, version),
        }
    }

    fn installation(fixture: &Path) -> Installer {
        Installer::open(InstallRoots {
            data: temp_root(fixture, "installer"),
            state: temp_root(fixture, "installer-state"),
        })
        .unwrap()
    }

    fn reopen(install: &Installer) -> impl Fn() -> Installer + Send + 'static {
        let data = install.data_root.clone();
        let state = install.declaration_path.parent().unwrap().to_path_buf();
        move || {
            Installer::open(InstallRoots {
                data: data.clone(),
                state: state.clone(),
            })
            .unwrap()
        }
    }

    fn installation_with_active(fixture: &Path, version: &str, protocol_major: u16) -> Installer {
        let install = installation(fixture);
        install
            .install_candidate(&candidate(fixture, version, protocol_major))
            .unwrap();
        install
    }

    fn hook_manager_for(fixture: &Path, install: &Installer) -> HookManager {
        hook_manager_in(&temp_root(fixture, "hooks-for-uninstall"), install)
    }

    fn hook_manager_in(base: &Path, install: &Installer) -> HookManager {
        let executables = install.hook_executables().unwrap();
        HookManager::new(HookRoots {
            claude_dir: base.join("claude"),
            codex_dir: base.join("codex"),
            opencode_config_dir: base.join("opencode"),
            kilo_config_dir: base.join("kilo"),
            pi_agent_dir: base.join("pi"),
            factory_dir: base.join("factory"),
            qwen_config_dir: base.join("qwen"),
            kimi_code_dir: base.join("kimi-code"),
            goose_root: base.join("goose"),
            copilot_home: base.join("copilot"),
            binary_path: executables.active.path,
            home: base.join("home"),
        })
        .with_prior_executables(executables.prior)
    }

    fn deployed_binary(fixture: &Path, version: &str, protocol: u16) -> PathBuf {
        deployed_binary_named(fixture, "hooklinesinker", version, protocol)
    }

    fn deployed_binary_named(fixture: &Path, name: &str, version: &str, protocol: u16) -> PathBuf {
        deployed_script_named(
            fixture,
            name,
            &format!("echo '{{\"protocol\":{protocol},\"version\":\"{version}\"}}'"),
        )
    }

    fn deployed_script(fixture: &Path, body: &str) -> PathBuf {
        deployed_script_named(fixture, "hooklinesinker", body)
    }

    fn deployed_script_named(fixture: &Path, name: &str, body: &str) -> PathBuf {
        let path = temp_root(fixture, "deployed").join("opt/bin").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        set_mode(&path, 0o755);
        path
    }

    fn set_mode(path: &Path, mode: u32) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        }
    }

    fn declare(fixture: &Path, install: &Installer, path: &Path) -> io::Result<InstalledVersion> {
        install.select_executable_locked(
            &candidate(fixture, "0.1.0", 1),
            &ExecutableChoice::Declare(path.to_path_buf()),
            None,
        )
    }

    #[test]
    fn without_a_declaration_the_private_copy_is_active() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        assert_eq!(
            install.active_executable().unwrap(),
            ActiveExecutable {
                path: install.private_binary_path(),
                source: ExecutableSource::Private,
            }
        );
    }

    #[test]
    fn a_declared_executable_becomes_active_without_a_private_copy() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let deployed = deployed_binary(fixture, "1.6.0", 1);
        let owner_uid = metadata_uid(&fs::metadata(&deployed).unwrap());

        let installed = declare(fixture, &install, &deployed).unwrap();

        assert_eq!(installed.executable, deployed);
        assert_eq!(installed.active_version, "1.6.0");
        assert_eq!(
            install.active_executable().unwrap(),
            ActiveExecutable {
                path: deployed.clone(),
                source: ExecutableSource::Declared(owner_uid),
            }
        );
        assert_eq!(
            install.active_version_summary().unwrap(),
            Some(InstalledVersion {
                active_version: "1.6.0".into(),
                protocol_major: 1,
                executable: deployed,
                owner_uid,
            })
        );
        assert!(fs::symlink_metadata(install.private_binary_path()).is_err());
    }

    #[test]
    fn a_later_install_keeps_the_declared_executable() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let deployed = deployed_binary(fixture, "1.6.0", 1);
        declare(fixture, &install, &deployed).unwrap();

        let installed = install
            .select_executable_locked(
                &candidate(fixture, "9.0.0", 1),
                &ExecutableChoice::Keep,
                None,
            )
            .unwrap();

        assert_eq!(installed.executable, deployed);
        assert_eq!(install.active_executable().unwrap().path, deployed);
        assert!(fs::symlink_metadata(install.private_binary_path()).is_err());
    }

    #[test]
    fn choosing_the_private_copy_drops_the_declaration() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        declare(fixture, &install, &deployed_binary(fixture, "1.6.0", 1)).unwrap();

        let installed = install
            .select_executable_locked(
                &candidate(fixture, "0.3.0", 1),
                &ExecutableChoice::Private,
                None,
            )
            .unwrap();

        assert_eq!(installed.active_version, "0.3.0");
        assert_eq!(
            install.active_executable().unwrap(),
            ActiveExecutable {
                path: install.private_binary_path(),
                source: ExecutableSource::Private,
            }
        );
    }

    #[test]
    fn an_incompatible_or_unusable_executable_is_not_declared() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let incompatible = deployed_binary(fixture, "2.0.0", 2);
        let missing = temp_root(fixture, "missing").join("hooklinesinker");

        let refused = [
            declare(fixture, &install, &incompatible).unwrap_err(),
            declare(fixture, &install, &missing).unwrap_err(),
            declare(fixture, &install, Path::new("relative/hooklinesinker")).unwrap_err(),
        ];

        assert!(refused[0].to_string().contains("speaks protocol 2"));
        assert!(refused[1].to_string().contains("not usable"));
        assert!(refused[2].to_string().contains("absolute"));
        assert_eq!(
            install.active_executable().unwrap().source,
            ExecutableSource::Private
        );
    }

    #[test]
    fn a_declared_executable_that_disappears_fails_the_active_version() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let deployed = deployed_binary(fixture, "1.6.0", 1);
        declare(fixture, &install, &deployed).unwrap();
        fs::remove_file(&deployed).unwrap();

        let error = install.active_version_summary().unwrap_err();

        assert!(error.to_string().contains("not usable"), "{error}");
        let refused = install
            .select_executable_locked(
                &candidate(fixture, "9.0.0", 1),
                &ExecutableChoice::Keep,
                None,
            )
            .unwrap_err();
        assert!(refused.to_string().contains("not usable"), "{refused}");
    }

    #[test]
    fn hooks_pointing_at_the_declared_executable_are_installed() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        for agent in [Agent::Claude, Agent::Kimi] {
            let install = installation(fixture);
            let deployed = deployed_binary(fixture, "1.6.0", 1);
            let base = temp_root(fixture, "hooks-declared");
            hook_manager_in(&base, &install).install(agent).unwrap();
            declare(fixture, &install, &deployed).unwrap();
            let hooks = hook_manager_in(&base, &install);

            let before = hooks.status(agent).unwrap();
            hooks.install(agent).unwrap();
            let after = hooks.status(agent).unwrap();

            assert_eq!(
                (before.state, after.state),
                (HookState::Drifted, HookState::Installed),
                "{agent:?}"
            );
            assert!(
                after
                    .entries
                    .iter()
                    .all(|entry| entry.command.starts_with(&deployed.display().to_string())),
                "{agent:?} kept hooks for the private copy: {:?}",
                after.entries
            );
        }
    }

    #[test]
    fn switching_back_to_the_private_copy_leaves_one_kimi_hook_per_event() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        let base = temp_root(fixture, "hooks-kimi-switch");
        declare(fixture, &install, &deployed_binary(fixture, "1.6.0", 1)).unwrap();
        hook_manager_in(&base, &install)
            .install(Agent::Kimi)
            .unwrap();
        install
            .select_executable_locked(
                &candidate(fixture, "0.2.0", 1),
                &ExecutableChoice::Private,
                None,
            )
            .unwrap();
        let hooks = hook_manager_in(&base, &install);

        hooks.install(Agent::Kimi).unwrap();
        let uninstalled = hooks.uninstall(Agent::Kimi).unwrap();

        assert_eq!(uninstalled.state, HookState::Missing);
        assert!(
            !fs::read_to_string(base.join("kimi-code/config.toml"))
                .unwrap_or_default()
                .contains("hooklinesinker"),
        );
    }

    #[test]
    fn a_broken_declared_binary_names_why_it_is_unusable() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let not_executable = deployed_binary(fixture, "1.6.0", 1);
        set_mode(&not_executable, 0o644);
        let cases = [
            (not_executable, "missing or not an executable file"),
            (deployed_script(fixture, "exit 3"), "exited with"),
            (
                deployed_script(fixture, "echo nope"),
                "printed no version envelope",
            ),
        ];
        for (path, cause) in cases {
            let error = declare(fixture, &installation(fixture), &path).unwrap_err();
            assert!(error.to_string().contains("not usable"), "{error}");
            assert!(error.to_string().contains(cause), "{error}");
        }
    }

    #[test]
    fn the_probe_gives_up_at_its_deadline_even_when_a_child_keeps_stdout_open() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let hung = deployed_script(fixture, "sleep 5");
        let lingering = deployed_script(
            fixture,
            "(sleep 5) &\necho '{\"protocol\":1,\"version\":\"1.6.0\"}'",
        );
        for path in [hung, lingering] {
            let started = Instant::now();
            let error = probe_declared_within(&path, None, Duration::from_millis(300)).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
            assert!(started.elapsed() < Duration::from_secs(2));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_probe_retries_a_busy_executable_within_its_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let binary = deployed_binary(fixture, "1.6.0", 1);
        let writer = fs::OpenOptions::new().write(true).open(&binary).unwrap();
        let timeout = Duration::from_millis(100);
        let started = Instant::now();
        let error = probe_declared_within(&binary, None, timeout).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ExecutableFileBusy);
        let elapsed = started.elapsed();
        assert!(
            (timeout..Duration::from_secs(2)).contains(&elapsed),
            "{elapsed:?}"
        );

        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(writer);
        });
        let installed = probe_declared_within(&binary, None, Duration::from_secs(2));
        releaser.join().unwrap();
        assert_eq!(
            installed.unwrap(),
            InstalledVersion {
                active_version: "1.6.0".into(),
                protocol_major: 1,
                executable: binary,
                owner_uid: None,
            }
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_declared_binary_others_can_replace_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let deployed = deployed_binary(fixture, "1.6.0", 1);
        let bin_dir = deployed.parent().unwrap().to_path_buf();
        set_mode(&bin_dir, 0o775);
        let install = installation(fixture);

        let error = declare(fixture, &install, &deployed).unwrap_err();

        assert!(
            error.to_string().contains("writable by other users"),
            "{error}"
        );
        assert!(error.to_string().contains(&bin_dir.display().to_string()));
    }

    #[cfg(unix)]
    #[test]
    fn multi_hop_symlink_through_writable_directory_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let base = temp_root(fixture, "multihop-writable");
        let safe_dir = base.join("safe");
        let writable_dir = base.join("writable");
        fs::create_dir_all(&safe_dir).unwrap();
        fs::create_dir_all(&writable_dir).unwrap();
        set_mode(&safe_dir, 0o755);
        set_mode(&writable_dir, 0o777);

        let target = deployed_binary(fixture, "1.6.0", 1);
        let hop_b = writable_dir.join("hop-b");
        let hop_a = safe_dir.join("hop-a");
        symlink(&target, &hop_b).unwrap();
        symlink(&hop_b, &hop_a).unwrap();

        let install = installation(fixture);
        let error = declare(fixture, &install, &hop_a).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert!(
            error.to_string().contains("writable by other users"),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains(&writable_dir.display().to_string()),
            "{error}"
        );

        // Tightening the intermediate directory lets the clean multi-hop chain succeed.
        set_mode(&writable_dir, 0o755);
        let installed = declare(fixture, &install, &hop_a).unwrap();
        assert_eq!(installed.executable, hop_a);
    }

    #[cfg(unix)]
    #[test]
    fn the_recorded_owner_matches_the_resolved_symlink_target() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let base = temp_root(fixture, "symlink-owner");
        fs::create_dir_all(&base).unwrap();
        let link = base.join("hooklinesinker");
        let target = Path::new("/bin/sh");
        symlink(target, &link).unwrap();
        let owner_uid = metadata_uid(&fs::metadata(target).unwrap());

        check_declared(&link, owner_uid).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn foreign_uid_entries_in_sticky_directory_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let base = temp_root(fixture, "sticky-foreign-uid");
        let sticky_dir = base.join("sticky");
        fs::create_dir_all(&sticky_dir).unwrap();
        set_mode(&sticky_dir, 0o1777);
        let file = sticky_dir.join("hooklinesinker");
        fs::write(&file, "#!/bin/sh\n").unwrap();
        set_mode(&file, 0o755);
        let link = sticky_dir.join("link");
        symlink(&file, &link).unwrap();

        let me = current_effective_uid().expect("unix process has an effective uid");
        let other = me.wrapping_add(1).max(1);
        for path in [&sticky_dir, &file, &link] {
            let metadata = fs::symlink_metadata(path).unwrap();
            check_path_entry(path, &metadata, Some(me), None).unwrap();
            let error = check_path_entry(path, &metadata, Some(other), None).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            check_path_entry(path, &metadata, Some(other), Some(me)).unwrap();
        }

        // Root-owned system paths remain trusted for any non-root user.
        let root_meta = fs::symlink_metadata("/").unwrap();
        check_path_entry(Path::new("/"), &root_meta, Some(other), None).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn symlink_loop_is_bounded_and_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let base = temp_root(fixture, "symlink-loop");
        fs::create_dir_all(&base).unwrap();
        let a = base.join("a");
        let b = base.join("b");
        symlink(&b, &a).unwrap();
        symlink(&a, &b).unwrap();

        let error = check_trusted_path(&a, None).unwrap_err();
        assert!(error.to_string().contains("too many symlink hops"));
    }

    #[cfg(unix)]
    #[test]
    fn a_declaration_others_can_write_is_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        declare(fixture, &install, &deployed_binary(fixture, "1.6.0", 1)).unwrap();
        set_mode(&install.declaration_path, 0o622);

        let error = install.active_executable().unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }

    #[cfg(unix)]
    #[test]
    fn declaring_under_a_writable_state_ancestor_is_refused_without_writing_declaration() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let state_parent = temp_root(fixture, "writable-state-parent").join("state-parent");
        fs::create_dir_all(&state_parent).unwrap();
        set_mode(&state_parent, 0o775);
        let install = Installer::open(InstallRoots {
            data: temp_root(fixture, "writable-state-data"),
            state: state_parent.join("hooklinesinker"),
        })
        .unwrap();
        let deployed = deployed_binary(fixture, "1.6.0", 1);

        let error = declare(fixture, &install, &deployed).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert!(
            error.to_string().contains("writable by other users"),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains(&state_parent.display().to_string())
        );
        assert!(!install.declaration_path.exists());
        assert_eq!(
            install.active_executable().unwrap().source,
            ExecutableSource::Private
        );
    }

    #[test]
    fn a_refused_declaration_keeps_the_earlier_one() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let first = deployed_binary(fixture, "1.6.0", 1);
        declare(fixture, &install, &first).unwrap();

        declare(fixture, &install, &deployed_binary(fixture, "2.0.0", 2)).unwrap_err();

        assert_eq!(install.active_executable().unwrap().path, first);
    }

    #[test]
    fn declaring_an_executable_refuses_an_existing_incompatible_private_installation() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "2.0.0", 2);
        let compatible = deployed_binary(fixture, "1.6.0", 1);

        let error = declare(fixture, &install, &compatible).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("candidate protocol 1 is incompatible with active protocol 2"),
            "{error}"
        );
        assert!(!install.has_declaration().unwrap());
        assert_eq!(
            install.active_executable().unwrap(),
            ActiveExecutable {
                path: install.private_binary_path(),
                source: ExecutableSource::Private,
            }
        );
        assert_eq!(
            install
                .active_version_summary()
                .unwrap()
                .unwrap()
                .protocol_major,
            2
        );
    }

    #[test]
    fn declaring_or_switching_to_private_refuses_an_existing_incompatible_declaration() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let proto2 = deployed_binary(fixture, "2.0.0", 2);
        let owner_uid = metadata_uid(&fs::metadata(&proto2).unwrap());
        install
            .select_executable_locked(
                &candidate(fixture, "2.0.0", 2),
                &ExecutableChoice::Declare(proto2.clone()),
                None,
            )
            .unwrap();

        let declare_err =
            declare(fixture, &install, &deployed_binary(fixture, "1.6.0", 1)).unwrap_err();
        let private_err = install
            .select_executable_locked(
                &candidate(fixture, "1.6.0", 1),
                &ExecutableChoice::Private,
                None,
            )
            .unwrap_err();

        assert!(
            declare_err
                .to_string()
                .contains("candidate protocol 1 is incompatible with active protocol 2"),
            "{declare_err}"
        );
        assert!(
            private_err
                .to_string()
                .contains("candidate protocol 1 is incompatible with active protocol 2"),
            "{private_err}"
        );
        assert_eq!(
            install.active_executable().unwrap(),
            ActiveExecutable {
                path: proto2,
                source: ExecutableSource::Declared(owner_uid),
            }
        );
        assert!(fs::symlink_metadata(install.private_binary_path()).is_err());
    }

    #[test]
    fn inactive_private_copy_is_not_mistaken_for_the_declared_executable() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "2.0.0", 2);
        let first = deployed_binary(fixture, "1.6.0", 1);
        let second = deployed_binary(fixture, "1.7.0", 1);
        fs::create_dir_all(install.declaration_path.parent().unwrap()).unwrap();
        write_json_private(
            &install.declaration_path,
            &Declaration {
                executable: first.clone(),
                owner_uid: None,
            },
        )
        .unwrap();
        let consumers =
            ConsumerStore::open(temp_root(fixture, "consumers-inactive-private")).unwrap();
        consumers
            .register(&Consumer {
                name: "rollout".into(),
                protocol: 1,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();

        let installed = install
            .select_executable_locked(
                &candidate(fixture, "1.7.0", 1),
                &ExecutableChoice::Declare(second.clone()),
                Some(&consumers),
            )
            .unwrap();

        assert_eq!(installed.executable, second);
        assert_eq!(install.active_executable().unwrap().path, second);

        let private = install
            .select_executable_locked(
                &candidate(fixture, "1.7.0", 1),
                &ExecutableChoice::Private,
                Some(&consumers),
            )
            .unwrap();

        assert_eq!(private.active_version, "1.7.0");
        assert_eq!(private.protocol_major, 1);
        assert_eq!(
            install.active_executable().unwrap(),
            ActiveExecutable {
                path: install.private_binary_path(),
                source: ExecutableSource::Private,
            }
        );
        assert_eq!(
            install.hook_executables().unwrap().prior,
            vec![first, second]
        );
    }

    #[test]
    fn compatible_declaration_repairs_missing_broken_and_repointed_declarations() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        for mode in ["missing", "broken", "repointed"] {
            let install = installation(fixture);
            let state_root = temp_root(fixture, &format!("repair-{mode}"));
            let consumers = ConsumerStore::open(&state_root).unwrap();
            let consumer = Consumer {
                name: "rollout".into(),
                protocol: 1,
                capabilities: vec![Capability::Status],
                sink: None,
            };
            let initial = deployed_binary(fixture, "1.6.0", 1);
            install
                .install_current(
                    &consumers,
                    &consumer,
                    &ExecutableChoice::Declare(initial.clone()),
                )
                .unwrap();

            match mode {
                "missing" => fs::remove_file(&initial).unwrap(),
                "broken" => {
                    fs::write(&initial, "#!/bin/sh\nexit 3\n").unwrap();
                    set_mode(&initial, 0o755);
                }
                "repointed" => {
                    fs::write(
                        &initial,
                        "#!/bin/sh\necho '{\"protocol\":2,\"version\":\"2.0.0\"}'\n",
                    )
                    .unwrap();
                    set_mode(&initial, 0o755);
                }
                _ => unreachable!(),
            }

            let replacement = deployed_binary(fixture, "1.8.0", 1);
            let repaired = install
                .install_current(
                    &consumers,
                    &consumer,
                    &ExecutableChoice::Declare(replacement.clone()),
                )
                .unwrap();

            assert_eq!(repaired.executable, replacement, "{mode}");
            assert_eq!(
                install.active_executable().unwrap().path,
                replacement,
                "{mode}"
            );
        }
    }

    #[test]
    fn registered_incompatible_consumer_blocks_declaration_and_private_switch() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let state_root = temp_root(fixture, "consumers-proto2-block");
        let consumers = ConsumerStore::open(&state_root).unwrap();
        let proto2_consumer = state_root.join("consumers/proto2.json");
        fs::write(
            &proto2_consumer,
            r#"{"name":"proto2","protocol":2,"capabilities":["status"]}"#,
        )
        .unwrap();
        let proto1_consumer = Consumer {
            name: "proto1".into(),
            protocol: 1,
            capabilities: vec![Capability::Status],
            sink: None,
        };
        let compatible = deployed_binary(fixture, "1.8.0", 1);

        let declare_err = install
            .install_current(
                &consumers,
                &proto1_consumer,
                &ExecutableChoice::Declare(compatible),
            )
            .unwrap_err();
        let private_err = install
            .install_current(&consumers, &proto1_consumer, &ExecutableChoice::Private)
            .unwrap_err();

        assert!(
            declare_err
                .to_string()
                .contains("candidate protocol 1 is incompatible with active protocol 2"),
            "{declare_err}"
        );
        assert!(
            private_err
                .to_string()
                .contains("candidate protocol 1 is incompatible with active protocol 2"),
            "{private_err}"
        );
        assert!(proto2_consumer.exists());
        assert!(!state_root.join("consumers/proto1.json").exists());
        assert!(!install.has_declaration().unwrap());
        assert!(fs::symlink_metadata(install.private_binary_path()).is_err());
    }

    #[test]
    fn removing_one_of_two_consumers_keeps_the_declaration() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let deployed = deployed_binary(fixture, "1.6.0", 1);
        let owner_uid = metadata_uid(&fs::metadata(&deployed).unwrap());
        declare(fixture, &install, &deployed).unwrap();
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-declared-two")).unwrap();
        for name in ["rollout", "ringleader"] {
            consumers
                .register(&Consumer {
                    name: name.into(),
                    protocol: 1,
                    capabilities: vec![Capability::Status],
                    sink: None,
                })
                .unwrap();
        }

        install
            .uninstall_consumer(&consumers, &hook_manager_for(fixture, &install), "rollout")
            .unwrap();

        assert_eq!(
            install.active_executable().unwrap(),
            ActiveExecutable {
                path: deployed,
                source: ExecutableSource::Declared(owner_uid),
            }
        );
    }

    #[test]
    fn last_consumer_uninstall_drops_the_declaration() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        declare(fixture, &install, &deployed_binary(fixture, "1.6.0", 1)).unwrap();
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-declared")).unwrap();
        consumers
            .register(&Consumer {
                name: "rollout".into(),
                protocol: 1,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();
        let hooks = hook_manager_for(fixture, &install);

        install
            .uninstall_consumer(&consumers, &hooks, "rollout")
            .unwrap();

        assert_eq!(
            install.active_executable().unwrap().source,
            ExecutableSource::Private
        );
    }

    #[test]
    fn switching_declared_executables_across_backends_and_staggered_refreshes() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let base = temp_root(fixture, "hooks-declared-staggered");
        let first = deployed_binary_named(fixture, "hls-alpha", "1.6.0", 1);
        let second = deployed_binary_named(fixture, "hls-beta", "1.7.0", 1);
        let third = deployed_binary_named(fixture, "hls-gamma", "1.8.0", 1);

        let wave_one = [Agent::Claude, Agent::Cursor, Agent::Kimi];
        let wave_two = [Agent::Droid, Agent::Copilot, Agent::Antigravity];

        declare(fixture, &install, &first).unwrap();
        for agent in wave_one {
            assert_eq!(
                hook_manager_in(&base, &install)
                    .install(agent)
                    .unwrap()
                    .state,
                HookState::Installed,
                "{agent:?}"
            );
        }

        declare(fixture, &install, &second).unwrap();
        for agent in wave_two {
            assert_eq!(
                hook_manager_in(&base, &install)
                    .install(agent)
                    .unwrap()
                    .state,
                HookState::Installed,
                "{agent:?}"
            );
        }

        declare(fixture, &install, &third).unwrap();
        fs::remove_file(&first).unwrap();
        fs::remove_file(&second).unwrap();

        let hooks = hook_manager_in(&base, &install);
        for agent in wave_one.into_iter().chain(wave_two) {
            let before = hooks.status(agent).unwrap();
            assert_eq!(before.state, HookState::Drifted, "{agent:?}");
            let after = hooks.install(agent).unwrap();
            assert_eq!(after.state, HookState::Installed, "{agent:?}");
            assert!(
                after
                    .entries
                    .iter()
                    .all(|entry| entry.command.starts_with(&third.display().to_string())),
                "{agent:?} did not replace prior hook: {:?}",
                after.entries
            );
        }
    }

    #[test]
    fn returning_to_private_removes_declaration_for_older_readers_while_keeping_history() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let base = temp_root(fixture, "hooks-return-private");
        let deployed = deployed_binary_named(fixture, "hls-alpha", "1.6.0", 1);
        declare(fixture, &install, &deployed).unwrap();
        hook_manager_in(&base, &install)
            .install(Agent::Claude)
            .unwrap();

        install
            .select_executable_locked(
                &candidate(fixture, "0.3.0", 1),
                &ExecutableChoice::Private,
                None,
            )
            .unwrap();

        assert!(
            !install.declaration_path.exists(),
            "executable.json must be removed so older CLIs see private mode"
        );
        assert!(
            read_json_file::<Declaration>(&install.declaration_path)
                .unwrap()
                .is_none()
        );
        assert_eq!(install.hook_executables().unwrap().prior, vec![deployed]);

        let hooks = hook_manager_in(&base, &install);
        assert_eq!(
            hooks.status(Agent::Claude).unwrap().state,
            HookState::Drifted
        );
        let refreshed = hooks.install(Agent::Claude).unwrap();
        assert_eq!(refreshed.state, HookState::Installed);
        assert!(refreshed.entries.iter().all(|entry| {
            entry
                .command
                .starts_with(&install.private_binary_path().display().to_string())
        }));
    }

    #[test]
    fn last_consumer_uninstall_removes_prior_and_active_declared_hooks_and_clears_history() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let base = temp_root(fixture, "hooks-last-consumer-prior");
        let first = deployed_binary_named(fixture, "hls-alpha", "1.6.0", 1);
        let second = deployed_binary_named(fixture, "hls-beta", "1.7.0", 1);
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-last-prior")).unwrap();
        consumers
            .register(&Consumer {
                name: "rollout".into(),
                protocol: 1,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();

        declare(fixture, &install, &first).unwrap();
        let claude_path = base.join("claude/settings.json");
        fs::create_dir_all(claude_path.parent().unwrap()).unwrap();
        let foreign_same_basename = serde_json::json!({
            "hooks": [{
                "type": "command",
                "command": "/unrelated/hls-alpha ingest --agent claude --event Stop",
                "timeout": 5
            }]
        });
        fs::write(
            &claude_path,
            serde_json::json!({"hooks": {"Stop": [foreign_same_basename]}}).to_string(),
        )
        .unwrap();
        hook_manager_in(&base, &install)
            .install(Agent::Claude)
            .unwrap();

        declare(fixture, &install, &second).unwrap();
        hook_manager_in(&base, &install)
            .install(Agent::Kimi)
            .unwrap();

        let hooks = hook_manager_in(&base, &install);
        install
            .uninstall_consumer(&consumers, &hooks, "rollout")
            .unwrap();

        let claude_after: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
        assert_eq!(
            claude_after["hooks"]["Stop"],
            serde_json::json!([foreign_same_basename])
        );
        assert_eq!(
            hook_manager_in(&base, &install)
                .status(Agent::Kimi)
                .unwrap()
                .state,
            HookState::Missing
        );
        assert!(!install.declaration_path.exists());
        assert!(!install.history_path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_writable_or_relative_history_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let first = deployed_binary_named(fixture, "hls-alpha", "1.6.0", 1);
        let second = deployed_binary_named(fixture, "hls-beta", "1.7.0", 1);
        declare(fixture, &install, &first).unwrap();
        declare(fixture, &install, &second).unwrap();
        set_mode(&install.history_path, 0o622);

        let err = install.hook_executables().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        set_mode(&install.history_path, 0o600);
        fs::write(&install.history_path, r#"{"executables":["relative/hls"]}"#).unwrap();
        let err = install.hook_executables().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn unreadable_declaration_still_recovers_on_return_to_private_or_explicit_declare() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        fs::create_dir_all(install.declaration_path.parent().unwrap()).unwrap();
        fs::write(&install.declaration_path, "{").unwrap();

        let deployed = deployed_binary_named(fixture, "hls-recovered", "1.6.0", 1);
        let declared = declare(fixture, &install, &deployed).unwrap();
        assert_eq!(declared.executable, deployed);
        assert_eq!(install.active_executable().unwrap().path, deployed);
        assert_eq!(
            install.hook_executables().unwrap().prior,
            Vec::<PathBuf>::new()
        );

        fs::write(&install.declaration_path, "{").unwrap();
        let installed = install
            .select_executable_locked(
                &candidate(fixture, "0.3.0", 1),
                &ExecutableChoice::Private,
                None,
            )
            .unwrap();

        assert_eq!(installed.active_version, "0.3.0");
        assert!(!install.declaration_path.exists());
    }

    #[test]
    fn missing_install_activates_the_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let result = install
            .install_candidate(&candidate(fixture, "0.1.0", 1))
            .unwrap();
        assert_eq!(result.active_version, "0.1.0");
        assert_eq!(result.protocol_major, 1);
        assert!(install.private_binary_path().exists());
    }

    #[test]
    fn installing_the_same_version_again_is_a_no_op() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        let result = install
            .install_candidate(&candidate(fixture, "0.2.0", 1))
            .unwrap();
        assert_eq!(result.active_version, "0.2.0");
    }

    #[test]
    fn older_bundled_binary_never_downgrades_compatible_active_version() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        let result = install
            .install_candidate(&candidate(fixture, "0.1.0", 1))
            .unwrap();
        assert_eq!(result.active_version, "0.2.0");
    }

    #[test]
    fn a_damaged_active_binary_is_repaired_from_the_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        let candidate = candidate(fixture, "0.1.0", 1);
        let active_target = install.versions_dir().join("0.2.0").join("hooklinesinker");
        fs::remove_file(&active_target).unwrap();

        let result = install.install_candidate(&candidate).unwrap();
        assert_eq!(result.active_version, "0.1.0");
        assert_eq!(
            fs::read(install.private_binary_path()).unwrap(),
            fs::read(candidate.binary_path).unwrap()
        );
    }

    #[test]
    fn missing_version_dir_or_protocol_marker_is_repaired_from_the_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        for remove_whole_dir in [true, false] {
            let install = installation_with_active(fixture, "0.2.0", 1);
            let version_dir = install.versions_dir().join("0.2.0");
            if remove_whole_dir {
                fs::remove_dir_all(&version_dir).unwrap();
            } else {
                fs::remove_file(version_dir.join("protocol")).unwrap();
            }
            let replacement = candidate(fixture, "0.1.0", 1);

            let result = install
                .select_executable_locked(&replacement, &ExecutableChoice::Keep, None)
                .unwrap();
            assert_eq!(result.active_version, "0.1.0");
            assert_eq!(
                fs::read(install.private_binary_path()).unwrap(),
                fs::read(&replacement.binary_path).unwrap()
            );
        }
    }

    #[test]
    fn missing_active_binary_still_rejects_incompatible_protocol_major() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        let active_target = install.versions_dir().join("0.2.0").join("hooklinesinker");
        fs::remove_file(&active_target).unwrap();

        let error = install
            .install_candidate(&candidate(fixture, "0.3.0", 2))
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("incompatible"), "{error}");
        assert!(!install.versions_dir().join("0.3.0").exists());
    }

    #[test]
    fn newer_compatible_candidate_replaces_the_active_version() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        let result = install
            .install_candidate(&candidate(fixture, "0.3.0", 1))
            .unwrap();
        assert_eq!(result.active_version, "0.3.0");
    }

    #[test]
    fn incompatible_protocol_major_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.2.0", 1);
        let result = install.install_candidate(&candidate(fixture, "0.3.0", 2));
        assert!(result.is_err());
        let active = install
            .install_candidate(&candidate(fixture, "0.2.0", 1))
            .unwrap();
        assert_eq!(active.active_version, "0.2.0");
    }

    #[test]
    fn copy_executable_and_fsync_replaces_atomically_and_leaves_no_temp_files() {
        use std::io::Read;

        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();

        let dir = temp_root(fixture, "atomic-copy");
        fs::create_dir_all(&dir).unwrap();
        let src1 = dir.join("src1");
        let src2 = dir.join("src2");
        let dst = dir.join("hooklinesinker");
        fs::write(&src1, b"#!/bin/sh\necho v1\n").unwrap();
        fs::write(&src2, b"#!/bin/sh\necho v2-longer\n").unwrap();

        copy_executable_and_fsync(&src1, &dst).unwrap();
        let mut old_handle = File::open(&dst).unwrap();
        #[cfg(unix)]
        let old_ino = {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let meta = fs::metadata(&dst).unwrap();
            assert_eq!(meta.permissions().mode() & 0o777, 0o755);
            meta.ino()
        };

        copy_executable_and_fsync(&src2, &dst).unwrap();

        assert_eq!(fs::read(&dst).unwrap(), b"#!/bin/sh\necho v2-longer\n");
        let mut old_bytes = Vec::new();
        old_handle.read_to_end(&mut old_bytes).unwrap();
        assert_eq!(old_bytes, b"#!/bin/sh\necho v1\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let meta = fs::metadata(&dst).unwrap();
            assert_eq!(meta.permissions().mode() & 0o777, 0o755);
            assert_ne!(meta.ino(), old_ino);
        }

        // Failed copy leaves existing destination intact and leaves no temp files behind.
        let missing = dir.join("does-not-exist");
        assert_eq!(
            copy_executable_and_fsync(&missing, &dst)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(fs::read(&dst).unwrap(), b"#!/bin/sh\necho v2-longer\n");
        let leftover_temps: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains(".tmp-"))
            .collect();
        assert!(leftover_temps.is_empty(), "{leftover_temps:?}");
    }

    #[test]
    fn activation_switches_a_relative_symlink_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.4.0", 1);
        let link_meta = fs::symlink_metadata(install.private_binary_path()).unwrap();
        assert!(link_meta.file_type().is_symlink());
        let target = fs::read_link(install.private_binary_path()).unwrap();
        assert!(!target.is_absolute());
        assert_eq!(
            target,
            PathBuf::from("..")
                .join("versions")
                .join("0.4.0")
                .join("hooklinesinker")
        );

        install
            .install_candidate(&candidate(fixture, "0.5.0", 1))
            .unwrap();
        let target = fs::read_link(install.private_binary_path()).unwrap();
        assert_eq!(
            target,
            PathBuf::from("..")
                .join("versions")
                .join("0.5.0")
                .join("hooklinesinker")
        );
        assert!(
            install
                .versions_dir()
                .join("0.4.0")
                .join("hooklinesinker")
                .exists(),
            "the previous version directory must be kept for rollback"
        );
    }

    #[test]
    fn install_current_registers_the_consumer_only_after_activation() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-first")).unwrap();
        let consumer = Consumer {
            name: "juggler".to_string(),
            protocol: crate::protocol::PROTOCOL_VERSION,
            capabilities: vec![Capability::Status],
            sink: None,
        };
        install
            .install_current(&consumers, &consumer, &ExecutableChoice::Keep)
            .unwrap();
        assert!(install.private_binary_path().exists());
        assert_eq!(consumers.list().unwrap().len(), 1);
    }

    #[test]
    fn install_current_validates_the_consumer_before_activation() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-invalid")).unwrap();
        let consumer = Consumer {
            name: "Invalid".to_string(),
            protocol: crate::protocol::PROTOCOL_VERSION,
            capabilities: vec![Capability::Status],
            sink: None,
        };
        assert!(
            install
                .install_current(&consumers, &consumer, &ExecutableChoice::Keep)
                .is_err()
        );
        assert!(!install.private_binary_path().exists());
    }

    #[test]
    fn a_second_consumer_can_register_without_reactivating() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation(fixture);
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-second")).unwrap();
        install
            .install_current(
                &consumers,
                &Consumer {
                    name: "juggler".to_string(),
                    protocol: crate::protocol::PROTOCOL_VERSION,
                    capabilities: vec![Capability::Status],
                    sink: None,
                },
                &ExecutableChoice::Keep,
            )
            .unwrap();
        install
            .install_current(
                &consumers,
                &Consumer {
                    name: "ringleader".to_string(),
                    protocol: crate::protocol::PROTOCOL_VERSION,
                    capabilities: vec![Capability::Status],
                    sink: None,
                },
                &ExecutableChoice::Keep,
            )
            .unwrap();
        assert_eq!(consumers.list().unwrap().len(), 2);
    }

    #[test]
    fn uninstalling_one_of_two_consumers_keeps_the_active_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.6.0", 1);
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-uninstall-one")).unwrap();
        consumers
            .register(&Consumer {
                name: "juggler".to_string(),
                protocol: crate::protocol::PROTOCOL_VERSION,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();
        consumers
            .register(&Consumer {
                name: "ringleader".to_string(),
                protocol: crate::protocol::PROTOCOL_VERSION,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();
        let hooks = hook_manager_for(fixture, &install);

        let outcome = install
            .uninstall_consumer(&consumers, &hooks, "juggler")
            .unwrap();
        assert!(!outcome.was_last_consumer);
        assert!(install.private_binary_path().exists());
    }

    #[test]
    fn uninstalling_the_last_consumer_removes_hooks_then_the_symlink_but_keeps_versions() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.7.0", 1);
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-last")).unwrap();
        consumers
            .register(&Consumer {
                name: "juggler".to_string(),
                protocol: crate::protocol::PROTOCOL_VERSION,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();
        let hooks = hook_manager_for(fixture, &install);
        hooks.install(Agent::Claude).unwrap();

        let outcome = install
            .uninstall_consumer(&consumers, &hooks, "juggler")
            .unwrap();
        assert!(outcome.was_last_consumer);
        assert!(!install.private_binary_path().exists());
        assert!(
            install
                .versions_dir()
                .join("0.7.0")
                .join("hooklinesinker")
                .exists(),
            "version directories must survive last-consumer cleanup for repair/rollback"
        );
        let status = hooks.status(Agent::Claude).unwrap();
        assert_eq!(status.state, crate::hooks::HookState::Missing);
    }

    #[test]
    fn last_consumer_uninstall_removes_hooks_for_every_agent() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "0.7.0", 1);
        let consumers = ConsumerStore::open(temp_root(fixture, "consumers-all-hooks")).unwrap();
        consumers
            .register(&Consumer {
                name: "juggler".to_string(),
                protocol: crate::protocol::PROTOCOL_VERSION,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();
        let hooks = hook_manager_for(fixture, &install);
        let agents = [
            Agent::Claude,
            Agent::Codex,
            Agent::Opencode,
            Agent::Pi,
            Agent::Droid,
            Agent::Qwen,
            Agent::Kimi,
        ];
        for agent in agents {
            hooks.install(agent).unwrap();
        }

        install
            .uninstall_consumer(&consumers, &hooks, "juggler")
            .unwrap();

        for agent in agents {
            assert_eq!(hooks.status(agent).unwrap().state, HookState::Missing);
        }
        assert!(!install.private_binary_path().exists());
    }

    #[test]
    fn damaged_remaining_registration_preserves_shared_installation() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        for unreadable in [false, true] {
            let install = installation_with_active(fixture, "0.7.0", 1);
            let root = temp_root(fixture, "damaged-consumer");
            let consumers = ConsumerStore::open(root.clone()).unwrap();
            consumers
                .register(&Consumer {
                    name: "one".into(),
                    protocol: 1,
                    capabilities: vec![Capability::Status],
                    sink: None,
                })
                .unwrap();
            let remaining = root.join("consumers/two.json");
            if unreadable {
                fs::create_dir(&remaining).unwrap();
            } else {
                fs::write(&remaining, "{").unwrap();
            }
            let hooks = hook_manager_for(fixture, &install);
            hooks.install(Agent::Claude).unwrap();
            let error = install
                .uninstall_consumer(&consumers, &hooks, "one")
                .unwrap_err();
            assert!(error.to_string().contains("two.json"));
            assert!(remaining.exists());
            assert_eq!(
                install
                    .active_version_summary()
                    .unwrap()
                    .unwrap()
                    .active_version,
                "0.7.0"
            );
            assert_eq!(
                hooks.status(Agent::Claude).unwrap().state,
                crate::hooks::HookState::Installed
            );
        }
    }

    #[test]
    fn waiting_installer_rechecks_the_version_after_acquiring_the_lock() {
        use std::sync::mpsc;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "1.0.2", 1);
        let older = candidate(fixture, "1.0.3", 1);
        let newer = candidate(fixture, "1.0.4", 1);
        let guard = install.lock().unwrap();
        let open = reopen(&install);
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let installer = open();
            started_tx.send(()).unwrap();
            let result = installer.install_candidate(&older);
            done_tx.send(result).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let premature = done_rx.recv_timeout(Duration::from_millis(100));
        install.install_candidate_locked(&newer).unwrap();
        drop(guard);
        worker.join().unwrap();
        assert!(matches!(premature, Err(mpsc::RecvTimeoutError::Timeout)));
        assert_eq!(done_rx.recv().unwrap().unwrap().active_version, "1.0.4");
        assert_eq!(
            fs::read(install.private_binary_path()).unwrap(),
            fs::read(&newer.binary_path).unwrap()
        );
    }

    #[test]
    fn active_version_summary_waits_for_the_installation_transaction() {
        use std::sync::mpsc;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();

        let install = installation_with_active(fixture, "1.0.2", 1);
        let newer = candidate(fixture, "1.0.3", 1);
        let guard = install.lock().unwrap();
        let open = reopen(&install);
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            let installer = open();
            started_tx.send(()).unwrap();
            done_tx.send(installer.active_version_summary()).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let premature = done_rx.recv_timeout(Duration::from_millis(100));
        install.install_candidate_locked(&newer).unwrap();
        drop(guard);
        reader.join().unwrap();
        assert!(matches!(premature, Err(mpsc::RecvTimeoutError::Timeout)));
        assert_eq!(
            done_rx.recv().unwrap().unwrap(),
            Some(InstalledVersion {
                active_version: "1.0.3".into(),
                protocol_major: 1,
                executable: install.private_binary_path(),
                owner_uid: None,
            })
        );
    }

    #[test]
    fn install_current_keeps_registration_inside_the_uninstall_transaction() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();

        let install = installation_with_active(fixture, "0.0.1", crate::protocol::PROTOCOL_VERSION);
        let state_root = temp_root(fixture, "blocked-registration");
        let consumers = ConsumerStore::open(&state_root).unwrap();
        let existing = Consumer {
            name: "existing".into(),
            protocol: crate::protocol::PROTOCOL_VERSION,
            capabilities: vec![Capability::Status],
            sink: None,
        };
        consumers.register(&existing).unwrap();
        let registering = Consumer {
            name: "registering".into(),
            ..existing
        };
        let hooks = hook_manager_for(fixture, &install);
        hooks.install(Agent::Claude).unwrap();
        let upgrade = candidate(fixture, "1.0.0", crate::protocol::PROTOCOL_VERSION);
        let expected_binary = fs::read(&upgrade.binary_path).unwrap();
        let registration_guard = LockGuard::acquire(&state_root.join("consumers.lock")).unwrap();
        let open = reopen(&install);
        let registering_store = ConsumerStore::open(&state_root).unwrap();
        let installer = std::thread::spawn(move || {
            open().install_and_register(
                &upgrade,
                &registering_store,
                &registering,
                &ExecutableChoice::Keep,
            )
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match fs::read(install.private_binary_path()) {
                Ok(binary) if binary == expected_binary => break,
                Ok(_) => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::InvalidInput
                    ) => {}
                Err(e) => panic!("failed to inspect active binary: {e}"),
            }
            assert!(Instant::now() < deadline, "installation did not activate");
            std::thread::sleep(Duration::from_millis(5));
        }
        let lock = File::open(install.data_root.join("install.lock")).unwrap();
        let deadline = Instant::now() + Duration::from_millis(100);
        while Instant::now() < deadline {
            match lock.try_lock() {
                Err(fs::TryLockError::WouldBlock) => {}
                Err(fs::TryLockError::Error(e)) => {
                    panic!("failed to inspect installation lock: {e}")
                }
                Ok(()) => {
                    lock.unlock().unwrap();
                    panic!("installation lock released before consumer registration");
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        let open = reopen(&install);
        let removing_store = ConsumerStore::open(&state_root).unwrap();
        let uninstaller = std::thread::spawn(move || {
            let outcome = open().uninstall_consumer(&removing_store, &hooks, "existing");
            (outcome, hooks)
        });
        drop(registration_guard);
        assert_eq!(installer.join().unwrap().unwrap().active_version, "1.0.0");
        let (outcome, hooks) = uninstaller.join().unwrap();
        assert!(!outcome.unwrap().was_last_consumer);
        assert!(install.private_binary_path().exists());
        assert_eq!(consumers.list().unwrap()[0].name, "registering");
        assert_eq!(
            hooks.status(Agent::Claude).unwrap().state,
            crate::hooks::HookState::Installed
        );
    }

    #[test]
    fn uninstall_rechecks_consumers_after_acquiring_the_installation_lock() {
        use std::sync::mpsc;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path();
        let install = installation_with_active(fixture, "1.0.2", 1);
        let state_root = temp_root(fixture, "waiting-uninstall");
        let consumers = ConsumerStore::open(state_root.clone()).unwrap();
        consumers
            .register(&Consumer {
                name: "one".into(),
                protocol: 1,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();
        let hooks = hook_manager_for(fixture, &install);
        hooks.install(Agent::Claude).unwrap();
        let guard = install.lock().unwrap();
        let open = reopen(&install);
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let installer = open();
            let store = ConsumerStore::open(state_root).unwrap();
            started_tx.send(()).unwrap();
            let result = installer.uninstall_consumer(&store, &hooks, "one");
            done_tx.send((result, hooks)).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let premature = done_rx.recv_timeout(Duration::from_millis(100));
        consumers
            .register(&Consumer {
                name: "two".into(),
                protocol: 1,
                capabilities: vec![Capability::Status],
                sink: None,
            })
            .unwrap();
        drop(guard);
        worker.join().unwrap();
        assert!(matches!(premature, Err(mpsc::RecvTimeoutError::Timeout)));
        let (result, hooks) = done_rx.recv().unwrap();
        assert!(!result.unwrap().was_last_consumer);
        assert!(install.private_binary_path().exists());
        assert_eq!(
            hooks.status(Agent::Claude).unwrap().state,
            crate::hooks::HookState::Installed
        );
        assert_eq!(consumers.list().unwrap()[0].name, "two");
    }
}
