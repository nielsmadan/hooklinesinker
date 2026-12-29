use crate::agents::{HookTarget, profile};
#[cfg(test)]
use crate::events::native_event_specs;
use crate::events::{EventSpec, subscribed_event_specs};
use crate::install::{MAX_SYMLINK_HOPS, SemVer};
use crate::persistence::{LockGuard, write_preserving_atomic_if_unchanged, write_private_atomic};
use crate::processes::wait_with_deadline;
use crate::protocol::{Agent, Capability};
pub(crate) use crate::protocol::{HookEntry, HookState, HookStatus};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use toml_edit::{ArrayOfTables, DocumentMut, Item, Table, value as toml_value};

mod antigravity;
mod direct;

const MARKER_PREFIX: &str = "// hooklinesinker-generated protocol=";
const BIN_PLACEHOLDER: &str = "\"__HOOKLINESINKER_BIN__\"";
const BIN_EXPRESSION: &str = "join(homedir(), \"__HOOKLINESINKER_BIN__\")";

struct AdapterTemplate {
    source: &'static str,
    host: Option<PluginHost>,
    // The absolute rendering swaps these so it ships no import only `BIN_EXPRESSION` uses.
    home_imports: &'static str,
    absolute_imports: &'static str,
}

#[derive(Clone, Copy)]
enum PluginHost {
    OpenCode,
    Kilo,
}

impl PluginHost {
    fn config(self) -> Value {
        match self {
            Self::OpenCode => serde_json::json!({
                "agent": "opencode", "statuses": {"idle": "idle", "busy": "working", "retry": "working"},
                "backgroundEnv": "OPENCODE_EXPERIMENTAL_BACKGROUND_SUBAGENTS",
                "backgroundFallbackEnv": "OPENCODE_EXPERIMENTAL", "backgroundDefault": false,
                "compaction": "active", "disposal": "event"
            }),
            Self::Kilo => serde_json::json!({
                "agent": "kilo", "statuses": {"idle": "idle", "busy": "working", "retry": "working", "offline": "working", "scheduled": "idle"},
                "backgroundEnv": "KILO_EXPERIMENTAL_BACKGROUND_SUBAGENTS",
                "backgroundFallbackEnv": null, "backgroundDefault": true, "compaction": "complete", "disposal": "callback"
            }),
        }
    }
}

const OPENCODE_ADAPTER: AdapterTemplate = AdapterTemplate {
    host: Some(PluginHost::OpenCode),
    source: include_str!("../adapters/opencode-hooklinesinker.ts"),
    home_imports: "import { homedir } from \"node:os\";\nimport { join } from \"node:path\";\n",
    absolute_imports: "",
};

const KILO_ADAPTER: AdapterTemplate = AdapterTemplate {
    host: Some(PluginHost::Kilo),
    ..OPENCODE_ADAPTER
};

const PI_ADAPTER: AdapterTemplate = AdapterTemplate {
    host: None,
    source: include_str!("../adapters/pi-hooklinesinker.ts"),
    home_imports: "import { homedir, tmpdir } from \"node:os\";",
    absolute_imports: "import { tmpdir } from \"node:os\";",
};

fn empty_status(
    agent: Agent,
    state: HookState,
    path: &Path,
    reason: Option<&'static str>,
) -> HookStatus {
    HookStatus {
        agent,
        state,
        path: path.to_path_buf(),
        entries: Vec::new(),
        reason,
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HookRoots {
    pub claude_dir: PathBuf,
    pub codex_dir: PathBuf,
    pub opencode_config_dir: PathBuf,
    pub kilo_config_dir: PathBuf,
    pub pi_agent_dir: PathBuf,
    pub factory_dir: PathBuf,
    pub qwen_config_dir: PathBuf,
    pub kimi_code_dir: PathBuf,
    pub goose_root: PathBuf,
    pub copilot_home: PathBuf,
    pub binary_path: PathBuf,
    pub home: PathBuf,
}

impl HookRoots {
    pub(crate) fn from_env(binary_path: PathBuf) -> io::Result<Self> {
        let defaults = Self::under_home(crate::paths::home_dir()?, binary_path);
        let claude_dir = crate::paths::absolute_env_path("CLAUDE_CONFIG_DIR")?
            .unwrap_or_else(|| defaults.claude_dir.clone());
        let opencode_config_dir =
            if let Some(path) = crate::paths::absolute_env_path("OPENCODE_CONFIG_DIR")? {
                path
            } else if let Some(path) = crate::paths::absolute_env_path("XDG_CONFIG_HOME")? {
                path.join("opencode")
            } else {
                defaults.opencode_config_dir.clone()
            };
        let kilo_config_dir =
            if let Some(path) = crate::paths::absolute_env_path("KILO_CONFIG_DIR")? {
                path
            } else if let Some(path) = crate::paths::absolute_env_path("XDG_CONFIG_HOME")? {
                path.join("kilo")
            } else {
                defaults.kilo_config_dir.clone()
            };
        let pi_agent_dir = crate::paths::absolute_env_path("PI_CODING_AGENT_DIR")?
            .unwrap_or_else(|| defaults.pi_agent_dir.clone());
        let qwen_config_dir = crate::paths::absolute_env_path("QWEN_HOME")?
            .unwrap_or_else(|| defaults.qwen_config_dir.clone());
        let kimi_code_dir = crate::paths::absolute_env_path("KIMI_CODE_HOME")?
            .unwrap_or_else(|| defaults.kimi_code_dir.clone());
        let goose_root = std::env::var_os("GOOSE_PATH_ROOT")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .unwrap_or_else(|| defaults.goose_root.clone());
        let copilot_home = crate::paths::absolute_env_path("COPILOT_HOME")?
            .unwrap_or_else(|| defaults.copilot_home.clone());
        Ok(Self {
            claude_dir,
            opencode_config_dir,
            kilo_config_dir,
            pi_agent_dir,
            qwen_config_dir,
            kimi_code_dir,
            goose_root,
            copilot_home,
            ..defaults
        })
    }

    pub(crate) fn under_home(home: PathBuf, binary_path: PathBuf) -> Self {
        Self {
            claude_dir: home.join(".claude"),
            codex_dir: home.join(".codex"),
            opencode_config_dir: home.join(".config/opencode"),
            kilo_config_dir: home.join(".config/kilo"),
            pi_agent_dir: home.join(".pi/agent"),
            factory_dir: home.join(".factory"),
            qwen_config_dir: home.join(".qwen"),
            kimi_code_dir: home.join(".kimi-code"),
            goose_root: home.clone(),
            copilot_home: home.join(".copilot"),
            binary_path,
            home,
        }
    }
}

pub(crate) struct HookManager {
    roots: HookRoots,
    prior_executables: Vec<PathBuf>,
    claude_interrupt: Option<bool>,
}

enum HookBackend {
    Antigravity {
        path: PathBuf,
    },
    Direct {
        path: PathBuf,
    },
    Json {
        path: PathBuf,
        location: HooksLocation,
    },
    Toml {
        path: PathBuf,
    },
    TypeScript {
        path: PathBuf,
        legacy_path: Option<PathBuf>,
        template: &'static AdapterTemplate,
    },
}

impl HookManager {
    pub(crate) const fn new(roots: HookRoots) -> Self {
        Self {
            roots,
            prior_executables: Vec::new(),
            claude_interrupt: None,
        }
    }

    pub(crate) fn with_prior_executables(mut self, prior_executables: Vec<PathBuf>) -> Self {
        self.prior_executables = prior_executables;
        self
    }

    pub(crate) fn with_native_hook_support(mut self, agent: Agent) -> Self {
        if agent == Agent::Claude {
            self.claude_interrupt = claude_interrupt_support();
        }
        self
    }

    pub(crate) fn install(&self, agent: Agent) -> io::Result<HookStatus> {
        let backend = self.backend(agent);
        if let Some(info) = inspect_symlink(backend.path())? {
            if info.dangling {
                return Err(symlink_install_error(backend.path(), &info));
            }
            let current = self.status(agent)?;
            return match current.state {
                HookState::Unsupported => Ok(current),
                HookState::Installed => {
                    check_existing_parent_dir_safe(backend.path())?;
                    if let HookBackend::TypeScript { path, .. } = &backend
                        && is_group_or_world_writable(path)?
                    {
                        return Err(symlink_install_error(path, &info));
                    }
                    if let HookBackend::Json { path, location } = &backend
                        && json_has_legacy_handlers(path, *location)?
                    {
                        return Err(symlink_install_error(path, &info));
                    }
                    cleanup_legacy_adapter_if_needed(&backend)?;
                    Ok(current)
                }
                HookState::Drifted => {
                    if let HookBackend::TypeScript { path, .. } = &backend
                        && let Some(status) = unsupported_typescript_protocol(agent, path)?
                    {
                        return Ok(status);
                    }
                    Err(symlink_install_error(backend.path(), &info))
                }
                HookState::Missing => Err(symlink_install_error(backend.path(), &info)),
            };
        }
        ensure_safe_parent_dir(backend.path())?;
        let _guard = LockGuard::acquire_for(backend.path())?;
        let events = subscribed_event_specs(agent, Capability::ALL);
        match backend {
            HookBackend::Antigravity { path } => antigravity::reconcile(
                self.binary_location(),
                &path,
                &events,
                ReconcileMode::Install,
            ),
            HookBackend::Direct { path } => direct::reconcile(
                self.binary_location(),
                agent,
                &path,
                &events,
                ReconcileMode::Install,
            ),
            HookBackend::Json { path, location } => {
                self.json_hooks()
                    .reconcile(agent, &path, &events, ReconcileMode::Install, location)
            }
            HookBackend::Toml { path } => {
                self.toml_hooks()
                    .reconcile(agent, &path, &events, ReconcileMode::Install)
            }
            HookBackend::TypeScript {
                path,
                legacy_path,
                template,
            } => self
                .typescript_hooks()
                .install(agent, &path, template, legacy_path.as_deref()),
        }
    }

    pub(crate) fn status(&self, agent: Agent) -> io::Result<HookStatus> {
        let events = subscribed_event_specs(agent, Capability::ALL);
        match self.backend(agent) {
            HookBackend::Antigravity { path } => {
                antigravity::status(self.binary_location(), &path, &events)
            }
            HookBackend::Direct { path } => {
                direct::status(self.binary_location(), agent, &path, &events)
            }
            HookBackend::Json { path, location } => {
                self.json_hooks().status(agent, &path, &events, location)
            }
            HookBackend::Toml { path } => self.toml_hooks().status(agent, &path, &events),
            HookBackend::TypeScript { path, template, .. } => {
                self.typescript_hooks().status(agent, &path, template)
            }
        }
    }

    pub(crate) fn uninstall(&self, agent: Agent) -> io::Result<HookStatus> {
        let backend = self.backend(agent);
        if !path_exists_lstat(backend.path())? {
            cleanup_legacy_adapter_if_needed(&backend)?;
            return self.status(agent);
        }
        if let Some(info) = inspect_symlink(backend.path())? {
            if info.dangling {
                cleanup_legacy_adapter_if_needed(&backend)?;
                return self.status(agent);
            }
            let current = self.status(agent)?;
            return match current.state {
                HookState::Unsupported => Ok(current),
                HookState::Installed | HookState::Drifted => {
                    Err(symlink_uninstall_error(backend.path(), &info))
                }
                HookState::Missing => {
                    if let HookBackend::Json { path, location } = &backend
                        && json_has_legacy_handlers(path, *location)?
                    {
                        return Err(symlink_uninstall_error(path, &info));
                    }
                    cleanup_legacy_adapter_if_needed(&backend)?;
                    Ok(current)
                }
            };
        }
        let _guard = LockGuard::acquire_for(backend.path())?;
        let events = subscribed_event_specs(agent, Capability::ALL);
        match backend {
            HookBackend::Antigravity { path } => antigravity::reconcile(
                self.binary_location(),
                &path,
                &events,
                ReconcileMode::Uninstall,
            ),
            HookBackend::Direct { path } => direct::reconcile(
                self.binary_location(),
                agent,
                &path,
                &events,
                ReconcileMode::Uninstall,
            ),
            HookBackend::Json { path, location } => self.json_hooks().reconcile(
                agent,
                &path,
                &events,
                ReconcileMode::Uninstall,
                location,
            ),
            HookBackend::Toml { path } => {
                self.toml_hooks()
                    .reconcile(agent, &path, &events, ReconcileMode::Uninstall)
            }
            HookBackend::TypeScript {
                path,
                legacy_path,
                template,
            } => self
                .typescript_hooks()
                .uninstall(agent, &path, template, legacy_path.as_deref()),
        }
    }

    fn backend(&self, agent: Agent) -> HookBackend {
        match profile(agent).hook_target {
            HookTarget::AntigravityJson => HookBackend::Antigravity {
                path: self.roots.home.join(".gemini/config/hooks.json"),
            },
            HookTarget::CursorJson => HookBackend::Direct {
                path: self.roots.home.join(".cursor/hooks.json"),
            },
            HookTarget::CopilotJson => HookBackend::Direct {
                path: self.roots.copilot_home.join("hooks/hooklinesinker.json"),
            },
            HookTarget::ClaudeJson => HookBackend::Json {
                path: self.claude_settings_path(),
                location: HooksLocation::Nested("hooks"),
            },
            HookTarget::CodexJson => HookBackend::Json {
                path: self.codex_hooks_path(),
                location: HooksLocation::Nested("hooks"),
            },
            HookTarget::OpenCodeTypeScript => HookBackend::TypeScript {
                path: self.opencode_plugin_path(),
                legacy_path: Some(self.opencode_legacy_path()),
                template: &OPENCODE_ADAPTER,
            },
            HookTarget::KiloTypeScript => HookBackend::TypeScript {
                path: self.kilo_plugin_path(),
                legacy_path: None,
                template: &KILO_ADAPTER,
            },
            HookTarget::PiTypeScript => HookBackend::TypeScript {
                path: self.pi_extension_path(),
                legacy_path: Some(self.pi_legacy_path()),
                template: &PI_ADAPTER,
            },
            HookTarget::DroidJson => HookBackend::Json {
                path: self.droid_hooks_path(),
                location: HooksLocation::TopLevel,
            },
            HookTarget::QwenJson => HookBackend::Json {
                path: self.qwen_settings_path(),
                location: HooksLocation::Nested("hooks"),
            },
            HookTarget::GooseJson => HookBackend::Json {
                path: self
                    .roots
                    .goose_root
                    .join(".agents/plugins/hooklinesinker/hooks/hooks.json"),
                location: HooksLocation::Nested("hooks"),
            },
            HookTarget::DevinJson => HookBackend::Json {
                path: self.roots.home.join(".config/devin/config.json"),
                location: HooksLocation::Nested("hooks"),
            },
            HookTarget::KimiToml => HookBackend::Toml {
                path: self.kimi_config_path(),
            },
        }
    }

    fn claude_settings_path(&self) -> PathBuf {
        self.roots.claude_dir.join("settings.json")
    }

    fn codex_hooks_path(&self) -> PathBuf {
        self.roots.codex_dir.join("hooks.json")
    }

    fn opencode_plugin_path(&self) -> PathBuf {
        self.roots
            .opencode_config_dir
            .join("plugins")
            .join("hooklinesinker-opencode.ts")
    }

    fn kilo_plugin_path(&self) -> PathBuf {
        self.roots
            .kilo_config_dir
            .join("plugins/hooklinesinker-kilo.ts")
    }

    fn opencode_legacy_path(&self) -> PathBuf {
        self.roots
            .opencode_config_dir
            .join("plugins")
            .join("juggler-opencode.ts")
    }

    fn pi_extension_path(&self) -> PathBuf {
        self.roots
            .pi_agent_dir
            .join("extensions")
            .join("hooklinesinker-pi.ts")
    }

    fn pi_legacy_path(&self) -> PathBuf {
        self.roots
            .pi_agent_dir
            .join("extensions")
            .join("juggler-pi.ts")
    }

    fn droid_hooks_path(&self) -> PathBuf {
        self.roots.factory_dir.join("hooks.json")
    }

    fn qwen_settings_path(&self) -> PathBuf {
        self.roots.qwen_config_dir.join("settings.json")
    }

    fn kimi_config_path(&self) -> PathBuf {
        self.roots.kimi_code_dir.join("config.toml")
    }

    fn json_hooks(&self) -> JsonHooks<'_> {
        JsonHooks {
            binary: self.binary_location(),
            claude_interrupt: self.claude_interrupt,
        }
    }

    fn toml_hooks(&self) -> TomlHooks<'_> {
        TomlHooks {
            binary: self.binary_location(),
        }
    }

    fn typescript_hooks(&self) -> TypeScriptHooks<'_> {
        TypeScriptHooks {
            binary: self.binary_location(),
        }
    }

    fn binary_location(&self) -> BinaryLocation<'_> {
        BinaryLocation {
            path: &self.roots.binary_path,
            home: &self.roots.home,
            prior: &self.prior_executables,
        }
    }
}

impl HookBackend {
    fn path(&self) -> &Path {
        match self {
            Self::Antigravity { path }
            | Self::Direct { path }
            | Self::Json { path, .. }
            | Self::Toml { path }
            | Self::TypeScript { path, .. } => path,
        }
    }

    fn legacy_path(&self) -> Option<&Path> {
        match self {
            Self::TypeScript { legacy_path, .. } => legacy_path.as_deref(),
            _ => None,
        }
    }
}

fn path_exists_lstat(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

struct SymlinkInfo {
    target: PathBuf,
    dangling: bool,
}

fn inspect_symlink(path: &Path) -> io::Result<Option<SymlinkInfo>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if !meta.file_type().is_symlink() {
        return Ok(None);
    }
    let target = resolve_symlink_target(path)?;
    let dangling = match fs::metadata(path) {
        Ok(_) => false,
        Err(e) if e.kind() == io::ErrorKind::NotFound => true,
        Err(e) => return Err(e),
    };
    Ok(Some(SymlinkInfo { target, dangling }))
}

fn resolve_symlink_target(path: &Path) -> io::Result<PathBuf> {
    let mut current = path.to_path_buf();
    let mut visited = HashSet::new();
    visited.insert(current.clone());
    for _ in 0..MAX_SYMLINK_HOPS {
        let target = fs::read_link(&current)?;
        let next = if target.is_absolute() {
            target
        } else {
            current
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .map_or_else(|| target.clone(), |parent| parent.join(&target))
        };
        match fs::symlink_metadata(&next) {
            Ok(meta) if meta.file_type().is_symlink() => {
                if !visited.insert(next.clone()) {
                    return Err(symlink_loop_error(path));
                }
                current = next;
            }
            _ => return Ok(next),
        }
    }
    Err(symlink_loop_error(path))
}

fn symlink_loop_error(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "{} is a symlink loop or exceeds {MAX_SYMLINK_HOPS} hops; refusing to modify it",
            path.display()
        ),
    )
}

fn symlink_install_error(path: &Path, info: &SymlinkInfo) -> io::Error {
    let message = if info.dangling {
        format!(
            "{} is a dangling symlink to {}; refusing to replace it — update or repair the managed source and reapply through your dotfile manager",
            path.display(),
            info.target.display()
        )
    } else {
        format!(
            "{} is a symlink to {}; refusing to modify it — update the managed source and reapply through your dotfile manager",
            path.display(),
            info.target.display()
        )
    };
    io::Error::new(io::ErrorKind::Unsupported, message)
}

fn symlink_write_error(path: &Path, info: &SymlinkInfo) -> io::Error {
    let message = if info.dangling {
        format!(
            "{} is a dangling symlink to {}; refusing to replace it — update or repair the managed source and reapply through your dotfile manager",
            path.display(),
            info.target.display()
        )
    } else {
        format!(
            "{} is a symlink to {}; refusing to modify it — update the managed source and reapply through your dotfile manager",
            path.display(),
            info.target.display()
        )
    };
    io::Error::new(io::ErrorKind::Unsupported, message)
}

fn symlink_uninstall_error(path: &Path, info: &SymlinkInfo) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "{} is a symlink to {}; refusing to modify it while hooks remain — remove the hooks in the managed source and reapply through your dotfile manager",
            path.display(),
            info.target.display()
        ),
    )
}

fn symlink_legacy_error(path: &Path, info: &SymlinkInfo) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "{} is a symlink to {}; refusing to remove legacy adapter — remove it in the managed source and reapply through your dotfile manager",
            path.display(),
            info.target.display()
        ),
    )
}

fn cleanup_legacy_adapter_if_needed(backend: &HookBackend) -> io::Result<()> {
    let Some(legacy_path) = backend.legacy_path() else {
        return Ok(());
    };
    if let Some(info) = inspect_symlink(legacy_path)? {
        if !info.dangling && is_recognized_legacy_adapter(legacy_path)? {
            return Err(symlink_legacy_error(legacy_path, &info));
        }
        return Ok(());
    }
    if is_recognized_legacy_adapter(legacy_path)? {
        let _guard = LockGuard::acquire_for(backend.path())?;
        remove_legacy_generated_file(legacy_path)?;
    }
    Ok(())
}

fn check_legacy_symlink_blocker(legacy_path: Option<&Path>) -> io::Result<()> {
    let Some(legacy_path) = legacy_path else {
        return Ok(());
    };
    if let Some(info) = inspect_symlink(legacy_path)?
        && !info.dangling
        && is_recognized_legacy_adapter(legacy_path)?
    {
        return Err(symlink_legacy_error(legacy_path, &info));
    }
    Ok(())
}

fn unsupported_typescript_protocol(agent: Agent, path: &Path) -> io::Result<Option<HookStatus>> {
    let bytes = fs::read(path)?;
    let Ok(text) = String::from_utf8(bytes) else {
        return Ok(Some(empty_status(
            agent,
            HookState::Unsupported,
            path,
            Some("the file is not valid UTF-8"),
        )));
    };
    if file_protocol(&text) != Some(crate::protocol::PROTOCOL_VERSION) {
        return Ok(Some(empty_status(
            agent,
            HookState::Unsupported,
            path,
            Some("the file was generated for a different protocol version"),
        )));
    }
    Ok(None)
}

fn json_has_legacy_handlers(path: &Path, location: HooksLocation) -> io::Result<bool> {
    let Some(root) = read_json_root(path)? else {
        return Ok(false);
    };
    let hooks = match location {
        HooksLocation::Nested(key) => match root.get(key) {
            Some(Value::Object(map)) => map,
            _ => return Ok(false),
        },
        HooksLocation::TopLevel => &root,
    };
    Ok(hooks.values().any(|value| {
        value.as_array().is_some_and(|groups| {
            groups.iter().any(|group| {
                group
                    .get("hooks")
                    .and_then(Value::as_array)
                    .is_some_and(|handlers| {
                        handlers
                            .iter()
                            .filter_map(handler_command)
                            .any(is_legacy_command)
                    })
            })
        })
    }))
}

// A home-relative spelling of the active binary is as installed as the absolute one where
// the host expands it: a shell for commands, `homedir()` for adapters.
#[derive(Clone, Copy)]
struct BinaryLocation<'a> {
    path: &'a Path,
    home: &'a Path,
    prior: &'a [PathBuf],
}

fn claude_interrupt_support() -> Option<bool> {
    let path = std::env::var_os("PATH")?;
    let deadline = Instant::now() + Duration::from_secs(1);
    let child = Command::new("claude")
        .arg("--version")
        .env_clear()
        .env("PATH", path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let output = wait_with_deadline(child, deadline, 1024).ok()??;
    if !output.status.success() {
        return None;
    }
    let version = std::str::from_utf8(&output.stdout)
        .ok()?
        .split_whitespace()
        .next()
        .and_then(SemVer::parse)?;
    Some(version >= SemVer::parse("2.1.335")?)
}

struct JsonHooks<'a> {
    binary: BinaryLocation<'a>,
    claude_interrupt: Option<bool>,
}

impl JsonHooks<'_> {
    fn wants_event(&self, agent: Agent, spec: &EventSpec, groups: &[Value]) -> bool {
        if agent == Agent::Claude && spec.name == "Interrupt" {
            return self
                .claude_interrupt
                .unwrap_or_else(|| owned_handler_count(groups, self.binary, agent, spec.name) > 0);
        }
        true
    }

    fn reconcile(
        &self,
        agent: Agent,
        path: &Path,
        events: &[EventSpec],
        mode: ReconcileMode,
        location: HooksLocation,
    ) -> io::Result<HookStatus> {
        let original_bytes = read_optional_bytes(path)?;
        if original_bytes.is_none() && matches!(mode, ReconcileMode::Uninstall) {
            return Ok(empty_status(agent, HookState::Missing, path, None));
        }
        let original_root = original_bytes
            .as_deref()
            .map(|bytes| parse_json_root(path, bytes))
            .transpose()?
            .unwrap_or_default();
        if matches!(mode, ReconcileMode::Uninstall)
            && matches!(location, HooksLocation::Nested(key) if !original_root.contains_key(key))
        {
            return Ok(empty_status(agent, HookState::Missing, path, None));
        }
        let mut root = original_root.clone();

        let Some(hooks) = hook_map_mut(&mut root, location) else {
            return Ok(empty_status(
                agent,
                HookState::Unsupported,
                path,
                Some("the hooks key is not an object"),
            ));
        };

        if managed_event_shape_is_unsupported(hooks, events) {
            return Ok(empty_status(
                agent,
                HookState::Unsupported,
                path,
                Some("a managed event's value is not an array"),
            ));
        }

        let emptied_by_legacy = remove_legacy_handlers(hooks);
        reconcile_managed_events(
            hooks,
            events,
            self.binary,
            agent,
            &emptied_by_legacy,
            |spec, groups| {
                matches!(mode, ReconcileMode::Install) && self.wants_event(agent, spec, groups)
            },
        );
        if root == original_root {
            return self.status(agent, path, events, location);
        }
        let mut bytes = serde_json::to_vec_pretty(&Value::Object(root))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        bytes.push(b'\n');
        write_agent_config(path, original_bytes.as_deref(), &bytes)?;

        self.status(agent, path, events, location)
    }

    fn status(
        &self,
        agent: Agent,
        path: &Path,
        events: &[EventSpec],
        location: HooksLocation,
    ) -> io::Result<HookStatus> {
        let Some(root) = read_json_root(path)? else {
            return Ok(empty_status(agent, HookState::Missing, path, None));
        };

        let hooks = match location {
            HooksLocation::Nested(key) => match root.get(key) {
                None => {
                    return Ok(empty_status(agent, HookState::Missing, path, None));
                }
                Some(Value::Object(map)) => map,
                Some(_) => {
                    return Ok(empty_status(
                        agent,
                        HookState::Unsupported,
                        path,
                        Some("the hooks key is not an object"),
                    ));
                }
            },
            HooksLocation::TopLevel => &root,
        };

        if managed_event_shape_is_unsupported(hooks, events) {
            return Ok(empty_status(
                agent,
                HookState::Unsupported,
                path,
                Some("a managed event's value is not an array"),
            ));
        }

        let mut entries = Vec::new();
        let mut installed = true;
        let mut any_owned_handler = false;

        for spec in events {
            let groups = match hooks.get(spec.name) {
                Some(Value::Array(groups)) => groups.as_slice(),
                _ => &[],
            };
            for (index, group) in groups.iter().enumerate() {
                if let Some(command) = owned_group_command(group, self.binary, agent, spec.name) {
                    entries.push(HookEntry {
                        event: spec.name.to_string(),
                        group_index: index,
                        command: command.to_string(),
                    });
                }
            }
            let owned = owned_handler_count(groups, self.binary, agent, spec.name);
            any_owned_handler |= owned > 0;
            installed &= if self.wants_event(agent, spec, groups) {
                event_is_installed(groups, spec, self.binary, agent)
            } else {
                owned == 0
            };
        }

        let state = if installed {
            HookState::Installed
        } else if any_owned_handler {
            HookState::Drifted
        } else {
            HookState::Missing
        };

        Ok(HookStatus {
            agent,
            state,
            path: path.to_path_buf(),
            entries,
            reason: None,
        })
    }
}

struct TomlHooks<'a> {
    binary: BinaryLocation<'a>,
}

impl TomlHooks<'_> {
    // Kimi rejects the entire config if any hook entry is malformed.
    fn reconcile(
        &self,
        agent: Agent,
        path: &Path,
        events: &[EventSpec],
        mode: ReconcileMode,
    ) -> io::Result<HookStatus> {
        let existing = match fs::read_to_string(path) {
            Ok(text) => Some(text),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if existing.is_none() && matches!(mode, ReconcileMode::Uninstall) {
            return Ok(empty_status(agent, HookState::Missing, path, None));
        }
        if matches!(mode, ReconcileMode::Install) {
            let current = self.status(agent, path, events)?;
            if current.state == HookState::Installed {
                ensure_safe_parent_dir(path)?;
                return Ok(current);
            }
        }

        let mut doc = parse_toml_document(path, existing.as_deref().unwrap_or(""))?;

        if let Some(item) = doc.get("hooks")
            && !item.is_array_of_tables()
        {
            return Ok(empty_status(
                agent,
                HookState::Unsupported,
                path,
                Some("the hooks key is not an array of tables"),
            ));
        }

        let mut kept = ArrayOfTables::new();
        let mut any_found = false;
        if let Some(item) = doc.get("hooks") {
            let array = item
                .as_array_of_tables()
                .expect("non-array-of-tables shape rejected above");
            for table in array {
                let command = table.get("command").and_then(Item::as_str);
                let is_ours = command.is_some_and(|command| {
                    events.iter().any(|spec| {
                        matches!(
                            classify_command(command, self.binary, agent, spec.name),
                            GroupOwnership::Ours { .. }
                        )
                    })
                });
                if is_ours {
                    any_found = true;
                } else {
                    kept.push(table.clone());
                }
            }
        }

        let should_write = match mode {
            ReconcileMode::Uninstall => {
                if any_found {
                    if kept.is_empty() {
                        doc.remove("hooks");
                    } else {
                        doc["hooks"] = Item::ArrayOfTables(kept);
                    }
                }
                any_found
            }
            ReconcileMode::Install => {
                for spec in events {
                    kept.push(kimi_hook_table(self.binary.path, agent, spec));
                }
                doc["hooks"] = Item::ArrayOfTables(kept);
                true
            }
        };

        if should_write {
            let rendered = doc.to_string();
            parse_toml_document(path, &rendered)?;
            write_agent_config(
                path,
                existing.as_deref().map(str::as_bytes),
                rendered.as_bytes(),
            )?;
            let on_disk = fs::read_to_string(path)?;
            parse_toml_document(path, &on_disk)?;
        }

        self.status(agent, path, events)
    }

    fn status(&self, agent: Agent, path: &Path, events: &[EventSpec]) -> io::Result<HookStatus> {
        let text = match fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Ok(empty_status(agent, HookState::Missing, path, None));
            }
            Err(e) => return Err(e),
        };
        let doc = parse_toml_document(path, &text)?;

        let array = match doc.get("hooks") {
            None => {
                return Ok(empty_status(agent, HookState::Missing, path, None));
            }
            Some(item) => match item.as_array_of_tables() {
                Some(array) => array,
                None => {
                    return Ok(empty_status(
                        agent,
                        HookState::Unsupported,
                        path,
                        Some("the hooks key is not an array of tables"),
                    ));
                }
            },
        };

        let mut entries = Vec::new();
        let mut installed_events: HashSet<&str> = HashSet::new();
        for spec in events {
            let canonical = canonical_command(self.binary.path, agent, spec.name);
            let mut owned_count = 0;
            let mut exact_count = 0;
            for (index, table) in array.iter().enumerate() {
                let Some(command) = table.get("command").and_then(Item::as_str) else {
                    continue;
                };
                let GroupOwnership::Ours { exact } =
                    classify_command(command, self.binary, agent, spec.name)
                else {
                    continue;
                };
                owned_count += 1;
                if exact && kimi_table_is_exact(table, spec, &canonical) {
                    exact_count += 1;
                }
                entries.push(HookEntry {
                    event: spec.name.to_string(),
                    group_index: index,
                    command: command.to_string(),
                });
            }
            if owned_count == 1 && exact_count == 1 {
                installed_events.insert(spec.name);
            }
        }

        let state = if !events.is_empty() && installed_events.len() == events.len() {
            HookState::Installed
        } else if !entries.is_empty() {
            HookState::Drifted
        } else {
            HookState::Missing
        };

        Ok(HookStatus {
            agent,
            state,
            path: path.to_path_buf(),
            entries,
            reason: None,
        })
    }
}

struct TypeScriptHooks<'a> {
    binary: BinaryLocation<'a>,
}

impl TypeScriptHooks<'_> {
    fn generated_content(&self, template: &AdapterTemplate) -> String {
        let source = template
            .source
            .replace(template.home_imports, template.absolute_imports);
        render_adapter(&source, &string_literal(self.binary.path), template.host)
    }

    fn home_relative_content(&self, template: &AdapterTemplate) -> Option<String> {
        let relative = self.binary.path.strip_prefix(self.binary.home).ok()?;
        let bin_expression = BIN_EXPRESSION.replace(BIN_PLACEHOLDER, &string_literal(relative));
        Some(render_adapter(
            template.source,
            &bin_expression,
            template.host,
        ))
    }

    fn status(
        &self,
        agent: Agent,
        path: &Path,
        template: &AdapterTemplate,
    ) -> io::Result<HookStatus> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Ok(empty_status(agent, HookState::Missing, path, None));
            }
            Err(e) => return Err(e),
        };
        let Ok(text) = String::from_utf8(bytes) else {
            return Ok(empty_status(
                agent,
                HookState::Unsupported,
                path,
                Some("the file is not valid UTF-8"),
            ));
        };
        if !text.starts_with(MARKER_PREFIX) {
            return Ok(empty_status(
                agent,
                HookState::Unsupported,
                path,
                Some("the file is not one this tool generated"),
            ));
        }
        let state = if text == self.generated_content(template)
            || self.home_relative_content(template).as_deref() == Some(text.as_str())
        {
            HookState::Installed
        } else {
            HookState::Drifted
        };
        Ok(HookStatus {
            agent,
            state,
            path: path.to_path_buf(),
            entries: Vec::new(),
            reason: None,
        })
    }

    fn install(
        &self,
        agent: Agent,
        path: &Path,
        template: &AdapterTemplate,
        legacy_path: Option<&Path>,
    ) -> io::Result<HookStatus> {
        let current = self.status(agent, path, template)?;
        match current.state {
            HookState::Unsupported => return Ok(current),
            HookState::Installed if !is_group_or_world_writable(path)? => {
                ensure_safe_parent_dir(path)?;
                if let Some(legacy_path) = legacy_path {
                    remove_legacy_generated_file(legacy_path)?;
                }
                return Ok(current);
            }
            HookState::Drifted => {
                if let Some(status) = unsupported_typescript_protocol(agent, path)? {
                    return Ok(status);
                }
            }
            _ => {}
        }
        check_legacy_symlink_blocker(legacy_path)?;
        let contents = self.generated_content(template);
        write_generated_file(path, &contents)?;
        if let Some(legacy_path) = legacy_path {
            remove_legacy_generated_file(legacy_path)?;
        }
        self.status(agent, path, template)
    }

    fn uninstall(
        &self,
        agent: Agent,
        path: &Path,
        template: &AdapterTemplate,
        legacy_path: Option<&Path>,
    ) -> io::Result<HookStatus> {
        let current = self.status(agent, path, template)?;
        match current.state {
            HookState::Unsupported => Ok(current),
            HookState::Missing => {
                if let Some(legacy_path) = legacy_path {
                    remove_legacy_generated_file(legacy_path)?;
                }
                Ok(current)
            }
            HookState::Installed | HookState::Drifted => {
                let bytes = fs::read(path)?;
                let Ok(text) = String::from_utf8(bytes) else {
                    return Ok(empty_status(
                        agent,
                        HookState::Unsupported,
                        path,
                        Some("the file is not valid UTF-8"),
                    ));
                };
                if file_protocol(&text) == Some(crate::protocol::PROTOCOL_VERSION) {
                    if let Some(info) = inspect_symlink(path)? {
                        return Err(symlink_uninstall_error(path, &info));
                    }
                    fs::remove_file(path)?;
                    if let Some(legacy_path) = legacy_path {
                        remove_legacy_generated_file(legacy_path)?;
                    }
                    self.status(agent, path, template)
                } else {
                    Ok(current)
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ReconcileMode {
    Install,
    Uninstall,
}

#[derive(Clone, Copy)]
enum HooksLocation {
    Nested(&'static str),
    TopLevel,
}

enum GroupOwnership {
    Ours { exact: bool },
    Foreign,
}

fn hook_map_mut(
    root: &mut Map<String, Value>,
    location: HooksLocation,
) -> Option<&mut Map<String, Value>> {
    match location {
        HooksLocation::Nested(key) => root
            .entry(key)
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut(),
        HooksLocation::TopLevel => Some(root),
    }
}

fn remove_legacy_handlers(hooks: &mut Map<String, Value>) -> HashSet<String> {
    let mut emptied = HashSet::new();
    for (event, value) in hooks.iter_mut() {
        let Value::Array(groups) = value else {
            continue;
        };
        let original_len = groups.len();
        *groups = groups
            .drain(..)
            .filter_map(|group| retain_foreign_handlers(group, is_legacy_command))
            .collect();
        if original_len > 0 && groups.is_empty() {
            emptied.insert(event.clone());
        }
    }
    emptied
}

fn reconcile_managed_events(
    hooks: &mut Map<String, Value>,
    events: &[EventSpec],
    binary: BinaryLocation<'_>,
    agent: Agent,
    emptied_by_legacy: &HashSet<String>,
    should_install: impl Fn(&EventSpec, &[Value]) -> bool,
) {
    for spec in events {
        let existing = hooks
            .get(spec.name)
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        let install = should_install(spec, existing);
        if install && event_is_installed(existing, spec, binary, agent) {
            continue;
        }
        if !install && !hooks.contains_key(spec.name) {
            continue;
        }
        let groups = match hooks.get_mut(spec.name) {
            None => Vec::new(),
            Some(Value::Array(groups)) => std::mem::take(groups),
            Some(_) => {
                unreachable!("non-array managed event values are rejected before reconciliation")
            }
        };
        let original_len = groups.len();
        let mut kept: Vec<Value> = groups
            .into_iter()
            .filter_map(|group| {
                retain_foreign_handlers(group, |command| {
                    matches!(
                        classify_command(command, binary, agent, spec.name),
                        GroupOwnership::Ours { .. }
                    )
                })
            })
            .collect();
        if install {
            let canonical = canonical_command(binary.path, agent, spec.name);
            kept.push(build_group(spec, &canonical, agent));
        }
        if kept.is_empty() && (original_len > 0 || emptied_by_legacy.contains(spec.name)) {
            hooks.remove(spec.name);
        } else {
            // Inserting over the existing key keeps its position in the document.
            hooks.insert(spec.name.to_string(), Value::Array(kept));
        }
    }
}

fn owned_handler_count(
    groups: &[Value],
    binary: BinaryLocation<'_>,
    agent: Agent,
    event: &str,
) -> usize {
    groups
        .iter()
        .filter_map(|group| group.get("hooks").and_then(Value::as_array))
        .flatten()
        .filter_map(handler_command)
        .filter(|command| {
            matches!(
                classify_command(command, binary, agent, event),
                GroupOwnership::Ours { .. }
            )
        })
        .count()
}

fn event_is_installed(
    groups: &[Value],
    spec: &EventSpec,
    binary: BinaryLocation<'_>,
    agent: Agent,
) -> bool {
    owned_handler_count(groups, binary, agent, spec.name) == 1
        && groups
            .iter()
            .any(|group| group_is_installed(group, spec, binary, agent))
}

fn group_is_installed(
    group: &Value,
    spec: &EventSpec,
    binary: BinaryLocation<'_>,
    agent: Agent,
) -> bool {
    single_handler_command(group).is_some_and(|command| {
        matches!(
            classify_command(command, binary, agent, spec.name),
            GroupOwnership::Ours { exact: true }
        ) && group == &build_group(spec, command, agent)
    })
}

fn owned_group_command<'a>(
    group: &'a Value,
    binary: BinaryLocation<'_>,
    agent: Agent,
    event: &str,
) -> Option<&'a str> {
    single_handler_command(group).filter(|command| {
        matches!(
            classify_command(command, binary, agent, event),
            GroupOwnership::Ours { .. }
        )
    })
}

fn canonical_command(binary_path: &Path, agent: Agent, event: &str) -> String {
    format!(
        "{} ingest --agent {} --event {}",
        shell_quote(&binary_path.display().to_string()),
        agent.as_str(),
        event
    )
}

fn shell_quote(word: &str) -> String {
    if is_unquoted_shell_word(word) {
        word.to_string()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
    }
}

fn is_legacy_command(command: &str) -> bool {
    let mut words = command.split(' ');
    let binary = words.next().unwrap_or_default();
    (binary == "hooks/juggler/notify.sh" || binary.ends_with("/hooks/juggler/notify.sh"))
        && is_unquoted_shell_word(binary)
        && words.all(is_unquoted_shell_word)
}

fn is_unquoted_shell_word(word: &str) -> bool {
    !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '~'))
}

fn single_handler_command(group: &Value) -> Option<&str> {
    match group.get("hooks").and_then(Value::as_array)?.as_slice() {
        [handler] => handler_command(handler),
        _ => None,
    }
}

fn handler_command(handler: &Value) -> Option<&str> {
    (handler.get("type").and_then(Value::as_str) == Some("command"))
        .then(|| handler.get("command").and_then(Value::as_str))
        .flatten()
}

fn retain_foreign_handlers(mut group: Value, is_owned: impl Fn(&str) -> bool) -> Option<Value> {
    if let Some(handlers) = group.get_mut("hooks").and_then(Value::as_array_mut) {
        let original_len = handlers.len();
        handlers.retain(|handler| !handler_command(handler).is_some_and(&is_owned));
        if original_len > 0 && handlers.is_empty() {
            return None;
        }
    }
    Some(group)
}

fn managed_event_shape_is_unsupported(hooks: &Map<String, Value>, events: &[EventSpec]) -> bool {
    events.iter().any(
        |spec| matches!(hooks.get(spec.name), Some(value) if !matches!(value, Value::Array(_))),
    )
}

fn classify_command(
    command: &str,
    binary: BinaryLocation<'_>,
    agent: Agent,
    event: &str,
) -> GroupOwnership {
    let suffix = format!(" ingest --agent {} --event {}", agent.as_str(), event);
    let home = profile(agent)
        .hook_target
        .accepts_home_relative_commands()
        .then_some(binary.home);
    let Some(path) = command
        .strip_suffix(&suffix)
        .and_then(|word| resolve_command_binary(word, home))
    else {
        return GroupOwnership::Foreign;
    };
    if path == binary.path {
        GroupOwnership::Ours { exact: true }
    } else if path.file_name() == Some(std::ffi::OsStr::new("hooklinesinker"))
        || binary.prior.iter().any(|prior| prior == &path)
    {
        GroupOwnership::Ours { exact: false }
    } else {
        GroupOwnership::Foreign
    }
}

fn resolve_command_binary(word: &str, home: Option<&Path>) -> Option<PathBuf> {
    let home_relative = home.and_then(|home| {
        ["~/", "$HOME/"]
            .into_iter()
            .find_map(|prefix| word.strip_prefix(prefix))
            .map(|rest| (home, rest))
    });
    home_relative.map_or_else(
        || decode_shell_word(word).map(PathBuf::from),
        |(home, rest)| decode_shell_word(rest).map(|rest| home.join(rest)),
    )
}

fn build_group(spec: &EventSpec, canonical: &str, agent: Agent) -> Value {
    let mut handler = Map::new();
    handler.insert("type".to_string(), Value::String("command".to_string()));
    handler.insert("command".to_string(), Value::String(canonical.to_string()));
    let timeout = profile(agent).hook_target.timeout_value(spec.timeout);
    handler.insert("timeout".to_string(), Value::from(timeout));
    let mut group = Map::new();
    if let Some(matcher) = spec.matcher {
        group.insert("matcher".to_string(), Value::String(matcher.to_string()));
    }
    group.insert(
        "hooks".to_string(),
        Value::Array(vec![Value::Object(handler)]),
    );
    Value::Object(group)
}

fn kimi_hook_table(binary_path: &Path, agent: Agent, spec: &EventSpec) -> Table {
    let mut table = Table::new();
    table.insert("event", toml_value(spec.name));
    table.insert(
        "command",
        toml_value(canonical_command(binary_path, agent, spec.name)),
    );
    table.insert(
        "timeout",
        toml_value(i64::try_from(spec.timeout.as_secs()).expect("hook timeout fits i64 seconds")),
    );
    table
}

fn kimi_table_is_exact(table: &Table, spec: &EventSpec, canonical: &str) -> bool {
    table.len() == 3
        && table.get("event").and_then(Item::as_str) == Some(spec.name)
        && table.get("command").and_then(Item::as_str) == Some(canonical)
        && table.get("timeout").and_then(Item::as_integer)
            == i64::try_from(spec.timeout.as_secs()).ok()
}

fn line_and_column(text: &str, offset: usize) -> (usize, usize) {
    let clamped = offset.min(text.len());
    let prefix = &text[..text.floor_char_boundary(clamped)];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let line_start = prefix.rfind('\n').map_or(0, |idx| idx + 1);
    let column = prefix[line_start..].chars().count() + 1;
    (line, column)
}

fn parse_toml_document(path: &Path, text: &str) -> io::Result<DocumentMut> {
    if text.is_empty() {
        return Ok(DocumentMut::new());
    }
    text.parse().map_err(|e: toml_edit::TomlError| {
        let location = e.span().map(|span| {
            let (line, column) = line_and_column(text, span.start);
            format!(" at line {line} column {column}")
        });
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} is not valid TOML{}: {}",
                path.display(),
                location.as_deref().unwrap_or(""),
                e.message()
            ),
        )
    })
}

fn read_json_root(path: &Path) -> io::Result<Option<Map<String, Value>>> {
    read_optional_bytes(path)?
        .as_deref()
        .map(|bytes| parse_json_root(path, bytes))
        .transpose()
}

fn read_optional_bytes(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn parse_json_root(path: &Path, bytes: &[u8]) -> io::Result<Map<String, Value>> {
    let value: Value = serde_json::from_slice(bytes).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not valid JSON: {e}", path.display()),
        )
    })?;
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} must contain a JSON object", path.display()),
        )),
    }
}

fn write_agent_config(path: &Path, expected: Option<&[u8]>, bytes: &[u8]) -> io::Result<()> {
    if let Some(info) = inspect_symlink(path)? {
        return Err(symlink_write_error(path, &info));
    }
    ensure_safe_parent_dir(path)?;
    write_preserving_atomic_if_unchanged(path, expected, bytes)
}

fn write_generated_file(path: &Path, contents: &str) -> io::Result<()> {
    if let Some(info) = inspect_symlink(path)? {
        return Err(symlink_install_error(path, &info));
    }
    ensure_safe_parent_dir(path)?;
    write_private_atomic(path, contents.as_bytes())
}

fn ensure_safe_parent_dir(path: &Path) -> io::Result<()> {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map_or(Ok(()), ensure_safe_config_dir)
}

fn check_existing_parent_dir_safe(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            let mode = fs::metadata(parent)?.permissions().mode();
            if mode & 0o022 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "refusing to write hooks in writable directory {}",
                        parent.display()
                    ),
                ));
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn is_group_or_world_writable(path: &Path) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        Ok(fs::metadata(path)?.permissions().mode() & 0o022 != 0)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(false)
    }
}

fn render_adapter(template: &str, bin_expression: &str, host: Option<PluginHost>) -> String {
    let template = host.map_or_else(
        || template.to_owned(),
        |host| {
            template.replace(
                "JSON.parse(\"__HOOKLINESINKER_HOST_CONFIG__\")",
                &host.config().to_string(),
            )
        },
    );
    let marker = format!("{MARKER_PREFIX}{}\n", crate::protocol::PROTOCOL_VERSION);
    format!(
        "{marker}{}",
        template.replace(BIN_EXPRESSION, bin_expression)
    )
}

fn string_literal(path: &Path) -> String {
    serde_json::to_string(&path.display().to_string()).expect("a path string always serializes")
}

fn ensure_safe_config_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(path)?;
        let mode = fs::metadata(path)?.permissions().mode();
        if mode & 0o022 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "refusing to write hooks in writable directory {}",
                    path.display()
                ),
            ));
        }
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)?;
    }
    Ok(())
}

fn is_recognized_legacy_adapter(path: &Path) -> io::Result<bool> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    let Ok(text) = String::from_utf8(bytes) else {
        return Ok(false);
    };
    Ok(text.starts_with("// Juggler plugin for OpenCode\n")
        || text.starts_with("// Juggler extension for Pi "))
}

fn remove_legacy_generated_file(path: &Path) -> io::Result<()> {
    if let Some(info) = inspect_symlink(path)? {
        if !info.dangling && is_recognized_legacy_adapter(path)? {
            return Err(symlink_legacy_error(path, &info));
        }
        return Ok(());
    }
    if is_recognized_legacy_adapter(path)? {
        fs::remove_file(path)?;
    }
    Ok(())
}

fn file_protocol(text: &str) -> Option<u16> {
    text.lines()
        .next()?
        .strip_prefix(MARKER_PREFIX)?
        .trim()
        .parse()
        .ok()
}

fn decode_shell_word(word: &str) -> Option<String> {
    let mut decoded = String::new();
    let mut chars = word.chars();
    let mut quoted = false;
    while let Some(c) = chars.next() {
        if quoted {
            if c == '\'' {
                quoted = false;
            } else {
                decoded.push(c);
            }
        } else {
            match c {
                '\'' => quoted = true,
                '\\' => decoded.push(chars.next()?),
                c if c.is_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '~') => {
                    decoded.push(c);
                }
                _ => return None,
            }
        }
    }
    (!quoted && !decoded.is_empty()).then_some(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    static NEXT_TEMP_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    fn temp_root(label: &str) -> PathBuf {
        let id = NEXT_TEMP_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hooklinesinker-hooks-test-{label}-{}-{nanos}-{id}",
            std::process::id()
        ))
    }

    pub(super) fn manager() -> (HookManager, PathBuf) {
        let base = temp_root("manager");
        let binary_path = base.join("bin").join("hooklinesinker");
        let roots = HookRoots {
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
            binary_path,
            home: base.join("home"),
        };
        (HookManager::new(roots), base)
    }

    #[test]
    fn kilo_reconciliation_preserves_opencode_and_foreign_files() {
        let (manager, base) = manager();
        let legacy = manager.opencode_legacy_path();
        fs::create_dir_all(legacy.parent().unwrap()).unwrap();
        fs::write(&legacy, "// Juggler plugin for OpenCode\n").unwrap();
        assert_eq!(
            manager.install(Agent::Kilo).unwrap().state,
            HookState::Installed
        );
        let path = manager.kilo_plugin_path();
        let bytes = fs::read(&path).unwrap();
        manager.install(Agent::Kilo).unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(
            manager.uninstall(Agent::Kilo).unwrap().state,
            HookState::Missing
        );
        assert_eq!(
            fs::read_to_string(&legacy).unwrap(),
            "// Juggler plugin for OpenCode\n"
        );
        fs::write(&path, "export const foreign = 1;\n").unwrap();
        assert_eq!(
            manager.install(Agent::Kilo).unwrap().state,
            HookState::Unsupported
        );
        assert_eq!(
            manager.uninstall(Agent::Kilo).unwrap().state,
            HookState::Unsupported
        );
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "export const foreign = 1;\n"
        );
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn claude_install_on_a_missing_file_registers_thirteen_events() {
        let (mut manager, base) = manager();
        manager.claude_interrupt = Some(true);
        let status = manager.install(Agent::Claude).unwrap();
        assert_eq!(status.state, HookState::Installed);
        assert_eq!(status.entries.len(), 13);

        let path = base.join("claude").join("settings.json");
        let value: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        let session_start = &value["hooks"]["SessionStart"][0];
        assert_eq!(
            session_start["hooks"][0]["command"],
            format!(
                "{} ingest --agent claude --event SessionStart",
                base.join("bin").join("hooklinesinker").display()
            )
        );
        assert!(session_start.get("matcher").is_none());
        let pre_tool_use = &value["hooks"]["PreToolUse"][0];
        assert_eq!(pre_tool_use["matcher"], "*");
        let model_switch = &value["hooks"]["PostModelSwitch"][0];
        assert!(model_switch.get("matcher").is_none());
        assert_eq!(model_switch["hooks"][0]["timeout"], 5);
        let interrupt = &value["hooks"]["Interrupt"][0];
        assert_eq!(
            interrupt["hooks"][0]["command"],
            format!(
                "{} ingest --agent claude --event Interrupt",
                base.join("bin").join("hooklinesinker").display()
            )
        );
    }

    #[test]
    fn claude_install_without_post_model_switch_is_drifted() {
        let (manager, base) = manager();
        manager.install(Agent::Claude).unwrap();
        let path = base.join("claude").join("settings.json");
        let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        value["hooks"]
            .as_object_mut()
            .unwrap()
            .remove("PostModelSwitch");
        fs::write(&path, value.to_string()).unwrap();
        let status = manager.status(Agent::Claude).unwrap();
        assert_eq!(status.state, HookState::Drifted);
        assert_eq!(status.entries.len(), 11);
        let repaired = manager.install(Agent::Claude).unwrap();
        assert_eq!(repaired.state, HookState::Installed);
        assert_eq!(repaired.entries.len(), 12);
    }

    #[test]
    fn claude_install_preserves_unrelated_hook_groups_and_removes_legacy_juggler_ones() {
        let (manager, base) = manager();
        let settings_path = base.join("claude").join("settings.json");
        fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
        fs::write(
            &settings_path,
            serde_json::json!({
                "hooks": {
                    "PreToolUse": [
                        {"matcher": "Bash", "hooks": [{"type": "command", "command": "~/.claude/hooks/user/lint.sh PreToolUse", "timeout": 5}]},
                        {"matcher": "*", "hooks": [{"type": "command", "command": "~/.claude/hooks/juggler/notify.sh PreToolUse", "timeout": 5}]}
                    ],
                    "SessionStart": [
                        {"hooks": [{"type": "command", "command": "~/.claude/hooks/juggler/notify.sh SessionStart", "timeout": 5}]}
                    ]
                },
                "permissions": {"allow": ["Bash(ls:*)"]}
            })
            .to_string(),
        )
        .unwrap();

        let status = manager.install(Agent::Claude).unwrap();
        assert_eq!(status.state, HookState::Installed);

        let value: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).unwrap()).unwrap();
        assert_eq!(value["permissions"]["allow"][0], "Bash(ls:*)");

        let pre_tool_use = value["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(pre_tool_use.len(), 2);
        assert_eq!(pre_tool_use[0]["matcher"], "Bash");
        assert_eq!(
            pre_tool_use[0]["hooks"][0]["command"],
            "~/.claude/hooks/user/lint.sh PreToolUse"
        );
        assert!(pre_tool_use.iter().all(|g| {
            !g["hooks"][0]["command"]
                .as_str()
                .unwrap()
                .contains("juggler")
        }));

        let session_start = value["hooks"]["SessionStart"].as_array().unwrap();
        assert_eq!(session_start.len(), 1);
        assert!(
            session_start[0]["hooks"][0]["command"]
                .as_str()
                .unwrap()
                .contains("hooklinesinker")
        );
    }

    #[test]
    fn a_second_claude_install_is_byte_for_byte_idempotent() {
        let (manager, base) = manager();
        manager.install(Agent::Claude).unwrap();
        let settings_path = base.join("claude").join("settings.json");
        let first = fs::read(&settings_path).unwrap();

        manager.install(Agent::Claude).unwrap();
        let second = fs::read(&settings_path).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn claude_status_reports_missing_installed_and_drifted() {
        let (manager, base) = manager();
        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Missing
        );

        manager.install(Agent::Claude).unwrap();
        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Installed
        );

        let settings_path = base.join("claude").join("settings.json");
        let mut value: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).unwrap()).unwrap();
        value["hooks"]["SessionStart"] = serde_json::json!([]);
        fs::write(&settings_path, value.to_string()).unwrap();
        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Drifted
        );
    }

    #[test]
    fn claude_status_rejects_duplicate_and_noncanonical_owned_groups() {
        for mutation in ["duplicate", "extra-field"] {
            let (manager, base) = manager();
            manager.install(Agent::Claude).unwrap();
            let path = base.join("claude").join("settings.json");
            let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            let groups = value["hooks"]["SessionStart"].as_array_mut().unwrap();
            if mutation == "duplicate" {
                groups.push(groups[0].clone());
            } else {
                groups[0]["hooks"][0]["extra"] = Value::Bool(true);
            }
            fs::write(&path, value.to_string()).unwrap();
            assert_eq!(
                manager.status(Agent::Claude).unwrap().state,
                HookState::Drifted,
                "accepted {mutation} ownership"
            );
        }
    }

    #[test]
    fn claude_status_reports_unsupported_when_hooks_field_has_the_wrong_shape() {
        let (manager, base) = manager();
        let settings_path = base.join("claude").join("settings.json");
        fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
        fs::write(&settings_path, r#"{"hooks": "not an object"}"#).unwrap();
        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Unsupported
        );

        let install_result = manager.install(Agent::Claude).unwrap();
        assert_eq!(install_result.state, HookState::Unsupported);
        let untouched = fs::read_to_string(&settings_path).unwrap();
        assert_eq!(untouched, r#"{"hooks": "not an object"}"#);
    }

    #[test]
    fn claude_install_never_drops_a_non_array_value_under_a_managed_event_key() {
        let (manager, base) = manager();
        let settings_path = base.join("claude").join("settings.json");
        fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
        let original = serde_json::json!({
            "hooks": {
                "SessionStart": {"unexpected": "shape"},
                "PreToolUse": [
                    {"matcher": "Bash", "hooks": [{"type": "command", "command": "~/.claude/hooks/user/lint.sh PreToolUse", "timeout": 5}]}
                ]
            }
        })
        .to_string();
        fs::write(&settings_path, &original).unwrap();

        let result = manager.install(Agent::Claude).unwrap();
        assert_eq!(result.state, HookState::Unsupported);
        assert_eq!(
            fs::read_to_string(&settings_path).unwrap(),
            original,
            "a non-array value under a managed event key must block every write, not just that key"
        );
    }

    #[test]
    fn claude_uninstall_never_drops_a_non_array_value_under_a_managed_event_key() {
        let (manager, base) = manager();
        let settings_path = base.join("claude").join("settings.json");
        fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
        let original = serde_json::json!({
            "hooks": {
                "SessionStart": {"unexpected": "shape"}
            }
        })
        .to_string();
        fs::write(&settings_path, &original).unwrap();

        let result = manager.uninstall(Agent::Claude).unwrap();
        assert_eq!(result.state, HookState::Unsupported);
        assert_eq!(
            fs::read_to_string(&settings_path).unwrap(),
            original,
            "uninstall must never silently drop foreign-shaped data either"
        );
    }

    #[test]
    fn claude_status_reports_unsupported_for_a_non_array_value_under_a_managed_event_key() {
        let (manager, base) = manager();
        let settings_path = base.join("claude").join("settings.json");
        fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
        fs::write(
            &settings_path,
            serde_json::json!({"hooks": {"SessionStart": {"unexpected": "shape"}}}).to_string(),
        )
        .unwrap();

        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Unsupported
        );
    }

    #[test]
    fn claude_uninstall_removes_only_hooklinesinker_and_legacy_groups() {
        let (manager, base) = manager();
        manager.install(Agent::Claude).unwrap();
        let settings_path = base.join("claude").join("settings.json");
        let mut value: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).unwrap()).unwrap();
        value["hooks"]["PreToolUse"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "matcher": "Bash",
                "hooks": [{"type": "command", "command": "~/.claude/hooks/user/lint.sh PreToolUse", "timeout": 5}]
            }));
        fs::write(&settings_path, value.to_string()).unwrap();

        let status = manager.uninstall(Agent::Claude).unwrap();
        assert_eq!(status.state, HookState::Missing);

        let value: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).unwrap()).unwrap();
        let pre_tool_use = value["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(pre_tool_use.len(), 1);
        assert_eq!(pre_tool_use[0]["matcher"], "Bash");
    }

    #[test]
    fn codex_install_has_no_matcher_and_clamps_terminal_hook_timeouts() {
        let (manager, base) = manager();
        let status = manager.install(Agent::Codex).unwrap();
        assert_eq!(status.state, HookState::Installed);
        assert_eq!(status.entries.len(), 12);

        let path = base.join("codex").join("hooks.json");
        let value: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        let session_start = &value["hooks"]["SessionStart"][0];
        assert!(session_start.get("matcher").is_none());
        assert_eq!(session_start["hooks"][0]["timeout"], 5);
        let session_end = &value["hooks"]["SessionEnd"][0];
        assert_eq!(session_end["hooks"][0]["timeout"], 3);
        let subagent_start = &value["hooks"]["SubagentStart"][0];
        assert!(subagent_start.get("matcher").is_none());
        assert_eq!(subagent_start["hooks"][0]["timeout"], 5);
        let subagent_stop = &value["hooks"]["SubagentStop"][0];
        assert!(subagent_stop.get("matcher").is_none());
        assert_eq!(subagent_stop["hooks"][0]["timeout"], 5);
        assert_eq!(
            value["hooks"]["Interrupt"][0],
            serde_json::json!({"hooks": [{
                "type": "command",
                "command": format!("{} ingest --agent codex --event Interrupt", base.join("bin/hooklinesinker").display()),
                "timeout": 3
            }]})
        );
    }

    #[test]
    fn codex_status_exposes_the_group_index_of_the_owned_entry_for_trust_computation() {
        let (manager, base) = manager();
        let hooks_path = base.join("codex").join("hooks.json");
        fs::create_dir_all(hooks_path.parent().unwrap()).unwrap();
        fs::write(
            &hooks_path,
            serde_json::json!({
                "hooks": {
                    "SessionStart": [
                        {"hooks": [{"type": "command", "command": "~/.codex/hooks/user/audit.sh SessionStart", "timeout": 5}]}
                    ]
                }
            })
            .to_string(),
        )
        .unwrap();

        manager.install(Agent::Codex).unwrap();
        let status = manager.status(Agent::Codex).unwrap();
        let session_start_entry = status
            .entries
            .iter()
            .find(|e| e.event == "SessionStart")
            .unwrap();
        assert_eq!(
            session_start_entry.group_index, 1,
            "our group must land after the user's pre-existing SessionStart group"
        );
        let other_entry = status.entries.iter().find(|e| e.event == "Stop").unwrap();
        assert_eq!(other_entry.group_index, 0);
    }

    #[test]
    fn codex_install_removes_legacy_juggler_notify_commands() {
        let (manager, base) = manager();
        let hooks_path = base.join("codex").join("hooks.json");
        fs::create_dir_all(hooks_path.parent().unwrap()).unwrap();
        fs::write(
            &hooks_path,
            serde_json::json!({
                "hooks": {
                    "SessionStart": [
                        {"hooks": [{"type": "command", "command": "/Users/x/.codex/hooks/juggler/notify.sh SessionStart", "timeout": 5}]}
                    ]
                }
            })
            .to_string(),
        )
        .unwrap();

        manager.install(Agent::Codex).unwrap();
        let value: Value = serde_json::from_str(&fs::read_to_string(&hooks_path).unwrap()).unwrap();
        let session_start = value["hooks"]["SessionStart"].as_array().unwrap();
        assert_eq!(session_start.len(), 1);
        assert!(
            session_start[0]["hooks"][0]["command"]
                .as_str()
                .unwrap()
                .contains("hooklinesinker")
        );
    }

    #[test]
    fn droid_install_on_a_missing_file_creates_all_eight_events_with_no_hooks_wrapper() {
        let (manager, base) = manager();
        let status = manager.install(Agent::Droid).unwrap();
        assert_eq!(status.state, HookState::Installed);
        assert_eq!(status.entries.len(), 8);

        let path = base.join("factory").join("hooks.json");
        let value: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        assert!(
            value.get("hooks").is_none(),
            "droid's hooks.json is keyed directly by event name, with no wrapper"
        );
        let session_start = &value["SessionStart"][0];
        assert_eq!(
            session_start["hooks"][0]["command"],
            format!(
                "{} ingest --agent droid --event SessionStart",
                base.join("bin").join("hooklinesinker").display()
            )
        );
        assert_eq!(session_start["hooks"][0]["timeout"], 5);
        assert!(session_start.get("matcher").is_none());
        let pre_tool_use = &value["PreToolUse"][0];
        assert_eq!(pre_tool_use["matcher"], "*");
        let session_end = &value["SessionEnd"][0];
        assert_eq!(session_end["hooks"][0]["timeout"], 3);
    }

    #[test]
    fn droid_install_preserves_unrelated_top_level_content() {
        let (manager, base) = manager();
        let hooks_path = base.join("factory").join("hooks.json");
        fs::create_dir_all(hooks_path.parent().unwrap()).unwrap();
        fs::write(
            &hooks_path,
            serde_json::json!({
                "PreToolUse": [
                    {"matcher": "Bash", "hooks": [{"type": "command", "command": "~/.factory/hooks/user/lint.sh", "timeout": 5}]}
                ],
                "someFutureTopLevelKey": {"kept": true}
            })
            .to_string(),
        )
        .unwrap();

        let status = manager.install(Agent::Droid).unwrap();
        assert_eq!(status.state, HookState::Installed);

        let value: Value = serde_json::from_str(&fs::read_to_string(&hooks_path).unwrap()).unwrap();
        assert_eq!(value["someFutureTopLevelKey"]["kept"], true);
        let pre_tool_use = value["PreToolUse"].as_array().unwrap();
        assert_eq!(pre_tool_use.len(), 2);
        assert_eq!(pre_tool_use[0]["matcher"], "Bash");
    }

    #[test]
    fn a_second_droid_install_is_byte_for_byte_idempotent() {
        let (manager, base) = manager();
        manager.install(Agent::Droid).unwrap();
        let path = base.join("factory").join("hooks.json");
        let first = fs::read(&path).unwrap();

        manager.install(Agent::Droid).unwrap();
        let second = fs::read(&path).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn droid_status_reports_missing_installed_and_drifted() {
        let (manager, base) = manager();
        assert_eq!(
            manager.status(Agent::Droid).unwrap().state,
            HookState::Missing
        );

        manager.install(Agent::Droid).unwrap();
        assert_eq!(
            manager.status(Agent::Droid).unwrap().state,
            HookState::Installed
        );

        let path = base.join("factory").join("hooks.json");
        let mut value: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        value["SessionStart"] = serde_json::json!([]);
        fs::write(&path, value.to_string()).unwrap();
        assert_eq!(
            manager.status(Agent::Droid).unwrap().state,
            HookState::Drifted
        );
    }

    #[test]
    fn droid_status_reports_unsupported_for_a_non_array_value_under_a_managed_event_key() {
        let (manager, base) = manager();
        let path = base.join("factory").join("hooks.json");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let original = serde_json::json!({"SessionStart": {"unexpected": "shape"}}).to_string();
        fs::write(&path, &original).unwrap();

        assert_eq!(
            manager.status(Agent::Droid).unwrap().state,
            HookState::Unsupported
        );
        let install_result = manager.install(Agent::Droid).unwrap();
        assert_eq!(install_result.state, HookState::Unsupported);
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
    }

    #[test]
    fn droid_uninstall_removes_only_hooklinesinker_groups() {
        let (manager, base) = manager();
        manager.install(Agent::Droid).unwrap();
        let path = base.join("factory").join("hooks.json");
        let mut value: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        value["PreToolUse"].as_array_mut().unwrap().push(serde_json::json!({
            "matcher": "Bash",
            "hooks": [{"type": "command", "command": "~/.factory/hooks/user/lint.sh", "timeout": 5}]
        }));
        fs::write(&path, value.to_string()).unwrap();

        let status = manager.uninstall(Agent::Droid).unwrap();
        assert_eq!(status.state, HookState::Missing);

        let value: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let pre_tool_use = value["PreToolUse"].as_array().unwrap();
        assert_eq!(pre_tool_use.len(), 1);
        assert_eq!(pre_tool_use[0]["matcher"], "Bash");
    }

    #[test]
    fn qwen_install_creates_all_thirteen_events_with_millisecond_timeouts() {
        let (manager, base) = manager();
        let status = manager.install(Agent::Qwen).unwrap();
        assert_eq!(status.state, HookState::Installed);
        assert_eq!(status.entries.len(), 13);

        let path = base.join("qwen").join("settings.json");
        let value: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        let session_start = &value["hooks"]["SessionStart"][0];
        assert_eq!(
            session_start["hooks"][0]["command"],
            format!(
                "{} ingest --agent qwen --event SessionStart",
                base.join("bin").join("hooklinesinker").display()
            )
        );
        assert_eq!(session_start["hooks"][0]["timeout"], 5000);
        let session_end = &value["hooks"]["SessionEnd"][0];
        assert_eq!(session_end["hooks"][0]["timeout"], 3000);
        let pre_tool_use = &value["hooks"]["PreToolUse"][0];
        assert_eq!(pre_tool_use["matcher"], "*");
    }

    #[test]
    fn qwen_install_preserves_unrelated_top_level_keys_and_matcher_groups() {
        let (manager, base) = manager();
        let settings_path = base.join("qwen").join("settings.json");
        fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
        fs::write(
            &settings_path,
            serde_json::json!({
                "hooks": {
                    "PreToolUse": [
                        {"matcher": "Bash", "hooks": [{"type": "command", "command": "~/.qwen/hooks/user/lint.sh", "timeout": 5000}]}
                    ]
                },
                "disableAllHooks": false
            })
            .to_string(),
        )
        .unwrap();

        let status = manager.install(Agent::Qwen).unwrap();
        assert_eq!(status.state, HookState::Installed);

        let value: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).unwrap()).unwrap();
        assert_eq!(value["disableAllHooks"], false);
        let pre_tool_use = value["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(pre_tool_use.len(), 2);
        assert_eq!(pre_tool_use[0]["matcher"], "Bash");
    }

    #[test]
    fn a_second_qwen_install_is_byte_for_byte_idempotent() {
        let (manager, base) = manager();
        manager.install(Agent::Qwen).unwrap();
        let path = base.join("qwen").join("settings.json");
        let first = fs::read(&path).unwrap();

        manager.install(Agent::Qwen).unwrap();
        let second = fs::read(&path).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn qwen_status_reports_missing_installed_and_drifted() {
        let (manager, base) = manager();
        assert_eq!(
            manager.status(Agent::Qwen).unwrap().state,
            HookState::Missing
        );

        manager.install(Agent::Qwen).unwrap();
        assert_eq!(
            manager.status(Agent::Qwen).unwrap().state,
            HookState::Installed
        );

        let path = base.join("qwen").join("settings.json");
        let mut value: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        value["hooks"]["SessionStart"] = serde_json::json!([]);
        fs::write(&path, value.to_string()).unwrap();
        assert_eq!(
            manager.status(Agent::Qwen).unwrap().state,
            HookState::Drifted
        );
    }

    #[test]
    fn qwen_uninstall_removes_only_hooklinesinker_groups() {
        let (manager, base) = manager();
        manager.install(Agent::Qwen).unwrap();
        let path = base.join("qwen").join("settings.json");
        let mut value: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        value["hooks"]["PreToolUse"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "matcher": "Bash",
                "hooks": [{"type": "command", "command": "~/.qwen/hooks/user/lint.sh", "timeout": 5000}]
            }));
        fs::write(&path, value.to_string()).unwrap();

        let status = manager.uninstall(Agent::Qwen).unwrap();
        assert_eq!(status.state, HookState::Missing);

        let value: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let pre_tool_use = value["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(pre_tool_use.len(), 1);
        assert_eq!(pre_tool_use[0]["matcher"], "Bash");
    }

    #[test]
    fn kimi_install_creates_fourteen_entries_with_the_strict_three_field_shape() {
        let (manager, base) = manager();
        let status = manager.install(Agent::Kimi).unwrap();
        assert_eq!(status.state, HookState::Installed);
        assert_eq!(status.entries.len(), 14);

        let path = base.join("kimi-code").join("config.toml");
        let text = fs::read_to_string(&path).unwrap();
        let doc: DocumentMut = text.parse().unwrap();
        let array = doc["hooks"].as_array_of_tables().unwrap();
        assert_eq!(array.iter().count(), 14);
        for table in array {
            let mut keys: Vec<&str> = table.iter().map(|(k, _)| k).collect();
            keys.sort_unstable();
            assert_eq!(keys, vec!["command", "event", "timeout"]);
        }
        let session_end = array
            .iter()
            .find(|t| t.get("event").and_then(Item::as_str) == Some("SessionEnd"))
            .unwrap();
        assert_eq!(
            session_end.get("timeout").and_then(Item::as_integer),
            Some(3)
        );
        let session_start = array
            .iter()
            .find(|t| t.get("event").and_then(Item::as_str) == Some("SessionStart"))
            .unwrap();
        assert_eq!(
            session_start.get("timeout").and_then(Item::as_integer),
            Some(5)
        );
        assert_eq!(
            session_start.get("command").and_then(Item::as_str),
            Some(
                format!(
                    "{} ingest --agent kimi --event SessionStart",
                    base.join("bin").join("hooklinesinker").display()
                )
                .as_str()
            )
        );
    }

    #[test]
    fn kimi_install_preserves_unrelated_toml_content_byte_for_byte() {
        let (manager, base) = manager();
        let path = base.join("kimi-code").join("config.toml");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let original = "# a user comment\n[oauth]\nprovider = \"default\" # inline comment\n\n[[hooks]]\nevent = \"Stop\"\nmatcher = \"exit\"\ncommand = \"~/bin/notify Stop\"\n";
        fs::write(&path, original).unwrap();

        let status = manager.install(Agent::Kimi).unwrap();
        assert_eq!(status.state, HookState::Installed);

        let text = fs::read_to_string(&path).unwrap();
        assert!(
            text.contains("# a user comment\n[oauth]\nprovider = \"default\" # inline comment")
        );
        assert!(
            text.contains("event = \"Stop\"\nmatcher = \"exit\"\ncommand = \"~/bin/notify Stop\"")
        );

        let doc: DocumentMut = text.parse().unwrap();
        let array = doc["hooks"].as_array_of_tables().unwrap();
        assert_eq!(array.iter().count(), 15);
    }

    #[test]
    fn a_second_kimi_install_is_byte_for_byte_idempotent() {
        let (manager, base) = manager();
        let path = base.join("kimi-code").join("config.toml");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            "# kept\n[[hooks]]\nevent = \"Stop\"\ncommand = \"~/bin/notify Stop\"\n",
        )
        .unwrap();

        manager.install(Agent::Kimi).unwrap();
        let first = fs::read(&path).unwrap();

        manager.install(Agent::Kimi).unwrap();
        let second = fs::read(&path).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn kimi_status_reports_missing_installed_and_drifted() {
        let (manager, base) = manager();
        assert_eq!(
            manager.status(Agent::Kimi).unwrap().state,
            HookState::Missing
        );

        manager.install(Agent::Kimi).unwrap();
        assert_eq!(
            manager.status(Agent::Kimi).unwrap().state,
            HookState::Installed
        );

        let path = base.join("kimi-code").join("config.toml");
        let text = fs::read_to_string(&path).unwrap();
        let mut doc: DocumentMut = text.parse().unwrap();
        {
            let array = doc["hooks"].as_array_of_tables_mut().unwrap();
            let removed = array.remove(0);
            assert!(removed.contains_key("event"));
        }
        fs::write(&path, doc.to_string()).unwrap();
        assert_eq!(
            manager.status(Agent::Kimi).unwrap().state,
            HookState::Drifted
        );
    }

    #[test]
    fn kimi_status_rejects_duplicate_owned_entries() {
        let (manager, base) = manager();
        manager.install(Agent::Kimi).unwrap();
        let path = base.join("kimi-code").join("config.toml");
        let text = fs::read_to_string(&path).unwrap();
        let mut doc: DocumentMut = text.parse().unwrap();
        let duplicate = doc["hooks"]
            .as_array_of_tables()
            .unwrap()
            .iter()
            .next()
            .unwrap()
            .clone();
        doc["hooks"]
            .as_array_of_tables_mut()
            .unwrap()
            .push(duplicate);
        fs::write(&path, doc.to_string()).unwrap();

        assert_eq!(
            manager.status(Agent::Kimi).unwrap().state,
            HookState::Drifted
        );
    }

    #[test]
    fn kimi_toml_parse_error_omits_raw_source_lines() {
        let (manager, base) = manager();
        let path = base.join("kimi-code").join("config.toml");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        for malformed in [
            "[providers.openai]\napi_key = \"sk-kimi-super-secret-value\" invalid\n",
            "[providers.openai]\napi_key = \"sk-kimi-super-secret-value\n",
        ] {
            fs::write(&path, malformed).unwrap();
            let err = manager.status(Agent::Kimi).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            let message = err.to_string();
            assert!(
                message.contains("is not valid TOML at line 2 column "),
                "{message}"
            );
            assert!(
                !message.contains("sk-kimi-super-secret-value") && !message.contains("api_key"),
                "TOML parse error leaked source line: {message}"
            );
        }
    }

    #[test]
    fn kimi_status_reports_unsupported_when_hooks_is_not_an_array_of_tables() {
        let (manager, base) = manager();
        let path = base.join("kimi-code").join("config.toml");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let original = "[hooks]\nevent = \"nope\"\n";
        fs::write(&path, original).unwrap();

        assert_eq!(
            manager.status(Agent::Kimi).unwrap().state,
            HookState::Unsupported
        );
        let install_result = manager.install(Agent::Kimi).unwrap();
        assert_eq!(install_result.state, HookState::Unsupported);
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
    }

    #[test]
    fn kimi_uninstall_removes_only_exact_canonical_matches_and_keeps_foreign_entries() {
        let (manager, base) = manager();
        let path = base.join("kimi-code").join("config.toml");
        manager.install(Agent::Kimi).unwrap();
        let mut value = fs::read_to_string(&path).unwrap();
        value.push_str("\n[[hooks]]\nevent = \"Stop\"\ncommand = \"~/bin/notify Stop\"\n");
        fs::write(&path, value).unwrap();

        let status = manager.uninstall(Agent::Kimi).unwrap();
        assert_eq!(status.state, HookState::Missing);

        let text = fs::read_to_string(&path).unwrap();
        let doc: DocumentMut = text.parse().unwrap();
        let array = doc["hooks"].as_array_of_tables().unwrap();
        assert_eq!(array.iter().count(), 1);
        assert_eq!(
            array
                .iter()
                .next()
                .unwrap()
                .get("command")
                .and_then(Item::as_str),
            Some("~/bin/notify Stop")
        );
    }

    #[test]
    fn adapter_templates_keep_the_binary_expression_verbatim() {
        // generated_content replaces the whole expression, and String::replace no-ops
        // silently, so a reworded template would ship an adapter spawning the placeholder.
        for (agent, template) in [
            ("opencode", &OPENCODE_ADAPTER),
            ("kilo", &KILO_ADAPTER),
            ("pi", &PI_ADAPTER),
        ] {
            assert!(
                template.source.contains(BIN_EXPRESSION),
                "{agent} adapter must keep {BIN_EXPRESSION} verbatim"
            );
            let generated = TypeScriptHooks {
                binary: BinaryLocation {
                    path: Path::new("/tmp/hooklinesinker"),
                    home: Path::new("/Users/someone"),
                    prior: &[],
                },
            }
            .generated_content(template);
            assert!(
                !generated.contains("__HOOKLINESINKER_BIN__"),
                "{agent} adapter still carries the placeholder after substitution"
            );
            assert!(
                generated.contains("\"/tmp/hooklinesinker\""),
                "{agent} adapter is missing the substituted binary path"
            );
        }
    }

    #[test]
    fn opencode_install_writes_a_marked_file_and_is_idempotent() {
        let (manager, base) = manager();
        let status = manager.install(Agent::Opencode).unwrap();
        assert_eq!(status.state, HookState::Installed);

        let path = base
            .join("opencode")
            .join("plugins")
            .join("hooklinesinker-opencode.ts");
        let first = fs::read(&path).unwrap();
        assert!(
            String::from_utf8_lossy(&first).starts_with("// hooklinesinker-generated protocol=1\n")
        );
        assert!(
            String::from_utf8_lossy(&first).contains(
                base.join("bin")
                    .join("hooklinesinker")
                    .display()
                    .to_string()
                    .as_str()
            )
        );

        manager.install(Agent::Opencode).unwrap();
        let second = fs::read(&path).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn opencode_install_removes_the_legacy_juggler_plugin_file() {
        let (manager, base) = manager();
        let legacy_path = base
            .join("opencode")
            .join("plugins")
            .join("juggler-opencode.ts");
        fs::create_dir_all(legacy_path.parent().unwrap()).unwrap();
        fs::write(&legacy_path, "// Juggler plugin for OpenCode\n").unwrap();

        manager.install(Agent::Opencode).unwrap();
        assert!(!legacy_path.exists());
    }

    #[test]
    fn opencode_install_preserves_a_foreign_legacy_filename() {
        let (manager, base) = manager();
        let legacy_path = base
            .join("opencode")
            .join("plugins")
            .join("juggler-opencode.ts");
        fs::create_dir_all(legacy_path.parent().unwrap()).unwrap();
        fs::write(&legacy_path, "// user plugin\n").unwrap();

        manager.install(Agent::Opencode).unwrap();
        assert_eq!(fs::read_to_string(legacy_path).unwrap(), "// user plugin\n");
    }

    #[test]
    fn opencode_status_reports_unsupported_for_a_foreign_file_and_never_touches_it() {
        let (manager, base) = manager();
        let path = base
            .join("opencode")
            .join("plugins")
            .join("hooklinesinker-opencode.ts");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            "// some unrelated user plugin\nexport default () => {};\n",
        )
        .unwrap();

        assert_eq!(
            manager.status(Agent::Opencode).unwrap().state,
            HookState::Unsupported
        );
        let install_result = manager.install(Agent::Opencode).unwrap();
        assert_eq!(install_result.state, HookState::Unsupported);
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "// some unrelated user plugin\nexport default () => {};\n"
        );

        let uninstall_result = manager.uninstall(Agent::Opencode).unwrap();
        assert_eq!(uninstall_result.state, HookState::Unsupported);
        assert!(path.exists());
    }

    #[test]
    fn opencode_install_refuses_unknown_protocol_and_keeps_legacy_file() {
        let (manager, base) = manager();
        let plugins_dir = base.join("opencode").join("plugins");
        let path = plugins_dir.join("hooklinesinker-opencode.ts");
        let legacy_path = plugins_dir.join("juggler-opencode.ts");
        fs::create_dir_all(&plugins_dir).unwrap();
        let future = "// hooklinesinker-generated protocol=99\nexport default () => {};\n";
        fs::write(&path, future).unwrap();
        fs::write(&legacy_path, "// Juggler plugin for OpenCode\n").unwrap();

        let status = manager.install(Agent::Opencode).unwrap();
        assert_eq!(status.state, HookState::Unsupported);
        assert!(status.reason.is_some());
        assert_eq!(fs::read_to_string(&path).unwrap(), future);
        assert!(
            legacy_path.exists(),
            "refused install must not delete legacy file"
        );

        let uninstall = manager.uninstall(Agent::Opencode).unwrap();
        assert_eq!(uninstall.state, HookState::Drifted);
        assert_eq!(fs::read_to_string(&path).unwrap(), future);
        assert!(
            legacy_path.exists(),
            "refused uninstall must not delete legacy file"
        );
    }

    #[test]
    fn opencode_refusals_preserve_legacy_juggler_file() {
        let (manager, base) = manager();
        let plugins_dir = base.join("opencode").join("plugins");
        let path = plugins_dir.join("hooklinesinker-opencode.ts");
        let legacy_path = plugins_dir.join("juggler-opencode.ts");
        fs::create_dir_all(&plugins_dir).unwrap();
        fs::write(&path, "// user plugin\nexport default () => {};\n").unwrap();
        fs::write(&legacy_path, "// Juggler plugin for OpenCode\n").unwrap();

        assert_eq!(
            manager.install(Agent::Opencode).unwrap().state,
            HookState::Unsupported
        );
        assert!(legacy_path.exists());
        assert_eq!(
            manager.uninstall(Agent::Opencode).unwrap().state,
            HookState::Unsupported
        );
        assert!(legacy_path.exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::remove_file(&path).unwrap();
            fs::set_permissions(&plugins_dir, fs::Permissions::from_mode(0o777)).unwrap();
            let err = manager.install(Agent::Opencode).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
            assert!(
                legacy_path.exists(),
                "writable-dir refusal must not delete legacy file"
            );
            fs::set_permissions(&plugins_dir, fs::Permissions::from_mode(0o700)).unwrap();
        }
    }

    #[test]
    fn opencode_handles_non_utf8_adapter_and_legacy_files_cleanly() {
        let (manager, base) = manager();
        let plugins_dir = base.join("opencode").join("plugins");
        let path = plugins_dir.join("hooklinesinker-opencode.ts");
        let legacy_path = plugins_dir.join("juggler-opencode.ts");
        fs::create_dir_all(&plugins_dir).unwrap();
        fs::write(&legacy_path, "// Juggler plugin for OpenCode\n").unwrap();

        for invalid in [
            b"\xff\xfeinvalid".as_slice(),
            b"// hooklinesinker-generated protocol=1\n\xff\xfe".as_slice(),
        ] {
            fs::write(&path, invalid).unwrap();
            assert_eq!(
                manager.status(Agent::Opencode).unwrap().state,
                HookState::Unsupported
            );
            assert_eq!(
                manager.install(Agent::Opencode).unwrap().state,
                HookState::Unsupported
            );
            assert_eq!(
                manager.uninstall(Agent::Opencode).unwrap().state,
                HookState::Unsupported
            );
            assert_eq!(fs::read(&path).unwrap(), invalid);
            assert!(legacy_path.exists());
        }

        fs::remove_file(&path).unwrap();
        let binary_legacy = b"// Juggler plugin for OpenCode\n\xff\xfe";
        fs::write(&legacy_path, binary_legacy).unwrap();
        assert_eq!(
            manager.install(Agent::Opencode).unwrap().state,
            HookState::Installed
        );
        assert_eq!(fs::read(&legacy_path).unwrap(), binary_legacy);
        assert_eq!(
            manager.uninstall(Agent::Opencode).unwrap().state,
            HookState::Missing
        );
        assert_eq!(fs::read(&legacy_path).unwrap(), binary_legacy);
    }

    #[test]
    fn opencode_uninstall_removes_our_file_only_when_the_protocol_marker_matches() {
        let (manager, base) = manager();
        manager.install(Agent::Opencode).unwrap();
        let path = base
            .join("opencode")
            .join("plugins")
            .join("hooklinesinker-opencode.ts");

        let stale = fs::read_to_string(&path)
            .unwrap()
            .replacen("protocol=1", "protocol=99", 1);
        fs::write(&path, stale).unwrap();

        let result = manager.uninstall(Agent::Opencode).unwrap();
        assert_eq!(result.state, HookState::Drifted);
        assert!(
            path.exists(),
            "a file from an unrecognized protocol must not be removed"
        );
    }

    #[test]
    fn pi_install_writes_a_marked_extension_file() {
        let (manager, base) = manager();
        let status = manager.install(Agent::Pi).unwrap();
        assert_eq!(status.state, HookState::Installed);
        let path = base
            .join("pi")
            .join("extensions")
            .join("hooklinesinker-pi.ts");
        assert!(path.exists());
        assert!(
            fs::read_to_string(&path)
                .unwrap()
                .starts_with("// hooklinesinker-generated protocol=1\n")
        );
    }

    #[test]
    fn concurrent_hook_installs_serialize_without_torn_configuration() {
        let (mut manager, base) = manager();
        manager.claude_interrupt = Some(true);
        let manager = std::sync::Arc::new(manager);
        let workers = 12;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(workers));
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let manager = std::sync::Arc::clone(&manager);
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    manager.install(Agent::Claude)
                })
            })
            .collect();
        for handle in handles {
            assert_eq!(handle.join().unwrap().unwrap().state, HookState::Installed);
        }

        let status = manager.status(Agent::Claude).unwrap();
        assert_eq!(status.state, HookState::Installed);
        let value: Value =
            serde_json::from_slice(&fs::read(manager.claude_settings_path()).unwrap()).unwrap();
        assert_eq!(
            value["hooks"].as_object().unwrap().len(),
            native_event_specs(Agent::Claude).len()
        );
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn command_paths_are_shell_quoted_and_remain_recognizable() {
        let path = Path::new("/Applications/Hook line's/bin/hooklinesinker");
        let binary = BinaryLocation {
            path,
            home: Path::new("/Users/someone"),
            prior: &[],
        };
        let command = canonical_command(path, Agent::Claude, "Stop");
        assert_eq!(
            command,
            "'/Applications/Hook line'\\''s/bin/hooklinesinker' ingest --agent claude --event Stop"
        );
        assert!(matches!(
            classify_command(&command, binary, Agent::Claude, "Stop"),
            GroupOwnership::Ours { exact: true }
        ));

        let moved = canonical_command(
            Path::new("/Applications/Older Hook/hooklinesinker"),
            Agent::Claude,
            "Stop",
        );
        assert!(matches!(
            classify_command(&moved, binary, Agent::Claude, "Stop"),
            GroupOwnership::Ours { exact: false }
        ));
    }

    #[test]
    fn generated_typescript_uses_a_complete_string_literal_escape() {
        let path = Path::new("/tmp/hook\"line\n\u{2028}sinker");
        let hooks = TypeScriptHooks {
            binary: BinaryLocation {
                path,
                home: Path::new("/Users/someone"),
                prior: &[],
            },
        };
        let template = AdapterTemplate {
            host: None,
            source: "const bin = join(homedir(), \"__HOOKLINESINKER_BIN__\");",
            home_imports: "",
            absolute_imports: "",
        };
        let content = hooks.generated_content(&template);
        let encoded = serde_json::to_string(&path.display().to_string()).unwrap();
        assert!(content.contains(&format!("const bin = {encoded};")));
    }

    #[test]
    fn last_consumer_uninstall_removes_hooks_for_every_agent() {
        let (manager, base) = manager();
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
            manager.install(agent).unwrap();
        }
        for agent in agents {
            manager.uninstall(agent).unwrap();
            assert_eq!(manager.status(agent).unwrap().state, HookState::Missing);
        }
        let _ = base;
    }
    #[test]
    fn reconciliation_preserves_compound_commands_while_replacing_old_paths() {
        for install in [true, false] {
            let (manager, _) = manager();
            let old = canonical_command(Path::new("/old/hooklinesinker"), Agent::Claude, "Stop");
            let legacy = "~/.claude/hooks/juggler/notify.sh Stop";
            let commands = [
                format!("policy-check && {old}"),
                format!("policy-check&&{old}"),
                format!("policy-check;{old}"),
                format!("policy-check\n{old}"),
                format!("env FLAG=1 {old}"),
                format!("echo {old}"),
                format!("{old} && audit-hook"),
                format!("{old} >audit.log"),
                format!("policy-check && {legacy}"),
                format!("{legacy} && audit-hook"),
                format!("echo {legacy}"),
                "/old/not-hooklinesinker ingest --agent claude --event Stop".to_string(),
                "audit-hook".to_string(),
            ];
            let foreign: Vec<_> = commands
                .iter()
                .map(|command| serde_json::json!({"type": "command", "command": command}))
                .collect();
            let mut handlers = foreign.clone();
            handlers.push(serde_json::json!({"type": "command", "command": old}));
            handlers.push(serde_json::json!({"type": "command", "command": legacy}));
            let original = serde_json::json!({"hooks": {"Stop": [{"hooks": handlers}]}});
            let path = manager.claude_settings_path();
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, original.to_string()).unwrap();

            if install {
                manager.install(Agent::Claude).unwrap();
            } else {
                manager.uninstall(Agent::Claude).unwrap();
            }

            let result: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            assert_eq!(
                result["hooks"]["Stop"][0]["hooks"],
                serde_json::json!(foreign)
            );
            assert_eq!(
                result["hooks"]["Stop"].as_array().unwrap().len(),
                if install { 2 } else { 1 }
            );
            if install {
                assert_eq!(
                    result["hooks"]["Stop"][1]["hooks"][0]["command"],
                    canonical_command(&manager.roots.binary_path, Agent::Claude, "Stop")
                );
            }
        }
    }

    #[test]
    fn droid_reconciliation_preserves_foreign_handlers_in_its_top_level_shape() {
        // Droid stores the same array-of-groups under a top-level event key instead of a
        // "hooks" wrapper, so the preservation logic meets a different root here.
        for install in [true, false] {
            let (manager, base) = manager();
            let canonical = canonical_command(&manager.roots.binary_path, Agent::Droid, "Stop");
            let foreign = serde_json::json!([
                {"type": "prompt", "prompt": "Keep this prompt"},
                {"future": "handler", "command": canonical}
            ]);
            let mut handlers = foreign.as_array().unwrap().clone();
            handlers.push(serde_json::json!({"type": "command", "command": canonical}));
            let original =
                serde_json::json!({"Stop": [{"hooks": handlers, "custom": "keep group metadata"}]});
            let path = base.join("factory").join("hooks.json");
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, original.to_string()).unwrap();

            let status = if install {
                manager.install(Agent::Droid)
            } else {
                manager.uninstall(Agent::Droid)
            }
            .unwrap();
            assert_eq!(
                status.state,
                if install {
                    HookState::Installed
                } else {
                    HookState::Missing
                }
            );
            let result: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            assert_eq!(result["Stop"][0]["hooks"], foreign);
            assert_eq!(result["Stop"][0]["custom"], "keep group metadata");
            assert!(result.get("hooks").is_none(), "droid has no hooks wrapper");
        }
    }

    #[test]
    fn reconciliation_preserves_foreign_handlers_in_owned_and_legacy_groups() {
        for install in [true, false] {
            let (manager, _) = manager();
            let canonical = canonical_command(&manager.roots.binary_path, Agent::Claude, "Stop");
            let foreign = serde_json::json!([
                {"type": "prompt", "prompt": "Keep this prompt"},
                {"type": "agent", "prompt": "Keep this agent"},
                {"future": "handler", "command": canonical}
            ]);
            let mut handlers = foreign.as_array().unwrap().clone();
            handlers.push(serde_json::json!({"type": "command", "command": canonical}));
            handlers.push(serde_json::json!({"type": "command", "command": "~/.claude/hooks/juggler/notify.sh Stop"}));
            let original = serde_json::json!({"hooks": {"Stop": [{"hooks": handlers, "custom": "keep group metadata"}]}});
            let path = manager.claude_settings_path();
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, original.to_string()).unwrap();
            let status = if install {
                manager.install(Agent::Claude)
            } else {
                manager.uninstall(Agent::Claude)
            }
            .unwrap();
            assert_eq!(
                status.state,
                if install {
                    HookState::Installed
                } else {
                    HookState::Missing
                }
            );
            let result: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            assert_eq!(result["hooks"]["Stop"][0]["hooks"], foreign);
            assert_eq!(result["hooks"]["Stop"][0]["custom"], "keep group metadata");
            assert_eq!(
                result["hooks"]["Stop"].as_array().unwrap().len(),
                if install { 2 } else { 1 }
            );
        }
    }

    const HOME_BINARY: &str = ".local/share/hooklinesinker/bin/hooklinesinker";

    fn manager_with_home_binary() -> (HookManager, PathBuf) {
        let home = temp_root("home");
        let roots = HookRoots::under_home(home.clone(), home.join(HOME_BINARY));
        (HookManager::new(roots), home)
    }

    fn write_with_mode(path: &Path, contents: &[u8], mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn file_mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    pub(super) fn config_path(manager: &HookManager, agent: Agent) -> PathBuf {
        manager.backend(agent).path().to_path_buf()
    }

    // The shape an external config manager renders: home-relative commands with its own key
    // order and formatting.
    fn home_relative_config(manager: &HookManager, agent: Agent, prefix: &str) -> Vec<u8> {
        manager.install(agent).unwrap();
        let installed: Value =
            serde_json::from_slice(&fs::read(config_path(manager, agent)).unwrap()).unwrap();
        let mut root = Map::new();
        root.insert("zeta".to_string(), Value::from(1));
        root.extend(installed.as_object().unwrap().clone());
        root.insert("alpha".to_string(), Value::from(2));
        let absolute = manager.roots.binary_path.display().to_string();
        serde_json::to_string(&Value::Object(root))
            .unwrap()
            .replace(&absolute, &format!("{prefix}{HOME_BINARY}"))
            .into_bytes()
    }

    fn home_relative_adapter(template: &AdapterTemplate, relative: &str) -> String {
        render_adapter(
            template.source,
            &format!("join(homedir(), \"{relative}\")"),
            template.host,
        )
    }

    #[test]
    fn home_relative_commands_count_as_installed_and_are_left_untouched() {
        for agent in [
            Agent::Claude,
            Agent::Codex,
            Agent::Droid,
            Agent::Qwen,
            Agent::Devin,
            Agent::Goose,
        ] {
            for prefix in ["~/", "$HOME/"] {
                let (mut manager, home) = manager_with_home_binary();
                manager.claude_interrupt = Some(true);
                let path = config_path(&manager, agent);
                let original = home_relative_config(&manager, agent, prefix);
                write_with_mode(&path, &original, 0o644);

                let status = manager.status(agent).unwrap();
                assert_eq!(status.state, HookState::Installed, "{agent:?} {prefix}");
                assert_eq!(
                    status.entries.len(),
                    subscribed_event_specs(agent, Capability::ALL).len()
                );
                assert!(
                    status.entries.iter().all(|e| e.command.starts_with(prefix)),
                    "status must report the command as written"
                );

                assert_eq!(manager.install(agent).unwrap().state, HookState::Installed);
                assert_eq!(fs::read(&path).unwrap(), original, "{agent:?} {prefix}");
                assert_eq!(file_mode(&path), 0o644);
                fs::remove_dir_all(home).unwrap();
            }
        }
    }

    #[test]
    fn a_home_relative_command_for_another_binary_is_replaced() {
        let (manager, home) = manager_with_home_binary();
        let path = manager.claude_settings_path();
        let original = String::from_utf8(home_relative_config(&manager, Agent::Claude, "~/"))
            .unwrap()
            .replace("~/.local/share/", "~/old/");
        write_with_mode(&path, original.as_bytes(), 0o644);

        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Drifted
        );
        assert_eq!(
            manager.install(Agent::Claude).unwrap().state,
            HookState::Installed
        );
        let after = fs::read_to_string(&path).unwrap();
        assert!(!after.contains("~/old/"));
        assert!(after.contains(&manager.roots.binary_path.display().to_string()));
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn reconciling_a_drifted_file_keeps_key_order_and_file_mode() {
        let (manager, home) = manager_with_home_binary();
        let path = manager.claude_settings_path();
        let mut value: Value =
            serde_json::from_slice(&home_relative_config(&manager, Agent::Claude, "~/")).unwrap();
        let hooks = value["hooks"].as_object_mut().unwrap();
        let first_event = hooks.keys().next().unwrap().clone();
        let untouched_event = hooks.keys().nth(1).unwrap().clone();
        hooks[&first_event] = serde_json::json!([]);
        let user_event = serde_json::json!([{"hooks": [{"type": "command", "command": "true"}]}]);
        hooks.insert("AUserEvent".to_string(), user_event);
        let before_events: Vec<String> = hooks.keys().cloned().collect();
        write_with_mode(&path, value.to_string().as_bytes(), 0o644);

        assert_eq!(
            manager.install(Agent::Claude).unwrap().state,
            HookState::Installed
        );
        let after: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let root_keys: Vec<&String> = after.as_object().unwrap().keys().collect();
        assert_eq!(root_keys, ["zeta", "hooks", "alpha"]);
        let after_events: Vec<String> = after["hooks"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(after_events, before_events);
        assert_eq!(
            after["hooks"][&untouched_event][0]["hooks"][0]["command"],
            format!("~/{HOME_BINARY} ingest --agent claude --event {untouched_event}")
        );
        assert_eq!(file_mode(&path), 0o644);
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn a_stale_owned_group_beside_the_installed_one_is_collapsed() {
        let (manager, home) = manager_with_home_binary();
        manager.install(Agent::Claude).unwrap();
        let path = manager.claude_settings_path();
        let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let stale = serde_json::json!({"hooks": [{
            "type": "command",
            "command": "/old/hooklinesinker ingest --agent claude --event Stop",
            "timeout": 5
        }]});
        value["hooks"]["Stop"].as_array_mut().unwrap().push(stale);
        fs::write(&path, value.to_string()).unwrap();

        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Drifted
        );
        assert_eq!(
            manager.install(Agent::Claude).unwrap().state,
            HookState::Installed
        );
        let after: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let stop = after["hooks"]["Stop"].as_array().unwrap();
        assert_eq!(stop.len(), 1);
        assert_eq!(
            stop[0]["hooks"][0]["command"],
            canonical_command(&manager.roots.binary_path, Agent::Claude, "Stop")
        );
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn an_owned_handler_inside_a_mixed_group_is_drift_that_install_resolves() {
        let (manager, home) = manager_with_home_binary();
        manager.install(Agent::Claude).unwrap();
        let path = manager.claude_settings_path();
        let canonical = canonical_command(&manager.roots.binary_path, Agent::Claude, "Stop");
        let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let mixed = serde_json::json!({"hooks": [
            {"type": "command", "command": "true"},
            {"type": "command", "command": canonical}
        ]});
        value["hooks"]["Stop"].as_array_mut().unwrap().push(mixed);
        fs::write(&path, value.to_string()).unwrap();

        assert_eq!(
            manager.status(Agent::Claude).unwrap().state,
            HookState::Drifted
        );
        assert_eq!(
            manager.install(Agent::Claude).unwrap().state,
            HookState::Installed
        );
        let after: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let stop = after["hooks"]["Stop"].as_array().unwrap();
        assert_eq!(
            stop[0]["hooks"],
            serde_json::json!([{"type": "command", "command": "true"}])
        );
        assert_eq!(stop[1]["hooks"][0]["command"], canonical);
        assert_eq!(stop.len(), 2);
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn an_installed_kimi_config_with_a_trailing_foreign_entry_is_left_untouched() {
        use std::os::unix::fs::MetadataExt;
        let (manager, home) = manager_with_home_binary();
        manager.install(Agent::Kimi).unwrap();
        let path = manager.kimi_config_path();
        let text = fs::read_to_string(&path).unwrap()
            + "\n[[hooks]]\nevent = \"Stop\"\ncommand = \"~/bin/notify Stop\"\ntimeout = 5\n";
        fs::write(&path, &text).unwrap();
        let inode = fs::metadata(&path).unwrap().ino();

        assert_eq!(
            manager.install(Agent::Kimi).unwrap().state,
            HookState::Installed
        );
        assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
        assert_eq!(fs::read_to_string(&path).unwrap(), text);
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn a_fresh_adapter_install_writes_the_absolute_binary_literal() {
        let (manager, home) = manager_with_home_binary();
        let literal = format!(
            "const HOOKLINESINKER_BIN: string = {};",
            string_literal(&manager.roots.binary_path)
        );
        for (agent, path) in [
            (Agent::Opencode, manager.opencode_plugin_path()),
            (Agent::Kilo, manager.kilo_plugin_path()),
            (Agent::Pi, manager.pi_extension_path()),
        ] {
            assert_eq!(manager.install(agent).unwrap().state, HookState::Installed);
            assert!(fs::read_to_string(&path).unwrap().contains(&literal));
            assert_eq!(file_mode(&path), 0o600);
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn the_absolute_adapter_rendering_imports_only_what_it_uses() {
        let (manager, home) = manager_with_home_binary();
        let literal = string_literal(&manager.roots.binary_path);
        let marker = format!("{MARKER_PREFIX}{}\n", crate::protocol::PROTOCOL_VERSION);
        let opencode_head = format!(
            "{marker}import {{ spawn }} from \"node:child_process\";\n\nconst HOOKLINESINKER_BIN: string = {literal};\n"
        );
        let pi_head = format!(
            "{marker}import {{ spawn }} from \"node:child_process\";\nimport {{ readdir, readFile }} from \"node:fs/promises\";\nimport {{ tmpdir }} from \"node:os\";\nimport {{ join, resolve as resolvePath }} from \"node:path\";\n\nconst HOOKLINESINKER_BIN: string = {literal};\n"
        );
        for (agent, path, template, head) in [
            (
                Agent::Opencode,
                manager.opencode_plugin_path(),
                &OPENCODE_ADAPTER,
                opencode_head,
            ),
            (Agent::Pi, manager.pi_extension_path(), &PI_ADAPTER, pi_head),
        ] {
            assert_eq!(template.source.matches(template.home_imports).count(), 1);
            manager.install(agent).unwrap();
            assert!(fs::read_to_string(&path).unwrap().starts_with(&head));
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn a_home_relative_adapter_is_installed_and_never_rewritten() {
        use std::os::unix::fs::MetadataExt;
        let (manager, home) = manager_with_home_binary();
        for (agent, path, template) in [
            (
                Agent::Opencode,
                manager.opencode_plugin_path(),
                &OPENCODE_ADAPTER,
            ),
            (Agent::Pi, manager.pi_extension_path(), &PI_ADAPTER),
        ] {
            let rendered = home_relative_adapter(template, HOME_BINARY);
            write_with_mode(&path, rendered.as_bytes(), 0o644);
            let inode = fs::metadata(&path).unwrap().ino();

            assert_eq!(manager.status(agent).unwrap().state, HookState::Installed);
            assert_eq!(manager.install(agent).unwrap().state, HookState::Installed);
            let after = fs::metadata(&path).unwrap();
            assert_eq!(after.ino(), inode);
            assert_eq!(fs::read_to_string(&path).unwrap(), rendered);
            assert_eq!(file_mode(&path), 0o644);
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn a_home_relative_adapter_for_another_binary_is_drifted() {
        let (manager, home) = manager_with_home_binary();
        for (agent, path, template) in [
            (
                Agent::Opencode,
                manager.opencode_plugin_path(),
                &OPENCODE_ADAPTER,
            ),
            (Agent::Pi, manager.pi_extension_path(), &PI_ADAPTER),
        ] {
            let rendered = home_relative_adapter(template, "old/hooklinesinker");
            write_with_mode(&path, rendered.as_bytes(), 0o644);
            assert_eq!(manager.status(agent).unwrap().state, HookState::Drifted);
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn a_home_relative_adapter_is_drifted_when_the_binary_lives_outside_home() {
        let base = temp_root("outside-home");
        let manager = HookManager::new(HookRoots::under_home(
            base.join("home"),
            base.join("opt/hooklinesinker"),
        ));
        let path = manager.opencode_plugin_path();
        let rendered = home_relative_adapter(&OPENCODE_ADAPTER, "../opt/hooklinesinker");
        write_with_mode(&path, rendered.as_bytes(), 0o644);

        assert_eq!(
            manager.status(Agent::Opencode).unwrap().state,
            HookState::Drifted
        );
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn a_drifted_adapter_is_rewritten_privately() {
        let (manager, home) = manager_with_home_binary();
        for (agent, path) in [
            (Agent::Opencode, manager.opencode_plugin_path()),
            (Agent::Kilo, manager.kilo_plugin_path()),
            (Agent::Pi, manager.pi_extension_path()),
        ] {
            manager.install(agent).unwrap();
            let generated = fs::read(&path).unwrap();
            let drifted = String::from_utf8(generated.clone()).unwrap() + "// edited\n";
            write_with_mode(&path, drifted.as_bytes(), 0o666);

            assert_eq!(manager.install(agent).unwrap().state, HookState::Installed);
            assert_eq!(fs::read(&path).unwrap(), generated);
            assert_eq!(file_mode(&path), 0o600);
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn an_installed_but_shared_writable_adapter_is_rewritten_privately() {
        let (manager, home) = manager_with_home_binary();
        for (agent, path) in [
            (Agent::Opencode, manager.opencode_plugin_path()),
            (Agent::Kilo, manager.kilo_plugin_path()),
            (Agent::Pi, manager.pi_extension_path()),
        ] {
            manager.install(agent).unwrap();
            let generated = fs::read(&path).unwrap();
            write_with_mode(&path, &generated, 0o666);

            assert_eq!(manager.install(agent).unwrap().state, HookState::Installed);
            assert_eq!(fs::read(&path).unwrap(), generated);
            assert_eq!(file_mode(&path), 0o600);
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn installing_into_a_writable_directory_is_refused_even_when_already_installed() {
        use std::os::unix::fs::PermissionsExt;
        let (manager, home) = manager_with_home_binary();
        for agent in Agent::ALL {
            manager.install(agent).unwrap();
            let dir = config_path(&manager, agent).parent().unwrap().to_path_buf();
            for mode in [0o775, 0o777] {
                fs::set_permissions(&dir, fs::Permissions::from_mode(mode)).unwrap();

                let error = manager.install(agent).unwrap_err();
                assert_eq!(
                    error.kind(),
                    io::ErrorKind::PermissionDenied,
                    "{agent:?} {mode:o}"
                );
            }
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn devin_grouped_hooks_preserve_foreign_config_and_modes() {
        let (manager, base) = manager();
        let path = config_path(&manager, Agent::Devin);
        let foreign = serde_json::json!({"matcher":"^exec$", "hooks":[{"type":"command","command":"echo audit"}]});
        let original =
            serde_json::json!({"model": "user-choice", "hooks": {"PreToolUse": [foreign]}});
        write_with_mode(&path, &serde_json::to_vec(&original).unwrap(), 0o640);
        let installed = manager.install(Agent::Devin).unwrap();
        assert_eq!(installed.state, HookState::Installed);
        assert_eq!(installed.entries.len(), 8);
        let bytes = fs::read(&path).unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["model"], "user-choice");
        assert_eq!(value["hooks"]["PreToolUse"][0], foreign);
        assert_eq!(
            value["hooks"]["SessionStart"][0],
            serde_json::json!({"hooks": [{
                "type": "command", "command": canonical_command(&manager.roots.binary_path, Agent::Devin, "SessionStart"), "timeout": 5
            }]})
        );
        assert_eq!(file_mode(&path), 0o640);
        assert_eq!(
            manager.install(Agent::Devin).unwrap().state,
            HookState::Installed
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(
            manager.uninstall(Agent::Devin).unwrap().state,
            HookState::Missing
        );
        let remaining: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(remaining["model"], "user-choice");
        assert_eq!(
            remaining["hooks"]["PreToolUse"],
            serde_json::json!([foreign])
        );
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn devin_invalid_hook_shapes_are_preserved() {
        let (manager, base) = manager();
        let path = config_path(&manager, Agent::Devin);
        for original in [r#"{"hooks": []}"#, r#"{"hooks": {"Stop": {}}}"#] {
            write_with_mode(&path, original.as_bytes(), 0o600);
            assert_eq!(
                manager.install(Agent::Devin).unwrap().state,
                HookState::Unsupported
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), original);
        }
        write_with_mode(&path, b"{broken", 0o600);
        assert!(manager.install(Agent::Devin).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"{broken");
        fs::remove_dir_all(base).unwrap();
    }
    #[test]
    fn goose_reconciles_regex_hooks_without_touching_settings() {
        let (manager, base) = manager();
        let path = config_path(&manager, Agent::Goose);
        let settings = manager.roots.goose_root.join("config/config.yaml");
        write_with_mode(&settings, b"plugins: user-owned\n", 0o600);
        let foreign = serde_json::json!({"matcher":"^audit$", "hooks":[{"type":"command","command":"echo audit"}]});
        write_with_mode(
            &path,
            serde_json::json!({"hooks":{"PreToolUse":[foreign]}})
                .to_string()
                .as_bytes(),
            0o640,
        );
        assert_eq!(
            manager.install(Agent::Goose).unwrap().state,
            HookState::Installed
        );
        let bytes = fs::read(&path).unwrap();
        let mut value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["hooks"]["PreToolUse"][1]["matcher"], ".*");
        assert_eq!(value["hooks"]["PreToolUse"][1]["hooks"][0]["timeout"], 5);
        assert_eq!(file_mode(&path), 0o640);
        manager.install(Agent::Goose).unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
        value["hooks"]["Stop"][0]["hooks"][0]["timeout"] = Value::from(9);
        fs::write(&path, value.to_string()).unwrap();
        assert_eq!(
            manager.status(Agent::Goose).unwrap().state,
            HookState::Drifted
        );
        manager.install(Agent::Goose).unwrap();
        assert_eq!(
            manager.status(Agent::Goose).unwrap().state,
            HookState::Installed
        );
        manager.uninstall(Agent::Goose).unwrap();
        let remaining: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            remaining["hooks"]["PreToolUse"],
            serde_json::json!([foreign])
        );
        assert_eq!(fs::read(&settings).unwrap(), b"plugins: user-owned\n");
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn prior_declared_executables_match_quoted_and_home_relative_spellings_only_for_exact_paths() {
        let (mut manager, base) = manager();
        let prior = manager.roots.home.join("my tools/hls-alpha");
        let active = manager.roots.home.join("bin/hls-beta");
        manager.roots.binary_path = active.clone();
        let manager = manager.with_prior_executables(vec![prior.clone()]);

        let claude_path = config_path(&manager, Agent::Claude);
        fs::create_dir_all(claude_path.parent().unwrap()).unwrap();
        let same_basename_foreign = serde_json::json!({
            "hooks": [{
                "type": "command",
                "command": format!(
                    "{} ingest --agent claude --event Stop",
                    shell_quote(&manager.roots.home.join("other/hls-alpha").display().to_string())
                ),
                "timeout": 5
            }]
        });
        for prior_command in [
            canonical_command(&prior, Agent::Claude, "Stop"),
            "~/'my tools/hls-alpha' ingest --agent claude --event Stop".to_string(),
            "$HOME/my\\ tools/hls-alpha ingest --agent claude --event Stop".to_string(),
        ] {
            fs::write(
                &claude_path,
                serde_json::json!({
                    "hooks": {
                        "Stop": [
                            same_basename_foreign,
                            {"hooks": [{"type": "command", "command": prior_command, "timeout": 5}]}
                        ]
                    }
                })
                .to_string(),
            )
            .unwrap();
            assert_eq!(
                manager.status(Agent::Claude).unwrap().state,
                HookState::Drifted,
                "expected drift for {prior_command}"
            );
            assert_eq!(
                manager.install(Agent::Claude).unwrap().state,
                HookState::Installed
            );
            let value: Value =
                serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
            let stop = value["hooks"]["Stop"].as_array().unwrap();
            assert_eq!(stop.len(), 2);
            assert_eq!(stop[0], same_basename_foreign);
            assert_eq!(
                stop[1]["hooks"][0]["command"],
                canonical_command(&active, Agent::Claude, "Stop")
            );
        }

        let kimi_path = config_path(&manager, Agent::Kimi);
        fs::create_dir_all(kimi_path.parent().unwrap()).unwrap();
        let kimi_prior = canonical_command(&prior, Agent::Kimi, "Stop");
        let kimi_home_rel = "~/'my tools/hls-alpha' ingest --agent kimi --event Stop";
        fs::write(
            &kimi_path,
            format!(
                "[[hooks]]\nevent = \"Stop\"\ncommand = \"{kimi_prior}\"\ntimeout = 5\n\n[[hooks]]\nevent = \"Stop\"\ncommand = \"{kimi_home_rel}\"\ntimeout = 5\n"
            ),
        )
        .unwrap();
        assert_eq!(
            manager.status(Agent::Kimi).unwrap().state,
            HookState::Drifted
        );
        assert_eq!(
            manager.install(Agent::Kimi).unwrap().state,
            HookState::Installed
        );
        let kimi_after = fs::read_to_string(&kimi_path).unwrap();
        assert!(kimi_after.contains(kimi_home_rel));
        assert!(!kimi_after.contains(&kimi_prior));
        assert!(kimi_after.contains(&canonical_command(&active, Agent::Kimi, "Stop")));

        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn fresh_install_creates_private_config_dir_even_under_umask_0002() {
        if std::env::var_os("HOOKLINESINKER_TEST_UMASK_CHILD").is_some() {
            let (manager, base) = manager();
            for agent in Agent::ALL {
                assert_eq!(
                    manager.install(agent).unwrap().state,
                    HookState::Installed,
                    "{agent:?}"
                );
                let dir = config_path(&manager, agent).parent().unwrap().to_path_buf();
                assert_eq!(file_mode(&dir), 0o700, "{agent:?}");
            }
            fs::remove_dir_all(base).unwrap();
            return;
        }
        let exe = std::env::current_exe().unwrap();
        let output = std::process::Command::new("sh")
            .args([
                "-c",
                "umask 0002 && exec \"$1\" --exact hooks::tests::fresh_install_creates_private_config_dir_even_under_umask_0002 --test-threads=1",
                "_",
            ])
            .arg(&exe)
            .env("HOOKLINESINKER_TEST_UMASK_CHILD", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "fresh install under umask 0002 failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn uninstall_on_missing_agent_configs_creates_no_directories_or_lock_files() {
        let (manager, base) = manager();
        for agent in Agent::ALL {
            let status = manager.uninstall(agent).unwrap();
            assert_eq!(status.state, HookState::Missing, "{agent:?}");
        }
        assert!(
            !base.exists(),
            "uninstall on absent agent configs must not create config directories or lock files"
        );

        let claude_dir = config_path(&manager, Agent::Claude)
            .parent()
            .unwrap()
            .to_path_buf();
        fs::create_dir_all(&claude_dir).unwrap();
        assert_eq!(
            manager.uninstall(Agent::Claude).unwrap().state,
            HookState::Missing
        );
        assert_eq!(
            fs::read_dir(&claude_dir).unwrap().count(),
            0,
            "uninstall on a missing config file must not leave a lock file behind"
        );
        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn install_into_preexisting_writable_dir_refuses_without_creating_lock_file() {
        use std::os::unix::fs::PermissionsExt;
        let (manager, base) = manager();
        let dir = config_path(&manager, Agent::Claude)
            .parent()
            .unwrap()
            .to_path_buf();
        fs::create_dir_all(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o777)).unwrap();

        let error = manager.install(Agent::Claude).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(
            fs::read_dir(&dir).unwrap().count(),
            0,
            "refused install must not create a lock file inside a writable directory"
        );
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn json_uninstall_leaves_configs_without_hooks_and_foreign_empty_arrays_untouched() {
        let (manager, base) = manager();
        for agent in [Agent::Claude, Agent::Qwen, Agent::Devin] {
            let path = config_path(&manager, agent);
            let without_hooks = r#"{"permissions":{"allow":["Bash"]}}"#;
            write_with_mode(&path, without_hooks.as_bytes(), 0o640);
            assert_eq!(
                manager.uninstall(agent).unwrap().state,
                HookState::Missing,
                "{agent:?}"
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), without_hooks);

            let empty_event = r#"{"hooks":{"Stop":[]}}"#;
            write_with_mode(&path, empty_event.as_bytes(), 0o640);
            assert_eq!(
                manager.uninstall(agent).unwrap().state,
                HookState::Missing,
                "{agent:?}"
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), empty_event);
        }

        let droid_path = config_path(&manager, Agent::Droid);
        let droid_empty = r#"{"Stop":[],"custom":true}"#;
        write_with_mode(&droid_path, droid_empty.as_bytes(), 0o640);
        assert_eq!(
            manager.uninstall(Agent::Droid).unwrap().state,
            HookState::Missing
        );
        assert_eq!(fs::read_to_string(&droid_path).unwrap(), droid_empty);

        let claude_path = config_path(&manager, Agent::Claude);
        let legacy_only = serde_json::json!({
            "hooks": {
                "Stop": [{"hooks": [{"type": "command", "command": "~/.claude/hooks/juggler/notify.sh Stop"}]}],
                "PreToolUse": []
            }
        });
        write_with_mode(&claude_path, legacy_only.to_string().as_bytes(), 0o640);
        assert_eq!(
            manager.uninstall(Agent::Claude).unwrap().state,
            HookState::Missing
        );
        let after: Value = serde_json::from_slice(&fs::read(&claude_path).unwrap()).unwrap();
        assert_eq!(after, serde_json::json!({"hooks": {"PreToolUse": []}}));

        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn mixed_group_only_owned_handlers_report_drifted_instead_of_missing() {
        let (manager, base) = manager();
        for agent in [Agent::Claude, Agent::Codex, Agent::Droid] {
            let path = config_path(&manager, agent);
            let canonical = canonical_command(&manager.roots.binary_path, agent, "Stop");
            let mixed = serde_json::json!([{
                "hooks": [
                    {"type": "command", "command": "echo foreign"},
                    {"type": "command", "command": canonical}
                ]
            }]);
            let config = if agent == Agent::Droid {
                serde_json::json!({"Stop": mixed})
            } else {
                serde_json::json!({"hooks": {"Stop": mixed}})
            };
            write_with_mode(&path, config.to_string().as_bytes(), 0o600);

            let status = manager.status(agent).unwrap();
            assert_eq!(status.state, HookState::Drifted, "{agent:?}");
            assert!(
                status.entries.is_empty(),
                "mixed groups must not be exposed as single-handler entries"
            );

            assert_eq!(manager.install(agent).unwrap().state, HookState::Installed);
            let after: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            let stop = if agent == Agent::Droid {
                after["Stop"].as_array().unwrap()
            } else {
                after["hooks"]["Stop"].as_array().unwrap()
            };
            assert_eq!(
                stop[0]["hooks"],
                serde_json::json!([{"type": "command", "command": "echo foreign"}])
            );
            assert_eq!(stop[1]["hooks"][0]["command"], canonical);
        }
        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn live_symlinks_needing_changes_refuse_and_preserve_links() {
        use std::os::unix::fs::symlink;

        let (hooks, base) = manager();
        let source_dir = base.join("managed");
        fs::create_dir_all(&source_dir).unwrap();

        let claude_source = source_dir.join("claude-settings.json");
        let claude_initial = r#"{"theme":"dark"}"#;
        fs::write(&claude_source, claude_initial).unwrap();
        let claude_link = config_path(&hooks, Agent::Claude);
        fs::create_dir_all(claude_link.parent().unwrap()).unwrap();
        symlink(&claude_source, &claude_link).unwrap();

        let kimi_source = source_dir.join("kimi-config.toml");
        let kimi_initial = "model = \"k2\"\n";
        fs::write(&kimi_source, kimi_initial).unwrap();
        let kimi_link = config_path(&hooks, Agent::Kimi);
        fs::create_dir_all(kimi_link.parent().unwrap()).unwrap();
        symlink(&kimi_source, &kimi_link).unwrap();

        let pi_source = source_dir.join("hooklinesinker-pi.ts");
        let pi_drifted = format!("{MARKER_PREFIX}1\n// stale adapter\n");
        fs::write(&pi_source, &pi_drifted).unwrap();
        let pi_link = config_path(&hooks, Agent::Pi);
        fs::create_dir_all(pi_link.parent().unwrap()).unwrap();
        symlink(&pi_source, &pi_link).unwrap();

        assert_eq!(
            hooks.status(Agent::Claude).unwrap().state,
            HookState::Missing
        );
        assert_eq!(hooks.status(Agent::Kimi).unwrap().state, HookState::Missing);
        assert_eq!(hooks.status(Agent::Pi).unwrap().state, HookState::Drifted);

        for (agent, link, source, expected_content) in [
            (Agent::Claude, &claude_link, &claude_source, claude_initial),
            (Agent::Kimi, &kimi_link, &kimi_source, kimi_initial),
            (Agent::Pi, &pi_link, &pi_source, pi_drifted.as_str()),
        ] {
            let err = hooks.install(agent).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::Unsupported, "{agent:?}: {err}");
            assert!(
                err.to_string().contains(&source.display().to_string()),
                "{agent:?} error should name target {}: {err}",
                source.display()
            );
            assert!(fs::symlink_metadata(link).unwrap().file_type().is_symlink());
            assert_eq!(fs::read_to_string(source).unwrap(), expected_content);
        }

        // Uninstall on hook-free live symlinks succeeds without replacing them.
        assert_eq!(
            hooks.uninstall(Agent::Claude).unwrap().state,
            HookState::Missing
        );
        assert!(
            fs::symlink_metadata(&claude_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read_to_string(&claude_source).unwrap(), claude_initial);

        assert_eq!(
            hooks.uninstall(Agent::Kimi).unwrap().state,
            HookState::Missing
        );
        assert!(
            fs::symlink_metadata(&kimi_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read_to_string(&kimi_source).unwrap(), kimi_initial);

        // Uninstall on drifted Pi symlink refuses and preserves link + target.
        let pi_uninstall_err = hooks.uninstall(Agent::Pi).unwrap_err();
        assert_eq!(pi_uninstall_err.kind(), io::ErrorKind::Unsupported);
        assert!(
            pi_uninstall_err
                .to_string()
                .contains(&pi_source.display().to_string())
        );
        assert!(
            fs::symlink_metadata(&pi_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read_to_string(&pi_source).unwrap(), pi_drifted);

        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn canonical_live_symlinks_accept_install_from_readonly_parent_and_refuse_uninstall() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let (hooks, base) = manager();
        let (seed_manager, seed_base) = manager();
        let seed_roots = HookRoots {
            binary_path: hooks.roots.binary_path.clone(),
            home: hooks.roots.home.clone(),
            ..seed_manager.roots
        };
        let seed = HookManager::new(seed_roots);
        let source_dir = base.join("managed");
        fs::create_dir_all(&source_dir).unwrap();

        let mut cases = Vec::new();
        for (agent, filename) in [
            (Agent::Claude, "claude-settings.json"),
            (Agent::Kimi, "kimi-config.toml"),
            (Agent::Pi, "hooklinesinker-pi.ts"),
        ] {
            seed.install(agent).unwrap();
            let canonical = fs::read_to_string(config_path(&seed, agent)).unwrap();
            let source = source_dir.join(filename);
            fs::write(&source, &canonical).unwrap();
            fs::set_permissions(&source, fs::Permissions::from_mode(0o444)).unwrap();

            let link = config_path(&hooks, agent);
            fs::create_dir_all(link.parent().unwrap()).unwrap();
            symlink(&source, &link).unwrap();
            fs::set_permissions(link.parent().unwrap(), fs::Permissions::from_mode(0o500)).unwrap();
            cases.push((agent, link, source, canonical));
        }

        for (agent, link, source, expected) in &cases {
            assert_eq!(hooks.status(*agent).unwrap().state, HookState::Installed);
            assert_eq!(hooks.install(*agent).unwrap().state, HookState::Installed);
            assert!(fs::symlink_metadata(link).unwrap().file_type().is_symlink());
            assert_eq!(fs::read_to_string(source).unwrap(), *expected);

            let uninstall_err = hooks.uninstall(*agent).unwrap_err();
            assert_eq!(uninstall_err.kind(), io::ErrorKind::Unsupported);
            assert!(
                uninstall_err
                    .to_string()
                    .contains(&source.display().to_string()),
                "{agent:?} uninstall error should name target {}: {uninstall_err}",
                source.display()
            );
            assert!(fs::symlink_metadata(link).unwrap().file_type().is_symlink());
            assert_eq!(fs::read_to_string(source).unwrap(), *expected);
        }

        for (_, link, source, _) in &cases {
            fs::set_permissions(link.parent().unwrap(), fs::Permissions::from_mode(0o700)).unwrap();
            fs::set_permissions(source, fs::Permissions::from_mode(0o600)).unwrap();
        }
        fs::remove_dir_all(seed_base).unwrap();
        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn dangling_symlinks_are_preserved_across_install_status_and_uninstall() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let (manager, base) = manager();
        let missing_dir = base.join("missing-targets");

        for agent in [Agent::Claude, Agent::Kimi, Agent::Pi, Agent::Cursor] {
            let link = config_path(&manager, agent);
            fs::create_dir_all(link.parent().unwrap()).unwrap();
            let target = missing_dir.join(format!("{}.cfg", agent.as_str()));
            symlink(&target, &link).unwrap();
            fs::set_permissions(link.parent().unwrap(), fs::Permissions::from_mode(0o500)).unwrap();

            assert_eq!(manager.status(agent).unwrap().state, HookState::Missing);
            assert!(
                fs::symlink_metadata(&link)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert!(!target.exists());

            let install_err = manager.install(agent).unwrap_err();
            assert_eq!(install_err.kind(), io::ErrorKind::Unsupported);
            assert!(
                install_err
                    .to_string()
                    .contains(&target.display().to_string()),
                "{agent:?} install error should name dangling target {}: {install_err}",
                target.display()
            );
            assert!(
                fs::symlink_metadata(&link)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert!(!target.exists());

            assert_eq!(manager.uninstall(agent).unwrap().state, HookState::Missing);
            assert!(
                fs::symlink_metadata(&link)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert!(!target.exists());

            fs::set_permissions(link.parent().unwrap(), fs::Permissions::from_mode(0o700)).unwrap();
        }

        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_legacy_adapters_and_json_legacy_handlers_are_preserved() {
        use std::os::unix::fs::symlink;

        let (hooks, base) = manager();
        let source_dir = base.join("managed");
        fs::create_dir_all(&source_dir).unwrap();

        // Recognized legacy Pi adapter symlink blocks both install and uninstall before writing.
        let pi_legacy_target = source_dir.join("juggler-pi.ts");
        let pi_legacy_body = "// Juggler extension for Pi v1\n";
        fs::write(&pi_legacy_target, pi_legacy_body).unwrap();
        let pi_legacy_link = hooks.pi_legacy_path();
        fs::create_dir_all(pi_legacy_link.parent().unwrap()).unwrap();
        symlink(&pi_legacy_target, &pi_legacy_link).unwrap();

        let install_err = hooks.install(Agent::Pi).unwrap_err();
        assert_eq!(install_err.kind(), io::ErrorKind::Unsupported);
        assert!(
            install_err
                .to_string()
                .contains(&pi_legacy_target.display().to_string())
        );
        assert!(!hooks.pi_extension_path().exists());
        assert!(
            fs::symlink_metadata(&pi_legacy_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            fs::read_to_string(&pi_legacy_target).unwrap(),
            pi_legacy_body
        );

        let uninstall_err = hooks.uninstall(Agent::Pi).unwrap_err();
        assert_eq!(uninstall_err.kind(), io::ErrorKind::Unsupported);
        assert!(
            uninstall_err
                .to_string()
                .contains(&pi_legacy_target.display().to_string())
        );
        assert!(
            fs::symlink_metadata(&pi_legacy_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            fs::read_to_string(&pi_legacy_target).unwrap(),
            pi_legacy_body
        );

        // Dangling legacy OpenCode adapter symlink is left untouched.
        let oc_legacy_link = hooks.opencode_legacy_path();
        fs::create_dir_all(oc_legacy_link.parent().unwrap()).unwrap();
        let oc_missing_target = source_dir.join("missing-juggler-opencode.ts");
        symlink(&oc_missing_target, &oc_legacy_link).unwrap();

        assert_eq!(
            hooks.install(Agent::Opencode).unwrap().state,
            HookState::Installed
        );
        assert!(
            fs::symlink_metadata(&oc_legacy_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            hooks.uninstall(Agent::Opencode).unwrap().state,
            HookState::Missing
        );
        assert!(
            fs::symlink_metadata(&oc_legacy_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );

        // Chained relative symlink with legacy JSON handler refuses uninstall and names final target.
        let claude_real = source_dir.join("real-claude.json");
        let legacy_json = serde_json::json!({
            "hooks": {
                "Stop": [{"hooks": [{"type": "command", "command": "~/.claude/hooks/juggler/notify.sh Stop"}]}]
            }
        });
        fs::write(&claude_real, legacy_json.to_string()).unwrap();
        let claude_hop = source_dir.join("hop-claude.json");
        symlink("real-claude.json", &claude_hop).unwrap();
        let claude_link = config_path(&hooks, Agent::Claude);
        fs::create_dir_all(claude_link.parent().unwrap()).unwrap();
        symlink(&claude_hop, &claude_link).unwrap();

        let err = hooks.uninstall(Agent::Claude).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        assert!(
            err.to_string().contains(&claude_real.display().to_string()),
            "expected final target {} in error: {err}",
            claude_real.display()
        );
        assert!(
            fs::symlink_metadata(&claude_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );

        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn symlink_edge_cases_cover_direct_antigravity_loops_modes_protocol_and_mixed_legacy() {
        use std::os::unix::fs::symlink;

        let (hooks, base) = manager();
        let source_dir = base.join("managed");
        fs::create_dir_all(&source_dir).unwrap();

        // Live symlinks for Direct (Cursor) and Antigravity refuse writes and preserve targets.
        for (agent, initial) in [
            (Agent::Cursor, r#"{"version":1,"hooks":{}}"#),
            (Agent::Antigravity, r#"{"foreign":{"Stop":[]}}"#),
        ] {
            let source = source_dir.join(format!("{}.json", agent.as_str()));
            fs::write(&source, initial).unwrap();
            let link = config_path(&hooks, agent);
            fs::create_dir_all(link.parent().unwrap()).unwrap();
            symlink(&source, &link).unwrap();

            let err = hooks.install(agent).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::Unsupported);
            assert!(err.to_string().contains(&source.display().to_string()));
            assert!(
                fs::symlink_metadata(&link)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert_eq!(fs::read_to_string(&source).unwrap(), initial);
        }

        // Symlink loop refuses cleanly with Unsupported rather than raw ELOOP.
        let loop_a = source_dir.join("loop-a.json");
        let loop_b = source_dir.join("loop-b.json");
        symlink(&loop_b, &loop_a).unwrap();
        symlink(&loop_a, &loop_b).unwrap();
        let codex_link = config_path(&hooks, Agent::Codex);
        fs::create_dir_all(codex_link.parent().unwrap()).unwrap();
        symlink(&loop_a, &codex_link).unwrap();
        let loop_err = hooks.install(Agent::Codex).unwrap_err();
        assert_eq!(loop_err.kind(), io::ErrorKind::Unsupported);
        assert!(loop_err.to_string().contains("symlink loop"));

        // Different-protocol TypeScript symlink returns Unsupported on install without modifying.
        let kilo_source = source_dir.join("kilo-v99.ts");
        fs::write(
            &kilo_source,
            format!("{MARKER_PREFIX}99\nexport default {{}};\n"),
        )
        .unwrap();
        let kilo_link = config_path(&hooks, Agent::Kilo);
        fs::create_dir_all(kilo_link.parent().unwrap()).unwrap();
        symlink(&kilo_source, &kilo_link).unwrap();
        let proto_status = hooks.install(Agent::Kilo).unwrap();
        assert_eq!(proto_status.state, HookState::Unsupported);
        assert_eq!(
            proto_status.reason,
            Some("the file was generated for a different protocol version")
        );
        assert!(
            fs::symlink_metadata(&kilo_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );

        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn symlink_mode_checks_legacy_mixing_and_canonical_json_legacy_refusals() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let (hooks, base) = manager();
        let source_dir = base.join("managed");
        fs::create_dir_all(&source_dir).unwrap();

        // Matching TypeScript symlink with 0o666 target is refused on install; 0o777 parent is refused.
        let (seed_manager, seed_base) = manager();
        let seed = HookManager::new(HookRoots {
            binary_path: hooks.roots.binary_path.clone(),
            home: hooks.roots.home.clone(),
            ..seed_manager.roots
        });
        seed.install(Agent::Pi).unwrap();
        let pi_canonical = fs::read_to_string(config_path(&seed, Agent::Pi)).unwrap();
        let pi_source = source_dir.join("pi-writable.ts");
        fs::write(&pi_source, &pi_canonical).unwrap();
        fs::set_permissions(&pi_source, fs::Permissions::from_mode(0o666)).unwrap();
        let pi_link = config_path(&hooks, Agent::Pi);
        fs::create_dir_all(pi_link.parent().unwrap()).unwrap();
        symlink(&pi_source, &pi_link).unwrap();
        let writable_target_err = hooks.install(Agent::Pi).unwrap_err();
        assert_eq!(writable_target_err.kind(), io::ErrorKind::Unsupported);
        assert!(
            writable_target_err
                .to_string()
                .contains(&pi_source.display().to_string())
        );

        fs::set_permissions(&pi_source, fs::Permissions::from_mode(0o444)).unwrap();
        fs::set_permissions(pi_link.parent().unwrap(), fs::Permissions::from_mode(0o777)).unwrap();
        let writable_dir_err = hooks.install(Agent::Pi).unwrap_err();
        assert_eq!(writable_dir_err.kind(), io::ErrorKind::PermissionDenied);
        assert!(
            !pi_link
                .parent()
                .unwrap()
                .join(".hooklinesinker-pi.ts.hooklinesinker.lock")
                .exists()
        );
        fs::set_permissions(pi_link.parent().unwrap(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&pi_source, fs::Permissions::from_mode(0o600)).unwrap();

        // Regular removable OpenCode adapter + recognized legacy symlink: uninstall removes the
        // regular adapter and then refuses on the legacy symlink; foreign legacy symlink stays untouched.
        hooks.install(Agent::Opencode).unwrap();
        let oc_legacy_target = source_dir.join("legacy-oc.ts");
        fs::write(&oc_legacy_target, "// Juggler plugin for OpenCode\n").unwrap();
        let oc_legacy_link = hooks.opencode_legacy_path();
        symlink(&oc_legacy_target, &oc_legacy_link).unwrap();
        let oc_un_err = hooks.uninstall(Agent::Opencode).unwrap_err();
        assert_eq!(oc_un_err.kind(), io::ErrorKind::Unsupported);
        assert!(
            oc_un_err
                .to_string()
                .contains(&oc_legacy_target.display().to_string())
        );
        assert!(!hooks.opencode_plugin_path().exists());
        assert!(
            fs::symlink_metadata(&oc_legacy_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );

        // Replace legacy target with foreign content: install and uninstall succeed, keeping symlink.
        fs::write(&oc_legacy_target, "// unrelated foreign plugin\n").unwrap();
        assert_eq!(
            hooks.install(Agent::Opencode).unwrap().state,
            HookState::Installed
        );
        assert_eq!(
            hooks.uninstall(Agent::Opencode).unwrap().state,
            HookState::Missing
        );
        assert!(
            fs::symlink_metadata(&oc_legacy_link)
                .unwrap()
                .file_type()
                .is_symlink()
        );

        // Live canonical JSON symlink with an extra legacy Juggler handler refuses install.
        seed.install(Agent::Claude).unwrap();
        let mut claude_doc: Value =
            serde_json::from_slice(&fs::read(config_path(&seed, Agent::Claude)).unwrap()).unwrap();
        claude_doc["hooks"]["Stop"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "hooks": [{"type": "command", "command": "~/.claude/hooks/juggler/notify.sh Stop"}]
            }));
        let claude_source = source_dir.join("claude-with-legacy.json");
        fs::write(&claude_source, claude_doc.to_string()).unwrap();
        let claude_link = config_path(&hooks, Agent::Claude);
        fs::create_dir_all(claude_link.parent().unwrap()).unwrap();
        symlink(&claude_source, &claude_link).unwrap();
        let claude_err = hooks.install(Agent::Claude).unwrap_err();
        assert_eq!(claude_err.kind(), io::ErrorKind::Unsupported);
        assert!(
            claude_err
                .to_string()
                .contains(&claude_source.display().to_string())
        );

        fs::remove_dir_all(seed_base).unwrap();
        fs::remove_dir_all(base).unwrap();
    }
}
