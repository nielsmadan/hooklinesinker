use crate::agents::profile;
use crate::protocol::{Agent, ProcessIdentity};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{HashMap, HashSet};
use std::io::{self, Read};
use std::path::Path;
use std::process::{Child, ExitStatus};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};

pub(crate) trait ProcessLiveness {
    fn process_is_alive(&self, identity: &ProcessIdentity) -> bool;
    fn processes_alive(&self, identities: &[&ProcessIdentity]) -> Vec<bool> {
        identities
            .iter()
            .map(|identity| self.process_is_alive(identity))
            .collect()
    }
}

pub(crate) trait ProcessLookup: ProcessLiveness {
    fn owner_of(&self, hook_pid: u32, agent: Agent) -> Option<ProcessIdentity>;
    fn goose_non_cli_host(&self, _hook_pid: u32) -> bool {
        false
    }
    fn nearest_agent(&self, _hook_pid: u32) -> Option<(Agent, ProcessIdentity)> {
        None
    }
    fn has_exclusive_session(&self, _identity: &ProcessIdentity, _agent: Agent) -> bool {
        true
    }
}

// An instant on the wire as RFC 3339, in memory as epoch seconds. Parsing happens once,
// at deserialization, so comparisons are integer arithmetic and a malformed timestamp
// fails its record instead of silently classifying itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Timestamp(u64);

impl Timestamp {
    pub(crate) fn now() -> Self {
        Self(epoch_now())
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        parse_epoch_seconds(text).map(Self)
    }

    pub(crate) const fn seconds_since(self, earlier: Self) -> u64 {
        self.0.saturating_sub(earlier.0)
    }

    pub(crate) const fn after_seconds(self, seconds: u64) -> Self {
        Self(self.0.saturating_add(seconds))
    }
}

impl std::fmt::Display for Timestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format_epoch_seconds(self.0))
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format_epoch_seconds(self.0))
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::parse(&text).ok_or_else(|| {
            serde::de::Error::custom("expected an RFC 3339 timestamp in UTC seconds")
        })
    }
}

pub(crate) struct CommandOutput {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
}

// Stdout is drained on its own thread so a full pipe, or a descendant holding it open after the
// child exits, still returns at the deadline. `Ok(None)` means the deadline passed.
pub(crate) fn wait_with_deadline(
    mut child: Child,
    deadline: Instant,
    stdout_cap: u64,
) -> io::Result<Option<CommandOutput>> {
    let (tx, rx) = mpsc::channel();
    if let Some(stdout) = child.stdout.take() {
        thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout.take(stdout_cap).read_to_end(&mut buf);
            let _ = tx.send(buf);
        });
    }
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
            other => {
                let _ = child.kill();
                let _ = child.wait();
                return other.map(|_| None);
            }
        }
    };
    match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(stdout) => Ok(Some(CommandOutput { status, stdout })),
        Err(RecvTimeoutError::Disconnected) => Ok(Some(CommandOutput {
            status,
            stdout: Vec::new(),
        })),
        Err(RecvTimeoutError::Timeout) => Ok(None),
    }
}

pub(crate) fn local_hostname() -> String {
    static HOSTNAME: OnceLock<String> = OnceLock::new();
    HOSTNAME
        .get_or_init(|| System::host_name().unwrap_or_else(|_| "localhost".to_string()))
        .clone()
}

pub(crate) fn now_rfc3339() -> String {
    format_epoch_seconds(epoch_now())
}

pub(crate) fn epoch_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub(crate) fn parse_epoch_seconds(s: &str) -> Option<u64> {
    let s = s.strip_suffix('Z')?;
    let (date, time) = s.split_once('T')?;
    let mut d = date.split('-');
    let year: i64 = d.next()?.parse().ok()?;
    let month: u32 = d.next()?.parse().ok()?;
    let day: u32 = d.next()?.parse().ok()?;
    if d.next().is_some() {
        return None;
    }
    let mut t = time.split(':');
    let hour: u64 = t.next()?.parse().ok()?;
    let minute: u64 = t.next()?.parse().ok()?;
    let second: u64 = t.next()?.parse().ok()?;
    if t.next().is_some()
        || !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if civil_from_days(days) != (year, month, day) {
        return None;
    }
    Some(u64::try_from(days).ok()? * 86_400 + hour * 3600 + minute * 60 + second)
}

#[allow(
    clippy::missing_panics_doc,
    reason = "every u64 second count fits in i64 days after division by 86400"
)]
pub(crate) fn format_epoch_seconds(seconds: u64) -> String {
    let days =
        i64::try_from(seconds / 86_400).expect("u64 seconds divided by 86_400 fits i64 days");
    let secs_of_day = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

// Howard Hinnant's civil_from_days algorithm.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = u32::try_from(doy - (153 * mp + 2) / 5 + 1)
        .expect("day of month is positive and at most 31");
    let m = u32::try_from(if mp < 10 { mp + 3 } else { mp - 9 })
        .expect("month is positive and at most 12");
    let year = if m <= 2 { y + 1 } else { y };
    (year, m, d)
}

// Howard Hinnant's days_from_civil; the exact inverse of civil_from_days.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProcessObservation {
    Live(u64),
    Absent,
    #[cfg(any(target_os = "macos", test))]
    Unknown,
}

impl ProcessObservation {
    fn is_alive_for(self, expected_started_at: &str) -> bool {
        match self {
            Self::Live(started) => format_epoch_seconds(started) == expected_started_at,
            Self::Absent => false,
            #[cfg(any(target_os = "macos", test))]
            Self::Unknown => true,
        }
    }
}

#[cfg(any(target_os = "macos", test))]
const MACOS_KINFO_PROC_SIZE: usize = 648;
#[cfg(any(target_os = "macos", test))]
const MACOS_KINFO_PROC_STARTTIME_SEC_OFFSET: usize = 0;
#[cfg(any(target_os = "macos", test))]
const MACOS_KINFO_PROC_STAT_OFFSET: usize = 36;
#[cfg(any(target_os = "macos", test))]
const MACOS_KINFO_PROC_PID_OFFSET: usize = 40;
#[cfg(any(target_os = "macos", test))]
const MACOS_SZOMB: u8 = 5;

// Darwin LP64 `struct kinfo_proc` layout from <sys/sysctl.h> and <sys/proc.h> (arm64 and x86_64).
#[cfg(any(target_os = "macos", test))]
fn classify_kinfo_proc(
    expected_pid: i32,
    len: usize,
    buf: &[u8; MACOS_KINFO_PROC_SIZE],
) -> ProcessObservation {
    if len == 0 {
        return ProcessObservation::Absent;
    }
    if len != MACOS_KINFO_PROC_SIZE {
        return ProcessObservation::Unknown;
    }
    let Ok(pid_bytes) =
        <[u8; 4]>::try_from(&buf[MACOS_KINFO_PROC_PID_OFFSET..MACOS_KINFO_PROC_PID_OFFSET + 4])
    else {
        return ProcessObservation::Unknown;
    };
    if i32::from_ne_bytes(pid_bytes) != expected_pid {
        return ProcessObservation::Unknown;
    }
    if buf[MACOS_KINFO_PROC_STAT_OFFSET] == MACOS_SZOMB {
        return ProcessObservation::Absent;
    }
    let Ok(sec_bytes) = <[u8; 8]>::try_from(
        &buf[MACOS_KINFO_PROC_STARTTIME_SEC_OFFSET..MACOS_KINFO_PROC_STARTTIME_SEC_OFFSET + 8],
    ) else {
        return ProcessObservation::Unknown;
    };
    let tv_sec = i64::from_ne_bytes(sec_bytes);
    u64::try_from(tv_sec).map_or(ProcessObservation::Unknown, ProcessObservation::Live)
}

#[cfg(target_os = "macos")]
mod macos_liveness {
    use super::{MACOS_KINFO_PROC_SIZE, ProcessObservation, classify_kinfo_proc};

    #[allow(
        unsafe_code,
        reason = "macOS KERN_PROC_PID sysctl queries PID, state, and start time without proc_pidinfo"
    )]
    fn sysctl_kinfo_proc(pid: libc::c_int) -> Result<(usize, [u8; MACOS_KINFO_PROC_SIZE]), i32> {
        let mut mib: [libc::c_int; 4] = [libc::CTL_KERN, libc::KERN_PROC, libc::KERN_PROC_PID, pid];
        let mut buf = [0u8; MACOS_KINFO_PROC_SIZE];
        let mut len: libc::size_t = buf.len();
        let mib_len = libc::c_uint::try_from(mib.len()).expect("MIB length 4 fits c_uint");
        // SAFETY: `mib` has `mib_len` initialized elements, `buf` is writable for `len` bytes,
        // `len` is initialized to `buf.len()`, and `newp` is null with `newlen == 0`.
        let rc = unsafe {
            *libc::__error() = 0;
            libc::sysctl(
                mib.as_mut_ptr(),
                mib_len,
                buf.as_mut_ptr().cast(),
                &raw mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc == 0 {
            Ok((len, buf))
        } else {
            // SAFETY: `__error()` returns the thread-local errno pointer.
            Err(unsafe { *libc::__error() })
        }
    }

    pub(super) fn observe_pid(pid: u32) -> ProcessObservation {
        if pid == 0 {
            return ProcessObservation::Absent;
        }
        let Ok(pid_i32) = libc::c_int::try_from(pid) else {
            return ProcessObservation::Absent;
        };
        for attempt in 0..2 {
            match sysctl_kinfo_proc(pid_i32) {
                Ok((len, buf)) => return classify_kinfo_proc(pid_i32, len, &buf),
                Err(libc::ESRCH) => return ProcessObservation::Absent,
                Err(libc::EINTR) if attempt == 0 => {}
                Err(_) => return ProcessObservation::Unknown,
            }
        }
        ProcessObservation::Unknown
    }
}

// A PID whose start time still matches is the same process; a reused PID is not.
#[cfg(target_os = "macos")]
fn pid_is_alive(identity: &ProcessIdentity) -> bool {
    let observation = macos_liveness::observe_pid(identity.pid);
    let observation = if matches!(observation, ProcessObservation::Absent) {
        macos_liveness::observe_pid(identity.pid)
    } else {
        observation
    };
    observation.is_alive_for(&identity.started_at)
}

#[cfg(not(target_os = "macos"))]
fn pid_is_alive(identity: &ProcessIdentity) -> bool {
    let pid = Pid::from_u32(identity.pid);
    let refresh_kind = ProcessRefreshKind::nothing().without_tasks();
    let mut current = System::new().expect("sysinfo supports every hooklinesinker target");
    current.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, refresh_kind);
    if current.process(pid).is_none() {
        current.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, refresh_kind);
    }
    current
        .process(pid)
        .is_some_and(|process| format_epoch_seconds(process.start_time()) == identity.started_at)
}

fn check_pids_observed(
    identities: &[&ProcessIdentity],
    mut observe: impl FnMut(&[Pid]) -> Vec<ProcessObservation>,
) -> Vec<bool> {
    if identities.is_empty() {
        return Vec::new();
    }
    let mut seen = HashSet::with_capacity(identities.len());
    let pids: Vec<Pid> = identities
        .iter()
        .filter_map(|identity| {
            seen.insert(identity.pid)
                .then_some(Pid::from_u32(identity.pid))
        })
        .collect();
    let mut observed = HashMap::with_capacity(pids.len());
    let mut missing = Vec::new();
    for (&pid, observation) in pids.iter().zip(observe(&pids)) {
        if matches!(observation, ProcessObservation::Absent) {
            missing.push(pid);
        } else {
            observed.insert(pid, observation);
        }
    }
    if !missing.is_empty() {
        for (&pid, observation) in missing.iter().zip(observe(&missing)) {
            if !matches!(observation, ProcessObservation::Absent) {
                observed.insert(pid, observation);
            }
        }
    }
    identities
        .iter()
        .map(|identity| {
            observed
                .get(&Pid::from_u32(identity.pid))
                .copied()
                .unwrap_or(ProcessObservation::Absent)
                .is_alive_for(&identity.started_at)
        })
        .collect()
}

#[cfg(target_os = "macos")]
fn pids_alive(identities: &[&ProcessIdentity]) -> Vec<bool> {
    check_pids_observed(identities, |batch| {
        batch
            .iter()
            .map(|pid| macos_liveness::observe_pid(pid.as_u32()))
            .collect()
    })
}

#[cfg(not(target_os = "macos"))]
fn pids_alive(identities: &[&ProcessIdentity]) -> Vec<bool> {
    if identities.is_empty() {
        return Vec::new();
    }
    let mut current = System::new().expect("sysinfo supports every hooklinesinker target");
    let refresh_kind = ProcessRefreshKind::nothing().without_tasks();
    check_pids_observed(identities, |batch| {
        current.refresh_processes_specifics(ProcessesToUpdate::Some(batch), true, refresh_kind);
        batch
            .iter()
            .map(|&pid| {
                current
                    .process(pid)
                    .map_or(ProcessObservation::Absent, |p| {
                        ProcessObservation::Live(p.start_time())
                    })
            })
            .collect()
    })
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SystemProcessLiveness;

impl ProcessLiveness for SystemProcessLiveness {
    fn process_is_alive(&self, identity: &ProcessIdentity) -> bool {
        pid_is_alive(identity)
    }

    fn processes_alive(&self, identities: &[&ProcessIdentity]) -> Vec<bool> {
        pids_alive(identities)
    }
}

struct AncestorEntry {
    parent: Option<u32>,
    name: String,
    started_at: String,
    cmd: Vec<std::ffi::OsString>,
}

#[derive(Default)]
struct AncestorCache {
    system: Option<System>,
    entries: HashMap<u32, Option<AncestorEntry>>,
}

impl AncestorCache {
    fn entry(&mut self, pid: u32) -> Option<&AncestorEntry> {
        let system = &mut self.system;
        self.entries
            .entry(pid)
            .or_insert_with(|| {
                let sys = system.get_or_insert_with(|| {
                    System::new().expect("sysinfo supports every hooklinesinker target")
                });
                let target = Pid::from_u32(pid);
                let refresh_kind = ProcessRefreshKind::nothing()
                    .without_tasks()
                    .with_cmd(UpdateKind::Always);
                // Ancestry matching reads name, parent, start time and argv.
                sys.refresh_processes_specifics(
                    ProcessesToUpdate::Some(&[target]),
                    true,
                    refresh_kind,
                );
                if sys.process(target).is_none() {
                    sys.refresh_processes_specifics(
                        ProcessesToUpdate::Some(&[target]),
                        true,
                        refresh_kind,
                    );
                }
                sys.process(target).map(|process| AncestorEntry {
                    parent: process.parent().map(Pid::as_u32),
                    name: process.name().to_string_lossy().into_owned(),
                    started_at: format_epoch_seconds(process.start_time()),
                    cmd: process.cmd().to_vec(),
                })
            })
            .as_ref()
    }

    fn owner_of(&mut self, hook_pid: u32, agent: Agent) -> Option<ProcessIdentity> {
        let mut current = Some(hook_pid);
        let mut depth = 0;
        while let Some(pid) = current {
            if depth > 64 {
                return None;
            }
            depth += 1;
            let entry = self.entry(pid)?;
            if is_agent_process(agent, &entry.name, &entry.cmd) {
                return Some(ProcessIdentity {
                    pid,
                    started_at: entry.started_at.clone(),
                    host: local_hostname(),
                });
            }
            current = entry.parent;
        }
        None
    }
}

pub(crate) struct SystemProcessLookup {
    cache: Mutex<AncestorCache>,
}

impl SystemProcessLookup {
    pub(crate) fn new() -> Self {
        Self {
            cache: Mutex::new(AncestorCache::default()),
        }
    }

    fn lock_cache(&self) -> MutexGuard<'_, AncestorCache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn expected_executables(agent: Agent) -> &'static [&'static str] {
        profile(agent).executable_names
    }
}

// Script-backed CLIs may retain the interpreter's process name.
fn is_script_runtime(name: &str) -> bool {
    matches!(name.to_ascii_lowercase().as_str(), "node" | "bun" | "deno")
}

// Linux may report Node's thread name; argv[0] still identifies the interpreter.
fn runs_a_script_runtime(name: &str, cmd: &[std::ffi::OsString]) -> bool {
    if is_script_runtime(name) {
        return true;
    }
    cmd.first().is_some_and(|argv0| {
        Path::new(argv0)
            .file_name()
            .is_some_and(|f| is_script_runtime(&f.to_string_lossy()))
    })
}

fn runtime_option_takes_operand(runtime: &str, text: &str) -> bool {
    matches!(
        (runtime, text),
        (
            "node",
            "-r" | "--require"
                | "--import"
                | "--loader"
                | "--experimental-loader"
                | "--conditions"
                | "-C"
                | "--icu-data-dir"
                | "--env-file"
                | "--env-file-if-exists"
                | "--allow-fs-read"
                | "--allow-fs-write"
                | "--build-snapshot-config"
                | "--cpu-prof-dir"
                | "--cpu-prof-interval"
                | "--cpu-prof-name"
                | "--diagnostic-dir"
                | "--disable-proto"
                | "--disable-warning"
                | "--dns-result-order"
                | "--experimental-config-file"
                | "--experimental-package-map"
                | "--experimental-sea-config"
                | "--heap-prof-dir"
                | "--heap-prof-interval"
                | "--heap-prof-name"
                | "--heapsnapshot-near-heap-limit"
                | "--heapsnapshot-signal"
                | "--input-type"
                | "--inspect-port"
                | "--debug-port"
                | "--inspect-publish-uid"
                | "--localstorage-file"
                | "--max-http-header-size"
                | "--max-old-space-size-percentage"
                | "--network-family-autoselection-attempt-timeout"
                | "--openssl-config"
                | "--redirect-warnings"
                | "--report-directory"
                | "--report-dir"
                | "--report-filename"
                | "--report-signal"
                | "--secure-heap"
                | "--secure-heap-min"
                | "--snapshot-blob"
                | "--title"
                | "--tls-cipher-list"
                | "--tls-keylog"
                | "--trace-event-categories"
                | "--trace-event-file-pattern"
                | "--trace-require-module"
                | "--unhandled-rejections"
                | "--use-largepages"
                | "--v8-pool-size"
                | "--watch-kill-signal"
                | "--watch-path"
                | "--max-old-space-size"
                | "--max-semi-space-size"
                | "--stack-size"
                | "--stack_size"
        ) | (
            "bun",
            "--preload" | "--require" | "-r" | "--cwd" | "--env-file" | "--config" | "-c"
        ) | (
            "deno",
            "--config" | "-c" | "--import-map" | "--lock" | "--cert" | "--location" | "--v8-flags"
        )
    )
}

fn runtime_script<'a>(name: &str, cmd: &'a [std::ffi::OsString]) -> Option<&'a std::ffi::OsStr> {
    let runtime = cmd
        .first()
        .and_then(|arg| Path::new(arg).file_name())
        .map(|arg| arg.to_string_lossy().to_ascii_lowercase())
        .filter(|arg| is_script_runtime(arg))
        .unwrap_or_else(|| name.to_ascii_lowercase());
    let mut args = cmd.iter().skip(1);
    let mut run = false;
    while let Some(arg) = args.next() {
        let text = arg.to_str()?;
        if text == "--" {
            return args.next().map(std::ffi::OsString::as_os_str);
        }
        if matches!(runtime.as_str(), "bun" | "deno") && text == "run" && !run {
            run = true;
            continue;
        }
        if matches!(text, "-e" | "--eval" | "-p" | "--print" | "eval" | "repl")
            || (runtime == "node"
                && (matches!(
                    text,
                    "--run" | "--test" | "--prof-process" | "--check" | "-c" | "inspect"
                ) || text.starts_with("--run=")
                    || (text.starts_with("-e") && !text.starts_with("--"))
                    || (text.starts_with("-p") && !text.starts_with("--"))))
            || text.starts_with("--eval=")
            || text.starts_with("--print=")
        {
            return None;
        }
        if runtime_option_takes_operand(&runtime, text) {
            args.next()?;
            continue;
        }
        if text.starts_with('-') {
            if (runtime == "node" && text.starts_with("--"))
                || text.contains('=')
                || matches!(
                    text,
                    "--no-warnings"
                        | "--trace-warnings"
                        | "--enable-source-maps"
                        | "--experimental-strip-types"
                        | "--watch"
                        | "--inspect"
                        | "--inspect-brk"
                )
                || (runtime == "deno"
                    && matches!(
                        text,
                        "-A" | "--allow-all"
                            | "--no-check"
                            | "--quiet"
                            | "-q"
                            | "--allow-read"
                            | "--allow-write"
                            | "--allow-env"
                            | "--allow-net"
                            | "--allow-run"
                    ))
                || (runtime == "bun" && matches!(text, "--bun" | "--silent" | "--hot"))
            {
                continue;
            }
            return None;
        }
        if runtime == "deno" && !run {
            return None;
        }
        // Bun run also accepts package scripts, which do not establish an executable owner.
        if runtime == "bun" && run && !text.contains('/') && !text.contains('\\') {
            return None;
        }
        return Some(arg.as_os_str());
    }
    None
}

fn is_owning_process(name: &str, cmd: &[std::ffi::OsString], expected: &[&str]) -> bool {
    if expected.iter().any(|e| name.eq_ignore_ascii_case(e)) {
        return true;
    }
    // A CLI that sets its process title (Pi does) overwrites the runtime's argv, so the
    // script path is gone and only argv[0] still names it.
    if is_script_runtime(name)
        && cmd.first().is_some_and(|argv0| {
            let argv0 = argv0.to_string_lossy();
            expected
                .iter()
                .any(|e| argv0.trim().eq_ignore_ascii_case(e))
        })
    {
        return true;
    }
    runs_a_script_runtime(name, cmd)
        && runtime_script(name, cmd).is_some_and(|arg| {
            Path::new(arg)
                .file_name()
                .map(|f| f.to_string_lossy())
                .is_some_and(|f| expected.iter().any(|e| f.eq_ignore_ascii_case(e)))
        })
}

fn antigravity_subcommand(cmd: &[std::ffi::OsString]) -> Option<&str> {
    let mut args = cmd.iter().skip(1);
    while let Some(arg) = args.next() {
        let text = arg.to_str()?;
        if text == "--" {
            return args.next()?.to_str();
        }
        if !text.starts_with('-') {
            return Some(text);
        }
        let (option, value) = text
            .split_once('=')
            .map_or((text, None), |(option, value)| (option, Some(value)));
        match option {
            "--add-dir"
            | "--agent"
            | "--conversation"
            | "--effort"
            | "--input-format"
            | "--json-schema"
            | "--log-file"
            | "--mode"
            | "--model"
            | "--new-project"
            | "--output-format"
            | "-p"
            | "--print"
            | "--print-timeout"
            | "--project"
            | "--prompt"
            | "-i"
            | "--prompt-interactive"
            | "--settings" => {
                if value.is_none() {
                    args.next()?;
                }
            }
            "-c"
            | "--continue"
            | "--dangerously-skip-permissions"
            | "--disable-slash-commands"
            | "--remote-control"
            | "--sandbox" => {}
            _ => return None,
        }
    }
    None
}

fn cursor_option(text: &str) -> (&str, bool) {
    if let Some(short) = text
        .strip_prefix('-')
        .filter(|short| !short.starts_with('-'))
    {
        for (index, flag) in short.char_indices() {
            let name = match flag {
                'p' => "--print",
                'f' => "--force",
                'k' => "--insecure",
                'H' => return ("--header", index + 1 < short.len()),
                'e' => return ("--endpoint", index + 1 < short.len()),
                'w' => return ("--worktree", index + 1 < short.len()),
                _ => return (text, false),
            };
            if index + 1 == short.len() {
                return (name, false);
            }
        }
        return (text, false);
    }
    text.split_once('=')
        .map_or((text, false), |(flag, _)| (flag, true))
}

fn cursor_interactive_args(args: &[std::ffi::OsString]) -> bool {
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let Some(text) = arg.to_str() else {
            return false;
        };
        let (flag, inline) = cursor_option(text);
        match flag {
            "--api-key"
            | "--auth-token"
            | "--header"
            | "--endpoint"
            | "--output-format"
            | "--mode"
            | "--model"
            | "--sandbox"
            | "--workspace"
            | "--add-dir"
            | "--plugin-dir"
            | "--worktree-base"
            | "--statsig-overrides"
            | "--website-url"
            | "--agent-endpoint"
            | "--base-url"
            | "--local-agent-api-key"
            | "--http-version"
            | "--repo-endpoint"
            | "--repo-http-version"
            | "--background-shell-timeout"
            | "--image"
            | "--new-session-id"
            | "--dev-raw-model-slug"
            | "--system-prompt"
            | "--conversation-history-file"
            | "--harness"
            | "--computer-use-coords"
            | "--allowed-tools"
            | "--exclude-tools"
            | "--data-dir"
            | "--min-version"
            | "--conversation-group-id" => {
                if !inline && args.next().is_none() {
                    return false;
                }
            }
            "--resume" | "--worktree" => {
                if !inline
                    && args
                        .clone()
                        .next()
                        .is_some_and(|arg| !arg.to_string_lossy().starts_with('-'))
                {
                    args.next();
                }
            }
            "--print"
            | "--stream-partial-output"
            | "--plan"
            | "--continue"
            | "--force"
            | "--yolo"
            | "--auto-review"
            | "--approve-mcps"
            | "--trust"
            | "--skip-worktree-setup"
            | "--debug"
            | "--stderr"
            | "--disable-project-configs"
            | "--enable-bedrock"
            | "--enable-local-bedrock"
            | "--authless"
            | "--insecure"
            | "--repo-insecure"
            | "--show-thinking"
            | "--printenv"
            | "--single-turn"
            | "--disable-indexing"
            | "--disable-codebase-ref"
            | "--warm-request-context"
            | "--exclude-workspace-context"
            | "--disable-auto-update"
            | "--endless-retries"
            | "--retry-all-inference-errors"
            | "--with-diffs" => {}
            "--" => {
                return args
                    .next()
                    .is_none_or(|arg| !matches!(arg.to_str(), Some("worker" | "persist" | "acp")));
            }
            _ if text.starts_with('-') => return false,
            _ => return !matches!(text, "worker" | "persist" | "acp"),
        }
    }
    true
}

fn is_cursor_process(name: &str, cmd: &[std::ffi::OsString]) -> bool {
    let launcher = cmd
        .first()
        .and_then(|arg| Path::new(arg).file_name())
        .and_then(|name| name.to_str())
        .is_some_and(|name| matches!(name, "agent" | "cursor-agent"));
    if !runs_a_script_runtime(name, cmd) && !launcher && !matches!(name, "agent" | "cursor-agent") {
        return false;
    }
    let Some(script) = runtime_script("node", cmd) else {
        return false;
    };
    let path = Path::new(script);
    let Some(versions) = path.parent().and_then(Path::parent) else {
        return false;
    };
    if !path.is_absolute()
        || path.file_name().is_none_or(|name| name != "index.js")
        || versions.file_name().is_none_or(|name| name != "versions")
        || versions
            .parent()
            .and_then(Path::file_name)
            .is_none_or(|name| name != "cursor-agent")
        || path
            .components()
            .any(|part| part.as_os_str().to_string_lossy().ends_with(".app"))
    {
        return false;
    }
    let Some(index) = cmd.iter().position(|arg| arg == script) else {
        return false;
    };
    cursor_interactive_args(&cmd[index + 1..])
}

fn is_agent_process(agent: Agent, name: &str, cmd: &[std::ffi::OsString]) -> bool {
    if agent == Agent::Cursor {
        return is_cursor_process(name, cmd);
    }
    if agent == Agent::Antigravity {
        let Some(executable) = cmd.first().map(Path::new) else {
            return false;
        };
        if antigravity_subcommand(cmd) == Some("remote-control") {
            return false;
        }
        if executable
            .components()
            .any(|component| component.as_os_str().to_string_lossy().ends_with(".app"))
        {
            return false;
        }
        return executable
            .file_name()
            .is_some_and(|file| file == "agy" || file == "antigravity")
            && profile(agent).executable_names.contains(&name);
    }
    is_owning_process(name, cmd, SystemProcessLookup::expected_executables(agent))
}

pub(crate) fn is_shared_session_host(agent: Agent, cmd: &[std::ffi::OsString]) -> bool {
    if agent == Agent::Goose {
        return cmd
            .get(1)
            .and_then(|arg| arg.to_str())
            .is_some_and(|command| matches!(command, "acp" | "serve" | "gateway" | "gw"));
    }
    let markers = profile(agent).shared_host_markers;
    cmd.iter().skip(1).any(|arg| {
        let arg = arg.to_string_lossy();
        markers.iter().any(|marker| {
            arg == *marker
                || arg
                    .strip_prefix(marker)
                    .is_some_and(|rest| rest.starts_with('='))
        })
    })
}

impl Default for SystemProcessLookup {
    fn default() -> Self {
        Self::new()
    }
}

impl ProcessLiveness for SystemProcessLookup {
    fn process_is_alive(&self, identity: &ProcessIdentity) -> bool {
        pid_is_alive(identity)
    }

    fn processes_alive(&self, identities: &[&ProcessIdentity]) -> Vec<bool> {
        pids_alive(identities)
    }
}

fn nearest_agent_in(
    hook_pid: u32,
    mut observe: impl FnMut(u32) -> Option<(Option<u32>, Option<(Agent, ProcessIdentity)>)>,
) -> Option<(Agent, ProcessIdentity)> {
    let mut current = hook_pid;
    for _ in 0..64 {
        let (parent, agent) = observe(current)?;
        if agent.is_some() {
            return agent;
        }
        current = parent?;
    }
    None
}

fn goose_non_cli_in(
    hook_pid: u32,
    mut observe: impl FnMut(u32) -> Option<(Option<u32>, String, Vec<std::ffi::OsString>)>,
) -> bool {
    let mut current = hook_pid;
    for _ in 0..64 {
        let Some((parent, name, cmd)) = observe(current) else {
            return false;
        };
        if is_owning_process(&name, &cmd, &["goosed"]) {
            return true;
        }
        if is_owning_process(&name, &cmd, &["goose"]) {
            return cmd.get(1).is_some_and(|arg| arg == "serve");
        }
        let Some(parent) = parent else {
            return false;
        };
        current = parent;
    }
    false
}

impl ProcessLookup for SystemProcessLookup {
    fn goose_non_cli_host(&self, hook_pid: u32) -> bool {
        let mut cache = self.lock_cache();
        goose_non_cli_in(hook_pid, |pid| {
            let entry = cache.entry(pid)?;
            Some((entry.parent, entry.name.clone(), entry.cmd.clone()))
        })
    }

    fn nearest_agent(&self, hook_pid: u32) -> Option<(Agent, ProcessIdentity)> {
        let mut cache = self.lock_cache();
        nearest_agent_in(hook_pid, |pid| {
            let entry = cache.entry(pid)?;
            let agent = Agent::ALL
                .into_iter()
                .find(|agent| is_agent_process(*agent, &entry.name, &entry.cmd))
                .map(|agent| {
                    (
                        agent,
                        ProcessIdentity {
                            pid,
                            started_at: entry.started_at.clone(),
                            host: local_hostname(),
                        },
                    )
                });
            Some((entry.parent, agent))
        })
    }

    fn has_exclusive_session(&self, identity: &ProcessIdentity, agent: Agent) -> bool {
        let mut cache = self.lock_cache();
        cache.entry(identity.pid).is_some_and(|entry| {
            entry.started_at == identity.started_at && !is_shared_session_host(agent, &entry.cmd)
        })
    }

    fn owner_of(&self, hook_pid: u32, agent: Agent) -> Option<ProcessIdentity> {
        self.lock_cache().owner_of(hook_pid, agent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_owner_requires_the_bundle_entrypoint_and_an_interactive_invocation() {
        let script = "/home/user/.local/share/cursor-agent/versions/2026.11.05-86047df/index.js";
        for (name, args, expected) in [
            (
                "node",
                vec![
                    "/home/user/.local/bin/agent",
                    "--use-system-ca",
                    script,
                    "--print",
                    "hello",
                ],
                true,
            ),
            (
                "cursor-agent",
                vec!["/bin/cursor-agent", script, "--resume", "chat-id"],
                true,
            ),
            (
                "node",
                vec!["node", script, "--model", "worker", "--print", "hello"],
                true,
            ),
            (
                "node",
                vec!["node", script, "--model=worker", "--print", "hello"],
                true,
            ),
            ("node", vec!["node", script, "agent", "worker"], true),
            ("agent", vec!["/bin/agent", "--print", "hello"], false),
            (
                "cursor-agent",
                vec!["cursor-agent", "/other/index.js"],
                false,
            ),
            ("node", vec!["node", "/other/index.js", script], false),
            ("node", vec!["node", "-e", "hello", script], false),
            (
                "node",
                vec!["node", "--require", script, "/other/index.js"],
                false,
            ),
            ("sh", vec!["sh", "-c", script], false),
            ("node", vec!["node", script, "worker"], false),
            (
                "node",
                vec!["node", script, "--model", "auto", "persist", "start"],
                false,
            ),
            ("node", vec!["node", script, "--acp"], false),
            ("node", vec!["node", script, "--", "acp"], false),
            (
                "node",
                vec![
                    "node",
                    "/Applications/Cursor.app/cursor-agent/versions/v/index.js",
                ],
                false,
            ),
        ] {
            let args = args
                .into_iter()
                .map(std::ffi::OsString::from)
                .collect::<Vec<_>>();
            assert_eq!(
                is_agent_process(Agent::Cursor, name, &args),
                expected,
                "{name} {args:?}"
            );
        }
    }

    #[test]
    fn cursor_launchers_survive_linux_thread_names() {
        let script = "/home/user/.local/share/cursor-agent/versions/test/index.js";
        for launcher in ["/bin/agent", "/bin/cursor-agent"] {
            let args = [launcher, "--use-system-ca", script, "--print", "hello"]
                .map(std::ffi::OsString::from);
            assert!(is_agent_process(Agent::Cursor, "MainThread", &args));
        }
        let unrelated = ["/bin/unrelated", script].map(std::ffi::OsString::from);
        assert!(!is_agent_process(Agent::Cursor, "MainThread", &unrelated));
    }

    #[test]
    fn cursor_options_preserve_chat_ownership_and_server_exclusions() {
        for (args, expected) in [
            (vec!["-pf", "hello"], true),
            (vec!["-HTest:value", "--print", "hello"], true),
            (vec!["-ehttp://localhost:9000", "--print", "hello"], true),
            (vec!["-wreview-branch", "--print", "hello"], true),
            (vec!["-pkfHTest:value", "hello"], true),
            (
                vec!["--auth-token", "worker", "--single-turn", "-p", "hello"],
                true,
            ),
            (vec!["--auth-token=worker", "-p", "hello"], true),
            (
                vec![
                    "--background-shell-timeout",
                    "10",
                    "--show-thinking",
                    "-p",
                    "hello",
                ],
                true,
            ),
            (
                vec![
                    "--system-prompt",
                    "worker",
                    "--disable-auto-update",
                    "-p",
                    "hello",
                ],
                true,
            ),
            (vec!["-pf", "worker"], false),
            (vec!["-HTest:value", "persist", "start"], false),
            (vec!["-ehttp://localhost:9000", "acp"], false),
            (vec!["-wreview-branch", "--acp"], false),
            (vec!["--auth-token", "worker", "worker"], false),
            (vec!["--single-turn", "persist", "start"], false),
            (vec!["--image", "worker", "acp"], false),
            (vec!["-pfq", "hello"], false),
            (vec!["-pH"], false),
            (vec!["--auth-token"], false),
        ] {
            let cmd = ["node", "/home/user/cursor-agent/versions/test/index.js"]
                .into_iter()
                .chain(args)
                .map(std::ffi::OsString::from)
                .collect::<Vec<_>>();
            assert_eq!(
                is_agent_process(Agent::Cursor, "node", &cmd),
                expected,
                "{cmd:?}"
            );
        }
    }

    #[test]
    fn antigravity_owner_requires_the_cli_launcher_not_app_or_backend() {
        for (name, args, expected) in [
            ("agy", vec!["/bin/agy", "--continue"], true),
            ("antigravity", vec!["/bin/antigravity", "-p", "hello"], true),
            (
                "antigravity",
                vec!["/Applications/Antigravity.app/Contents/MacOS/antigravity"],
                false,
            ),
            (
                "language_server_macos_arm",
                vec!["language_server_macos_arm", "antigravity"],
                false,
            ),
            ("sh", vec!["sh", "-c", "agy"], false),
            (
                "antigravity",
                vec!["/bin/antigravity", "remote-control", "start"],
                false,
            ),
            ("antigravity", vec![], false),
        ] {
            let args = args
                .into_iter()
                .map(std::ffi::OsString::from)
                .collect::<Vec<_>>();
            assert_eq!(is_agent_process(Agent::Antigravity, name, &args), expected);
        }
    }

    #[test]
    fn antigravity_remote_daemon_exclusion_respects_global_option_operands() {
        for (args, expected) in [
            (
                vec!["--log-file", "/tmp/ag.log", "remote-control", "start"],
                false,
            ),
            (
                vec!["--log-file=/tmp/ag.log", "remote-control", "start"],
                false,
            ),
            (
                vec!["--continue", "--sandbox", "remote-control", "start"],
                false,
            ),
            (
                vec!["--sandbox=true", "--model", "example", "remote-control"],
                false,
            ),
            (
                vec!["--add-dir", "remote-control", "remote-control", "start"],
                false,
            ),
            (vec!["--", "remote-control", "start"], false),
            (vec!["--log-file", "remote-control"], true),
            (vec!["--log-file=remote-control"], true),
            (vec!["-p", "remote-control"], true),
            (vec!["--prompt=remote-control"], true),
            (vec!["--prompt-interactive", "remote-control"], true),
            (
                vec!["--settings", "remote-control", "agent", "remote-control"],
                true,
            ),
            (vec!["help", "remote-control"], true),
            (vec!["explain", "remote-control"], true),
        ] {
            for name in ["agy", "antigravity"] {
                let cmd = std::iter::once(name)
                    .chain(args.iter().copied())
                    .map(std::ffi::OsString::from)
                    .collect::<Vec<_>>();
                assert_eq!(
                    is_agent_process(Agent::Antigravity, name, &cmd),
                    expected,
                    "{cmd:?}"
                );
            }
        }
    }

    #[test]
    fn server_launch_modes_are_shared_session_hosts() {
        for (agent, args) in [
            (Agent::Codex, vec!["codex", "app-server", "daemon"]),
            (Agent::Codex, vec!["codex", "mcp-server"]),
            (Agent::Qwen, vec!["node", "/bin/qwen", "--acp"]),
            (Agent::Qwen, vec!["qwen", "--experimental-acp"]),
            (Agent::Qwen, vec!["qwen", "--acp=true"]),
            (Agent::Qwen, vec!["qwen", "serve"]),
            (Agent::Kimi, vec!["kimi", "acp"]),
            (Agent::Kimi, vec!["kimi", "--acp"]),
            (Agent::Kimi, vec!["kimi", "web"]),
            (Agent::Kimi, vec!["kimi", "--wire"]),
        ] {
            let args: Vec<_> = args.into_iter().map(std::ffi::OsString::from).collect();
            assert!(is_shared_session_host(agent, &args), "{agent:?} {args:?}");
        }
    }

    #[test]
    fn interactive_launch_modes_allow_foreground_replacement() {
        for (agent, args) in [
            (Agent::Codex, vec!["codex", "resume"]),
            (Agent::Codex, vec!["codex", "fork"]),
            (Agent::Qwen, vec!["node", "/bin/qwen", "--resume"]),
            (Agent::Kimi, vec!["kimi", "--continue"]),
        ] {
            let args: Vec<_> = args.into_iter().map(std::ffi::OsString::from).collect();
            assert!(!is_shared_session_host(agent, &args), "{agent:?} {args:?}");
        }
    }

    #[test]
    fn epoch_zero_is_the_unix_epoch() {
        assert_eq!(format_epoch_seconds(0), "1970-01-01T00:00:00Z");
    }

    #[test]
    fn a_known_timestamp_formats_correctly() {
        assert_eq!(format_epoch_seconds(1_798_761_296), "2026-12-31T23:54:56Z");
    }

    #[test]
    fn parse_epoch_seconds_inverts_format() {
        for secs in [
            0u64,
            1,
            86_399,
            86_400,
            1_000_000_000,
            1_798_761_296,
            4_102_444_800,
        ] {
            assert_eq!(parse_epoch_seconds(&format_epoch_seconds(secs)), Some(secs));
        }
    }

    #[test]
    fn parse_epoch_seconds_rejects_malformed() {
        for bad in [
            "",
            "not-a-date",
            "2026-12-31 23:54:56Z",
            "2026-13-01T00:00:00Z",
            "2026-12-31T23:54:56",
        ] {
            assert_eq!(parse_epoch_seconds(bad), None);
        }
    }

    fn os_string_argv(args: &[&str]) -> Vec<std::ffi::OsString> {
        args.iter().map(std::ffi::OsString::from).collect()
    }

    #[test]
    fn exact_process_name_matches_without_inspecting_argv() {
        assert!(is_owning_process("droid", &[], &["droid"]));
        assert!(is_owning_process("kimi-code", &[], &["kimi-code"]));
    }

    #[test]
    fn kimi_matches_both_the_documented_command_name_and_its_renamed_title() {
        let candidates = SystemProcessLookup::expected_executables(Agent::Kimi);
        assert!(is_owning_process("kimi", &[], candidates));
        assert!(is_owning_process("kimi-code", &[], candidates));
        assert!(!is_owning_process("kimi-cli", &[], candidates));
    }

    #[test]
    fn kimi_node_shim_matches_by_the_documented_kimi_argv_basename() {
        let candidates = SystemProcessLookup::expected_executables(Agent::Kimi);
        let argv = os_string_argv(&["node", "/usr/local/bin/kimi"]);
        assert!(is_owning_process("node", &argv, candidates));
    }

    #[test]
    fn node_shim_matches_by_the_invoked_scripts_file_name() {
        let argv = os_string_argv(&["node", "/usr/local/bin/qwen", "--flag"]);
        assert!(is_owning_process("node", &argv, &["qwen"]));
    }

    #[test]
    fn a_runtime_reporting_its_thread_name_matches_by_the_invoked_scripts_file_name() {
        let argv = os_string_argv(&["/usr/local/bin/node", "/usr/local/bin/qwen"]);
        assert!(is_owning_process("MainThread", &argv, &["qwen"]));
    }

    #[test]
    fn a_thread_named_process_that_is_not_a_runtime_never_matches() {
        let argv = os_string_argv(&["bash", "-c", "qwen"]);
        assert!(!is_owning_process("MainThread", &argv, &["qwen"]));
    }

    #[test]
    fn a_renamed_runtime_without_a_matching_argv_entry_does_not_match() {
        let argv = os_string_argv(&["node", "/usr/local/bin/some-other-cli"]);
        assert!(!is_owning_process("MainThread", &argv, &["qwen"]));
    }

    // Only argv[0] names the running interpreter: `sudo` forks rather than execs, so an
    // ancestor that merely passes a runtime path along must not be read as that runtime.
    #[test]
    fn a_launcher_that_merely_mentions_a_runtime_in_its_arguments_never_matches() {
        let argv = os_string_argv(&["sudo", "/usr/local/bin/node", "/usr/local/bin/qwen"]);
        assert!(!is_owning_process("sudo", &argv, &["qwen"]));
    }

    #[test]
    fn a_runtime_retitled_to_the_agents_name_matches_by_argv0() {
        let candidates = SystemProcessLookup::expected_executables(Agent::Pi);
        assert!(is_owning_process(
            "node",
            &os_string_argv(&["pi"]),
            candidates
        ));
        assert!(is_owning_process(
            "node",
            &os_string_argv(&["pi     "]),
            candidates
        ));
    }

    #[test]
    fn a_runtime_retitled_to_another_name_does_not_match() {
        let argv = os_string_argv(&["qwen"]);
        assert!(!is_owning_process("node", &argv, &["pi"]));
    }

    #[test]
    fn node_process_without_a_matching_argv_entry_does_not_match() {
        let argv = os_string_argv(&["node", "/usr/local/bin/some-other-cli"]);
        assert!(!is_owning_process("node", &argv, &["qwen"]));
    }

    #[test]
    fn a_non_runtime_process_never_matches_via_the_argv_fallback() {
        let argv = os_string_argv(&["bash", "-c", "qwen"]);
        assert!(!is_owning_process("bash", &argv, &["qwen"]));
    }

    #[test]
    fn kilo_owner_matches_native_and_runtime_launchers() {
        let names = crate::agents::profile(Agent::Kilo).executable_names;
        for name in ["kilo", "kilocode"] {
            assert!(is_owning_process(
                name,
                &os_string_argv(&[name, "run"]),
                names
            ));
            assert!(is_owning_process(
                "node",
                &os_string_argv(&["node", name]),
                names
            ));
        }
        assert!(!is_owning_process(
            "node",
            &os_string_argv(&["node", "other.js", "kilo"]),
            names
        ));
    }

    #[test]
    fn an_implausible_pid_is_never_alive() {
        let lookup = SystemProcessLookup::new();
        let identity = ProcessIdentity {
            pid: u32::MAX,
            started_at: "1970-01-01T00:00:00Z".into(),
            host: "test".into(),
        };
        assert!(!lookup.process_is_alive(&identity));
        assert!(!SystemProcessLiveness.process_is_alive(&identity));
    }
    #[test]
    fn liveness_observes_processes_started_after_lookup_creation_and_their_exit() {
        let lookup = SystemProcessLookup::new();
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let pid = Pid::from_u32(child.id());
        let mut current = System::new().unwrap();
        current.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing(),
        );
        let observation = current.process(pid).map(|process| {
            let identity = ProcessIdentity {
                pid: child.id(),
                started_at: format_epoch_seconds(process.start_time()),
                host: local_hostname(),
            };
            assert!(
                lookup.process_is_alive(&identity),
                "a process absent from the snapshot must be confirmed live, not swept"
            );
            assert!(SystemProcessLookup::new().process_is_alive(&identity));
            let alive = SystemProcessLiveness.process_is_alive(&identity);
            (identity, alive)
        });
        child.kill().unwrap();
        child.wait().unwrap();
        let (identity, alive) = observation.expect("the spawned process is observable");
        assert!(alive);
        assert!(!lookup.process_is_alive(&identity));
        assert!(!SystemProcessLiveness.process_is_alive(&identity));
    }

    #[test]
    fn targeted_ancestor_lookup_matches_full_table_and_checks_generation() {
        let mut full = System::new().unwrap();
        full.refresh_processes_specifics(
            ProcessesToUpdate::All,
            true,
            ProcessRefreshKind::nothing().with_cmd(UpdateKind::Always),
        );
        let lookup = SystemProcessLookup::new();
        let mut cache = lookup.lock_cache();
        let mut current = Some(std::process::id());
        let mut checked = 0;
        while let Some(pid) = current {
            if checked >= 64 {
                break;
            }
            let Some(expected) = full.process(Pid::from_u32(pid)) else {
                break;
            };
            let actual = cache.entry(pid).expect("live ancestor must be resolved");
            assert_eq!(actual.parent, expected.parent().map(Pid::as_u32));
            assert_eq!(actual.name, expected.name().to_string_lossy());
            assert_eq!(
                actual.started_at,
                format_epoch_seconds(expected.start_time())
            );
            assert_eq!(actual.cmd, expected.cmd());
            current = actual.parent;
            checked += 1;
        }
        assert!(checked >= 1);
        drop(cache);

        let self_pid = std::process::id();
        let self_started = format_epoch_seconds(
            full.process(Pid::from_u32(self_pid))
                .expect("current process must exist")
                .start_time(),
        );
        let matching = ProcessIdentity {
            pid: self_pid,
            started_at: self_started,
            host: local_hostname(),
        };
        let mismatched = ProcessIdentity {
            pid: self_pid,
            started_at: "1970-01-01T00:00:00Z".into(),
            host: local_hostname(),
        };
        assert!(lookup.has_exclusive_session(&matching, Agent::Claude));
        assert!(!lookup.has_exclusive_session(&mismatched, Agent::Claude));
    }

    #[test]
    fn processes_alive_batches_live_dead_wrong_generation_and_duplicates() {
        let lookup = SystemProcessLookup::new();
        assert_eq!(lookup.processes_alive(&[]), [] as [bool; 0]);
        assert_eq!(SystemProcessLiveness.processes_alive(&[]), [] as [bool; 0]);

        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let child_pid = child.id();
        let pid = Pid::from_u32(child_pid);
        let mut current = System::new().unwrap();
        current.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing(),
        );
        let before = current.process(pid).map(|process| {
            let live = ProcessIdentity {
                pid: child_pid,
                started_at: format_epoch_seconds(process.start_time()),
                host: local_hostname(),
            };
            let wrong_gen = ProcessIdentity {
                pid: child_pid,
                started_at: "1970-01-01T00:00:00Z".into(),
                host: local_hostname(),
            };
            let dead = ProcessIdentity {
                pid: u32::MAX,
                started_at: "1970-01-01T00:00:00Z".into(),
                host: local_hostname(),
            };
            let batch = [&live, &dead, &wrong_gen, &live];
            let lookup_before = lookup.processes_alive(&batch);
            let liveness_before = SystemProcessLiveness.processes_alive(&batch);
            (live, dead, wrong_gen, lookup_before, liveness_before)
        });
        child.kill().unwrap();
        child.wait().unwrap();
        let (live, dead, wrong_gen, lookup_before, liveness_before) =
            before.expect("the spawned process is observable");
        assert_eq!(lookup_before, vec![true, false, false, true]);
        assert_eq!(liveness_before, vec![true, false, false, true]);
        let batch = [&live, &dead, &wrong_gen, &live];
        assert_eq!(
            lookup.processes_alive(&batch),
            vec![false, false, false, false]
        );
        assert_eq!(
            SystemProcessLiveness.processes_alive(&batch),
            vec![false, false, false, false]
        );
    }

    #[test]
    fn check_pids_observed_retries_absent_once_and_skips_retry_for_present_wrong_generation() {
        let p1 = ProcessIdentity {
            pid: 101,
            started_at: format_epoch_seconds(1_000),
            host: "test".into(),
        };
        let p2 = ProcessIdentity {
            pid: 202,
            started_at: format_epoch_seconds(2_000),
            host: "test".into(),
        };
        let wrong_gen = ProcessIdentity {
            pid: 303,
            started_at: format_epoch_seconds(3_000),
            host: "test".into(),
        };

        let mut empty_then_partial_calls = Vec::new();
        let recovered = check_pids_observed(&[&p1, &p2, &p1], |batch| {
            empty_then_partial_calls.push(batch.to_vec());
            if empty_then_partial_calls.len() == 1 {
                vec![ProcessObservation::Absent; batch.len()]
            } else {
                batch
                    .iter()
                    .map(|&pid| {
                        if pid == Pid::from_u32(101) {
                            ProcessObservation::Live(1_000)
                        } else {
                            ProcessObservation::Absent
                        }
                    })
                    .collect()
            }
        });
        assert_eq!(recovered, vec![true, false, true]);
        assert_eq!(
            empty_then_partial_calls,
            vec![
                vec![Pid::from_u32(101), Pid::from_u32(202)],
                vec![Pid::from_u32(101), Pid::from_u32(202)],
            ]
        );

        let mut partial_missing_calls = Vec::new();
        let partial = check_pids_observed(&[&p1, &p2], |batch| {
            partial_missing_calls.push(batch.to_vec());
            if partial_missing_calls.len() == 1 {
                vec![ProcessObservation::Live(1_000), ProcessObservation::Absent]
            } else {
                vec![ProcessObservation::Live(2_000)]
            }
        });
        assert_eq!(partial, vec![true, true]);
        assert_eq!(
            partial_missing_calls,
            vec![
                vec![Pid::from_u32(101), Pid::from_u32(202)],
                vec![Pid::from_u32(202)],
            ]
        );

        let mut wrong_gen_calls = Vec::new();
        let mismatched = check_pids_observed(&[&p1, &wrong_gen], |batch| {
            wrong_gen_calls.push(batch.to_vec());
            vec![
                ProcessObservation::Live(1_000),
                ProcessObservation::Live(9_999),
            ]
        });
        assert_eq!(mismatched, vec![true, false]);
        assert_eq!(
            wrong_gen_calls,
            vec![vec![Pid::from_u32(101), Pid::from_u32(303)]]
        );
    }

    #[test]
    fn check_pids_observed_keeps_unknown_alive_without_retrying() {
        let unreadable = ProcessIdentity {
            pid: 404,
            started_at: format_epoch_seconds(4_000),
            host: "test".into(),
        };
        let reused = ProcessIdentity {
            pid: 505,
            started_at: format_epoch_seconds(5_000),
            host: "test".into(),
        };
        let absent = ProcessIdentity {
            pid: 606,
            started_at: format_epoch_seconds(6_000),
            host: "test".into(),
        };
        let mut calls = Vec::new();
        let alive = check_pids_observed(&[&unreadable, &reused, &absent], |batch| {
            calls.push(batch.to_vec());
            if calls.len() == 1 {
                vec![
                    ProcessObservation::Unknown,
                    ProcessObservation::Live(5_001),
                    ProcessObservation::Absent,
                ]
            } else {
                vec![ProcessObservation::Absent]
            }
        });
        assert_eq!(alive, vec![true, false, false]);
        assert_eq!(
            calls,
            vec![
                vec![Pid::from_u32(404), Pid::from_u32(505), Pid::from_u32(606)],
                vec![Pid::from_u32(606)],
            ]
        );
    }

    fn kinfo_proc_fixture(pid: i32, stat: u8, started_sec: i64) -> [u8; MACOS_KINFO_PROC_SIZE] {
        let mut buf = [0u8; MACOS_KINFO_PROC_SIZE];
        buf[MACOS_KINFO_PROC_STARTTIME_SEC_OFFSET..MACOS_KINFO_PROC_STARTTIME_SEC_OFFSET + 8]
            .copy_from_slice(&started_sec.to_ne_bytes());
        buf[MACOS_KINFO_PROC_STAT_OFFSET] = stat;
        buf[MACOS_KINFO_PROC_PID_OFFSET..MACOS_KINFO_PROC_PID_OFFSET + 4]
            .copy_from_slice(&pid.to_ne_bytes());
        buf
    }

    #[test]
    fn classify_kinfo_proc_distinguishes_live_absent_zombie_and_unreadable() {
        let live = kinfo_proc_fixture(42, 2, 1_700_000_000);
        assert_eq!(
            classify_kinfo_proc(42, MACOS_KINFO_PROC_SIZE, &live),
            ProcessObservation::Live(1_700_000_000)
        );
        assert_eq!(
            classify_kinfo_proc(42, 0, &live),
            ProcessObservation::Absent
        );
        assert_eq!(
            classify_kinfo_proc(42, MACOS_KINFO_PROC_SIZE - 1, &live),
            ProcessObservation::Unknown
        );
        assert_eq!(
            classify_kinfo_proc(99, MACOS_KINFO_PROC_SIZE, &live),
            ProcessObservation::Unknown
        );
        let zombie = kinfo_proc_fixture(42, MACOS_SZOMB, 1_700_000_000);
        assert_eq!(
            classify_kinfo_proc(42, MACOS_KINFO_PROC_SIZE, &zombie),
            ProcessObservation::Absent
        );
        let negative_start = kinfo_proc_fixture(42, 2, -1);
        assert_eq!(
            classify_kinfo_proc(42, MACOS_KINFO_PROC_SIZE, &negative_start),
            ProcessObservation::Unknown
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_observe_pid_matches_sysinfo_and_rejects_implausible_and_exited_pids() {
        assert_eq!(macos_liveness::observe_pid(0), ProcessObservation::Absent);
        assert_eq!(
            macos_liveness::observe_pid(u32::MAX),
            ProcessObservation::Absent
        );
        assert!(matches!(
            macos_liveness::observe_pid(1),
            ProcessObservation::Live(started) if started > 0
        ));

        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let pid = child.id();
        let mut system = System::new().unwrap();
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[Pid::from_u32(pid)]),
            true,
            ProcessRefreshKind::nothing(),
        );
        let sysinfo_started = system
            .process(Pid::from_u32(pid))
            .expect("spawned process visible to sysinfo")
            .start_time();
        let observed = macos_liveness::observe_pid(pid);
        child.kill().unwrap();
        child.wait().unwrap();

        assert_eq!(observed, ProcessObservation::Live(sysinfo_started));
        assert_eq!(macos_liveness::observe_pid(pid), ProcessObservation::Absent);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_observe_pid_treats_zombie_process_as_absent() {
        let mut child = std::process::Command::new("python3")
            .arg("-c")
            .arg(
                "import os, sys; pid = os.fork(); \
                 (os._exit(0) if pid == 0 else (print(pid, flush=True), sys.stdin.read(), os.waitpid(pid, 0)))",
            )
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut reader = io::BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        io::BufRead::read_line(&mut reader, &mut line).unwrap();
        let zombie_pid: u32 = line.trim().parse().unwrap();
        let mut observed = macos_liveness::observe_pid(zombie_pid);
        for _ in 0..200 {
            if observed == ProcessObservation::Absent {
                break;
            }
            thread::sleep(Duration::from_millis(10));
            observed = macos_liveness::observe_pid(zombie_pid);
        }
        drop(child.stdin.take());
        let _ = child.wait();
        assert_eq!(observed, ProcessObservation::Absent);
    }
    #[test]
    fn timestamp_parsing_rejects_invalid_calendar_values_and_overflow() {
        for text in [
            "2026-02-31T00:00:00Z",
            "2026-01-01T24:00:00Z",
            "2026-01-01T00:60:00Z",
            "2026-01-01T00:00:60Z",
            "9223372036854775807-01-01T00:00:00Z",
            "2026-01-01T18446744073709551615:00:00Z",
        ] {
            assert_eq!(parse_epoch_seconds(text), None, "{text}");
        }
        assert_eq!(
            parse_epoch_seconds("2024-02-29T00:00:00Z"),
            Some(1_709_164_800)
        );
    }
    #[test]
    fn nearest_agent_uses_the_closest_recognized_process_across_wrappers() {
        for (inner, outer) in [
            (Agent::Devin, Agent::Claude),
            (Agent::Claude, Agent::Devin),
            (Agent::Copilot, Agent::Claude),
            (Agent::Claude, Agent::Copilot),
        ] {
            let result = nearest_agent_in(10, |pid| {
                let found = match pid {
                    12 => Some(inner),
                    14 => Some(outer),
                    _ => None,
                };
                Some((
                    Some(pid + 1),
                    found.map(|agent| {
                        (
                            agent,
                            ProcessIdentity {
                                pid,
                                started_at: format_epoch_seconds(123),
                                host: "test".into(),
                            },
                        )
                    }),
                ))
            })
            .unwrap();
            assert_eq!(result.0, inner);
            assert_eq!(result.1.pid, 12);
            assert_eq!(result.1.started_at, format_epoch_seconds(123));
        }
    }

    #[test]
    fn nearest_agent_stops_on_missing_processes_and_bounds_cycles() {
        assert_eq!(nearest_agent_in(10, |_| None), None);
        let mut observations = 0;
        assert_eq!(
            nearest_agent_in(10, |pid| {
                observations += 1;
                Some((Some(pid), None))
            }),
            None
        );
        assert_eq!(observations, 64);
    }

    #[test]
    fn runtime_options_preserve_script_ownership() {
        for args in [
            vec!["node", "--no-warnings", "/bin/qwen"],
            vec![
                "node",
                "--trace-deprecation",
                "--preserve-symlinks",
                "/bin/qwen",
            ],
            vec!["node", "--redirect-warnings", "/tmp/warnings", "/bin/qwen"],
            vec!["node", "--max-old-space-size", "128", "/bin/qwen"],
            vec!["node", "--require", "/bin/helper", "--", "/bin/qwen"],
            vec!["node", "--import=/bin/helper", "/bin/qwen"],
            vec!["bun", "--preload", "/bin/helper", "run", "/bin/qwen"],
            vec!["deno", "run", "--config", "/tmp/config", "-A", "/bin/qwen"],
        ] {
            assert!(
                is_owning_process(args[0], &os_string_argv(&args), &["qwen"]),
                "{args:?}"
            );
        }
        for args in [
            vec!["node", "--require", "/bin/qwen", "/bin/other"],
            vec!["node", "--redirect-warnings", "/bin/qwen", "/bin/other"],
            vec!["node", "--title", "/bin/qwen"],
            vec!["node", "--run", "qwen", "/bin/qwen"],
            vec!["node", "-econsole.log(1)", "/bin/qwen"],
            vec!["node", "-p1", "/bin/qwen"],
            vec!["node", "--eval", "code", "/bin/qwen"],
            vec!["node", "--eval=code", "/bin/qwen"],
            vec!["node", "/bin/other", "/bin/qwen"],
            vec!["bun", "run", "qwen"],
            vec!["deno", "eval", "/bin/qwen"],
        ] {
            assert!(
                !is_owning_process(args[0], &os_string_argv(&args), &["qwen"]),
                "{args:?}"
            );
        }
    }

    #[test]
    fn runtime_options_keep_real_inner_claude_nearer_than_devin() {
        let result = nearest_agent_in(10, |pid| {
            let (name, args) = match pid {
                11 => (
                    "node",
                    vec![
                        "node",
                        "--trace-deprecation",
                        "--preserve-symlinks",
                        "--require",
                        "/bin/helper",
                        "/bin/claude",
                    ],
                ),
                12 => ("devin", vec!["devin"]),
                _ => ("sh", vec!["sh"]),
            };
            let cmd = os_string_argv(&args);
            let agent = Agent::ALL.into_iter().find(|agent| {
                is_owning_process(
                    name,
                    &cmd,
                    SystemProcessLookup::expected_executables(*agent),
                )
            });
            Some((
                Some(pid + 1),
                agent.map(|agent| {
                    (
                        agent,
                        ProcessIdentity {
                            pid,
                            started_at: format_epoch_seconds(123),
                            host: "test".into(),
                        },
                    )
                }),
            ))
        })
        .unwrap();
        assert_eq!(result.0, Agent::Claude);
        assert_eq!(result.1.pid, 11);
    }

    #[test]
    fn script_runtime_only_matches_the_launcher_position() {
        for args in [
            vec!["node", "/bin/other", "devin"],
            vec!["node", "--eval", "devin"],
            vec!["bun", "run", "devin"],
        ] {
            assert!(!is_owning_process(
                "node",
                &os_string_argv(&args),
                &["devin"]
            ));
        }
        assert!(is_owning_process(
            "node",
            &os_string_argv(&["node", "/bin/devin", "claude"]),
            &["devin"]
        ));
        assert!(is_owning_process("devin", &[], &["devin"]));
    }
    #[test]
    fn goose_cli_ownership_excludes_desktop_and_preserves_unknown_provenance() {
        for (name, args, expected) in [
            ("goose", vec!["goose", "run", "--text", "serve"], false),
            ("goose", vec!["goose", "session"], false),
            ("goose", vec!["goose", "serve", "--port", "1234"], true),
            ("goosed", vec!["goosed"], true),
            ("sh", vec!["sh"], false),
        ] {
            assert_eq!(
                goose_non_cli_in(1, |pid| (pid == 1).then(|| (
                    None,
                    name.into(),
                    os_string_argv(&args)
                ))),
                expected
            );
        }
        assert!(!goose_non_cli_in(1, |pid| match pid {
            1 => Some((Some(2), "goose".into(), os_string_argv(&["goose", "run"]))),
            2 => Some((None, "goosed".into(), os_string_argv(&["goosed"]))),
            _ => None,
        }));
        for command in ["acp", "serve", "gateway", "gw"] {
            assert!(is_shared_session_host(
                Agent::Goose,
                &os_string_argv(&["goose", command, "start"])
            ));
        }
        assert!(!is_shared_session_host(
            Agent::Goose,
            &os_string_argv(&["goose", "run"])
        ));
        assert!(is_owning_process(
            "goose",
            &os_string_argv(&["goose", "session"]),
            &["goose"]
        ));
    }
}
